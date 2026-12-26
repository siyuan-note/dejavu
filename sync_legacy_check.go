package dejavu

import (
	"crypto/sha1"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"sync"

	"github.com/siyuan-note/dejavu/cloud"
	"github.com/siyuan-note/dejavu/entity"
	"github.com/siyuan-note/dejavu/util"
)

// 官方云旧文件 ID 不含内容。下载、恢复和复用同一快照时，按原校验清单核对有序分块。
// 每个快照仅在遇到旧记录时读取一次。并发传输结束后再合并统计。
type legacyFileCheck struct {
	load    func() (map[string][]string, error)
	traffic TrafficStat
}

func (repo *Repo) newLegacyFileCheck(index *entity.Index, restore bool) *legacyFileCheck {
	if index == nil || index.ID == "" || !repo.isCloudSiYuan() {
		return nil
	}
	check := &legacyFileCheck{}
	check.load = sync.OnceValues(func() (map[string][]string, error) {
		if index.CheckIndexID == "" {
			return nil, nil
		}
		if !util.IsValidID(index.CheckIndexID) {
			return nil, cloud.ErrCloudCheckFailed
		}
		check.traffic.APIGet++
		data, err := repo.downloadCloudObject("check/indexes/" + index.CheckIndexID)
		if err != nil {
			// 早期直接备份的索引可能带有其他来源的清单 ID。仅单独恢复备份允许清单不存在。
			if restore && errors.Is(err, cloud.ErrCloudObjectNotFound) {
				return nil, nil
			}
			return nil, fmt.Errorf("%w: read check index %s: %w", cloud.ErrCloudCheckFailed, index.CheckIndexID, err)
		}
		check.traffic.DownloadBytes += int64(len(data.encoded))
		check.traffic.DownloadFileCount++
		return decodeLegacyFileChunks(index, data.decoded)
	})
	return check
}

func decodeLegacyFileChunks(index *entity.Index, data []byte) (map[string][]string, error) {
	var manifest entity.CheckIndex
	if err := json.Unmarshal(data, &manifest); err != nil {
		return nil, fmt.Errorf("%w: invalid check index %s: %w", cloud.ErrCloudCheckFailed, index.CheckIndexID, err)
	}
	return checkedFileChunks(index, &manifest)
}

func checkedFileChunks(index *entity.Index, check *entity.CheckIndex) (map[string][]string, error) {
	if check.ID != index.CheckIndexID || check.IndexID != index.ID || len(check.Files) != len(index.Files) {
		return nil, cloud.ErrCloudCheckFailed
	}
	// 早期清单的顺序可能不同，使用文件 ID 对照，拒绝重复、遗漏或不属于快照的条目。
	chunks := make(map[string][]string, len(index.Files))
	for _, id := range index.Files {
		if !util.IsValidID(id) {
			return nil, cloud.ErrCloudCheckFailed
		}
		chunks[id] = nil
	}
	for _, file := range check.Files {
		if file == nil || len(file.Chunks) == 0 {
			return nil, cloud.ErrCloudCheckFailed
		}
		if old, ok := chunks[file.ID]; !ok || old != nil {
			return nil, cloud.ErrCloudCheckFailed
		}
		for _, id := range file.Chunks {
			if !util.IsValidID(id) {
				return nil, cloud.ErrCloudCheckFailed
			}
		}
		chunks[file.ID] = file.Chunks
	}
	return chunks, nil
}

func (check *legacyFileCheck) verify(file *entity.File, creating bool) error {
	if check == nil {
		return nil
	}
	chunks, err := check.load()
	if err != nil {
		return err
	}
	// 未关联清单的旧快照仍允许读取，但不能据此向已有快照补入未验证的旧文件。
	if chunks == nil && !creating {
		return nil
	}
	if len(chunks[file.ID]) == 0 || !slices.Equal(chunks[file.ID], file.Chunks) {
		return fmt.Errorf("%w: inconsistent check index for file %s", ErrCloudHistoryMismatch, file.ID)
	}
	return nil
}

// verify 已经按需读取清单，后续调用复用同一份结果。
func (check *legacyFileCheck) hasManifest() bool {
	if check == nil {
		return false
	}
	chunks, err := check.load()
	return err == nil && chunks != nil
}

func (check *legacyFileCheck) addTraffic(stats *TrafficStat) {
	if check != nil {
		stats.APIGet += check.traffic.APIGet
		stats.DownloadBytes += check.traffic.DownloadBytes
		stats.DownloadFileCount += check.traffic.DownloadFileCount
	}
}

// 旧版文件记录由整个仓库共用。除主引用和备份外，官方云还保留近期未打标签的快照。
// 仅在补写旧记录时列举索引，同时用标签和历史列表检查遗漏，避免一次不完整列举放行错版。
func (repo *Repo) retainedLegacyIndexes(checked *entity.Index, readHead bool, traffic *TrafficStat, context map[string]interface{}) (map[string]*entity.ObjectInfo, error) {
	indexes, err := repo.cloud.ListObjects("indexes/")
	traffic.APIGet++
	if err != nil {
		return nil, err
	}
	for id, info := range indexes {
		if !util.IsValidID(id) || info.Size <= 0 {
			return nil, cloud.ErrCloudCheckFailed
		}
	}
	if readHead {
		head, err := repo.readCloudSyncRef(context, true)
		traffic.APIGet++
		if err != nil {
			return nil, err
		}
		if head.exists && indexes[head.id] == nil {
			return nil, cloud.ErrCloudCheckFailed
		}
	}
	tags, err := repo.cloud.GetTags()
	traffic.APIGet++
	if err != nil {
		return nil, err
	}
	for _, tag := range tags {
		if indexes[tag.ID] == nil {
			return nil, cloud.ErrCloudCheckFailed
		}
	}
	n, err := readCloudIndexData(cloudHistoryKey, func(key string) ([]byte, error) {
		traffic.APIGet++
		return repo.cloud.DownloadObject(key)
	}, func(data []byte) error {
		history, err := cloud.DecodeIndexes(data)
		if err != nil {
			return err
		}
		for _, entry := range history.Indexes {
			if indexes[entry.ID] == nil {
				return cloud.ErrCloudCheckFailed
			}
		}
		return nil
	})
	traffic.DownloadBytes += n
	if err != nil && !errors.Is(err, cloud.ErrCloudObjectNotFound) {
		return nil, err
	}
	if checked != nil && checked.ID != "" {
		if indexes[checked.ID] == nil {
			return nil, cloud.ErrCloudCheckFailed
		}
		delete(indexes, checked.ID)
	}
	return indexes, nil
}

// 本机发布过的索引和清单通常仍在磁盘。按七牛的 4 MiB 分块规则比对原始压缩字节，
// 缺少版本、格式不符或本机文件已变更时一律重新下载。参见思源 kernel/util/etag.go。
func matchesSiYuanMetadata(data []byte, tag string) bool {
	const block = 4 << 20
	h := sha1.New()
	prefix := byte(0x16)
	if len(data) <= block {
		h.Write(data)
	} else {
		prefix = 0x96
		for len(data) > 0 {
			n := min(len(data), block)
			part := sha1.Sum(data[:n])
			h.Write(part[:])
			data = data[n:]
		}
	}
	return base64.URLEncoding.EncodeToString(h.Sum([]byte{prefix})) == tag
}

func (repo *Repo) retainedMetadata(backend *cloud.SiYuan, key string, info *entity.ObjectInfo, traffic *TrafficStat) ([]byte, error) {
	if err := repo.checkoutCanceled(); err != nil {
		return nil, err
	}
	if info == nil || info.Size <= 0 {
		return nil, cloud.ErrCloudCheckFailed
	}
	if info.Size > util.MaxCloudMetadataCompressedBytes {
		return nil, util.ErrCloudMetadataTooLarge
	}
	if len(info.ETag) == base64.URLEncoding.EncodedLen(sha1.Size+1) {
		data, err := os.ReadFile(filepath.Join(repo.Path, key))
		if err == nil && int64(len(data)) == info.Size && matchesSiYuanMetadata(data, info.ETag) {
			return data, nil
		}
	}
	data, tag, _, err := backend.DownloadObjectIfChanged(key, "")
	traffic.APIGet++
	traffic.DownloadBytes += int64(len(data))
	if err != nil {
		return nil, err
	}
	traffic.DownloadFileCount++
	if int64(len(data)) != info.Size || repo.cloudVersionMismatch(info.ETag, tag) {
		return nil, cloud.ErrCloudCheckFailed
	}
	return data, nil
}

func (repo *Repo) retainedFileChunks(backend *cloud.SiYuan, index *entity.Index, listChecks func() (map[string]*entity.ObjectInfo, error), traffic *TrafficStat) (map[string][]string, error) {
	if !util.IsValidID(index.CheckIndexID) {
		return nil, cloud.ErrCloudCheckFailed
	}
	checks, err := listChecks()
	if err != nil {
		return nil, err
	}
	data, err := repo.retainedMetadata(backend, "check/indexes/"+index.CheckIndexID, checks[index.CheckIndexID], traffic)
	if err != nil {
		return nil, err
	}
	decoded, err := util.DecodeCloudMetadata(data)
	if err != nil {
		return nil, err
	}
	return decodeLegacyFileChunks(index, decoded)
}

func (repo *Repo) conflictingLegacyWrites(candidates map[string][]string, checked *entity.Index, readHead bool,
	traffic *TrafficStat, context map[string]interface{}) (map[string]bool, error) {
	backend, ok := repo.cloud.(*cloud.SiYuan)
	if len(candidates) == 0 || !ok {
		return nil, nil
	}
	indexes, err := repo.retainedLegacyIndexes(checked, readHead, traffic, context)
	if err != nil {
		return nil, err
	}
	ids := slices.Collect(maps.Keys(indexes))
	var mu sync.Mutex
	conflicts := map[string]bool{}
	// 多个标签、主引用和历史可能指向同一快照。每份索引只核对一次，仅在命中候选文件时读取相应清单。
	listChecks := sync.OnceValues(func() (map[string]*entity.ObjectInfo, error) {
		mu.Lock()
		traffic.APIGet++
		mu.Unlock()
		return backend.ListObjects("check/indexes/")
	})
	err = cloud.ReadMetadataBatch(backend, len(ids), func(i int) error {
		// 已经确认全部候选都有冲突，余下的历史不会改变结果。已发出的读取仍须完成。
		mu.Lock()
		done := len(conflicts) == len(candidates)
		mu.Unlock()
		if done {
			return nil
		}
		id := ids[i]
		var stats TrafficStat
		defer func() {
			mu.Lock()
			traffic.APIGet += stats.APIGet
			traffic.DownloadBytes += stats.DownloadBytes
			traffic.DownloadFileCount += stats.DownloadFileCount
			mu.Unlock()
		}()
		_, index, err := repo.readCloudIndex(id, context, func(key string) ([]byte, error) {
			return repo.retainedMetadata(backend, key, indexes[id], &stats)
		})
		if err != nil {
			return err
		}
		var expected map[string][]string
		for _, fid := range index.Files {
			chunks, ok := candidates[fid]
			if !ok {
				continue
			}
			if expected == nil && index.CheckIndexID != "" {
				expected, err = repo.retainedFileChunks(backend, index, listChecks, &stats)
				if err != nil {
					return err
				}
			}
			if len(expected[fid]) == 0 || !slices.Equal(chunks, expected[fid]) {
				mu.Lock()
				conflicts[fid] = true
				mu.Unlock()
			}
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	return conflicts, repo.checkCloudLease("before-legacy-write")
}

// 自动修复按条目跳过无法确认的旧记录，不影响同批的独立分块和新版文件。
type repairFileChecks struct {
	chunks    map[string][]string
	conflicts func() (map[string]bool, error)
}
