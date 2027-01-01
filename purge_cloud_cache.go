package dejavu

import (
	"crypto/hmac"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strings"

	"github.com/88250/gulu"
	"github.com/siyuan-note/dejavu/cloud"
	"github.com/siyuan-note/dejavu/entity"
	"github.com/siyuan-note/encryption"
	"github.com/siyuan-note/eventbus"
)

const purgeCacheName = "purge-cloud.bin"

type purgeCache struct {
	Summary string
	Files   map[string]purgeFile
	Tags    []string
}

type purgeFile struct {
	Version    string
	Checksum   bool `json:",omitempty"`
	Stamp      cloudSnapshotStamp
	Chunks     []string
	Path       string `json:",omitempty"`
	Size       int64  `json:",omitempty"`
	Updated    int64  `json:",omitempty"`
	recheck    bool
	downloaded int64
}

func (cache purgeCache) hasVersions() bool {
	for _, file := range cache.Files {
		if file.Version != "" {
			return true
		}
	}
	return false
}

func purgeIndexDigest(index *entity.Index) string {
	data, _ := json.Marshal(index)
	return fmt.Sprintf("%x", sha256.Sum256(data))
}

// 摘要只允许跳过没有删除操作的清理，不能用它推断某个文件引用了哪些分块。
func purgeSummary(refs, indexes map[string]string, objects map[string]*entity.ObjectInfo) string {
	sum := sha256.New()
	enc := json.NewEncoder(sum)
	if enc.Encode(refs) != nil || enc.Encode(indexes) != nil {
		return ""
	}
	// 对象列表可能很大，按固定顺序逐条写入散列，避免把整个列表序列化到内存。
	for _, key := range slices.Sorted(maps.Keys(objects)) {
		if enc.Encode(key) != nil || enc.Encode(objects[key]) != nil {
			return ""
		}
	}
	return fmt.Sprintf("%x", sum.Sum(nil))
}

// 用独立的用途和同步来源派生缓存密钥，仓库对象及其他来源的密文都不能充当清理缓存。
func (repo *Repo) purgeCacheKey() []byte {
	if repo.syncSource == "" || len(repo.store.AesKey) == 0 {
		return nil
	}
	mac := hmac.New(sha256.New, repo.store.AesKey)
	mac.Write([]byte("siyuan-purge-cloud-v1\x00" + repo.syncSource))
	return mac.Sum(nil)
}

func (repo *Repo) readPurgeCache(key []byte) purgeCache {
	if len(key) == 0 {
		return purgeCache{}
	}
	data, err := os.ReadFile(filepath.Join(repo.Path, purgeCacheName))
	if err != nil || len(data) < minimumEncryptedObjectSize {
		return purgeCache{}
	}
	data, err = encryption.AesDecrypt(data, key)
	var saved purgeCache
	if err != nil || json.Unmarshal(data, &saved) != nil {
		return purgeCache{}
	}
	return saved
}

// 备份可能早于首次清理。记下本机已发布的云端标签，供同一同步来源在目录漏项时补查。
// 不保存本地未上传的标签，也不把缓存当作云端引用仍存在的依据。
func (repo *Repo) rememberCloudTag(name string) {
	key := repo.purgeCacheKey()
	if len(key) == 0 {
		return
	}
	saved := repo.readPurgeCache(key)
	if !slices.Contains(saved.Tags, name) {
		saved.Tags = append(saved.Tags, name)
		repo.writePurgeCache(key, saved)
	}
}

func (repo *Repo) writePurgeCache(key []byte, next purgeCache) {
	if len(key) == 0 || (next.Summary == "" && len(next.Tags) == 0) {
		return
	}
	data, err := json.Marshal(next)
	if err != nil {
		return
	}
	data, err = encryption.AesEncrypt(data, key)
	if err == nil {
		_ = gulu.File.WriteFileSafer(filepath.Join(repo.Path, purgeCacheName), data, 0600)
	}
}

// 即使本机有相同 ID 的文件，也只采用云端 GET 核实过的分块。未开版本控制时要求列表、响应和密文摘要一致。
func (repo *Repo) purgeFileChunks(id string, total int, info *entity.ObjectInfo, version string, previous purgeFile, needProof bool, ctx map[string]interface{}) (purgeFile, error) {
	stamp := cloudSnapshotObjectStamp(info)
	_, isS3 := repo.cloud.(*cloud.S3)
	sameVersion := version != "" && previous.Version == version
	sameChecksum := isS3 && version == "" && previous.Checksum && !stamp.Modified.IsZero() && cloud.MayHaveSyncChecksum(stamp.ETag)
	if (sameVersion || sameChecksum) && previous.Stamp == stamp && len(previous.Chunks) > 0 && (!needProof || previous.Path != "") {
		return previous, nil
	}
	var file *entity.File
	var err error
	var result purgeFile
	var responseTag string
	if s3, ok := repo.cloud.(*cloud.S3); ok {
		if err = repo.checkoutCanceled(); err != nil {
			return result, err
		}
		key, err := objectKey(id)
		if err != nil {
			return result, err
		}
		eventbus.Publish(eventbus.EvtCloudBeforeDownloadFile, ctx, 0, total)
		data, actual, tag, err := s3.DownloadFileRecord(key, info)
		responseTag = tag
		if err != nil {
			return result, err
		}
		if version != "" && actual != version {
			return result, ErrCloudSyncChanged
		}
		if actual != "" && stamp.ETag != "" && !strings.HasPrefix(stamp.ETag, "W/") {
			result.Version, result.Stamp = actual, stamp
		} else if !stamp.Modified.IsZero() && stamp.Size == int64(len(data)) && strongFileETag(tag) == stamp.ETag && matchesSyncChecksum(tag, data) {
			result.Checksum, result.Stamp = true, stamp
		}
		result.downloaded = int64(len(data))
		data, err = repo.decodeDownloadedData(key, data)
		if err != nil {
			return result, err
		}
		file, err = decodeCloudFile(id, data)
		if err != nil {
			return result, err
		}
	} else {
		var data downloadedObject
		data, file, err = repo.downloadCloudFile(id, 0, total, ctx)
		if err != nil {
			return result, err
		}
		responseTag = data.etag
		result.downloaded = int64(len(data.encoded))
		if repo.isCloudWebDAV() && info != nil && info.Size > 0 && info.Size != int64(len(data.encoded)) {
			return result, ErrCloudSyncChanged
		}
	}
	if len(file.Chunks) == 0 || file.Size < 0 {
		return result, fmt.Errorf("%w: invalid cloud file record %s", cloud.ErrCloudCheckFailed, id)
	}
	result.Chunks = file.Chunks
	if needProof {
		result.Path, result.Size, result.Updated = file.Path, file.Size, file.Updated
	}
	// 目录版本不能证明 GET 返回了同一版本。明确冲突时中止，缺少可靠响应版本时在删除前独立复读旧记录。
	if file.ContentID() != id {
		listed := strongFileETag(stamp.ETag)
		actual := strongFileETag(responseTag)
		if listed != "" && actual != "" && listed != actual {
			return purgeFile{}, ErrCloudSyncChanged
		}
		result.recheck = listed == "" || actual == ""
	}
	return result, nil
}

func (repo *Repo) checkPurgeLegacyFiles(files map[string][]string, ctx map[string]interface{}) error {
	ids := slices.Sorted(maps.Keys(files))
	return cloud.ReadMetadataBatch(repo.cloud, len(ids), func(i int) error {
		id := ids[i]
		_, file, err := repo.downloadCloudFile(id, i, len(ids), ctx)
		if err != nil {
			return err
		}
		if !slices.Equal(file.Chunks, files[id]) {
			return ErrCloudSyncChanged
		}
		return nil
	})
}

// 比较强 ETag 时保留大小写。仅复用格式完整的响应标签。
func strongFileETag(tag string) string {
	if len(tag) < 3 || strings.HasPrefix(tag, "W/") {
		return ""
	}
	return usableCloudSnapshotETag(tag)
}
