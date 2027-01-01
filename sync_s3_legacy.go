package dejavu

import (
	"crypto/hmac"
	"crypto/sha256"
	"encoding/binary"
	"maps"
	"strings"

	"github.com/siyuan-note/dejavu/cloud"
	"github.com/siyuan-note/dejavu/entity"
)

// 仅在本轮持锁期间传递校验结果。自动同步可以把已认证的密文摘要绑定到新快照，
// 但不能据此跳过上传核验，也不能用它证明旧文件引用的分块仍可恢复。
type s3LegacyVerification struct {
	manual, repairMissing, backup bool
	reusedObjects                 int
	prefetchedObjects             int
	versions                      map[string]syncObjectVersion
	listed                        map[string]cloud.SyncObjectStat
	related                       map[string]cloud.SyncObjectStat
	missing                       map[string]bool
}

// 只在上传前复用本轮旧文件列表中明确返回的对象。漏列和不确定的版本仍单独查询，上传后回执必须重新查询。
func (repo *Repo) lookupPendingObjects(backend cloud.SyncObjectLookup, ids []string, traffic *TrafficStat) (map[string]cloud.SyncObjectStat, error) {
	v := traffic.s3Legacy
	if v == nil || v.related == nil {
		return repo.lookupUploadObjects(backend, ids, traffic)
	}
	defer func() { v.related = nil }()
	found := make(map[string]cloud.SyncObjectStat, len(ids))
	var pending []string
	for _, id := range ids {
		if stat := v.related[id]; stat.Size > 0 && strongFileETag(stat.ETag) != "" {
			found[id] = stat
		} else {
			pending = append(pending, id)
		}
	}
	v.prefetchedObjects = len(found)
	if len(pending) > 0 {
		stats, err := repo.lookupUploadObjects(backend, pending, traffic)
		if err != nil {
			return nil, err
		}
		maps.Copy(found, stats)
	}
	return found, nil
}

func (repo *Repo) lookupUploadObjects(backend cloud.SyncObjectLookup, ids []string, traffic *TrafficStat) (map[string]cloud.SyncObjectStat, error) {
	v := traffic.s3Legacy
	if s3, ok := backend.(*cloud.S3); ok && v != nil && (len(v.listed) > 0 || v.related != nil || v.manual && len(v.versions) > 0) {
		stats, requests, err := s3.GetSyncObjectsChecked(ids, v.checkListed)
		traffic.APIGet += requests
		if err == cloud.ErrCloudObjectChanged {
			return nil, ErrCloudSyncChanged
		}
		return stats, err
	}
	stats, requests := backend.GetSyncObjects(ids)
	traffic.APIGet += requests
	return stats, nil
}

func (v *s3LegacyVerification) checkListed(id string, stat cloud.SyncObjectStat) bool {
	prior, listed := v.listed[id]
	if !listed {
		prior, listed = v.related[id]
	}
	// 自动同步可沿用历史缓存，不能将上次的密文版本当成本轮实际观察值。单向上传还核对列表外直接 GET 的记录。
	if !listed && !v.manual {
		return true
	}
	record := v.versions[id]
	if record.Size > 0 {
		prior.Size = record.Size
		if tag := record.tag(); tag != "" {
			prior.ETag = tag
		}
		if record.sameChecksum(stat.ETag) {
			prior.ETag = stat.ETag
		}
	}
	return !(stat.Size == 0 && prior.Size > 0) && !stat.ConflictsWith(prior)
}

func (v *s3LegacyVerification) remember(id string, version syncObjectVersion) {
	if v.versions == nil {
		v.versions = make(map[string]syncObjectVersion)
	}
	v.versions[id] = version
}

func (repo *Repo) syncVersion(content string, data downloadedObject) syncObjectVersion {
	v := syncObjectVersion{Content: content, ETag: strongFileETag(data.etag)}
	if repo.isCloudS3() {
		v.Size = int64(len(data.encoded))
		if v.ETag != "" {
			// 分段上传和服务端加密的强 ETag 只能作为本机的版本标记，不能参与跨设备摘要。
			if !matchesSyncChecksum(v.ETag, data.encoded) {
				v.Validator, v.ETag = v.ETag, ""
			}
		}
	}
	return v
}

func (v syncObjectVersion) tag() string {
	if v.ETag != "" {
		return v.ETag
	}
	return v.Validator
}

// 仅当已确认标记确实是密文摘要时才允许十六进制大小写差异。分段及不透明版本始终严格比较。
func (v syncObjectVersion) sameChecksum(tag string) bool {
	return v.ETag != "" && cloud.MayHaveSyncChecksum(tag) && strings.EqualFold(v.ETag, tag)
}

func (v syncObjectVersion) matches(stat cloud.SyncObjectStat, s3 bool) bool {
	if s3 && (v.Size < minimumEncryptedObjectSize || v.Size != stat.Size) {
		return false
	}
	return v.tag() != "" && (strongFileETag(stat.ETag) == v.tag() || s3 && v.sameChecksum(stat.ETag))
}

// 一些服务会给不同对象返回同一个固定标记。只有观察到可区分的版本才复用不透明标记。
func uniqueSyncValidators(versions map[string]syncObjectVersion) map[string]bool {
	var unique map[string]bool
	for _, v := range versions {
		if v.Validator == "" {
			continue
		}
		if unique == nil {
			unique = make(map[string]bool)
		}
		_, duplicate := unique[v.Validator]
		unique[v.Validator] = !duplicate
	}
	if len(unique) < 2 {
		return nil
	}
	return unique
}

// 不完整列表可能只含一个恰好相同的固定标记。当前响应也须能区分至少两个对象，
// 同一标记只要出现在其他键上就不能再复用。
func confirmedSyncValidators(unique map[string]bool, saved map[string]syncObjectVersion, listed map[string]cloud.SyncObjectStat) map[string]bool {
	if len(unique) < 2 || len(listed) < 2 {
		return nil
	}
	for id, stat := range listed {
		if unique[stat.ETag] && saved[id].Validator != stat.ETag {
			delete(unique, stat.ETag)
		}
	}
	matches := 0
	for id, stat := range listed {
		if unique[stat.ETag] && saved[id].matches(stat, true) {
			matches++
			if matches >= 2 {
				return unique
			}
		}
	}
	return nil
}

// 用快照中的文件顺序将明文版本和 S3 密文摘要绑定。不同设备的相同记录可能使用不同的加密随机数。
// 发布时只能使用已核实的记录。下载时对待核对的记录代入实时列表，必须整组匹配才能省去逐条读取。
func (repo *Repo) legacyObjectsMAC(index *entity.Index, files []*entity.File, verified map[string]syncObjectVersion, listed map[string]cloud.SyncObjectStat) []byte {
	if len(index.FileVersionsMAC) != sha256.Size || len(repo.store.AesKey) == 0 {
		return nil
	}
	mac := hmac.New(sha256.New, repo.store.AesKey)
	mac.Write([]byte("siyuan-sync-s3-legacy-objects-v1\x00" + index.ID))
	mac.Write(index.FileVersionsMAC)
	buf := make([]byte, 0, 128)
	count := 0
	for _, file := range files {
		content := file.ContentID()
		if file.ID == content {
			continue
		}
		record := verified[file.ID]
		size, tag := record.Size, record.ETag
		if stat, ok := listed[file.ID]; ok {
			size, tag = stat.Size, stat.ETag
		} else if record.Content != content {
			return nil
		}
		if size < minimumEncryptedObjectSize || !cloud.MayHaveSyncChecksum(tag) {
			return nil
		}
		buf = append(buf[:0], file.ID...)
		buf = binary.LittleEndian.AppendUint64(buf, uint64(size))
		buf = append(buf, byte(len(tag)))
		buf = append(buf, tag...)
		mac.Write(buf)
		count++
	}
	if count == 0 {
		return nil
	}
	return mac.Sum(nil)
}
