package dejavu

import (
	"crypto/hmac"
	"crypto/sha256"
	"encoding/binary"

	"github.com/siyuan-note/dejavu/cloud"
	"github.com/siyuan-note/dejavu/entity"
)

// 仅在本轮持锁期间传递校验结果。自动同步可以把已认证的密文摘要绑定到新快照，
// 但不能据此跳过上传核验，也不能用它证明旧文件引用的分块仍可恢复。
type s3LegacyVerification struct {
	manual, repairMissing bool
	versions              map[string]legacyFileVersion
	missing               map[string]bool
}

func (v *s3LegacyVerification) remember(id string, version legacyFileVersion) {
	if v.versions == nil {
		v.versions = make(map[string]legacyFileVersion)
	}
	v.versions[id] = version
}

func (repo *Repo) legacyVersion(content string, data downloadedObject) legacyFileVersion {
	v := legacyFileVersion{Content: content, ETag: strongFileETag(data.etag)}
	if repo.isCloudS3() {
		if v.ETag != "" {
			v.Size = int64(len(data.encoded))
			// 分段上传和服务端加密的强 ETag 只能作为本机的版本标记，不能参与跨设备摘要。
			if !matchesSyncChecksum(v.ETag, data.encoded) {
				v.Validator, v.ETag = v.ETag, ""
			}
		}
	}
	return v
}

func (v legacyFileVersion) tag() string {
	if v.ETag != "" {
		return v.ETag
	}
	return v.Validator
}

// 一些服务会给不同对象返回同一个固定标记。只有观察到可区分的版本才复用不透明标记。
func uniqueLegacyValidators(versions map[string]legacyFileVersion) map[string]bool {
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

// 用快照中的文件顺序将明文版本和 S3 密文摘要绑定。不同设备的相同记录可能使用不同的加密随机数。
// 发布时只能使用已核实的记录。下载时对待核对的记录代入实时列表，必须整组匹配才能省去逐条读取。
func (repo *Repo) legacyObjectsMAC(index *entity.Index, files []*entity.File, verified map[string]legacyFileVersion, listed map[string]cloud.SyncObjectStat) []byte {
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
