package dejavu

import (
	"crypto/hmac"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"

	"github.com/88250/gulu"
)

// 两类缓存使用独立的认证域。旧文件记录沿用原格式，内容寻址对象不能用作旧文件的版本证明。
type syncCacheKind string

const (
	legacySyncCache     syncCacheKind = "siyuan-sync-legacy-files-v2"
	s3ObjectCache       syncCacheKind = "siyuan-sync-s3-objects-v1"
	legacySyncFilesName               = "sync-legacy-files.json"
)

// 旧 ID 需要另存内容版本。内容寻址对象以 ID 为键，分块还需保存解码后的长度以核对文件大小。
type syncObjectVersion struct {
	Chunk     bool   `json:"chunk,omitempty"`
	ChunkSize int64  `json:"chunkSize,omitempty"`
	Content   string `json:"content,omitempty"`
	ETag      string `json:"etag,omitempty"`
	Size      int64  `json:"size,omitempty"`
	Validator string `json:"validator,omitempty"`
}

type syncVerificationCache struct {
	Head     string                       `json:"head"`
	Versions map[string]syncObjectVersion `json:"versions"`
	MAC      []byte                       `json:"mac"`
}

func (repo *Repo) syncCacheMAC(kind syncCacheKind, head string, versions map[string]syncObjectVersion) []byte {
	mac := hmac.New(sha256.New, repo.store.AesKey)
	enc := json.NewEncoder(mac)
	if enc.Encode(kind) != nil || enc.Encode(repo.syncSource) != nil || enc.Encode(head) != nil || enc.Encode(versions) != nil {
		return nil
	}
	return mac.Sum(nil)
}

func (repo *Repo) syncCachePath(kind syncCacheKind) string {
	return filepath.Join(repo.Path, fmt.Sprintf("%s-%x.json", kind, sha256.Sum256([]byte(repo.syncSource))))
}

func (repo *Repo) readLegacySyncFiles() syncVerificationCache {
	return repo.readSyncCache(legacySyncCache)
}

func (repo *Repo) readSyncCache(kind syncCacheKind) syncVerificationCache {
	if repo.syncSource == "" || len(repo.store.AesKey) == 0 {
		return syncVerificationCache{}
	}
	data, err := os.ReadFile(repo.syncCachePath(kind))
	// 升级后只尝试读取与当前来源及密钥匹配的旧缓存，不修改其他客户端留下的文件。
	if kind == legacySyncCache && os.IsNotExist(err) {
		data, err = os.ReadFile(filepath.Join(repo.Path, legacySyncFilesName))
	}
	var cache syncVerificationCache
	if err != nil || json.Unmarshal(data, &cache) != nil || len(cache.MAC) != sha256.Size || !hmac.Equal(cache.MAC, repo.syncCacheMAC(kind, cache.Head, cache.Versions)) {
		return syncVerificationCache{}
	}
	return cache
}

func (repo *Repo) writeLegacySyncFiles(head string, versions map[string]syncObjectVersion) {
	repo.writeSyncCache(legacySyncCache, head, versions)
}

func (repo *Repo) writeSyncCache(kind syncCacheKind, head string, versions map[string]syncObjectVersion) {
	if repo.syncSource == "" || len(repo.store.AesKey) == 0 {
		return
	}
	cache := syncVerificationCache{Head: head, Versions: versions, MAC: repo.syncCacheMAC(kind, head, versions)}
	if data, err := json.Marshal(cache); err == nil {
		_ = gulu.File.WriteFileSafer(repo.syncCachePath(kind), data, 0600)
	}
}
