package dejavu

import (
	"crypto/hmac"
	"crypto/sha256"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"

	"github.com/88250/gulu"
	"github.com/siyuan-note/dejavu/entity"
	"github.com/siyuan-note/logging"
)

const syncIndexCacheFile = "sync-index-etag.json"

const syncIndexReadKey = "dejavuSyncIndexRead"

type syncIndexRead struct {
	repo             *Repo
	id, etag, source string
	data             []byte
	current          string
	unchanged        bool
	err              error
}

// StartSyncIndexCheck 在本地索引期间条件读取上次同步的不可变对象。调用方须在索引结束后（包括失败时）
// 调用返回的等待函数，并且只将该上下文交给紧接着的一次 Sync。云端引用和序列号仍在索引结束后读取。
func (repo *Repo) StartSyncIndexCheck(ctx map[string]interface{}) func() {
	skip := func() {}
	reader, ok := repo.cloud.(conditionalCloudReader)
	if !ok || ctx == nil || repo.syncSource == "" || repo.checkoutCanceled() != nil {
		return skip
	}
	if pending, err := repo.readPendingSiYuanPublication(); err != nil || pending != nil {
		return skip
	}
	baseline, err := os.ReadFile(filepath.Join(repo.Path, "refs", "latest-sync"))
	if err != nil || !validSyncBaseline(string(baseline)) {
		return skip
	}
	id := string(baseline)
	downloadCloudLatestLock.Lock()
	etag, _ := repo.cachedSyncIndex(id)
	downloadCloudLatestLock.Unlock()
	if etag == "" {
		return skip
	}
	done := make(chan struct{})
	read := &syncIndexRead{repo: repo, id: id, etag: etag, source: repo.syncSource}
	go func() {
		defer close(done)
		defer logging.Recover()
		read.data, read.current, read.unchanged, read.err = reader.DownloadObjectIfChanged("indexes/"+id, etag)
	}()
	return func() {
		<-done
		ctx[syncIndexReadKey] = read
	}
}

type syncIndexTag struct {
	ID   string `json:"id"`
	ETag string `json:"etag"`
	MAC  []byte `json:"mac"`
}

// 本地索引本身未加密。将已验证的云端内容、来源和强 ETag 一起认证，缓存中不再保存一份索引。
func (repo *Repo) syncIndexMAC(index *entity.Index, tag string) []byte {
	mac := hmac.New(sha256.New, repo.store.AesKey)
	enc := json.NewEncoder(mac)
	if enc.Encode("siyuan-sync-index-v1") != nil || enc.Encode(repo.syncSource) != nil ||
		enc.Encode(tag) != nil || enc.Encode(index) != nil {
		return nil
	}
	return mac.Sum(nil)
}

func (repo *Repo) rememberSyncIndex(index *entity.Index, tag string) {
	if repo.syncSource == "" || len(repo.store.AesKey) == 0 {
		return
	}
	record := syncIndexTag{ID: index.ID, ETag: tag, MAC: repo.syncIndexMAC(index, tag)}
	if len(record.MAC) != sha256.Size {
		return
	}
	if data, err := json.Marshal(record); err == nil {
		// 缓存写入失败只影响下次请求能否复用。
		_ = gulu.File.WriteFileSafer(filepath.Join(repo.Path, syncIndexCacheFile), data, 0600)
	}
}

// 调用方持有 downloadCloudLatestLock。只有服务端再次确认对象未变才允许返回缓存内容。
func (repo *Repo) cachedSyncIndex(id string) (string, *entity.Index) {
	scope := repo.store.cachePrefix + repo.syncSource
	if verifiedHead.id == id && verifiedHead.scope == scope && (repo.syncSource != "" || verifiedHead.owner == repo.store) {
		return verifiedHead.etag, verifiedHead.index
	}
	if repo.syncSource == "" || len(repo.store.AesKey) == 0 || !validSyncBaseline(id) {
		return "", nil
	}
	data, err := os.ReadFile(filepath.Join(repo.Path, syncIndexCacheFile))
	var record syncIndexTag
	if err != nil || json.Unmarshal(data, &record) != nil || record.ID != id || len(record.MAC) != sha256.Size ||
		usableCloudSnapshotETag(record.ETag) == "" || strings.HasPrefix(record.ETag, "W/") {
		return "", nil
	}
	index, err := repo.store.GetIndex(id)
	if err != nil || index == nil || index.ID != id || !hmac.Equal(record.MAC, repo.syncIndexMAC(index, record.ETag)) {
		return "", nil
	}
	// 与可被修改备注的本地索引隔离，保持原有进程内缓存的所有权。
	clone := *index
	clone.Files = append([]string(nil), index.Files...)
	verifiedHead.owner, verifiedHead.scope, verifiedHead.id = nil, scope, id
	verifiedHead.etag, verifiedHead.index = record.ETag, &clone
	return record.ETag, &clone
}
