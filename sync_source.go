package dejavu

import (
	"bytes"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"

	"github.com/88250/gulu"
	"github.com/siyuan-note/dejavu/entity"
)

var ErrSyncSourceChanged = errors.New("sync source changed; choose a one-way sync")
var ErrSyncSourcePreviewChanged = errors.New("sync preview changed; review the source again")

const (
	CtxExpectedSyncLocal = "expectedSyncLocal"
	CtxExpectedSyncCloud = "expectedSyncCloud"
)

type syncSourceBinding struct {
	Version  int    `json:"version"`
	Source   string `json:"source"`
	Baseline string `json:"baseline"`
	Verified string `json:"verified,omitempty"`
}

// ConfigureSyncSource 绑定调用方提供的来源摘要，不包含密钥或连接选项。
// 旧仓库缺少记录时由调用方显式登记；未知版本和损坏记录必须保留并报错。
func (repo *Repo) ConfigureSyncSource(source string) error {
	lock.Lock()
	defer lock.Unlock()
	if source == "" {
		return errors.New("empty sync source")
	}
	if _, err := repo.readSyncSource(); err != nil && !errors.Is(err, os.ErrNotExist) {
		return err
	}
	repo.syncSource = source
	return nil
}

func (repo *Repo) readSyncSource() (*syncSourceBinding, error) {
	return readSyncSourceBinding(repo.Path)
}

func readSyncSourceBinding(repoPath string) (*syncSourceBinding, error) {
	path := filepath.Join(repoPath, "sync-source.json")
	binding, _, err := readSyncSourceBindingFile(path)
	if err != nil && !errors.Is(err, os.ErrNotExist) {
		return nil, err
	}

	// 3.8.10 早期版本将绑定 JSON 放在 refs 中；校验并安全写入新位置后才能移除旧文件。
	legacyPath := filepath.Join(repoPath, "refs", "latest-sync-source")
	legacy, data, legacyErr := readSyncSourceBindingFile(legacyPath)
	if errors.Is(legacyErr, os.ErrNotExist) {
		return binding, err
	}
	if legacyErr != nil {
		return nil, legacyErr
	}
	if binding != nil && *binding != *legacy {
		return nil, errors.New("conflicting sync source bindings")
	}
	if binding == nil {
		if err = gulu.File.WriteFileSafer(path, data, 0600); err != nil {
			return nil, err
		}
		binding = legacy
	}
	// 写入后中断可能留下两份相同记录，重试时仅清理已核对一致的旧记录。
	if err = os.Remove(legacyPath); err != nil {
		return nil, err
	}
	return binding, nil
}

func readSyncSourceBindingFile(path string) (*syncSourceBinding, []byte, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, nil, err
	}
	binding := &syncSourceBinding{}
	if err = json.Unmarshal(data, binding); err != nil {
		return nil, nil, fmt.Errorf("invalid sync source binding [%s]: %w", path, err)
	}
	if binding.Version != 1 || binding.Source == "" || !validSyncBaseline(binding.Baseline) {
		return nil, nil, fmt.Errorf("unsupported or incomplete sync source binding [%s]", path)
	}
	return binding, data, nil
}

func (repo *Repo) writeSyncSource() error {
	return repo.writeSyncSourceBinding("")
}

func (repo *Repo) writeSyncSourceBinding(verified string) error {
	if repo.syncSource == "" {
		repo.verifiedSyncHead = verified
		return nil
	}
	baseline, err := os.ReadFile(filepath.Join(repo.Path, "refs", "latest-sync"))
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	if !validSyncBaseline(string(baseline)) {
		return errors.New("invalid sync baseline")
	}
	data, err := json.Marshal(syncSourceBinding{Version: 1, Source: repo.syncSource, Baseline: string(baseline), Verified: verified})
	if err != nil {
		return err
	}
	name := filepath.Join(repo.Path, "sync-source.json")
	if current, readErr := os.ReadFile(name); readErr == nil && bytes.Equal(current, data) {
		return nil
	}
	return gulu.File.WriteFileSafer(name, data, 0600)
}

// 调用方确认同步来源后一起推进基点与绑定，后续资源补齐失败不会使已提交基点失配。
func (repo *Repo) updateLatestSyncSource(index *entity.Index) error {
	return repo.updateVerifiedSyncSource(index, nil)
}

// 旧客户端只记录了快照 ID。已核对的云端版本与来源、基点一起保存，换源或更换清单后重新核对。
func syncHeadKey(index *entity.Index) string {
	return index.ID + ":" + index.CheckIndexID + ":" + hex.EncodeToString(index.FileVersionsMAC)
}

func (repo *Repo) updateVerifiedSyncSource(index, remote *entity.Index) error {
	return repo.updateSyncSourceView(index, remote, syncLinkView{})
}

func (repo *Repo) updateSyncSourceView(index, remote *entity.Index, links syncLinkView) error {
	if err := repo.UpdateLatestSync(index); err != nil {
		return err
	}
	if remote != nil && index.ID == remote.ID {
		return repo.writeSyncSourceBinding(syncHeadKey(remote))
	}
	if repo.onlyLocalSyncConfigs(index, remote, links) {
		return repo.writeSyncSourceBinding(repo.syncConfigViewKey(index, remote))
	}
	return repo.writeSyncSource()
}

// 旧版未共享规则和配置时，本地快照比云端多出几个配置。只有这些路径不同才能免去下一轮的云端锁。
// 联接、其他排除项和未发布的编辑仍需重新合并。
func (repo *Repo) onlyLocalSyncConfigs(local, remote *entity.Index, links syncLinkView) bool {
	if repo.syncConfigForDocument == nil || repo.syncDirectoryFromConfig == nil || remote == nil || remote.ID == "" ||
		len(links.cloud) != 0 || len(links.paths) == 0 || len(local.Files) != len(remote.Files)+len(links.paths) {
		return false
	}
	for p := range links.paths {
		if repo.syncDirectoryFromConfig(p) == "" {
			return false
		}
	}
	shared := make(map[string]bool, len(remote.Files))
	for _, id := range remote.Files {
		shared[id] = true
	}
	size := local.Size
	for _, id := range local.Files {
		if shared[id] {
			delete(shared, id)
			continue
		}
		file, err := repo.store.GetFile(id)
		if err != nil || file == nil || !links.paths[file.Path] {
			return false
		}
		size -= file.Size
	}
	return len(shared) == 0 && size == remote.Size
}

// 复用本机已核对快照的摘要，同时绑定两端清单和同步来源。旧客户端不认识该标记时仍会正常合并。
const syncConfigViewPrefix = "local-config:"

func (repo *Repo) syncConfigViewKey(local, remote *entity.Index) string {
	localKey := repo.syncIndexMAC(local, syncConfigViewPrefix)
	remoteKey := repo.syncIndexMAC(remote, syncConfigViewPrefix)
	if len(localKey) == 0 || len(remoteKey) == 0 {
		return ""
	}
	return syncConfigViewPrefix + hex.EncodeToString(localKey) + ":" + hex.EncodeToString(remoteKey)
}

func (repo *Repo) unchangedSyncView(local, remote *entity.Index, verified string) bool {
	if local.ID == remote.ID {
		return verified == syncHeadKey(remote)
	}
	return repo.syncDirectoryFromConfig != nil && repo.syncConfigForDocument != nil &&
		strings.HasPrefix(verified, syncConfigViewPrefix) && verified == repo.syncConfigViewKey(local, remote)
}

func validSyncBaseline(id string) bool {
	if len(id) != 40 {
		return false
	}
	_, err := hex.DecodeString(id)
	return err == nil
}

// BindLegacySyncSource 仅为缺少记录的同步基点登记已知来源，不覆盖现有身份。
func (repo *Repo) BindLegacySyncSource() error {
	lock.Lock()
	defer lock.Unlock()
	if _, err := repo.readSyncSource(); errors.Is(err, os.ErrNotExist) {
		return repo.writeSyncSource()
	} else {
		return err
	}
}

func (repo *Repo) syncSourceChanged() (bool, error) {
	_, changed, err := repo.syncSourceStatus()
	return changed, err
}

func (repo *Repo) syncSourceStatus() (verified string, changed bool, err error) {
	if repo.syncSource == "" {
		return repo.verifiedSyncHead, false, nil
	}
	binding, err := repo.readSyncSource()
	if errors.Is(err, os.ErrNotExist) {
		return "", false, nil
	}
	if err != nil {
		return "", false, err
	}
	baseline, err := os.ReadFile(filepath.Join(repo.Path, "refs", "latest-sync"))
	if errors.Is(err, os.ErrNotExist) {
		return "", true, nil
	}
	if err != nil {
		return "", false, err
	}
	if binding.Source != repo.syncSource || binding.Baseline != string(baseline) {
		return "", true, nil
	}
	return binding.Verified, false, nil
}

// SyncSourceChanged 同时检查来源和基点，写入中断造成的失配也需要显式选择方向。
func (repo *Repo) SyncSourceChanged() (bool, error) {
	lock.Lock()
	defer lock.Unlock()
	return repo.syncSourceChanged()
}

// SyncHeadVerified 供启动预取判断同 ID 的快照能否跳过后台同步。预取可能还没有读取云端清单。
func (repo *Repo) SyncHeadVerified(id string) (bool, error) {
	return repo.syncSourceVerified(func(key string) bool { return strings.HasPrefix(key, id+":") })
}

// SyncViewVerified 在启动预取时也识别只保留了本机配置的快照，待完成的发布仍需交给同步流程处理。
func (repo *Repo) SyncViewVerified(local, remote *entity.Index) (bool, error) {
	if local == nil || remote == nil || remote.ID == "" {
		return false, nil
	}
	if local.ID == remote.ID {
		return repo.SyncHeadVerified(local.ID)
	}
	return repo.syncSourceVerified(func(key string) bool { return repo.unchangedSyncView(local, remote, key) })
}

func (repo *Repo) syncSourceVerified(matches func(string) bool) (bool, error) {
	lock.Lock()
	defer lock.Unlock()
	key, changed, err := repo.syncSourceStatus()
	if err != nil || changed || !matches(key) {
		return false, err
	}
	if pending, err := repo.readPendingSiYuanPublication(); err != nil || pending != nil {
		return false, err
	}
	history, err := repo.pendingHistory()
	return history == "" && err == nil, err
}

func (repo *Repo) checkedSyncSourceKey(index *entity.Index) (string, error) {
	key, changed, err := repo.syncSourceStatus()
	if err != nil {
		return "", err
	}
	if changed && index.ID != "" {
		return "", ErrSyncSourceChanged
	}
	return key, nil
}

func checkSyncSourcePreview(context map[string]interface{}, localID, cloudID string) error {
	if expected, ok := context[CtxExpectedSyncLocal].(string); ok && expected != localID {
		return ErrSyncSourcePreviewChanged
	}
	if expected, ok := context[CtxExpectedSyncCloud].(string); ok && expected != cloudID {
		return ErrSyncSourcePreviewChanged
	}
	return nil
}
