package dejavu

import (
	"errors"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"sort"
	"strings"
	"time"

	"github.com/siyuan-note/dejavu/entity"
	"github.com/siyuan-note/dejavu/util"
)

// SyncHistoryAssetsPath 返回整目录历史对应的延期资源清单路径。清单与归档目录并列，不会复制回工作空间。
func SyncHistoryAssetsPath(historyDir string) string {
	return filepath.Join(filepath.Dir(historyDir), ".sync-assets-"+filepath.Base(historyDir))
}

// RestoreSyncHistoryAssets 将同步历史中延期的资源补齐到调用方的恢复暂存目录，不修改工作空间和当前延期清单。
func (repo *Repo) RestoreSyncHistoryAssets(historyDir, staging string, context map[string]interface{}) error {
	lock.Lock()
	defer lock.Unlock()
	if err := repo.checkAssetState(); err != nil {
		return err
	}
	state, err := repo.readAssetState(SyncHistoryAssetsPath(historyDir))
	if err != nil {
		return err
	}
	if state.Version != 1 || state.Scope == "" || len(state.Deferred) == 0 || state.Pending != nil || state.Recovery != nil {
		return ErrAssetDownloadState
	}
	if repo.assetDownloads == nil || repo.assetDownloads.state.Scope != state.Scope {
		// 换源后仍可从本地仓库恢复已经补齐的历史版本，不向其他来源请求缺失分块。
		context = map[string]interface{}{CtxAssetDownloadsAllowed: false}
	}
	prefix := "/" + filepath.Base(historyDir) + "/"
	var files []*entity.File
	for p, file := range state.Deferred {
		if !validAssetFile(file) || file.Path != p || !strings.HasPrefix(p, prefix) || !isStoredAssetDownloadPath(p) {
			return ErrAssetDownloadState
		}
		if err = repo.fetchMissingFileChunks(file, context); err != nil {
			return err
		}
		relative := *file
		relative.Path = p[len(prefix)-1:]
		if _, statErr := os.Lstat(filepath.Join(staging, relative.Path)); !errors.Is(statErr, os.ErrNotExist) {
			if statErr == nil {
				return os.ErrExist
			}
			return statErr
		}
		files = append(files, &relative)
	}
	for i := 0; i < len(files); {
		n := syncCheckoutBatchSize(files[i:], nil)
		if err = repo.checkoutBatch(files[i:i+n], staging, i+1, len(files), context); err != nil {
			return err
		}
		i += n
	}
	return nil
}

// assetRecovery 保存需要调用方更新缓存和索引的路径，确认前不得丢弃
type assetRecovery struct {
	ID    string         `json:"id"`
	Files []*entity.File `json:"files"`
	// 不能把尚未写入的配置通知为整目录删除。重试可能先清除计划，索引确认前保留原操作。
	ConfigUpserts map[string]bool `json:"configUpserts,omitempty"`
	HistoryTimes  []time.Time     `json:"historyTimes,omitempty"`
}

func (repo *Repo) recordIncomingConfigs(recovery *assetRecovery, files []*entity.File) {
	if repo.syncDirectoryFromConfig == nil {
		return
	}
	for _, file := range files {
		if file != nil && repo.syncDirectoryFromConfig(file.Path) != "" {
			if recovery.ConfigUpserts == nil {
				recovery.ConfigUpserts = map[string]bool{}
			}
			recovery.ConfigUpserts[file.Path] = true
		}
	}
}

func (repo *Repo) recordAssetRecovery(pending *assetApply) error {
	files := map[string]*entity.File{}
	previous := repo.assetDownloads.state.Recovery
	recovery := &assetRecovery{}
	if previous != nil {
		recovery.ConfigUpserts = maps.Clone(previous.ConfigUpserts)
		recovery.HistoryTimes = slices.Clone(previous.HistoryTimes)
		for _, file := range previous.Files {
			if !validAssetFile(file) {
				return ErrAssetDownloadState
			}
			files[file.Path] = file
		}
	}
	repo.recordIncomingConfigs(recovery, pending.Upserts)
	for _, file := range pending.Upserts {
		files[file.Path] = file
	}
	for _, file := range pending.Removes {
		files[file.Path] = file
		delete(recovery.ConfigUpserts, file.Path)
	}
	if len(files) == 0 {
		return nil
	}
	recovery.ID = util.RandHash()
	for _, file := range files {
		recovery.Files = append(recovery.Files, file)
	}
	sort.Slice(recovery.Files, func(i, j int) bool { return recovery.Files[i].Path < recovery.Files[j].Path })
	repo.assetDownloads.state.Recovery = recovery
	if err := repo.saveAssetState(); err != nil {
		repo.assetDownloads.state.Recovery = previous
		return err
	}
	return nil
}

// RecoverAssetDownloads 由同步调用方显式恢复落盘，再按实际文件状态返回待处理变更
func (repo *Repo) RecoverAssetDownloads(context map[string]interface{}) (string, *MergeResult, error) {
	lock.Lock()
	defer lock.Unlock()
	if err := repo.reloadAssetState(); err != nil {
		return "", nil, err
	}
	var recoverErr error
	if repo.assetDownloads != nil {
		recoverErr = repo.applyAssetChanges(context, true)
	}
	id, changes, err := repo.assetDownloadChanges()
	return id, changes, errors.Join(recoverErr, err)
}

// AssetDownloadChanges 只读取尚未确认的落盘变更，不触发恢复
func (repo *Repo) AssetDownloadChanges() (string, *MergeResult, error) {
	lock.Lock()
	defer lock.Unlock()
	if err := repo.reloadAssetState(); err != nil {
		return "", nil, err
	}
	return repo.assetDownloadChanges()
}

func (repo *Repo) assetDownloadChanges() (string, *MergeResult, error) {
	changes := &MergeResult{Time: time.Now()}
	if repo.assetDownloads == nil || repo.assetDownloads.state.Recovery == nil {
		return "", changes, nil
	}
	recovery := repo.assetDownloads.state.Recovery
	if recovery.ID == "" {
		return "", nil, ErrAssetDownloadState
	}
	changes.RecoveryHistory = slices.Clone(recovery.HistoryTimes)
	for _, file := range recovery.Files {
		if !validAssetFile(file) {
			return "", nil, ErrAssetDownloadState
		}
		if _, err := os.Stat(repo.absPath(file.Path)); err == nil {
			changes.Upserts = append(changes.Upserts, file)
		} else if errors.Is(err, os.ErrNotExist) {
			if !recovery.ConfigUpserts[file.Path] {
				changes.Removes = append(changes.Removes, file)
			}
		} else {
			return "", nil, err
		}
	}
	return recovery.ID, changes, nil
}

// AcknowledgeAssetDownloadChanges 在调用方更新完成后确认同一批变更，失败时保留恢复记录
func (repo *Repo) AcknowledgeAssetDownloadChanges(id string) error {
	lock.Lock()
	defer lock.Unlock()
	if err := repo.checkAssetState(); err != nil {
		return err
	}
	if repo.assetDownloads == nil || repo.assetDownloads.state.Recovery == nil {
		return nil
	}
	previous := repo.assetDownloads.state.Recovery
	if previous.ID != id {
		return ErrAssetApplyPending
	}
	repo.assetDownloads.state.Recovery = nil
	if err := repo.saveAssetState(); err != nil {
		repo.assetDownloads.state.Recovery = previous
		return err
	}
	return nil
}
