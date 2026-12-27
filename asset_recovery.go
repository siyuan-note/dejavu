package dejavu

import (
	"context"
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

const syncHistoryAssetPrefix = ".sync-assets-"
const syncHistoryRefs = "sync-history"

// SyncHistoryAssetsPath 返回整目录历史对应的延期资源清单路径。清单与归档目录并列，不会复制回工作空间。
func SyncHistoryAssetsPath(historyDir string) string {
	return filepath.Join(filepath.Dir(historyDir), syncHistoryAssetPrefix+filepath.Base(historyDir))
}

func syncHistoryRefPath(repoPath, history string) string {
	return filepath.Join(repoPath, syncHistoryRefs, filepath.Base(history))
}

// HasSyncHistoryAssets 检查当前目录或同批归档是否有延期附件，具体目录由恢复时的清单确定。
func HasSyncHistoryAssets(repoPath, historyDir string) (bool, error) {
	for _, name := range []string{SyncHistoryAssetsPath(historyDir), syncHistoryRefPath(repoPath, filepath.Dir(historyDir))} {
		if _, err := os.Stat(name); err == nil {
			return true, nil
		} else if !errors.Is(err, os.ErrNotExist) {
			return false, err
		}
	}
	return false, nil
}

func (repo *Repo) readSyncHistoryAssets(name, prefix string) (assetDownloadState, error) {
	state, err := repo.readAssetState(name)
	if err != nil {
		return state, err
	}
	if state.Version != 1 || state.Scope == "" || len(state.Deferred) == 0 || state.Pending != nil || state.Recovery != nil {
		return state, ErrAssetDownloadState
	}
	for p, file := range state.Deferred {
		if !validAssetFile(file) || file.Path != p || !strings.HasPrefix(p, prefix) || !isStoredAssetDownloadPath(p) {
			return state, ErrAssetDownloadState
		}
	}
	return state, nil
}

func (repo *Repo) visitSyncHistoryAssets(ctx context.Context, prune bool, visit func(string, assetDownloadState) error) error {
	dir := filepath.Join(repo.Path, syncHistoryRefs)
	refs, err := os.ReadDir(dir)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	for _, ref := range refs {
		if isCancelled(ctx) {
			return nil
		}
		if _, err := time.Parse(syncHistoryTimeFormat+"-sync", ref.Name()); err != nil || !ref.Type().IsRegular() {
			continue
		}
		history := filepath.Join(repo.HistoryPath, ref.Name())
		if _, err = os.Stat(filepath.Join(history, SyncRemovedDirsFile)); errors.Is(err, os.ErrNotExist) {
			// 历史已过期或归档未完成。查询不改动仓库，清理时才一并释放记录。
			if prune {
				if err = os.Remove(filepath.Join(dir, ref.Name())); err != nil && !errors.Is(err, os.ErrNotExist) {
					return err
				}
			}
			continue
		} else if err != nil {
			return err
		}
		state, readErr := repo.readSyncHistoryAssets(filepath.Join(dir, ref.Name()), "/")
		if readErr != nil {
			return readErr
		}
		if err = visit(history, state); err != nil {
			return err
		}
	}
	return nil
}

// RestoreSyncHistoryAssets 将同步历史中延期的资源补齐到调用方的恢复暂存目录，不修改工作空间和当前延期清单。
func (repo *Repo) RestoreSyncHistoryAssets(historyDir, staging string, context map[string]interface{}) error {
	lock.Lock()
	defer lock.Unlock()
	if err := repo.checkAssetState(); err != nil {
		return err
	}
	prefix := "/" + filepath.Base(historyDir) + "/"
	manifest := SyncHistoryAssetsPath(historyDir)
	state, err := repo.readSyncHistoryAssets(manifest, prefix)
	if err != nil {
		// 单目录清单丢失时，仓库仍保有同批归档的版本。只恢复本目录，不带回同批的其他笔记本。
		batch, readErr := repo.readSyncHistoryAssets(syncHistoryRefPath(repo.Path, filepath.Dir(historyDir)), "/")
		if readErr != nil {
			return err
		}
		maps.DeleteFunc(batch.Deferred, func(p string, _ *entity.File) bool { return !strings.HasPrefix(p, prefix) })
		if len(batch.Deferred) == 0 {
			if _, statErr := os.Stat(manifest); errors.Is(statErr, os.ErrNotExist) {
				return nil
			}
			return err
		}
		state = batch
	}
	if repo.assetDownloads == nil || repo.assetDownloads.state.Scope != state.Scope {
		// 换源后仍可从本地仓库恢复已经补齐的历史版本，不向其他来源请求缺失分块。
		context = map[string]interface{}{CtxAssetDownloadsAllowed: false}
	}
	return repo.writeHistoryAssets(state, filepath.Dir(historyDir), staging, prefix, context)
}

// 重置仓库或更换密钥会使延期清单失效。先把已下载的附件还原到历史中，再撤销对仓库的依赖。
// 所有附件写入成功后才移除清单。中途退出留下的完整文件可在下一轮复用。
func (repo *Repo) materializeHistoryAssets() error {
	return repo.visitSyncHistoryAssets(context.Background(), true, func(history string, state assetDownloadState) error {
		if err := repo.writeHistoryAssets(state, history, history, "/", map[string]interface{}{CtxAssetDownloadsAllowed: false}); err != nil {
			return err
		}
		dirs := map[string]bool{}
		for p := range state.Deferred {
			dirs[syncRootDir(p)] = true
		}
		for dir := range dirs {
			err := os.Remove(SyncHistoryAssetsPath(filepath.Join(history, dir)))
			if err != nil && !errors.Is(err, os.ErrNotExist) {
				return err
			}
		}
		return os.Remove(syncHistoryRefPath(repo.Path, history))
	})
}

func (repo *Repo) writeHistoryAssets(state assetDownloadState, history, staging, prefix string, context map[string]interface{}) error {
	var files []*entity.File
	for p, file := range state.Deferred {
		relative := *file
		relative.Path = p[len(prefix)-1:]
		dst := filepath.Join(staging, relative.Path)
		if info, statErr := os.Lstat(dst); statErr == nil {
			// 暂存目录内只接受已从本份历史复制且与归档版本一致的附件。
			if !info.Mode().IsRegular() {
				return os.ErrExist
			}
			if _, err := os.Stat(filepath.Join(history, p)); err != nil {
				return os.ErrExist
			}
			if matches, err := repo.matchesFileAt(dst, file); err != nil {
				return err
			} else if !matches {
				return os.ErrExist
			}
			continue
		} else if !errors.Is(statErr, os.ErrNotExist) {
			return statErr
		}
		if err := repo.fetchMissingFileChunks(file, context); err != nil {
			return err
		}
		files = append(files, &relative)
	}
	for i := 0; i < len(files); {
		n := syncCheckoutBatchSize(files[i:], nil)
		if err := repo.checkoutBatch(files[i:i+n], staging, i+1, len(files), context); err != nil {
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
	for _, file := range pending.retained {
		files[file.Path] = file
	}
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
