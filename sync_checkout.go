package dejavu

import (
	"bytes"
	"errors"
	"maps"
	"os"
	"path/filepath"
	"slices"

	"github.com/88250/gulu"
	"github.com/siyuan-note/dejavu/entity"
	"github.com/siyuan-note/dejavu/util"
	"github.com/siyuan-note/logging"
)

// 同步中断时已落盘的文件来自云端，不能在重试时当成本机编辑回传。
// 全量下载用记录补充下次三方比较，按需下载用记录区分已完成和待恢复的操作。
type syncCheckoutBase map[string]*entity.File

const checkoutLogName = "sync-checkout"

func (repo *Repo) checkoutLogPath() string {
	return filepath.Join(repo.Path, checkoutLogName)
}

func (repo *Repo) clearCheckoutLog() {
	if err := os.Remove(repo.checkoutLogPath()); err != nil && !errors.Is(err, os.ErrNotExist) {
		logging.LogWarnf("remove sync checkout log failed: %s", err)
	}
}

func (repo *Repo) checkoutScope(baseline string) string {
	return util.Hash([]byte(repo.syncSource + "\x00" + baseline))
}

func (merge *MergeResult) restoreTree(p string) {
	if merge.restoreTrees == nil {
		merge.restoreTrees = map[string]bool{}
	}
	merge.restoreTrees[p] = true
}

func (repo *Repo) trackSyncCheckout(baseline string, moved map[string]syncMoveTarget, restoreTrees map[string]bool) (func(), error) {
	log, err := os.OpenFile(repo.checkoutLogPath(), os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0600)
	if err != nil {
		return nil, err
	}
	scope := repo.checkoutScope(baseline)
	var recordErr error
	// 只追加实际替换及删除的版本，不记录文件名和正文。换行在前，进程中断留下的半条记录可以独立跳过。
	track := func(op string, notify func(*entity.File)) func(*entity.File) {
		return func(file *entity.File) {
			version := file
			if target, ok := moved[file.Path]; ok && op == "+" {
				// 新位置写入的是合并后的内容。没有对应的云端文件时，重试应视为本机新增。
				version = target.cloud
			}
			if recordErr == nil && version != nil {
				content := version.ContentID()
				record := "\n" + scope + op + version.ID + content
				if op == "+" && restoreTrees[file.Path] {
					// 只有从整目录删除冲突中恢复的父项才需要继续补齐子项。保留普通写入记录供旧版读取。
					record += "\n" + scope + "=" + version.ID + content
				}
				_, recordErr = log.WriteString(record)
			}
			if notify != nil {
				notify(file)
			}
		}
	}
	committed, removed := repo.checkoutHooks.Committed, repo.checkoutHooks.Removed
	repo.checkoutHooks.Committed = track("+", committed)
	repo.checkoutHooks.Removed = track("-", removed)
	return func() {
		repo.checkoutHooks.Committed, repo.checkoutHooks.Removed = committed, removed
		if err := errors.Join(recordErr, log.Close()); err != nil {
			logging.LogWarnf("record sync checkout failed: %s", err)
		}
	}, nil
}

func (store *Store) visitSyncCheckout(scope string, visit func(*entity.File, bool)) error {
	return store.visitSyncCheckoutTrees(scope, nil, visit)
}

func (store *Store) visitSyncCheckoutTrees(scope string, restoring map[string]bool, visit func(*entity.File, bool)) error {
	data, err := os.ReadFile(filepath.Join(store.Path, checkoutLogName))
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	// 每条记录依次保存来源与同步点摘要、操作符、文件 ID、包含分块的内容 ID。
	const idLen = 40
	for line := range bytes.SplitSeq(data, []byte("\n")) {
		if len(line) != 3*idLen+1 || scope != "" && string(line[:idLen]) != scope {
			continue
		}
		op := line[idLen]
		id := string(line[idLen+1 : 2*idLen+1])
		if (op != '+' && op != '-' && !(op == '=' && restoring != nil)) || !util.IsValidID(id) {
			continue
		}
		// 旧 ID 只含路径和整秒时间，必须同时核对落盘时的内容版本。
		file, readErr := store.GetFile(id)
		if errors.Is(readErr, os.ErrNotExist) {
			continue
		}
		if readErr != nil {
			return readErr
		}
		if file.ID != id || file.ContentID() != string(line[2*idLen+1:]) {
			continue
		}
		if op == '=' {
			restoring[file.Path] = true
			continue
		}
		if op == '-' {
			delete(restoring, file.Path)
		}
		visit(file, op == '-')
	}
	return nil
}

func (repo *Repo) interruptedCheckout(baseline string) (ret syncCheckoutBase, removed map[string]*entity.File, err error) {
	return repo.interruptedCheckoutTrees(baseline, nil)
}

func (repo *Repo) interruptedCheckoutTrees(baseline string, restoring map[string]bool) (ret syncCheckoutBase, removed map[string]*entity.File, err error) {
	err = repo.store.visitSyncCheckoutTrees(repo.checkoutScope(baseline), restoring, func(file *entity.File, deleted bool) {
		// 按需附件只有在整批提交后才移出延期清单。中断重算时磁盘上并未删除这份内容，
		// 不能把仍在清单里的旧版本当成本机刚刚添加的附件再次上传。
		if deleted && repo.deferredVersion(file) {
			return
		}
		if ret == nil {
			ret = syncCheckoutBase{}
		}
		if deleted {
			ret[file.Path] = nil
			if removed == nil {
				removed = map[string]*entity.File{}
			}
			removed[file.Path] = file
		} else {
			ret[file.Path] = file
			delete(removed, file.Path)
		}
	})
	return
}

// 取消后可能继续修改待删除的笔记本，或在文档移动前后的两个位置分别编辑。
// 沿用已写入的进度和原同步点，重新索引后再决定归档哪些版本、把新增子文档和附件放在哪里。
func (repo *Repo) replanSyncRemoval(pending *assetApply, context map[string]interface{}) (bool, error) {
	replan := pending.ReplanMoves
	if !replan && repo.syncDirectoryFromConfig != nil {
		for _, file := range pending.Removes {
			if repo.syncDirectoryFromConfig(file.Path) == "" {
				continue
			}
			if _, err := os.Lstat(repo.absPath(file.Path)); errors.Is(err, os.ErrNotExist) {
				continue
			} else if err != nil {
				return false, err
			}
			replan = true
			break
		}
	}
	if !replan {
		return false, nil
	}
	base, err := repo.latestSync(context)
	if err != nil {
		return false, err
	}
	data, err := os.ReadFile(repo.checkoutLogPath())
	if err != nil && !errors.Is(err, os.ErrNotExist) {
		return false, err
	}
	from := repo.checkoutScope("asset-apply/" + pending.Index.ID)
	to := repo.checkoutScope(base.ID)
	changed := false
	for line := range bytes.SplitSeq(data, []byte("\n")) {
		if bytes.HasPrefix(line, []byte(from)) {
			copy(line, to)
			changed = true
		}
	}
	if changed {
		if err = gulu.File.WriteFileSafer(repo.checkoutLogPath(), data, 0600); err != nil {
			return false, err
		}
	}
	repo.assetDownloads.state.Pending = nil
	if err = repo.saveAssetState(); err != nil {
		repo.assetDownloads.state.Pending = pending
		return false, err
	}
	return true, nil
}

// 按需下载在修改工作区前已保存整批计划。将进度绑定到目标快照，与全量下载的同步点分开。
// 取消后本机可能已删除刚新增的文档，或将其改回原文，不能再次用旧计划覆盖这些编辑。
func (repo *Repo) trackAssetCheckout(pending *assetApply) (syncCheckoutBase, func(), error) {
	scope := "asset-apply/" + pending.Index.ID
	applied, _, err := repo.interruptedCheckout(scope)
	if err != nil {
		return nil, nil, err
	}
	if len(applied) != 0 {
		// 同一实例重试时可能仍有上次落盘的观察记录，大小和修改时间不能代表当前正文。
		repo.fileStateMu.Lock()
		if repo.fileState != nil {
			for p := range applied {
				delete(repo.fileState.Files, p)
			}
			repo.fileState.dirty = true
		}
		repo.fileStateMu.Unlock()
	}
	finish, err := repo.trackSyncCheckout(scope, pending.moved, pending.restoreTrees)
	if err != nil {
		return nil, nil, err
	}
	return applied, func() {
		finish()
		if repo.assetDownloads.state.Pending == nil {
			repo.clearCheckoutLog()
		}
	}, nil
}

func (applied syncCheckoutBase) overlay(files []*entity.File) []*entity.File {
	if len(applied) == 0 {
		return files
	}
	byPath := filesByPath(files)
	for p, file := range applied {
		if file == nil {
			delete(byPath, p)
		} else {
			byPath[p] = file
		}
	}
	return slices.Collect(maps.Values(byPath))
}
