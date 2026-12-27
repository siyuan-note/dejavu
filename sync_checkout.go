package dejavu

import (
	"bytes"
	"errors"
	"maps"
	"os"
	"path/filepath"
	"slices"

	"github.com/siyuan-note/dejavu/entity"
	"github.com/siyuan-note/dejavu/util"
	"github.com/siyuan-note/logging"
)

// 全量下载中断时已落盘的文件来自云端，不能在重试时当成本机编辑回传。
// 记录只用于下次三方比较，不提前推进成功同步点。按需下载由 assetApply 恢复。
type syncCheckoutBase map[string]*entity.File

const checkoutLogName = "sync-checkout"

func (repo *Repo) checkoutLogPath() string {
	return filepath.Join(repo.Path, checkoutLogName)
}

func (repo *Repo) checkoutScope(baseline string) string {
	return util.Hash([]byte(repo.syncSource + "\x00" + baseline))
}

func (repo *Repo) trackSyncCheckout(baseline string) (func(), error) {
	log, err := os.OpenFile(repo.checkoutLogPath(), os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0600)
	if err != nil {
		return nil, err
	}
	scope := repo.checkoutScope(baseline)
	var recordErr error
	// 只追加实际替换及删除的版本，不记录文件名和正文。换行在前，进程中断留下的半条记录可以独立跳过。
	track := func(op string, notify func(*entity.File)) func(*entity.File) {
		return func(file *entity.File) {
			if recordErr == nil {
				_, recordErr = log.WriteString("\n" + scope + op + file.ID + file.ContentID())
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
		if (op != '+' && op != '-') || !util.IsValidID(id) {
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
		visit(file, op == '-')
	}
	return nil
}

func (repo *Repo) interruptedCheckout(baseline string) (syncCheckoutBase, error) {
	var ret syncCheckoutBase
	err := repo.store.visitSyncCheckout(repo.checkoutScope(baseline), func(file *entity.File, removed bool) {
		if ret == nil {
			ret = syncCheckoutBase{}
		}
		if removed {
			ret[file.Path] = nil
		} else {
			ret[file.Path] = file
		}
	})
	return ret, err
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
