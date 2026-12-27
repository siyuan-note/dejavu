package dejavu

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"runtime"

	"github.com/siyuan-note/dejavu/entity"
	"github.com/siyuan-note/dejavu/util"
	"github.com/siyuan-note/logging"
	"golang.org/x/sync/errgroup"
)

// 完整索引和内存缓存都不能证明对象仍在磁盘上。按目录合并检查，共享分块只查一次。
func (repo *Repo) checkIndexObjects(files []*entity.File) error {
	shards := make(map[string]map[string]bool)
	add := func(id string, record bool) error {
		if !util.IsValidID(id) {
			return errInvalidObjectID
		}
		shard := shards[id[:2]]
		if shard == nil {
			shard = make(map[string]bool)
			shards[id[:2]] = shard
		}
		shard[id[2:]] = record || shard[id[2:]]
		return nil
	}
	for _, file := range files {
		if err := add(file.ID, true); err != nil {
			return err
		}
		// 按需下载仅允许缺少该资源版本的分块，文件记录仍然必需。
		if repo.deferredVersion(file) {
			continue
		}
		for _, id := range file.Chunks {
			if err := add(id, false); err != nil {
				return err
			}
		}
	}
	checks, ctx := errgroup.WithContext(context.Background())
	checks.SetLimit(4)
	for prefix, shard := range shards {
		if ctx.Err() != nil {
			break
		}
		checks.Go(func() error {
			if err := repo.checkoutCanceled(); err != nil {
				return err
			}
			// 入组时已校验完整对象 ID。每个目录只拼接一次仓库路径，单独查询时复用。
			dir := filepath.Join(repo.store.Path, "objects", prefix)
			// Windows 列目录时已返回大小，其他平台直接查询目标，避免为大量历史对象额外读取元数据。
			if runtime.GOOS == "windows" && len(shard) >= 8 {
				checkIndexDirectory(dir, shard)
			}
			for suffix, record := range shard {
				if err := ctx.Err(); err != nil {
					return err
				}
				if err := checkIndexObject(dir, suffix, record); err != nil {
					return err
				}
			}
			return nil
		})
	}
	return checks.Wait()
}

// 历史快照可能远大于当前清单，限制每个目录的读取量。未确认的对象回退到单独查询。
func checkIndexDirectory(dir string, pending map[string]bool) {
	f, err := os.Open(dir)
	if err != nil {
		return
	}
	defer f.Close()
	for left := 4 * len(pending); left > 0 && len(pending) > 0; {
		entries, err := f.Readdir(min(512, left))
		for _, entry := range entries {
			if entry.Mode().IsRegular() && entry.Size() >= minimumEncryptedObjectSize {
				delete(pending, entry.Name())
			}
		}
		if err != nil || len(entries) == 0 {
			return
		}
		left -= len(entries)
	}
}

func checkIndexObject(dir, suffix string, record bool) error {
	path := filepath.Join(dir, suffix)
	info, err := os.Stat(path)
	if !record && errors.Is(err, os.ErrPermission) {
		if os.Chmod(path, 0644) == nil {
			info, err = os.Stat(path)
		}
	}
	if err == nil {
		if !info.Mode().IsRegular() || info.Size() < minimumEncryptedObjectSize {
			return ErrInconsistentIndexedFile
		}
		return nil
	}
	logging.LogWarnf("stat snapshot object [%s] failed: %s", filepath.Base(dir)+suffix, err)
	if record {
		return snapshotFileReadError(err)
	}
	if errors.Is(err, os.ErrNotExist) {
		return ErrMissingSnapshotChunk
	}
	if errors.Is(err, os.ErrPermission) {
		return ErrRepoReadPermission
	}
	return err
}
