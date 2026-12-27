package dejavu

import (
	"context"
	"errors"
	"os"
	"path/filepath"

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
			if len(shard) >= 8 {
				checkIndexDirectory(ctx, dir, shard)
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
