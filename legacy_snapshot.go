package dejavu

import (
	"errors"
	"os"
	"path/filepath"
	"slices"
	"strings"

	"github.com/siyuan-note/dejavu/entity"
	"github.com/siyuan-note/filelock"
)

// 旧版从云端接收带内容 ID 的记录后，可能将未修改文件的旧 ID 写入下一份本地索引，却没有写入对应对象。
// 只在本机上次同步的快照中查找唯一匹配。旧 ID 不区分同秒内的修改，不能据此补写对象或改写历史快照。
func (repo *Repo) legacySnapshotFiles(latest *entity.Index) ([]*entity.File, error) {
	ref, err := filelock.ReadFile(filepath.Join(repo.Path, "refs", "latest-sync"))
	if err != nil {
		return nil, ErrMissingSnapshotFile
	}
	id := strings.TrimSpace(string(ref))
	if id == latest.ID || latest.Count != len(latest.Files) {
		return nil, ErrMissingSnapshotFile
	}
	// 不从当前云端补齐基点，用户可能已切换同步目录。跳过缓存，确保索引和文件对象仍然存在。
	current, err := repo.store.getIndex(latest.ID, false)
	if err != nil || current.ID != latest.ID || current.Count != latest.Count || current.Size != latest.Size ||
		!current.VerifyAESKey(repo.store.AesKey) || !slices.Equal(current.Files, latest.Files) {
		return nil, ErrMissingSnapshotFile
	}
	base, err := repo.store.getIndex(id, false)
	if err != nil || base.ID != id || !base.VerifyAESKey(repo.store.AesKey) || base.Count != len(base.Files) {
		return nil, ErrMissingSnapshotFile
	}

	files := make([]*entity.File, len(latest.Files))
	missing := map[string]int{}
	for i, fileID := range latest.Files {
		if err = repo.checkoutCanceled(); err != nil {
			return nil, err
		}
		file, readErr := repo.store.readFile(fileID)
		if errors.Is(readErr, os.ErrNotExist) {
			if _, duplicate := missing[fileID]; duplicate {
				return nil, ErrMissingSnapshotFile
			}
			missing[fileID] = i
			continue
		}
		if readErr != nil || !validRecoveryFile(file, fileID) {
			return nil, ErrMissingSnapshotFile
		}
		files[i] = file
	}
	if len(missing) == 0 {
		return nil, ErrMissingSnapshotFile
	}

	seen := make(map[string]bool, len(base.Files))
	var size int64
	for _, fileID := range base.Files {
		if err = repo.checkoutCanceled(); err != nil {
			return nil, err
		}
		file, readErr := repo.store.readFile(fileID)
		if readErr != nil || !validRecoveryFile(file, fileID) || seen[file.Path] {
			return nil, ErrMissingSnapshotFile
		}
		seen[file.Path] = true
		size += file.Size
		legacyID := entity.NewFile(file.Path, file.Size, file.Updated).ID
		i, match := missing[legacyID]
		if !match {
			continue
		}
		if files[i] != nil || fileID == legacyID {
			return nil, ErrMissingSnapshotFile
		}
		files[i] = file
	}
	if size != base.Size {
		return nil, ErrMissingSnapshotFile
	}
	clear(seen)
	size = 0
	for _, file := range files {
		if file == nil || seen[file.Path] {
			return nil, ErrMissingSnapshotFile
		}
		seen[file.Path] = true
		size += file.Size
	}
	if size != latest.Size {
		return nil, ErrMissingSnapshotFile
	}
	localOnly := map[string]any{CtxAssetDownloadsAllowed: false}
	for _, i := range missing {
		if err = repo.checkoutCanceled(); err != nil {
			return nil, err
		}
		if err = repo.ensureFileChunks(files[i], localOnly); err != nil {
			return nil, ErrMissingSnapshotFile
		}
	}
	return files, nil
}

func validRecoveryFile(file *entity.File, id string) bool {
	// 恢复路径检查已包含常规路径约束，完整索引中的每个路径只需处理一次。
	return file != nil && file.ID == id && validDownloadPath(file.Path) && fileMetadataProblem(file) == "" &&
		(file.ContentID() == id || entity.NewFile(file.Path, file.Size, file.Updated).ID == id)
}
