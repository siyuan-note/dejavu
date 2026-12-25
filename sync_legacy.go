package dejavu

import (
	"fmt"

	"github.com/siyuan-note/dejavu/entity"
)

// 仅双向同步能合并和归档分歧。按路径暂存云端原始记录，不能用相同的 ID 覆盖本地历史。
type legacySyncConflicts map[string]*entity.File

func isLegacySyncConflict(local, remote *entity.File) bool {
	return local.Path == remote.Path && local.SecUpdated() == remote.SecUpdated() &&
		validDownloadPath(local.Path) && validAssetFile(local) && validAssetFile(remote) &&
		local.ID == entity.NewFile(local.Path, local.Size, local.Updated).ID && remote.ID == local.ID
}

// 旧客户端可能按本地对象计算了快照大小，但云端同名对象仍保留更早版本。
// 只接受能由完整本地或完整云端清单解释的总大小，不能通过重算总大小掩盖其他缺失。
func (conflicts legacySyncConflicts) checkSize(index *entity.Index, files []*entity.File, sizeErr error) error {
	if sizeErr == nil || files == nil || len(conflicts) == 0 {
		return sizeErr
	}
	var size int64
	for _, file := range files {
		if remote := conflicts[file.Path]; remote != nil && remote.ID == file.ID {
			file = remote
		}
		size += file.Size
	}
	if size != index.Size {
		return sizeErr
	}
	return nil
}

func (repo *Repo) prepareLegacySyncFiles(files []*entity.File, conflicts legacySyncConflicts, context map[string]interface{}) error {
	for i, local := range files {
		remote := conflicts[local.Path]
		if remote == nil {
			continue
		}
		if err := repo.checkoutCanceled(); err != nil {
			return err
		}
		if err := repo.verifyLegacyPair(local, remote, context); err != nil {
			return err
		}
		// 归档和合并都会按 ID 再取文件。为云端版本建立独立对象，保留原索引和历史引用。
		copyFile := *remote
		if err := repo.putRecoveredFile(&copyFile); err != nil {
			return err
		}
		files[i] = &copyFile
	}
	return nil
}

func (repo *Repo) verifyLegacyPair(local, remote *entity.File, context map[string]interface{}) error {
	// 不信任缓存中的旧对象或仅凭分块存在性判断内容完整。
	stored, err := repo.store.readFile(local.ID)
	if err != nil {
		return err
	}
	if stored.ID != local.ID || stored.ContentID() != local.ContentID() {
		return fmt.Errorf("%w [%s]", ErrCloudHistoryMismatch, local.ID)
	}
	for _, file := range []*entity.File{local, remote} {
		if err = repo.ensureFileChunks(file, context); err != nil {
			return fmt.Errorf("%w [%s]: %w", ErrCloudHistoryMismatch, local.ID, err)
		}
	}
	return nil
}

// PutFile 遇到已有对象直接返回。回读核对后才能将该 ID 用于冲突历史或新快照。
func (repo *Repo) putRecoveredFile(file *entity.File) error {
	file.ID = file.ContentID()
	if err := repo.store.PutFile(file); err != nil {
		return err
	}
	saved, err := repo.store.readFile(file.ID)
	if err != nil {
		return err
	}
	if saved.ID != file.ID || saved.ContentID() != file.ID {
		return fmt.Errorf("%w [%s]", ErrCloudHistoryMismatch, file.ID)
	}
	return nil
}

func decideLegacySyncFile(v *syncFileVersions, original *entity.File) syncFileDecision {
	if v.Local == nil {
		if v.Base == nil {
			return syncFileDecision{Winner: syncFileWinnerCloud}
		}
		return syncFileDecision{Winner: syncFileWinnerLocal, PublishLocal: true,
			ConflictType: ConflictTypeLocalRemoveCloudUpsert, HistoryFile: v.Cloud}
	}
	if equalFileContent(v.Local, v.Cloud) {
		return decideSameContentSyncFile(v)
	}
	// 旧 ID 本身不能证明某一端未修改。独立的新记录可通过基点识别单边编辑。
	// 十位秒时间戳被当作毫秒写入时落在 1970 年，不能据此判新旧。
	localWins := v.Local.Updated > v.Cloud.Updated && v.Local.Updated >= 10_000_000_000
	if v.Local.ID != original.ID && v.Base != nil {
		if equalFileContent(v.Base, v.Cloud) {
			localWins = true
		} else if equalFileContent(v.Base, v.Local) {
			localWins = false
		}
	}
	if localWins {
		return syncFileDecision{Winner: syncFileWinnerLocal, PublishLocal: true,
			ConflictType: ConflictTypeLocalUpsertCloudUpsert, HistoryFile: v.Cloud}
	}
	return syncFileDecision{Winner: syncFileWinnerCloud,
		ConflictType: ConflictTypeLocalUpsertCloudUpsert, HistoryFile: v.Local}
}
