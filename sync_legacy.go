package dejavu

import (
	stdcontext "context"
	"errors"
	"fmt"
	"maps"
	"slices"
	"sync"

	"github.com/siyuan-note/dejavu/cloud"
	"github.com/siyuan-note/dejavu/entity"
	"github.com/siyuan-note/logging"
	"golang.org/x/sync/errgroup"
)

// 按路径暂存快照对应的旧记录，不能用相同的 ID 覆盖本地历史。
type legacySyncConflicts map[string]*entity.File

// 仅双向合并允许恢复分歧。官方云的旧对象可能早于快照清单所指的版本，单独保留它用于归档。
type legacySyncRecovery struct {
	versions       legacySyncConflicts
	displaced      map[string]*entity.File
	incomplete     map[string]bool
	sizeMismatch   error
	verifiedChunks map[string]int64
}

// 3.9.0 及更早版本可能按磁盘文件汇总大小，却复用同路径同秒的旧记录。只有官方云独立清单
// 能逐项证明整份旧快照的分块版本。新版或混合索引、存在版本分歧的快照仍须严格核对总大小。
func (check *legacyFileCheck) matchesLegacySnapshot(index *entity.Index, files []*entity.File) bool {
	if index.Count != len(files) || len(index.FileVersionsMAC) != 0 || len(index.LegacyObjectsMAC) != 0 || !check.hasManifest() {
		return false
	}
	for _, file := range files {
		if !validRecoveryFile(file, file.ID) || file.ID == file.ContentID() || check.verify(file, false) != nil {
			return false
		}
	}
	return true
}

// 只在汇总异常时回读文件记录，批量核对云端分块，并按解码后的长度逐个核实文件大小。
func (repo *Repo) verifyLegacySnapshotSize(files []*entity.File, recovery *legacySyncRecovery, traffic *TrafficStat, context map[string]interface{}) error {
	for _, file := range files {
		if err := repo.checkoutCanceled(); err != nil {
			return err
		}
		stored, err := repo.store.readFile(file.ID)
		if err != nil {
			return err
		}
		if stored.ID != file.ID || stored.Updated != file.Updated || !equalSyncFileVersion(stored, file) {
			return fmt.Errorf("%w: %s", ErrInconsistentIndexedFile, file.ID)
		}
	}
	chunks := repo.getChunks(files)
	// 云端快照和旧同步点可能共用大部分分块。仅在本轮锁内复用已核实的长度，每个文件仍独立核对。
	verified := recovery.verifiedChunks
	if verified == nil {
		verified = make(map[string]int64, len(chunks))
	} else if len(verified) != 0 {
		chunks = slices.DeleteFunc(chunks, func(id string) bool {
			_, ok := verified[id]
			return ok
		})
	}
	missing, err := repo.missingSyncObjects(chunks, chunks, traffic, syncUploadOptions{checkAll: true, verifiedChunks: verified}, context)
	if err != nil {
		return err
	}
	if len(missing) != 0 {
		return fmt.Errorf("%w: %d missing chunks", cloud.ErrCloudObjectNotFound, len(missing))
	}
	// 旧版官方云只返回缺失清单。按分块读取一次，避免共享同一分块的文件反复解码。
	for _, id := range chunks {
		if _, ok := verified[id]; ok {
			continue
		}
		if err = repo.checkoutCanceled(); err != nil {
			return err
		}
		chunk, getErr := repo.store.GetChunk(id)
		if getErr != nil {
			return getErr
		}
		verified[id] = int64(len(chunk.Data))
	}
	for _, file := range files {
		if err = repo.checkoutCanceled(); err != nil {
			return err
		}
		if err = repo.checkFileChunkSizes(file, verified); err != nil {
			return err
		}
	}
	recovery.verifiedChunks = verified
	return nil
}

func isLegacySyncConflict(local, remote *entity.File) bool {
	return local.Path == remote.Path && local.SecUpdated() == remote.SecUpdated() &&
		validDownloadPath(local.Path) && validAssetFile(local) && validAssetFile(remote) &&
		local.ID == entity.NewFile(local.Path, local.Size, local.Updated).ID && remote.ID == local.ID
}

// 旧客户端可能按本地对象计算了快照大小，但云端同名对象仍保留更早版本。
func (conflicts legacySyncConflicts) checkSize(index *entity.Index, files []*entity.File) error {
	var size int64
	for _, file := range files {
		if remote := conflicts[file.Path]; remote != nil && remote.ID == file.ID {
			file = remote
		}
		size += file.Size
	}
	return checkSyncIndexSize(index, size)
}

func (repo *Repo) prepareLegacySyncFiles(files []*entity.File, recovery *legacySyncRecovery, check *legacyFileCheck,
	traffic *TrafficStat, context map[string]interface{}) error {
	var missing map[string]bool
	for i, local := range files {
		version := recovery.versions[local.Path]
		if version == nil {
			continue
		}
		if err := repo.checkoutCanceled(); err != nil {
			return err
		}
		remote := recovery.displaced[local.Path]
		var notFound map[string]bool
		if remote == nil {
			remote = version
		} else if check.hasManifest() {
			notFound = make(map[string]bool)
		}
		if err := repo.verifyLegacyPair(local, remote, context, notFound); err != nil {
			return err
		}
		// 归档和合并都会按 ID 再取文件。为快照版本建立独立对象，保留原索引和历史引用。
		copyFile := *version
		if err := repo.putRecoveredFile(&copyFile); err != nil {
			return err
		}
		files[i] = &copyFile
		if len(notFound) > 0 {
			// 旧对象仍参与同步点和时间戳判断，但不能为不完整的内容建立新对象或生成历史记录。
			if missing == nil {
				missing = make(map[string]bool)
				recovery.incomplete = make(map[string]bool)
			}
			maps.Copy(missing, notFound)
			recovery.incomplete[local.Path] = true
		} else if remote != version {
			other := *remote
			if err := repo.putRecoveredFile(&other); err != nil {
				return err
			}
			recovery.displaced[local.Path] = &other
		}
	}
	if len(missing) > 0 {
		if err := repo.confirmMissingLegacyChunks(check, files, missing, traffic); err != nil {
			return fmt.Errorf("%w: %w", ErrCloudHistoryMismatch, err)
		}
		logging.LogWarnf("cannot archive %d displaced legacy files, %d cloud chunks missing", len(recovery.incomplete), len(missing))
	}
	return nil
}

// 对象下载和官方云的缺块查询须一致，且当前清单中的任何文件（包括按需下载的资源）都不能引用这些分块。
func (repo *Repo) confirmMissingLegacyChunks(check *legacyFileCheck, files []*entity.File, missing map[string]bool, traffic *TrafficStat) error {
	chunks, err := check.load()
	if err != nil {
		return err
	}
	// 带内容 ID 的文件不依赖旧清单选版，也要核对其实际引用。
	isMissing := func(id string) bool { return missing[id] }
	for _, file := range files {
		if slices.ContainsFunc(file.Chunks, isMissing) {
			return fmt.Errorf("current file %s: %w", file.ID, cloud.ErrCloudObjectNotFound)
		}
	}
	for id, ids := range chunks {
		if slices.ContainsFunc(ids, isMissing) {
			return fmt.Errorf("current check index file %s: %w", id, cloud.ErrCloudObjectNotFound)
		}
	}
	for batch := range slices.Chunk(slices.Collect(maps.Keys(missing)), syncObjectBatchSize) {
		if err = repo.checkoutCanceled(); err != nil {
			return err
		}
		absent, lookupErr := repo.cloud.GetChunks(batch)
		traffic.APIGet++
		if lookupErr != nil {
			return lookupErr
		}
		// SiYuan.GetChunks 已校验返回的每个 ID 属于本批且没有重复。
		if len(absent) != len(batch) {
			return cloud.ErrCloudCheckFailed
		}
	}
	return repo.checkoutCanceled()
}

func (repo *Repo) archiveDisplacedLegacyFiles(displaced map[string]*entity.File, merge *MergeResult, context map[string]interface{}) error {
	if len(displaced) == 0 {
		return nil
	}
	files := slices.Collect(maps.Values(displaced))
	if len(merge.HistoryPaths) == 0 {
		_, err := repo.writeSyncHistoryFiles(merge, files, context)
		return err
	}
	if !merge.AdditionalHistoryTime.IsZero() {
		// 缺少笔记本配置时两个目录均可能已有同名历史，按对象 ID 隔离额外版本。
		return repo.archiveDiscardedDownloadPaths(files, merge, context)
	}
	second := &MergeResult{Time: merge.Time}
	if _, err := repo.writeSyncHistoryFiles(second, files, context); err != nil {
		return err
	}
	merge.AdditionalHistoryTime = second.Time
	return nil
}

func (repo *Repo) verifyLegacyPair(local, remote *entity.File, context map[string]interface{}, notFound map[string]bool) error {
	// 不信任缓存中的旧对象或仅凭分块存在性判断内容完整。
	stored, err := repo.store.readFile(local.ID)
	if err != nil {
		return err
	}
	if stored.ID != local.ID || stored.ContentID() != local.ContentID() {
		return fmt.Errorf("%w [%s]", ErrCloudHistoryMismatch, local.ID)
	}
	if err = repo.ensureFileChunks(local, context); err == nil {
		err = repo.verifyLegacyRemoteChunks(remote, context, notFound)
	}
	if err != nil {
		return fmt.Errorf("%w [%s]: %w", ErrCloudHistoryMismatch, local.ID, err)
	}
	return nil
}

func (repo *Repo) verifyLegacyRemoteChunks(file *entity.File, context map[string]interface{}, notFound map[string]bool) error {
	if err := repo.fetchFileChunks(file, context, notFound); err != nil {
		return err
	}
	if len(notFound) == 0 {
		return repo.checkFileChunkSizes(file, nil)
	}
	// 缺少部分分块时仍需回读其余分块，不能忽略已缓存对象的损坏。
	remaining := file.Size
	for _, id := range file.Chunks {
		if notFound[id] {
			continue
		}
		chunk, err := repo.store.GetChunk(id)
		if err != nil {
			return err
		}
		remaining -= int64(len(chunk.Data))
		if remaining < 0 {
			return cloud.ErrCloudCheckFailed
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

// 旧客户端的同步点与本地快照可能指向同一份有分歧的旧对象。云端已改用其他 ID 或删除文件后，
// 核对当前快照无法再发现这类分歧。只检查未经核实且合并时将丢弃本地内容的旧记录。
func (repo *Repo) legacyBaselineConflicts(index *entity.Index, files, pending []*entity.File,
	current legacySyncConflicts, sizeErr error, recovery *legacySyncRecovery, traffic *TrafficStat, context map[string]interface{}) (map[string]bool, bool, error) {
	if len(pending) == 0 && sizeErr == nil {
		return nil, false, nil
	}
	conflicts := map[string]bool{}
	if sizeErr == nil && len(index.FileVersionsMAC) != 0 {
		// 摘要不符时同名对象可能也已被替换，不能用它证明本地没有修改。
		if repo.checkFileVersions(index, files, current) != nil {
			for _, file := range pending {
				conflicts[file.Path] = true
			}
		}
		return conflicts, false, nil
	}
	check := repo.newLegacyFileCheck(index, false)
	if check != nil && index.CheckIndexID != "" {
		defer check.addTraffic(traffic)
		chunks, err := check.load()
		if err == nil && sizeErr == nil {
			for _, file := range pending {
				if !slices.Equal(chunks[file.ID], file.Chunks) {
					conflicts[file.Path] = true
				}
			}
			return conflicts, false, nil
		}
		// 另一台设备可能已经修复了云端快照。用旧同步点自己的清单核实大小，分歧检查也复用这份清单。
		if err == nil && recovery != nil && len(current) == 0 && check.matchesLegacySnapshot(index, files) {
			if err = repo.verifyLegacySnapshotSize(files, recovery, traffic, context); err != nil {
				return nil, false, fmt.Errorf("%w: %w", sizeErr, err)
			}
			logging.LogWarnf("using verified legacy sync baseline: %s", sizeErr)
			return nil, true, nil
		}
		// 旧同步点可能已被清理。缺少历史清单时继续核对仍在云端的旧对象。
		if err != nil && !errors.Is(err, cloud.ErrCloudObjectNotFound) {
			return nil, false, err
		}
	}
	// 同秒旧 ID 不包含大小。仅在基点总大小不符时，额外核对所有未核实的旧对象，
	// 且必须由原始云端版本完整解释差额，不能直接放宽索引校验。
	var originals legacySyncConflicts
	var atRisk map[string]*entity.File
	if sizeErr != nil {
		originals = legacySyncConflicts{}
		maps.Copy(originals, current)
		atRisk = filesByPath(pending)
		pending = nil
		for _, file := range files {
			if remote := originals[file.Path]; remote != nil && remote.ID == file.ID {
				continue
			}
			if file.ID != file.ContentID() {
				pending = append(pending, file)
			}
		}
	}
	var mu sync.Mutex
	group, ctx := errgroup.WithContext(stdcontext.Background())
	group.SetLimit(max(1, repo.cloud.GetConcurrentReqs()))
	for i, file := range pending {
		if ctx.Err() != nil {
			break
		}
		group.Go(func() error {
			if err := ctx.Err(); err != nil {
				return err
			}
			data, remote, err := repo.downloadCloudFile(file.ID, i+1, len(pending), context)
			if err != nil && !errors.Is(err, cloud.ErrCloudObjectNotFound) {
				return err
			}
			if sizeErr != nil {
				if remote == nil || !equalSyncFileVersion(file, remote) && !isLegacySyncConflict(file, remote) {
					return sizeErr
				}
				if check.hasManifest() {
					if err = check.verify(remote, false); err != nil {
						return err
					}
				}
			}
			mu.Lock()
			defer mu.Unlock()
			traffic.APIGet++
			traffic.DownloadBytes += int64(len(data.encoded))
			if remote != nil {
				traffic.DownloadFileCount++
			}
			if (sizeErr == nil || atRisk[file.Path] != nil) && !equalFileContent(file, remote) {
				conflicts[file.Path] = true
			}
			if sizeErr != nil {
				originals[file.Path] = remote
			}
			return nil
		})
	}
	if err := group.Wait(); err != nil {
		return nil, false, err
	}
	if sizeErr != nil {
		if err := originals.checkSize(index, files); err != nil {
			return nil, false, err
		}
		if err := repo.checkFileVersions(index, files, originals); err != nil {
			return nil, false, err
		}
	}
	return conflicts, false, nil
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
