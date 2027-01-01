// DejaVu - Data snapshot and sync.
// Copyright (c) 2022-present, b3log.org
//
// This program is free software: you can redistribute it and/or modify
// it under the terms of the GNU Affero General Public License as published by
// the Free Software Foundation, either version 3 of the License, or
// (at your option) any later version.
//
// This program is distributed in the hope that it will be useful,
// but WITHOUT ANY WARRANTY; without even the implied warranty of
// MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.  See the
// GNU Affero General Public License for more details.
//
// You should have received a copy of the GNU Affero General Public License
// along with this program.  If not, see <https://www.gnu.org/licenses/>.

package dejavu

import (
	"bytes"
	"errors"
	"fmt"
	"maps"
	"os"
	"path"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/88250/gulu"
	"github.com/panjf2000/ants/v2"
	"github.com/siyuan-note/dejavu/cloud"
	"github.com/siyuan-note/dejavu/entity"
	"github.com/siyuan-note/dejavu/util"
	"github.com/siyuan-note/eventbus"
	"github.com/siyuan-note/filelock"
	"github.com/siyuan-note/logging"
	"golang.org/x/sync/errgroup"
)

var (
	ErrCloudStorageSizeExceeded = errors.New("cloud storage limit size exceeded")
	ErrCloudBackupCountExceeded = errors.New("cloud backup count exceeded")

	ErrCloudGenerateConflictHistory = errors.New("generate conflict history failed")
	ErrSyncIndexSizeMismatch        = fmt.Errorf("%w: inconsistent size in sync index", cloud.ErrCloudCheckFailed)
)

type MergeResult struct {
	// RecoveredPublication 表示本机此前已发布主引用，本轮补齐了历史记录，可通知其他设备。
	RecoveredPublication bool `json:"-"`
	// IncompleteHistory 表示已核实当前快照，但旧版同名对象因云端缺少分块无法归档。
	IncompleteHistory           bool `json:"-"`
	Time                        time.Time
	Upserts, Removes, Conflicts []*entity.File
	ConflictDetails             []*ConflictDetail
	HistoryPaths                []string    // 已生成同步历史的文件路径
	AdditionalHistoryTime       time.Time   `json:"-"` // 同一路径两个版本分别归档时，另一份历史所在的时间目录
	RecoveryHistory             []time.Time `json:"-"` // 按需下载中断时另存的同步历史，确认恢复记录后索引
	reincluded                  []*entity.File
	archivedDirs                map[string]string
	removedTreeFiles            map[string]bool
	restoreTrees                map[string]bool
	replanMoves                 bool
	moved                       map[string]syncMoveTarget

	UpsertPetals []string // storage/petal/petals.json 中变更的插件，在思源中计算并填充
	RemovePetals []string // storage/petal/petals.json 中删除的插件，在思源中计算并填充
}

// ConflictCount 返回逻辑冲突数量，并兼容尚未填充结构化详情的同步方式。
func (mr *MergeResult) ConflictCount() int {
	if 0 < len(mr.ConflictDetails) {
		return len(mr.ConflictDetails)
	}
	return len(mr.Conflicts)
}

// ConflictCopyFiles 返回需要生成冲突副本的文件，并兼容旧的冲突结果。
func (mr *MergeResult) ConflictCopyFiles() []*entity.File {
	if 1 > len(mr.ConflictDetails) {
		return mr.Conflicts
	}
	ret := make([]*entity.File, 0, len(mr.ConflictDetails))
	for _, detail := range mr.ConflictDetails {
		if file := detail.CopyFile(); nil != file {
			ret = append(ret, file)
		}
	}
	return ret
}

// ConflictPaths 返回发生逻辑冲突的文件路径，并兼容旧的冲突结果。
func (mr *MergeResult) ConflictPaths() []string {
	if 1 > len(mr.ConflictDetails) {
		ret := make([]string, 0, len(mr.Conflicts))
		for _, file := range mr.Conflicts {
			ret = append(ret, file.Path)
		}
		return ret
	}
	ret := make([]string, 0, len(mr.ConflictDetails))
	for _, detail := range mr.ConflictDetails {
		ret = append(ret, detail.Path)
	}
	return ret
}

// HasHistory 判断本次同步是否生成了数据历史，并兼容旧的冲突结果。
func (mr *MergeResult) HasHistory() bool {
	return 0 < len(mr.HistoryPaths) || 0 < len(mr.Conflicts)
}

func (mr *MergeResult) DataChanged() bool {
	return len(mr.Upserts) > 0 || len(mr.Removes) > 0 || 0 < mr.ConflictCount()
}

type DownloadTrafficStat struct {
	DownloadFileCount      int
	DownloadChunkCount     int
	DownloadBytes          int64
	PeerDownloadFileCount  int
	PeerDownloadChunkCount int
	PeerDownloadBytes      int64
	PeerFallbackCount      int
}

type UploadTrafficStat struct {
	UploadFileCount  int
	UploadChunkCount int
	UploadBytes      int64
}

type APITrafficStat struct {
	APIGet int
	APIPut int
}

type TrafficStat struct {
	// 记录本轮已遇到旧文件的情况，复用下载和上传校验结果，避免发布前再次遍历并计算全部文件 ID。
	hasLegacyFiles bool
	s3Legacy       *s3LegacyVerification
	legacyTimes    legacySyncConflicts
	DownloadTrafficStat
	UploadTrafficStat
	APITrafficStat

	m *sync.Mutex
}

func (repo *Repo) GetSyncCloudFiles(cloudLatest *entity.Index, context map[string]interface{}) (fetchedFiles []*entity.File, err error) {
	lock.Lock()
	defer lock.Unlock()

	fetchedFiles, _, err = repo.getSyncCloudFiles(cloudLatest, false, context)
	return
}

func (repo *Repo) GetSyncCloudFilesWithTraffic(cloudLatest *entity.Index, context map[string]interface{}) (fetchedFiles []*entity.File, trafficStat *DownloadTrafficStat, err error) {
	lock.Lock()
	defer lock.Unlock()

	fetchedFiles, trafficStat, err = repo.getSyncCloudFiles(cloudLatest, false, context)
	return
}

func (repo *Repo) GetCloudLatest(context map[string]interface{}) (cloudLatest *entity.Index, err error) {
	_, cloudLatest, err = repo.downloadCloudLatest(context)
	return
}

// GetCloudLatestFast 获取云端最新索引，云端引用与本地最新索引一致时复用本地索引。
func (repo *Repo) GetCloudLatestFast(context map[string]interface{}) (cloudLatest *entity.Index, err error) {
	_, cloudLatest, err = repo.downloadCloudLatestFast(context)
	return
}

func (repo *Repo) Sync(context map[string]interface{}) (mergeResult *MergeResult, trafficStat *TrafficStat, err error) {
	defer repo.normalizeCheckoutError(&err)
	lock.Lock()
	defer lock.Unlock()
	if prefetch, _ := context[syncPrefetchKey].(*syncPrefetch); prefetch != nil {
		defer func() { prefetch.versions = nil }()
	}
	if read, _ := context[syncIndexReadKey].(*syncIndexRead); read != nil && read.repo == repo {
		// 即使取消、换源或提前失败，后续调用也必须重新验证云端对象。
		defer func() { read.repo = nil }()
	}
	if err = repo.checkoutCanceled(); err != nil {
		return
	}
	if err = repo.checkAssetState(); err != nil {
		return
	}
	if _, err = repo.materializeIgnoredAssets(repo.ignoreMatcher(), context); err != nil {
		return
	}

	skipCloudPreflight, _ := context["skipCloudPreflight"].(bool)
	pendingPublication, err := repo.readPendingSiYuanPublication()
	if err != nil {
		return nil, nil, err
	}
	pendingHistory, err := repo.pendingHistory()
	if err != nil {
		return nil, nil, err
	}
	if !skipCloudPreflight && pendingPublication == nil && pendingHistory == "" {
		mergeResult = &MergeResult{Time: time.Now()}
		trafficStat = &TrafficStat{m: &sync.Mutex{}}
		latest, latestErr := repo.Latest()
		if nil != latestErr {
			logging.LogErrorf("get latest failed: %s", latestErr)
			err = latestErr
			return
		}
		length, cloudLatest, latestErr := repo.downloadSyncHead(latest, context, cloudIndexVerified, nil)
		if latestErr != nil {
			logging.LogErrorf("download cloud latest failed: %s", latestErr)
			return mergeResult, trafficStat, latestErr
		}
		trafficStat.DownloadFileCount++
		trafficStat.DownloadBytes += length
		trafficStat.APIGet++
		var verified string
		verified, err = repo.checkedSyncSourceKey(cloudLatest)
		if err != nil {
			return
		}
		if repo.unchangedSyncView(latest, cloudLatest, verified) {
			// 数据一致时不获取云端锁，减少无变更同步的远程请求。
			if repo.assetDownloads != nil && !repo.assetDownloads.onDemand {
				err = repo.ensureAllAssets(context)
			}
			return
		}
	}

	// 锁定云端，防止其他设备并发上传数据
	err = repo.tryLockCloud(repo.DeviceID, context)
	if nil != err {
		return
	}
	defer repo.unlockCloud(context)

	mergeResult, trafficStat, err = repo.sync(context, pendingHistory)
	if e, ok := err.(*os.PathError); ok && isNoSuchFileOrDirErr(err) {
		p := e.Path
		if !strings.Contains(p, "objects") && !strings.Contains(p, "indexes") {
			return
		}

		// 路径只能说明同步所需的数据缺失，不能据此判断整个仓库损坏。
		logging.LogErrorf("sync failed: %s", err)
		err = ErrMissingSyncData
	}
	return
}

func (repo *Repo) sync(context map[string]interface{}, pendingHistory string) (mergeResult *MergeResult, trafficStat *TrafficStat, err error) {
	mergeResult = &MergeResult{Time: time.Now()}
	trafficStat = &TrafficStat{m: &sync.Mutex{}}
	if repo.isCloudS3() {
		trafficStat.s3Legacy = &s3LegacyVerification{}
		defer func(stat *TrafficStat) { stat.s3Legacy = nil }(trafficStat)
	}

	// 获取本地最新索引
	latest, err := repo.Latest()
	if nil != err {
		logging.LogErrorf("get latest failed: %s", err)
		return
	}

	// 从云端获取最新索引
	var base cloudSyncBase
	length, cloudLatest, err := repo.downloadSyncHead(latest, context, cloudIndexFresh, &base)
	if err != nil {
		logging.LogErrorf("download cloud latest failed: %s", err)
		return
	}
	trafficStat.DownloadFileCount++
	trafficStat.DownloadBytes += length
	trafficStat.APIGet++
	base.verifiedHead, err = repo.checkedSyncSourceKey(cloudLatest)
	if err != nil {
		return
	}
	if mergeResult.RecoveredPublication, err = repo.recoverCloudPublication(&base, cloudLatest, trafficStat, pendingHistory, context); err != nil {
		return
	}

	if cloudLatest.ID == latest.ID {
		if base.verifiedHead != syncHeadKey(cloudLatest) {
			recovery := &legacySyncRecovery{}
			files, fetchErr := repo.fetchSyncFiles(cloudLatest, trafficStat, context, recovery)
			if fetchErr != nil {
				return mergeResult, trafficStat, fetchErr
			}
			if len(recovery.versions) > 0 || recovery.sizeMismatch != nil {
				err = repo.sync0(context, base, cloudLatest, latest, files, recovery, mergeResult, trafficStat, nil)
				return
			}
			err = repo.updateVerifiedSyncSource(latest, cloudLatest)
		}
		if err == nil && repo.assetDownloads != nil && !repo.assetDownloads.onDemand {
			err = repo.ensureAllAssets(context)
		}
		return
	}

	availableSize := repo.cloud.GetAvailableSize()
	if availableSize <= cloudLatest.Size || availableSize <= latest.Size {
		err = ErrCloudStorageSizeExceeded
		return
	}

	recovery := &legacySyncRecovery{}
	cloudFiles, err := repo.fetchSyncFiles(cloudLatest, trafficStat, context, recovery)
	if err != nil {
		return
	}
	err = repo.sync0(context, base, cloudLatest, latest, cloudFiles, recovery, mergeResult, trafficStat, nil)
	return
}

// sync0 在应用前重新索引时，复用本轮锁内已经核对的云端文件。
func (repo *Repo) sync0(context map[string]interface{}, base cloudSyncBase, cloudLatest, latest *entity.Index, cloudLatestFiles []*entity.File,
	recovery *legacySyncRecovery, mergeResult *MergeResult, trafficStat *TrafficStat, previous *syncLinkView) (err error) {
	conflicts := recovery.versions
	originalCloudFiles := cloudLatestFiles
	downloadPaths, err := repo.planDownloadPaths(cloudLatestFiles)
	if err != nil {
		return err
	}

	// 计算本地相比上一个同步点的 upsert 和 remove 差异
	latestFiles, err := repo.getFiles(latest.Files)
	if nil != err {
		logging.LogErrorf("get latest files failed: %s", err)
		return
	}
	logging.LogInfof("got local latest [%s] files [%d]", latest.ID, len(latestFiles))
	latestSync, err := repo.latestSync(context)
	if err != nil {
		return
	}
	latestSyncFiles := cloudLatestFiles
	baselineVersions := conflicts
	var baselineSizeErr error
	if latestSync.ID != cloudLatest.ID {
		latestSyncFiles, err = repo.readSyncIndexFiles(latestSync)
		if err != nil && latestSyncFiles == nil {
			logging.LogErrorf("get latest sync files failed: %s", err)
			return
		}
		if err != nil {
			// 当前清单核实的本地版本不能代表另一份同步点。让旧同步点按自身清单重新核对。
			if len(recovery.displaced) > 0 {
				baselineVersions = maps.Clone(conflicts)
				for p := range recovery.displaced {
					delete(baselineVersions, p)
				}
			}
			baselineSizeErr = baselineVersions.checkSize(latestSync, latestSyncFiles)
		}
	} else if !sameSyncManifest(latestSync, cloudLatest) {
		return cloud.ErrCloudCheckFailed
	}
	baseDownloadPaths, err := repo.planDownloadPaths(latestSyncFiles)
	if err != nil {
		return err
	}
	linked, err := repo.syncLinkedPaths(latestFiles, cloudLatestFiles, latestSyncFiles,
		slices.Collect(maps.Values(downloadPaths.targets)), slices.Collect(maps.Values(baseDownloadPaths.targets)))
	if err != nil {
		return err
	}
	linkDownloadPathAliases(linked, downloadPaths, baseDownloadPaths)
	for p, file := range conflicts {
		// 联接下的云端记录会原样投影，不能发布尚未上传的替代 ID。
		if linked[p] || downloadPaths.targets[p] != nil {
			return fmt.Errorf("%w [%s]", ErrCloudHistoryMismatch, file.ID)
		}
	}
	links := buildSyncLinkView(cloudLatestFiles, linked)
	if err = downloadPaths.checkLocalTargets(latestFiles, links); err != nil {
		return err
	}
	if err = baseDownloadPaths.checkLocalTargets(latestFiles, links); err != nil {
		return err
	}
	// 先确定本机保留的云端路径。复查时仅此前跳过了云端文件才需再检查缺失分块。
	if previous == nil || len(previous.cloud) > 0 {
		if previous == nil && (recovery.sizeMismatch != nil || baselineSizeErr != nil && len(baselineVersions) == 0 && repo.isCloudSiYuan()) {
			recovery.verifiedChunks = make(map[string]int64, len(cloudLatestFiles))
		}
		if err = repo.downloadSyncChunks(cloudLatestFiles, links, trafficStat, context, recovery.verifiedChunks); err != nil {
			return err
		}
	}
	// 先按正常同步规则补齐分块，再验证旧快照。复查本地编辑时仍使用本轮已核实的云端文件。
	if previous == nil && recovery.sizeMismatch != nil {
		if err = repo.verifyLegacySnapshotSize(cloudLatestFiles, recovery, trafficStat, context); err != nil {
			return fmt.Errorf("%w: %w", recovery.sizeMismatch, err)
		}
		logging.LogWarnf("rebuilding verified legacy sync snapshot: %s", recovery.sizeMismatch)
	}
	cloudLatestFiles = downloadPaths.files

	cloudMergeFiles := cloudLatestFiles
	if "" == cloudLatest.ID {
		// 云端仓库尚未初始化时使用当前本地版本，避免将缺失的云端 latest 误判为云端删除。
		cloudMergeFiles = latestFiles
	}
	restoring := map[string]bool{}
	interrupted, removed, err := repo.interruptedCheckoutTrees(latestSync.ID, restoring)
	if err != nil {
		return err
	}
	versionsList := classifySyncFileVersions(interrupted.overlay(baseDownloadPaths.files), latestFiles, cloudMergeFiles)
	var inherited map[string]bool
	var recoveredBaseline bool
	if baselineSizeErr != nil || latestSync.ID != "" && latestSync.ID != cloudLatest.ID && base.verifiedHead != syncHeadKey(latestSync) {
		var pending []*entity.File
		for _, v := range versionsList {
			if v.Base == nil || interrupted[v.Path] != nil || v.Local == nil || v.LocalDelta.contentChanged() || !v.CloudDelta.contentChanged() ||
				links.paths[v.Path] || conflicts[v.Path] != nil || v.Base.ID == v.Base.ContentID() {
				continue
			}
			pending = append(pending, v.Base)
		}
		inherited, recoveredBaseline, err = repo.legacyBaselineConflicts(latestSync, latestSyncFiles, pending, baselineVersions, baselineSizeErr, recovery, trafficStat, context)
		if err != nil {
			return err
		}
	}
	logSyncDiff(versionsList)
	localChanged := len(conflicts) != 0 || recovery.sizeMismatch != nil
	localRemoved := len(interrupted) != 0
	var historyFiles []*entity.File
	displaced := maps.Clone(recovery.displaced)
	mergeResult.IncompleteHistory = len(recovery.incomplete) > 0
	for p := range recovery.incomplete {
		delete(displaced, p)
	}
	legacyTimes := map[string]int64{}
	cloudFileVersions := map[string]*entity.File{}
	joining := latestSync.ID == "" && cloudLatest.ID != ""
	rules, err := repo.selectSyncIgnoreRules(versionsList, links, conflicts, inherited, joining, context)
	if err != nil {
		return err
	}
	directoryConflicts := repo.syncDirectoryConflicts(versionsList, links, rules, interrupted, restoring, conflicts, inherited)
	moves, err := repo.planSyncDocumentMoves(versionsList, baseDownloadPaths.files, rules, links, directoryConflicts, conflicts, inherited, interrupted, restoring, mergeResult)
	if err != nil {
		return err
	}
	localChanged = localChanged || len(mergeResult.moved) > 0
	var missingConfigs map[string]bool
	ignoredAssets := map[string]bool{}
	for _, versions := range versionsList {
		if links.paths[versions.Path] {
			continue
		}
		if syncFileUnchanged != versions.LocalDelta {
			localChanged = true
			localRemoved = localRemoved || versions.LocalDelta == syncFileRemove
		}
		decision := rules.decision
		if moved, ok := moves[versions.Path]; ok {
			decision = moved
		} else if versions.Path != repo.ignoreRulePath {
			decision = repo.decideSyncVersion(versions, conflicts, inherited)
			if len(directoryConflicts) > 0 {
				if removedLocally, ok := directoryConflicts[syncRootDir(versions.Path)]; ok {
					decision = decideSyncDirectoryFile(versions, removedLocally, decision)
					if removedLocally && versions.Local == nil && versions.Cloud != nil && repo.syncDirectoryFromConfig(versions.Path) != "" {
						mergeResult.restoreTree(versions.Path)
					}
				}
			}
		}
		if versions.LocalDelta == syncFileRemove && versions.Cloud != nil && repo.syncDirectoryFromConfig != nil &&
			repo.syncDirectoryFromConfig(versions.Path) != "" && (rules.selected == nil || !rules.selected.MatchesPath(versions.Path)) {
			if missingConfigs == nil {
				missingConfigs = repo.missingSyncConfigs(cloudLatestFiles, latestFiles)
			}
			if missingConfigs[versions.Path] {
				decision = syncFileDecision{Winner: syncFileWinnerCloud}
			}
		}
		// 3.9.0 合并离线修改时可能把已忽略的文件重新发布。与同时新增本地规则的情况一样，
		// 保留工作区原件，归档不同的云端版本，并从本次发布中移除该路径。
		if rules.selected != nil && versions.Cloud != nil && versions.Path != repo.ignoreRulePath &&
			(rules.applyCloud || versions.CloudDelta != syncFileUnchanged) && rules.selected.MatchesPath(versions.Path) {
			ignoredAssets[versions.Path] = true
			localChanged = true
			if !versions.CloudDelta.contentChanged() || equalFileContent(versions.Local, versions.Cloud) ||
				versions.Local == nil && repo.matchesIgnoredCopy(versions.Cloud) {
				continue
			}
			decision = syncFileDecision{Winner: syncFileWinnerLocal, HistoryFile: versions.Cloud, ConflictType: ConflictTypeLocalRemoveCloudUpsert}
		}
		resolvedDecision := resolveTmpSyncFile(versions, decision)
		if decision.Winner != resolvedDecision.Winner {
			logging.LogWarnf("ignored tmp file [%s]", versions.Path)
		}
		decision = resolvedDecision
		// 工作区与清单一致时只归档旧对象，不改变合并决策。若本机又有编辑或删除，
		// 原冲突仍按正常规则处理，旧对象另存，避免两份历史写到同一路径。
		if other := recovery.displaced[versions.Path]; other != nil && decision.HistoryFile == nil &&
			decision.ConflictType == "" && equalFileContent(versions.Local, versions.Cloud) {
			if displaced[versions.Path] != nil {
				historyFiles = append(historyFiles, other)
				mergeResult.ConflictDetails = append(mergeResult.ConflictDetails, &ConflictDetail{
					Path: versions.Path, Type: ConflictTypeLocalUpsertCloudUpsert, Base: versions.Base,
					Local: versions.Local, Cloud: other, Winner: ConflictSideLocal,
				})
				mergeResult.Conflicts = append(mergeResult.Conflicts, other)
				delete(displaced, versions.Path)
			}
			if equalFile(versions.Local, other) {
				// 即使缺少历史分块，同秒同大小的另一版仍可能在旧客户端的工作区中。
				recordLegacyDownloadTime(legacyTimes, versions.Local, other)
			}
		}
		if nil != decision.HistoryFile {
			historyFiles = append(historyFiles, decision.HistoryFile)
		}
		if "" != decision.ConflictType {
			detail := &ConflictDetail{
				Path:   versions.Path,
				Type:   decision.ConflictType,
				Base:   versions.Base,
				Local:  versions.Local,
				Cloud:  versions.Cloud,
				Winner: conflictSide(decision.Winner),
			}
			mergeResult.ConflictDetails = append(mergeResult.ConflictDetails, detail)
			if copyFile := detail.CopyFile(); nil != copyFile {
				mergeResult.Conflicts = append(mergeResult.Conflicts, copyFile)
			}
			logging.LogInfof("sync merge conflict [path=%s, type=%s, winner=%s]", detail.Path, detail.Type, detail.Winner)
		}

		if decision.RemoveSource {
			mergeResult.Removes = append(mergeResult.Removes, versions.Local)
			localChanged = true
			continue
		}
		if decision.PublishLocal {
			recordLegacyDownloadTime(legacyTimes, versions.Local, versions.Cloud)
			localChanged = true
		}
		sameVersion := equalSyncFileVersion(versions.Local, versions.Cloud)
		if versions.Local != nil && versions.Cloud != nil && versions.Local.ID != versions.Cloud.ID &&
			downloadPaths.targets[versions.Path] == nil &&
			(sameVersion || (decision.Winner == syncFileWinnerCloud && equalFileContent(versions.Local, versions.Cloud))) {
			// 匹配内容的回写会对齐磁盘时间；重建索引时保留合并选中的云端记录。
			cloudFileVersions[versions.Local.ID] = versions.Cloud
		}
		if sameVersion || syncFileWinnerCloud != decision.Winner {
			continue
		}
		if nil == versions.Cloud {
			if nil != versions.Local {
				mergeResult.Removes = append(mergeResult.Removes, versions.Local)
			}
			continue
		}
		upsert := versions.Cloud
		if conflicts[versions.Path] != nil && versions.Local != nil && equalFile(versions.Local, upsert) {
			// 同秒同大小时旧客户端会跳过下载。只调整新发布版本，保留参与决策的原始时间。
			promoted := *upsert
			promoted.Updated += 1000
			if err = repo.putRecoveredFile(&promoted); err != nil {
				return err
			}
			upsert = &promoted
		}
		mergeResult.Upserts = append(mergeResult.Upserts, upsert)
	}
	if len(moves) > 0 {
		mergeResult.replanMoves = true
	}
	logSyncFiles("sync merge upsert", mergeResult.Upserts)
	logSyncFiles("sync merge remove", mergeResult.Removes)
	if rules.cloud != nil && rules.cloud.Size > 0 && (rules.applyCloud || len(mergeResult.Removes) > 0) {
		matcher := rules.selected
		if !rules.applyCloud {
			if matcher, err = repo.cloudAssetIgnoreMatcher([]*entity.File{rules.cloud}, context); err != nil {
				return err
			}
		}
		// 云端忽略的文件可能仍在本地，不能按删除处理 https://github.com/siyuan-note/siyuan/issues/5497
		mergeResult.Removes = slices.DeleteFunc(mergeResult.Removes, func(file *entity.File) bool {
			return matcher.MatchesPath(file.Path)
		})
		// 仅在采用云端规则时将匹配项移出合并快照。否则本地刚取消忽略的文件会被旧规则漏掉。
		if rules.applyCloud {
			materialized, materializeErr := repo.materializeIgnoredAssets(matcher, context)
			if materializeErr != nil {
				return materializeErr
			}
			maps.Copy(ignoredAssets, materialized)
			for _, file := range latestFiles {
				if matcher.MatchesPath(file.Path) {
					ignoredAssets[file.Path] = true
				}
			}
		}
	}
	beforeConfigs := len(mergeResult.Removes)
	mergeResult.Removes = repo.retainSyncConfigs(mergeResult.Removes, cloudLatestFiles)
	localChanged = localChanged || len(mergeResult.Removes) != beforeConfigs
	unconfigured, err := repo.unconfiguredSyncFiles(mergeResult, cloudLatestFiles, trafficStat, context)
	if err != nil {
		return err
	}
	if mergeResult.DataChanged() && repo.checkoutHooks.Apply != nil && previous == nil {
		previousRules := repo.IgnoreLines
		if err = repo.prepareCheckout(); err != nil {
			return
		}
		// 调用方已停止输入并排空写入；基于当前磁盘快照重新计算合并，保留后台传输期间的编辑。
		fresh, indexErr := func() (*entity.Index, error) {
			applied := repo.checkoutHooks.Applied
			repo.checkoutHooks.Applied = nil
			defer func() { repo.checkoutHooks.Applied = applied }()
			return repo.index("[Sync] Recheck before applying changes", false, context)
		}()
		if indexErr != nil {
			return indexErr
		}
		// 规则文件自身被排除时，规则可能变更而本机快照 ID 不变。
		if fresh.ID != latest.ID || !slices.Equal(previousRules, repo.IgnoreLines) {
			if repo.checkoutHooks.ReloadIgnoreLines == nil && repo.ignoreRulePath != "" {
				if err = repo.checkUnchangedIgnoreRule(latestFiles, fresh); err != nil {
					return err
				}
			}
			next := &MergeResult{Time: mergeResult.Time, RecoveredPublication: mergeResult.RecoveredPublication}
			err = repo.sync0(context, base, cloudLatest, fresh, originalCloudFiles, recovery, next, trafficStat, &links)
			*mergeResult = *next
			return
		}
	}

	// 被合并策略舍弃的文件复制到数据历史文件夹
	if err = repo.preserveReincludedFiles(latestFiles, mergeResult, true, context); err != nil {
		return err
	}
	if err = repo.archiveDiscardedDownloadPaths(links.unlinked(downloadPaths.discarded), mergeResult, context); err != nil {
		return err
	}
	if err = repo.archiveSyncConflicts(append(historyFiles, mergeResult.reincluded...), mergeResult, context); err != nil {
		return
	}
	if err = repo.archiveUncertainSyncRemovals(latestSyncFiles, latestFiles, cloudLatestFiles, interrupted, removed, unconfigured, mergeResult, context); err != nil {
		return
	}
	if err = repo.archiveDisplacedLegacyFiles(displaced, mergeResult, context); err != nil {
		return
	}

	// 旧客户端可能将同一份错误汇总同时保存为本地最新快照和同步点。没有文件变更也要用新 ID
	// 重建索引，保留原始快照和同步点，直到正常合并、发布流程完成。
	if recovery.sizeMismatch != nil && latest.ID == cloudLatest.ID || recoveredBaseline && latest.ID == latestSync.ID {
		latest = repo.newSyncMergeIndex(filesByPath(latestFiles))
	}
	if len(legacyTimes) != 0 {
		latest, _, err = repo.adjustLegacyDownloadTimes(latest, latestFiles, legacyTimes)
		if err != nil {
			return err
		}
	}

	// 数据变更后还原文件
	if repo.usesAssetDownloads() {
		err = repo.finishAssetSync(mergeResult, localChanged, true, latest, cloudLatest, originalCloudFiles, trafficStat, context, ignoredAssets, links, len(downloadPaths.targets) > 0, base, cloudFileVersions)
		if err == nil {
			go repo.cloud.AddTraffic(&cloud.Traffic{UploadBytes: trafficStat.UploadBytes, DownloadBytes: trafficStat.DownloadBytes,
				APIGet: trafficStat.APIGet, APIPut: trafficStat.APIPut})
			repo.cleanupSyncDirs(mergeResult, localRemoved)
		}
		return
	}
	err = repo.restoreFiles(mergeResult, base, latestSync.ID, context)
	if nil != err {
		logging.LogErrorf("restore files failed: %s", err)
		return
	}

	// 处理合并
	rebuild := len(conflicts) > 0 || mergeResult.DataChanged() && (localChanged || len(links.paths) > 0)
	applied := repo.appliedSyncIndex(downloadPaths, latestFiles, mergeResult, ignoredAssets, rebuild)
	err = repo.mergeSync(mergeResult, localChanged, true, latest, cloudLatest, applied, originalCloudFiles, trafficStat, context, links, base, cloudFileVersions)
	if nil != err {
		logging.LogErrorf("merge sync failed: %s", err)
		return
	}

	// 统计流量
	go repo.cloud.AddTraffic(&cloud.Traffic{
		UploadBytes:   trafficStat.UploadBytes,
		DownloadBytes: trafficStat.DownloadBytes,
		APIGet:        trafficStat.APIGet,
		APIPut:        trafficStat.APIPut,
	})

	repo.cleanupSyncDirs(mergeResult, localRemoved)
	return
}

// 仅新增和修改不会留下空目录。保留本机及云端删除、移动和中断恢复后的清理。
func (repo *Repo) cleanupSyncDirs(merge *MergeResult, localRemoved bool) {
	if localRemoved || len(merge.Removes) != 0 {
		gulu.File.RemoveEmptyDirs(repo.DataPath, removeEmptyDirExcludes...)
	}
}

// 旧客户端按整秒和大小识别下载。正文变化时让同一路径的发布版本时间前进，离线跨过数版也能识别。
func recordLegacyDownloadTime(times map[string]int64, local, remote *entity.File) {
	if local != nil && remote != nil && local.SecUpdated() <= remote.SecUpdated() && !equalFileContent(local, remote) {
		times[local.ID] = remote.Updated + 1000
	}
}

func (repo *Repo) adjustLegacyDownloadTimes(index *entity.Index, files []*entity.File, times map[string]int64) (*entity.Index, []*entity.File, error) {
	adjusted := make(map[string]string, len(times))
	var changed []*entity.File
	for i, original := range files {
		if stamp, ok := times[original.ID]; ok {
			file := *original
			file.Updated = stamp
			file.ID = file.ContentID()
			if err := repo.store.PutFile(&file); err != nil {
				return nil, nil, err
			}
			adjusted[original.ID] = file.ID
			changed = append(changed, &file)
			files[i] = &file
		}
	}
	next := *index
	next.ID, next.CheckIndexID = util.RandHash(), ""
	next.FileVersionsMAC, next.LegacyObjectsMAC = nil, nil
	next.Files = append([]string(nil), index.Files...)
	for i, id := range next.Files {
		if replacement, ok := adjusted[id]; ok {
			next.Files[i] = replacement
		}
	}
	if err := repo.UpdateLatest(&next); err != nil {
		return nil, nil, err
	}
	if err := repo.alignDeferredVersions(changed); err != nil {
		return nil, nil, err
	}
	return &next, changed, nil
}

const syncLogSampleSize = 5

// 诊断直接使用三方合并的版本记录，不再为了采样日志重复构建四张完整路径表。
func logSyncDiff(versions []*syncFileVersions) {
	var cloudUpserts, cloudRemoves, localUpserts, localRemoves syncLogSample
	for _, v := range versions {
		if v.LocalDelta == syncFileRemove {
			localRemoves.add(v.Base)
		} else if v.LocalDelta != syncFileUnchanged {
			localUpserts.add(v.Local)
		}
		if equalSyncFileVersion(v.Local, v.Cloud) {
			continue
		}
		if v.Cloud == nil {
			cloudRemoves.add(v.Local)
			continue
		}
		if v.Local != nil && cloudUpserts.total < syncLogSampleSize {
			logging.LogInfof("upsert [lID=%s, lPath=%s, lUpdated=%s, rID=%s, rPath=%s, rUpdated=%s]",
				v.Cloud.ID, v.Cloud.Path, time.UnixMilli(v.Cloud.Updated).Format("2006-01-02 15:04:05"),
				v.Local.ID, v.Local.Path, time.UnixMilli(v.Local.Updated).Format("2006-01-02 15:04:05"))
		}
		cloudUpserts.add(v.Cloud)
	}
	cloudUpserts.log("cloud upsert")
	cloudRemoves.log("cloud remove")
	localUpserts.log("local upsert")
	localRemoves.log("local remove")
}

type syncLogSample struct {
	total int
	files []*entity.File
}

func (s *syncLogSample) add(file *entity.File) {
	if s.total < syncLogSampleSize {
		s.files = append(s.files, file)
	}
	s.total++
}

func logSyncFiles(action string, files []*entity.File) {
	syncLogSample{len(files), files[:min(len(files), syncLogSampleSize)]}.log(action)
}

func (s syncLogSample) log(action string) {
	if s.total == 0 {
		return
	}
	sample := make([]string, 0, len(s.files))
	for _, file := range s.files {
		sample = append(sample, fmt.Sprintf("[%s, %s, %s]", file.ID, file.Path, time.UnixMilli(file.Updated).Format("2006-01-02 15:04:05")))
	}
	logging.LogInfof("%s [total=%d]: %s", action, s.total, strings.Join(sample, ", "))
}

func (repo *Repo) restoreFiles(mergeResult *MergeResult, base cloudSyncBase, baseline string, context map[string]interface{}) (err error) {
	if !mergeResult.DataChanged() {
		return repo.checkoutCanceled()
	}
	if err = repo.prepareCheckout(); err != nil {
		return
	}
	latest, err := repo.Latest()
	if err != nil {
		return
	}
	files, err := repo.getFiles(latest.Files)
	if err != nil {
		return
	}
	before := mergeResult.beforeCheckout(files)
	renames, err := repo.planCaseRenames(mergeResult.Upserts, mergeResult.Removes)
	if err != nil {
		return
	}
	for target, source := range renames.sources {
		before[target] = before[source]
	}
	// 客户端保存完成后重新认证待替换和删除的源文件，保留传输期间产生的本地修改。
	for _, file := range mergeResult.Upserts {
		if matches, matchErr := repo.matchesAssetFile(file); matchErr != nil {
			return matchErr
		} else if matches {
			continue
		}
		if err = repo.checkAssetBefore(file.Path, before[file.Path]); err != nil {
			return
		}
	}
	for _, file := range mergeResult.Removes {
		if renames.targets[file.Path] != "" {
			continue
		}
		if _, statErr := os.Stat(repo.absPath(file.Path)); errors.Is(statErr, os.ErrNotExist) {
			continue
		}
		if err = repo.checkAssetBefore(file.Path, before[file.Path]); err != nil {
			return
		}
	}
	if err = repo.preflightCheckout(mergeResult.Upserts, mergeResult.Removes, context); err != nil {
		return
	}
	if err = repo.checkCloudSyncBase(base, context, "before-apply"); err != nil {
		return
	}
	retained := repo.retainedSyncDocuments(mergeResult, files)
	if err = repo.refreshRetainedDocuments(retained); err != nil {
		return
	}
	finish, err := repo.trackSyncCheckout(baseline, mergeResult.moved, mergeResult.restoreTrees)
	if err != nil {
		return err
	}
	defer finish()
	err = repo.checkoutFiles(mergeResult.Upserts, context, before)
	if nil != err {
		logging.LogErrorf("checkout files failed: %s", err)
		return
	}
	err = repo.removeFiles(mergeResult, renames, context, before)
	if nil != err {
		logging.LogErrorf("remove files failed: %s", err)
		return
	}
	mergeResult.Upserts = append(mergeResult.Upserts, retained...)
	return repo.checkoutCanceled()
}

func appliedSyncFiles(files []*entity.File, merge *MergeResult) map[string]*entity.File {
	logical := filesByPath(files)
	for _, file := range merge.Removes {
		delete(logical, file.Path)
	}
	for _, file := range merge.Upserts {
		logical[file.Path] = file
	}
	return logical
}

func (repo *Repo) newSyncMergeIndex(files map[string]*entity.File) *entity.Index {
	index := &entity.Index{ID: util.RandHash(), Created: time.Now().UnixMilli(), Memo: "[Sync] Cloud sync merge",
		SystemID: repo.DeviceID, SystemName: repo.DeviceName, SystemOS: repo.DeviceOS}
	index.InitAESKeyVerifyVal(repo.store.AesKey)
	for _, file := range files {
		index.Files = append(index.Files, file.ID)
		index.Size += file.Size
	}
	index.Count = len(index.Files)
	return index
}

// 独立建库或单向下载后，文件版本完全相同时直接沿用已核对的云端快照。清单顺序可以不同。
func sameSyncFileSet(local, remote []string) bool {
	if len(local) != len(remote) || len(local) == 0 {
		return false
	}
	for len(local) > 0 && local[0] == remote[0] {
		local, remote = local[1:], remote[1:]
	}
	if len(local) == 0 {
		return true
	}
	// 常见的单文件修改无需为整份清单分配映射。
	if !slices.Contains(remote, local[0]) {
		return false
	}
	ids := make(map[string]struct{}, len(local))
	for _, id := range local {
		ids[id] = struct{}{}
	}
	for _, id := range remote {
		if _, ok := ids[id]; !ok {
			return false
		}
		delete(ids, id)
	}
	return true
}

// 沿用云端等价文件的引用，避免重新上传对象，也无需改写工作区文件。
func reuseCloudFileVersions(index, cloudLatest *entity.Index, cloudFileVersions map[string]*entity.File) *entity.Index {
	ids := index.Files
	replaced := false
	if len(cloudFileVersions) != 0 {
		for i, id := range index.Files {
			if cloudFile := cloudFileVersions[id]; cloudFile != nil {
				if !replaced {
					ids = slices.Clone(index.Files)
					replaced = true
				}
				ids[i] = cloudFile.ID
			}
		}
	}
	if index.Size == cloudLatest.Size && (replaced || index.ID != cloudLatest.ID) && sameSyncFileSet(ids, cloudLatest.Files) {
		return cloudLatest
	}
	if !replaced {
		return index
	}
	// 生成新索引以保留既有快照的文件引用。
	next := *index
	next.ID, next.CheckIndexID = util.RandHash(), ""
	next.FileVersionsMAC, next.LegacyObjectsMAC = nil, nil
	next.Files = ids
	return &next
}

func (repo *Repo) mergeSync(mergeResult *MergeResult, localChanged, needSyncCloud bool, latest, cloudLatest, applied *entity.Index, cloudFiles []*entity.File, trafficStat *TrafficStat, context map[string]interface{}, links syncLinkView, base cloudSyncBase, cloudFileVersions map[string]*entity.File) (err error) {
	if applied != nil {
		latest = applied
	} else if mergeResult.DataChanged() {
		// 只有云端变化且不需要投影本机路径时，直接沿用已核对的云端快照。
		latest = cloudLatest
	}
	if len(trafficStat.legacyTimes) == 0 {
		latest = reuseCloudFileVersions(latest, cloudLatest, cloudFileVersions)
	}
	publish := cloudLatest.ID == "" || (localChanged && needSyncCloud && latest.ID != cloudLatest.ID)

	// 合并索引必须在编辑保护内固定，上传期间的新输入留给下一轮快照。
	if err = repo.UpdateLatest(latest); err != nil {
		return
	}
	if mergeResult.DataChanged() && publish && cloudLatest.ID != "" {
		// 保留已应用的云端合并基点，使发布被拒绝后的重试能区分同步结果和本地编辑。
		// 其他设备可能在重试前推进并清理旧快照，先持久化索引再更新引用。
		if err = repo.store.PutIndex(cloudLatest); err != nil {
			return
		}
		if err = repo.updateLatestSyncSource(cloudLatest); err != nil {
			return
		}
	}
	repo.completeCheckout()
	if publish {
		if latest, err = repo.uploadCloud(context, latest, cloudLatest, cloudFiles, trafficStat, links); err != nil {
			return
		}
		return repo.updateCloudIndexes(latest, trafficStat, context, links, base)
	}

	// 更新本地同步点
	err = repo.updateSyncSourceView(latest, cloudLatest, links)
	if nil != err {
		logging.LogErrorf("update latest sync failed: %s", err)
		return
	}
	return
}

func (repo *Repo) publishSyncSequence(sequence *cloudSyncSequence, id string) error {
	key := "refs/latest-" + strconv.Itoa(sequence.number+1) + "-" + id
	if _, err := repo.cloud.UploadBytes(key, []byte(id), true); err != nil {
		return err
	}
	previous := sequence.refs
	sequence.number++
	sequence.id, sequence.refs = id, []string{key}
	go func() {
		for _, seqRef := range previous {
			if err := repo.cloud.RemoveObject(seqRef); err != nil {
				logging.LogWarnf("delete cloud [%s] failed: %s", seqRef, err)
			}
		}
	}()
	return nil
}

func (repo *Repo) updateCloudIndexes(latest *entity.Index, trafficStat *TrafficStat, context map[string]interface{}, links syncLinkView, base cloudSyncBase) (err error) {
	// 生成校验索引
	files, getErr := repo.syncIndexFiles(latest)
	if nil != getErr {
		logging.LogErrorf("get files failed: %s", getErr)
		err = getErr
		return
	}

	// 云端索引保留本机联接和未共享规则排除的云端文件，本地快照仍只描述可扫描内容。
	local := latest
	latest, files = links.publishedIndex(local, files)
	if len(files) == 0 {
		return ErrEmptyIndex
	}
	latest.LegacyObjectsMAC = nil
	var checkIndex *entity.CheckIndex
	if repo.isCloudSiYuan() {
		checkIndex = newCloudCheckIndex(latest.ID, files)
		latest.CheckIndexID = checkIndex.ID
		latest.FileVersionsMAC = nil
	} else {
		// 第三方后端不上传独立清单，保留旧格式的清单 ID。用定长摘要代替构造整份未使用的清单。
		latest.CheckIndexID = util.RandHash()
		latest.FileVersionsMAC = nil
		if trafficStat.hasLegacyFiles {
			latest.FileVersionsMAC = repo.fileVersionsMAC(latest.ID, files)
			if verified := trafficStat.s3Legacy; verified != nil && len(verified.versions) > 0 {
				latest.LegacyObjectsMAC = repo.legacyObjectsMAC(latest, files, verified.versions, nil)
			}
		}
	}
	encoded, err := repo.store.putIndex(latest)
	if err != nil {
		logging.LogErrorf("put index failed: %s", err)
		return
	}

	// 校验索引与数据索引可先上传，只有成功发布主引用后才更新可见的辅助引用。
	if checkIndex != nil {
		if err = repo.updateCloudCheckIndex(checkIndex, trafficStat, context); err != nil {
			return
		}
	}
	if err = repo.uploadIndex(latest, encoded, trafficStat, context); err != nil {
		return err
	}

	length, err := repo.publishCloudSyncRef(base, latest.ID, context)
	if err != nil {
		if errors.Is(err, ErrSiYuanSyncPublishPending) {
			if saveErr := repo.savePendingSiYuanPublication(base, latest.ID, local.ID); saveErr != nil {
				return errors.Join(err, saveErr)
			}
		}
		return err
	}
	trafficStat.UploadFileCount++
	trafficStat.UploadBytes += length
	trafficStat.APIPut++
	logging.LogInfof("uploaded cloud ref [%s, id=%s]", cloudLatestRef, latest.ID)

	// 主引用一经确认，下一轮就必须以本机刚发布的版本为基点。辅助索引失败不能让重试再应用一次删除。
	// 联接路径可能使云端投影与本机快照不同，基点仍使用本机实际参与合并的版本。
	baselineErr := repo.updateSyncSourceView(local, latest, links)
	if err = repo.checkCloudLease("before-auxiliary-indexes"); err != nil {
		// 此时不再写云端。由后续持锁的一轮核对主引用并补齐历史。
		logging.LogWarnf("cloud snapshot published, skip auxiliary indexes: %s", err)
		return errors.Join(baselineErr, repo.savePendingHistory(latest.ID))
	}

	var errs []error
	if baselineErr != nil {
		errs = append(errs, baselineErr)
	}
	errLock := sync.Mutex{}
	waitGroup := &sync.WaitGroup{}

	if repo.isCloudS3() || repo.isCloudSiYuan() {
		// 序号用于让读取方识别缓存中的旧引用 https://github.com/siyuan-note/siyuan/issues/12991
		waitGroup.Add(1)
		go func() {
			defer waitGroup.Done()
			if uploadErr := repo.publishSyncSequence(&base.sequence, latest.ID); uploadErr != nil {
				logging.LogErrorf("update cloud sequence failed: %s", uploadErr)
				errLock.Lock()
				errs = append(errs, uploadErr)
				errLock.Unlock()
			}
		}()
	}

	// 更新云端索引列表
	waitGroup.Add(1)
	go func() {
		defer waitGroup.Done()

		stats := &TrafficStat{}
		uploadErr := repo.updateCloudIndexesV2(latest, stats, context)
		if nil != uploadErr {
			logging.LogErrorf("update cloud indexes failed: %s", uploadErr)
			uploadErr = errors.Join(uploadErr, repo.savePendingHistory(latest.ID))
			errLock.Lock()
			errs = append(errs, uploadErr)
			errLock.Unlock()
		}
		trafficStat.addMetadataTraffic(stats)
	}()

	// 尝试上传修复云端缺失的数据对象
	waitGroup.Add(1)
	go func() {
		defer waitGroup.Done()

		repo.uploadCloudMissingObjects(trafficStat, context)
	}()

	waitGroup.Wait()

	if 0 < len(errs) {
		err = errs[0]
	}
	return
}

// 启动预取只返回本次下载的文件。切换来源的预览还需核对本地缓存，返回可用于比较的完整清单。
func (repo *Repo) getSyncCloudFiles(cloudLatest *entity.Index, preview bool, context map[string]interface{}) (files []*entity.File, trafficStat *DownloadTrafficStat, err error) {
	traffic := &TrafficStat{}
	trafficStat = &traffic.DownloadTrafficStat
	latest, err := repo.Latest()
	if err != nil {
		return
	}
	check := repo.newLegacyFileCheck(cloudLatest, false)
	if cloudLatest.ID != latest.ID {
		availableSize := repo.cloud.GetAvailableSize()
		if availableSize <= cloudLatest.Size || availableSize <= latest.Size {
			return nil, trafficStat, ErrCloudStorageSizeExceeded
		}
		var downloaded map[string]syncObjectVersion
		files, downloaded, err = repo.downloadMissingSyncFiles(cloudLatest, traffic, check, context)
		if err != nil {
			return
		}
		if !preview && context != nil && repo.syncSource != "" && len(downloaded) > 0 {
			context[syncPrefetchKey] = &syncPrefetch{repo.Path, repo.syncSource, cloudLatest, downloaded}
		}
	} else if !preview {
		return
	} else if !sameSyncManifest(latest, cloudLatest) {
		return nil, trafficStat, cloud.ErrCloudCheckFailed
	}
	if preview {
		files, err = repo.syncIndexFiles(cloudLatest)
		if err != nil {
			return
		}
		if err = repo.checkFileVersions(cloudLatest, files, nil); err != nil {
			if !repo.isCloudS3() {
				return nil, trafficStat, err
			}
			// 预览同样核对云端原始时间，不能因同秒旧记录的本机时间不同而阻止切换来源。
			if err = repo.verifyLegacySyncFiles(files, nil, traffic, context, nil, cloudLatest, check); err != nil {
				return nil, trafficStat, err
			}
		}
		if check != nil && cloudLatest.CheckIndexID != "" {
			for _, file := range files {
				if file.ID != file.ContentID() {
					if err = check.verify(file, false); err != nil {
						return nil, trafficStat, err
					}
				}
			}
		}
	}
	check.addTraffic(traffic)
	go repo.cloud.AddTraffic(&cloud.Traffic{DownloadBytes: traffic.DownloadBytes, APIGet: traffic.APIGet})
	return
}

func (repo *Repo) downloadSyncChunks(files []*entity.File, links syncLinkView, traffic *TrafficStat, context map[string]interface{}, verified map[string]int64) error {
	downloads := repo.downloadedCloudFiles(links.unlinked(files))
	ids, err := repo.localNotFoundChunks(repo.getChunks(downloads))
	if err != nil {
		return err
	}
	return repo.downloadSyncChunkIDs(ids, traffic, context, verified)
}

func (repo *Repo) downloadSyncChunkIDs(ids []string, traffic *TrafficStat, context map[string]interface{}, verified map[string]int64) error {
	stat, err := repo.downloadChunksPut(ids, context, nil, verified)
	if err != nil {
		return err
	}
	traffic.DownloadBytes += stat.CloudBytes
	traffic.DownloadChunkCount += len(ids)
	traffic.APIGet += len(ids) - stat.PeerCount
	traffic.PeerDownloadBytes += stat.PeerBytes
	traffic.PeerDownloadChunkCount += stat.PeerCount
	traffic.PeerFallbackCount += stat.PeerFallbackCount
	return nil
}

func (repo *Repo) downloadCloudChunksPut(chunkIDs []string, context map[string]interface{}) (stat *chunkDownloadStat, err error) {
	return repo.downloadChunksPut(chunkIDs, context, nil, nil)
}

// 仅核对清单未选中的旧版本时收集逐个下载明确返回的缺失 ID。其他分块仍须下载并校验，不能掩盖并发错误。
func (repo *Repo) downloadChunksPut(chunkIDs []string, context map[string]interface{}, notFound map[string]bool, verified map[string]int64) (stat *chunkDownloadStat, err error) {
	stat = &chunkDownloadStat{}
	if 1 > len(chunkIDs) {
		return
	}

	peerChunks := map[string]bool{}
	if nil != repo.chunkSource {
		if found, hasErr := repo.chunkSource.HasChunks(chunkIDs); nil == hasErr {
			peerChunks = found
		} else {
			logging.LogWarnf("query chunk source [%s] failed: %s", repo.chunkSource.Name(), hasErr)
		}
	}

	waitGroup := &sync.WaitGroup{}
	var downloadErr error
	downloadErrLock := sync.Mutex{}
	cloudConcurrentReqs := repo.cloud.GetConcurrentReqs()
	if cloudConcurrentReqs < 1 {
		cloudConcurrentReqs = 1
	}
	peerConcurrentReqs := 0
	if nil != repo.chunkSource {
		peerConcurrentReqs = repo.chunkSource.GetConcurrentReqs()
		if peerConcurrentReqs < 1 {
			peerConcurrentReqs = 1
		}
	}
	poolSize := cloudConcurrentReqs + peerConcurrentReqs
	if poolSize > len(chunkIDs) {
		poolSize = len(chunkIDs)
	}
	cloudSemaphore := make(chan struct{}, cloudConcurrentReqs)
	peerSemaphore := make(chan struct{}, peerConcurrentReqs)
	count := atomic.Int32{}
	cloudBytes := atomic.Int64{}
	cloudCount := atomic.Int32{}
	peerBytes := atomic.Int64{}
	peerCount := atomic.Int32{}
	peerFallbackCount := atomic.Int32{}
	total := len(chunkIDs)
	p, err := ants.NewPoolWithFunc(poolSize, func(arg interface{}) {
		defer waitGroup.Done()
		downloadErrLock.Lock()
		if nil != downloadErr {
			downloadErrLock.Unlock()
			return // 快速失败
		}
		downloadErrLock.Unlock()

		chunkID := arg.(string)
		count.Add(1)
		var length int64
		var downloaded downloadedObject
		var chunk *entity.Chunk
		var dccErr error
		if peerChunks[chunkID] {
			peerSemaphore <- struct{}{}
			length, chunk, dccErr = repo.downloadSourceChunk(chunkID)
			<-peerSemaphore
			if nil == dccErr {
				peerBytes.Add(length)
				peerCount.Add(1)
			} else {
				peerFallbackCount.Add(1)
				logging.LogWarnf("download chunk [%s] from source [%s] failed, falling back to cloud: %s",
					chunkID, repo.chunkSource.Name(), dccErr)
			}
		}
		if nil == chunk {
			cloudSemaphore <- struct{}{}
			cloudCount.Add(1)
			downloaded, chunk, dccErr = repo.downloadCloudChunk(chunkID, int(count.Load()), total, context)
			<-cloudSemaphore
			if nil == dccErr {
				cloudBytes.Add(int64(len(downloaded.decoded)))
			}
		}
		if nil != dccErr {
			downloadErrLock.Lock()
			if notFound != nil && errors.Is(dccErr, cloud.ErrCloudObjectNotFound) {
				notFound[chunkID] = true
			} else if nil == downloadErr {
				downloadErr = dccErr
			}
			downloadErrLock.Unlock()
			return
		}
		if pcErr := repo.store.putChunk(chunk, downloaded.encoded); nil != pcErr {
			downloadErrLock.Lock()
			if nil == downloadErr {
				downloadErr = pcErr
			}
			downloadErrLock.Unlock()
			return
		}
		// 直接从云端下载的分块已经核对过内容和 ID。局域网副本不能证明云端对象存在。
		if verified != nil && downloaded.encoded != nil {
			downloadErrLock.Lock()
			verified[chunkID] = int64(len(chunk.Data))
			downloadErrLock.Unlock()
		}
	})
	if nil != err {
		return
	}
	defer p.Release()

	eventbus.Publish(eventbus.EvtCloudBeforeDownloadChunks, context, total)
	for _, chunkID := range chunkIDs {
		waitGroup.Add(1)
		if err = p.Invoke(chunkID); nil != err {
			waitGroup.Done()
			logging.LogErrorf("invoke failed: %s", err)
			break
		}
	}
	waitGroup.Wait()
	if nil != err {
		return
	}
	stat.CloudBytes = cloudBytes.Load()
	stat.CloudCount = int(cloudCount.Load())
	stat.PeerBytes = peerBytes.Load()
	stat.PeerCount = int(peerCount.Load())
	stat.PeerFallbackCount = int(peerFallbackCount.Load())
	downloadErrLock.Lock()
	defer downloadErrLock.Unlock()
	if nil != downloadErr {
		err = downloadErr
		return
	}
	return
}

func (repo *Repo) downloadCloudFilesPut(fileIDs []string, check *legacyFileCheck, context map[string]interface{}) (stat *chunkDownloadStat, ret []*entity.File, err error) {
	stat = &chunkDownloadStat{}
	if 1 > len(fileIDs) {
		return
	}

	peerFiles := map[string]bool{}
	objectSource, hasObjectSource := repo.chunkSource.(ObjectSource)
	if hasObjectSource {
		if found, hasErr := objectSource.HasObjects(fileIDs); nil == hasErr {
			peerFiles = found
		} else {
			logging.LogWarnf("query object source [%s] failed: %s", objectSource.Name(), hasErr)
		}
	}

	retLock := &sync.Mutex{}
	waitGroup := &sync.WaitGroup{}
	var downloadErr error
	downloadErrLock := sync.Mutex{}
	cloudConcurrentReqs := repo.cloud.GetConcurrentReqs()
	if cloudConcurrentReqs < 1 {
		cloudConcurrentReqs = 1
	}
	peerConcurrentReqs := 0
	if hasObjectSource {
		peerConcurrentReqs = objectSource.GetConcurrentReqs()
		if peerConcurrentReqs < 1 {
			peerConcurrentReqs = 1
		}
	}
	poolSize := cloudConcurrentReqs + peerConcurrentReqs
	if poolSize > len(fileIDs) {
		poolSize = len(fileIDs)
	}
	cloudSemaphore := make(chan struct{}, cloudConcurrentReqs)
	peerSemaphore := make(chan struct{}, peerConcurrentReqs)
	count := atomic.Int32{}
	cloudBytes := atomic.Int64{}
	peerBytes := atomic.Int64{}
	peerCount := atomic.Int32{}
	peerFallbackCount := atomic.Int32{}
	total := len(fileIDs)
	p, err := ants.NewPoolWithFunc(poolSize, func(arg interface{}) {
		defer waitGroup.Done()
		downloadErrLock.Lock()
		if nil != downloadErr {
			downloadErrLock.Unlock()
			return // 快速失败
		}
		downloadErrLock.Unlock()

		fileID := arg.(string)
		count.Add(1)
		var length int64
		var downloaded downloadedObject
		var file *entity.File
		var dcfErr error
		if peerFiles[fileID] {
			peerSemaphore <- struct{}{}
			length, file, dcfErr = repo.downloadSourceFile(fileID)
			<-peerSemaphore
			if dcfErr == nil && check != nil && file.ContentID() != fileID {
				dcfErr = check.verify(file, false)
			}
			if nil == dcfErr {
				peerBytes.Add(length)
				peerCount.Add(1)
			} else {
				file = nil
				peerFallbackCount.Add(1)
				logging.LogWarnf("download file [%s] from source [%s] failed, falling back to cloud: %s",
					fileID, objectSource.Name(), dcfErr)
			}
		}
		fromCloud := file == nil
		var version string
		if fromCloud {
			cloudSemaphore <- struct{}{}
			downloaded, file, dcfErr = repo.downloadCloudFile(fileID, int(count.Load()), total, context)
			<-cloudSemaphore
			if nil == dcfErr {
				cloudBytes.Add(int64(len(downloaded.decoded)))
				version = file.ContentID()
				if version != fileID {
					dcfErr = check.verify(file, false)
				}
			}
		}
		if nil != dcfErr {
			downloadErrLock.Lock()
			if nil == downloadErr {
				downloadErr = dcfErr
			}
			downloadErrLock.Unlock()
			return
		}
		if pfErr := repo.store.putFile(file, downloaded.encoded); nil != pfErr {
			downloadErrLock.Lock()
			if nil == downloadErr {
				downloadErr = pfErr
			}
			downloadErrLock.Unlock()
			return
		}

		retLock.Lock()
		ret = append(ret, file)
		if fromCloud {
			if version != file.ID {
				if stat.CloudFileVersions == nil {
					stat.CloudFileVersions = make(map[string]syncObjectVersion)
				}
				stat.CloudFileVersions[file.ID] = repo.syncVersion(version, downloaded)
			}
		}
		retLock.Unlock()
	})
	if nil != err {
		return
	}

	eventbus.Publish(eventbus.EvtCloudBeforeDownloadFiles, context, total)
	for _, fileID := range fileIDs {
		waitGroup.Add(1)
		if err = p.Invoke(fileID); nil != err {
			waitGroup.Done()
			logging.LogErrorf("invoke failed: %s", err)
			break
		}
	}
	waitGroup.Wait()
	p.Release()
	if nil != err {
		return
	}
	stat.CloudBytes = cloudBytes.Load()
	stat.PeerBytes = peerBytes.Load()
	stat.PeerCount = int(peerCount.Load())
	stat.PeerFallbackCount = int(peerFallbackCount.Load())
	downloadErrLock.Lock()
	defer downloadErrLock.Unlock()
	if nil != downloadErr {
		err = downloadErr
		return
	}
	return
}

// 辅助索引和修复任务并发执行，各自完成网络请求后再合并统计。
func (trafficStat *TrafficStat) addMetadataTraffic(stats *TrafficStat) {
	trafficStat.m.Lock()
	trafficStat.DownloadFileCount += stats.DownloadFileCount
	trafficStat.DownloadBytes += stats.DownloadBytes
	trafficStat.UploadFileCount += stats.UploadFileCount
	trafficStat.UploadBytes += stats.UploadBytes
	trafficStat.APIGet += stats.APIGet
	trafficStat.APIPut += stats.APIPut
	trafficStat.m.Unlock()
}

const checkReportKey = "check/indexes-report"

// 旧报告只有缺少的对象名，新报告还提供缺失文件的有序分块，用来辨别同 ID 的旧版记录。
type cloudCheckReport struct {
	entity.CheckReport
	MissingFileChunks map[string][]string `json:"missingFileChunks,omitempty"`
	ConflictingFiles  []string            `json:"conflictingFiles,omitempty"`
}

var errUnconfirmedRepair = errors.New("file chunks do not match the cloud check report")

// 只缓存最近一个仓库的健康结果。读取或修复失败不占用下次重试机会，切换账号、工作空间和目录后重新检查。
type healthyReport struct {
	workspace, user, server, dir string
	checked                      time.Time
}

var lastHealthyReport atomic.Pointer[healthyReport]

func (repo *Repo) uploadCloudMissingObjects(shared *TrafficStat, context map[string]interface{}) {
	backend, ok := repo.cloud.(*cloud.SiYuan)
	if !ok {
		return
	}
	conf := repo.cloud.GetConf()
	if last := lastHealthyReport.Load(); last != nil && last.workspace == repo.Path && last.user == conf.UserID && last.server == conf.Server && last.dir == conf.Dir && time.Since(last.checked) < time.Hour {
		return
	}
	scope := &healthyReport{workspace: repo.Path, user: conf.UserID, server: conf.Server, dir: conf.Dir, checked: time.Now()}

	defer eventbus.Publish(eventbus.EvtCloudAfterFixObjects, context)

	original, version, _, err := backend.DownloadObjectIfChanged(checkReportKey, "")
	if nil != err {
		if errors.Is(err, cloud.ErrCloudObjectNotFound) {
			lastHealthyReport.Store(scope)
			return
		}

		logging.LogErrorf("download check report failed: %s", err)
		return
	}
	trafficStat := &TrafficStat{m: &sync.Mutex{}}
	defer shared.addMetadataTraffic(trafficStat)
	trafficStat.DownloadFileCount++
	trafficStat.DownloadBytes += int64(len(original))
	trafficStat.APIGet++

	data, err := util.DecodeCloudMetadata(original)
	if nil != err {
		logging.LogErrorf("decompress check report failed: %s", err)
		return
	}

	checkReport := &cloudCheckReport{}
	if err = gulu.JSON.UnmarshalJSON(data, checkReport); nil != err {
		logging.LogErrorf("unmarshal check report failed: %s", err)
		return
	}

	// 服务端把校验清单有分歧的旧文件单列，不能将它们视为已修复，也不能按普通缺失对象自动覆盖。
	conflicts := make(map[string]bool, len(checkReport.ConflictingFiles))
	for _, id := range checkReport.ConflictingFiles {
		if !util.IsValidID(id) {
			logging.LogWarnf("invalid conflicting file in cloud check report")
			return
		}
		conflicts[id[:2]+"/"+id[2:]] = true
	}
	if len(checkReport.MissingObjects) == 0 {
		if len(conflicts) == 0 {
			lastHealthyReport.Store(scope)
		} else {
			eventbus.Publish(eventbus.EvtCloudCorrupted)
		}
		return
	}

	var missingObjects []string
	stillMissingObjects := map[string]bool{}
	for _, missingObject := range checkReport.MissingObjects {
		if len(missingObject) != 41 || missingObject[2] != '/' || !util.IsValidID(missingObject[:2]+missingObject[3:]) {
			logging.LogWarnf("invalid missing object in cloud check report")
			return
		}
		if conflicts[missingObject] || stillMissingObjects[missingObject] {
			continue
		}
		stillMissingObjects[missingObject] = true

		absFilePath := filepath.Join(repo.Path, "objects", missingObject)
		if _, statErr := os.Stat(absFilePath); statErr != nil {
			logging.LogWarnf("cloud missing object [%s] not found: %s", missingObject, statErr)
			continue
		}
		missingObjects = append(missingObjects, missingObject)
	}
	if len(missingObjects) == 0 {
		eventbus.Publish(eventbus.EvtCloudCorrupted)
		return
	}
	if err = repo.checkCloudLease("before-repair-objects"); err != nil {
		logging.LogWarnf("skip cloud repair after lease change: %s", err)
		return
	}
	before := len(stillMissingObjects)
	if err = repo.repairCloudObjects(missingObjects, stillMissingObjects, checkReport.MissingFileChunks, trafficStat, context); err != nil {
		logging.LogWarnf("upload cloud missing objects failed: %s", err)
		return
	}

	if before == len(stillMissingObjects) {
		eventbus.Publish(eventbus.EvtCloudCorrupted)
		return
	}
	for id := range checkReport.MissingFileChunks {
		if !util.IsValidID(id) || !stillMissingObjects[id[:2]+"/"+id[2:]] {
			delete(checkReport.MissingFileChunks, id)
		}
	}
	checkReport.FixCount++
	checkReport.MissingObjects = nil
	for missingObject := range stillMissingObjects {
		checkReport.MissingObjects = append(checkReport.MissingObjects, missingObject)
		logging.LogWarnf("cloud still missing object [%s]", missingObject)
	}

	if len(checkReport.MissingObjects) > 0 || len(conflicts) > 0 {
		eventbus.Publish(eventbus.EvtCloudCorrupted)
		logging.LogWarnf("cloud still missing objects [%d], conflicting files [%d]", len(checkReport.MissingObjects), len(conflicts))
	}

	data, err = gulu.JSON.MarshalJSON(checkReport)
	if nil != err {
		logging.LogErrorf("marshal check report failed: %s", err)
		return
	}

	data = repo.store.compressEncoder.EncodeAll(data, nil)

	if err = repo.writeCloudCheckReport(backend, original, version, data, trafficStat); err != nil {
		logging.LogWarnf("update cloud check report failed: %s", err)
		return
	}
	if len(checkReport.MissingObjects) == 0 && len(conflicts) == 0 {
		lastHealthyReport.Store(scope)
		logging.LogInfof("cloud missing objects fixed")
	}

	// 云端确认后再更新本机报告副本。本地写入失败不能撤销已经完成的云端修复。
	absPath := filepath.Join(repo.Path, checkReportKey)
	if err = os.MkdirAll(filepath.Dir(absPath), 0755); err == nil {
		err = gulu.File.WriteFileSafer(absPath, data, 0644)
	}
	if err != nil {
		logging.LogWarnf("write local check report failed: %s", err)
	}
}

// 修复可能耗时较长。若报告已被替换或删除，保留最新状态，等待下一轮检查。
func (repo *Repo) writeCloudCheckReport(backend versionedIndexWriter, original []byte, version string, data []byte, stats *TrafficStat) error {
	if err := repo.confirmCloudMetadata(checkReportKey, original, version, stats); err != nil {
		return err
	}
	if err := repo.checkCloudLease("before-repair-report"); err != nil {
		return err
	}
	length, version, err := backend.UploadBytesWithVersion(checkReportKey, data, true)
	if err != nil {
		return err
	}
	stats.UploadFileCount++
	stats.UploadBytes += length
	stats.APIPut++
	if length != int64(len(data)) {
		return cloud.ErrCloudCheckFailed
	}
	return repo.confirmCloudMetadata(checkReportKey, data, version, stats)
}

// 即使某个上传失败，也必须在释放同步锁和改写校验报告前等所有已发起的请求退出。
func (repo *Repo) repairCloudObjects(objects []string, missing map[string]bool, fileChunks map[string][]string, traffic *TrafficStat, context map[string]interface{}) error {
	var uploads errgroup.Group
	uploads.SetLimit(max(1, repo.cloud.GetConcurrentReqs()))
	var failed atomic.Bool
	var count atomic.Int32
	receipts := make([]syncUploadReceipt, len(objects))
	metadata := &TrafficStat{}
	defer traffic.addMetadataTraffic(metadata)
	checks := &repairFileChecks{chunks: fileChunks, conflicts: sync.OnceValues(func() (map[string]bool, error) {
		return repo.conflictingLegacyWrites(fileChunks, nil, true, metadata, context)
	})}
	for i, name := range objects {
		uploads.Go(func() error {
			if failed.Load() {
				return nil
			}
			eventbus.Publish(eventbus.EvtCloudBeforeFixObjects, context, int(count.Add(1)), len(objects))
			id := strings.Replace(name, "/", "", 1)
			key, err := objectKey(id)
			if err != nil || key != "objects/"+name {
				failed.Store(true)
				return errInvalidObjectID
			}
			length, err := repo.uploadCheckedObject(id, nil, checks, &receipts[i])
			if errors.Is(err, errUnconfirmedRepair) {
				// 其他设备可能持有正确的版本。保留待修复项，继续补传其余可验证对象。
				logging.LogWarnf("skip unverified repair of file [%s]", id)
				return nil
			}
			if err != nil {
				failed.Store(true)
				return fmt.Errorf("upload missing object [%s]: %w", key, err)
			}
			traffic.m.Lock()
			delete(missing, name)
			traffic.UploadBytes += length
			traffic.UploadFileCount++
			traffic.APIPut++
			traffic.m.Unlock()
			return nil
		})
	}
	if err := uploads.Wait(); err != nil {
		return err
	}
	return repo.confirmSyncUploads(receipts, metadata)
}

func newCloudCheckIndex(id string, files []*entity.File) *entity.CheckIndex {
	check := &entity.CheckIndex{ID: util.RandHash(), IndexID: id, Files: make([]*entity.CheckIndexFile, 0, len(files))}
	for _, file := range files {
		check.Files = append(check.Files, &entity.CheckIndexFile{ID: file.ID, Chunks: file.Chunks})
	}
	return check
}

func (repo *Repo) updateCloudCheckIndex(checkIndex *entity.CheckIndex, traffic *TrafficStat, context map[string]interface{}) (err error) {
	if _, ok := repo.cloud.(*cloud.SiYuan); !ok {
		// S3/WebDAV 不上传校验索引 S3/WebDAV data sync no longer uploads check index https://github.com/siyuan-note/siyuan/issues/10180
		return
	}

	eventbus.Publish(eventbus.EvtCloudBeforeUploadCheckIndex, context)

	data, marshalErr := gulu.JSON.MarshalIndentJSON(checkIndex, "", "\t")
	if nil != marshalErr {
		logging.LogErrorf("marshal check index failed: %s", marshalErr)
		err = marshalErr
		return
	}

	data = repo.store.compressEncoder.EncodeAll(data, nil)

	dir := filepath.Join(repo.Path, "check", "indexes")
	if err = os.MkdirAll(dir, 0755); nil != err {
		return
	}

	if err = gulu.File.WriteFileSafer(filepath.Join(dir, checkIndex.ID), data, 0644); nil != err {
		logging.LogErrorf("write check index failed: %s", err)
		return
	}

	return repo.uploadMetadata("check/indexes/"+checkIndex.ID, data, traffic, nil)
}

// 只在主引用已确认、历史写入未完成时落盘。按同步来源隔离，正常同步不增加云端请求。
func (repo *Repo) pendingHistoryPath() string {
	return filepath.Join(repo.Path, "sync-history-pending-"+util.Hash([]byte(repo.syncSource)))
}

func (repo *Repo) pendingHistory() (string, error) {
	data, err := os.ReadFile(repo.pendingHistoryPath())
	if os.IsNotExist(err) {
		return "", nil
	}
	if err != nil {
		return "", err
	}
	if !util.IsValidID(string(data)) {
		// 本地重试标记不是快照数据，不能让损坏的标记永久阻断同步。
		logging.LogWarnf("ignore invalid pending sync history marker")
		return "", nil
	}
	return string(data), nil
}

func (repo *Repo) savePendingHistory(id string) error {
	return gulu.File.WriteFileSafer(repo.pendingHistoryPath(), []byte(id), 0600)
}

func (repo *Repo) updateCloudIndexesV2(latest *entity.Index, traffic *TrafficStat, context map[string]interface{}) (err error) {
	eventbus.Publish(eventbus.EvtCloudBeforeUploadIndexes, context)

	indexes := &cloud.Indexes{}
	var prior cloudHistoryVersion
	fetch := func(_ string) ([]byte, error) {
		traffic.APIGet++
		data, version, getErr := repo.readCloudHistory()
		prior = version
		return data, getErr
	}
	downloadBytes, err := readCloudIndexData(cloudHistoryKey, fetch, func(data []byte) error {
		parsed, parseErr := cloud.DecodeIndexes(data)
		if parseErr != nil {
			return parseErr
		}
		indexes = parsed
		return nil
	})
	traffic.DownloadBytes += downloadBytes
	traffic.DownloadFileCount++
	if nil != err {
		if !errors.Is(err, cloud.ErrCloudObjectNotFound) {
			return
		}
		err = nil
	}
	if 0 < len(indexes.Indexes) {
		// Deduplication when uploading cloud snapshot indexes https://github.com/siyuan-note/siyuan/issues/8424
		found := false
		tmp := &cloud.Indexes{}
		added := map[string]bool{}
		for _, index := range indexes.Indexes {
			if index.ID == latest.ID {
				found = true
			}

			if !added[index.ID] {
				tmp.Indexes = append(tmp.Indexes, index)
				added[index.ID] = true
			}
		}
		if found {
			return
		}
		indexes = tmp
	}

	indexes.Indexes = append([]*cloud.Index{
		{
			ID:         latest.ID,
			SystemID:   latest.SystemID,
			SystemName: latest.SystemName,
			SystemOS:   latest.SystemOS,
		},
	}, indexes.Indexes...)
	return repo.writeCloudHistory(indexes, prior, traffic)
}

type versionedIndexWriter interface {
	conditionalCloudReader
	UploadBytesWithVersion(key string, data []byte, overwrite bool) (int64, string, error)
}

// 新索引和分块清单必须可读后才能发布引用。只有本次写入返回的强版本可用于条件回读。
// 若存储不支持条件回读或没有返回版本，直接比对字节。零字节表示同名对象已存在，此时不能使用上传版本。
func (repo *Repo) uploadMetadata(key string, encoded []byte, traffic *TrafficStat, existingIndex *entity.Index) error {
	return repo.writeMetadata(key, encoded, traffic, existingIndex, false)
}

func (repo *Repo) writeMetadata(key string, encoded []byte, traffic *TrafficStat, existingIndex *entity.Index, overwrite bool) error {
	writer, versioned := repo.cloud.(versionedIndexWriter)
	var length int64
	var tag string
	var err error
	if versioned {
		length, tag, err = writer.UploadBytesWithVersion(key, encoded, overwrite)
	} else {
		length, err = repo.cloud.UploadBytes(key, encoded, overwrite)
	}
	if err != nil {
		return err
	}
	traffic.UploadFileCount++
	traffic.UploadBytes += length
	traffic.APIPut++
	if _, local := repo.cloud.(*cloud.Local); local && length > 0 {
		// 本地文件夹已将传入的字节刷盘，只有复用同名文件时才需要额外回读。
		return nil
	}
	if length == 0 && existingIndex != nil {
		// 中断后重试可能重新生成校验清单。同一快照允许备注和清单 ID 不同，但必须引用相同的文件。
		return repo.checkUploadedIndex(existingIndex, traffic)
	}
	if length == 0 {
		tag = ""
	}
	return repo.confirmCloudMetadata(key, encoded, tag, traffic)
}

func (repo *Repo) confirmCloudMetadata(key string, encoded []byte, tag string, traffic *TrafficStat) error {
	traffic.APIGet++
	var data []byte
	var err error
	if reader, ok := repo.cloud.(conditionalCloudReader); ok && strongMetadataETag(tag) != "" {
		var current string
		var unchanged bool
		data, current, unchanged, err = reader.DownloadObjectIfChanged(key, tag)
		if err == nil && unchanged {
			if current != tag {
				return cloud.ErrCloudCheckFailed
			}
			return nil
		}
	} else {
		data, err = repo.cloud.DownloadObject(key)
	}
	if err != nil {
		return fmt.Errorf("%w: confirm cloud metadata %s: %w", cloud.ErrCloudCheckFailed, key, err)
	}
	traffic.DownloadBytes += int64(len(data))
	if !bytes.Equal(data, encoded) {
		return fmt.Errorf("%w: cloud metadata readback mismatch %s", cloud.ErrCloudCheckFailed, key)
	}
	return nil
}

// 同步和备份均上传已验证的快照字节，不在发布时重新打开可能被改写的文件。
func (repo *Repo) uploadIndex(index *entity.Index, encoded []byte, traffic *TrafficStat, context map[string]interface{}) error {
	eventbus.Publish(eventbus.EvtCloudBeforeUploadIndex, context, index.ID)
	return repo.uploadMetadata("indexes/"+index.ID, encoded, traffic, index)
}

func (repo *Repo) checkUploadedIndex(index *entity.Index, traffic *TrafficStat) error {
	n, existing, err := repo.downloadCloudIndex(index.ID, nil)
	if err != nil {
		return fmt.Errorf("%w: read uploaded index %s: %w", cloud.ErrCloudCheckFailed, index.ID, err)
	}
	if !sameSyncManifest(index, existing) {
		return fmt.Errorf("%w: inconsistent uploaded index %s", cloud.ErrCloudCheckFailed, index.ID)
	}
	traffic.DownloadBytes += n
	traffic.APIGet++
	return nil
}

// 修复时只接受内容 ID 匹配的对象，或与校验报告分块完全一致的旧版文件记录。
func (repo *Repo) uploadCheckedObject(id string, expected *entity.File, checks *repairFileChecks, receipt *syncUploadReceipt) (int64, error) {
	key, err := objectKey(id)
	if err != nil {
		return 0, err
	}
	encoded, err := os.ReadFile(filepath.Join(repo.store.Path, key))
	if err != nil {
		return 0, err
	}
	data, err := repo.store.decodeData(encoded)
	if err != nil {
		return 0, err
	}
	if checks != nil && checks.chunks[id] == nil && util.Hash(data) == id {
		return repo.uploadEncodedObject(id, encoded, nil, receipt)
	}
	actual, err := decodeCloudFile(id, data)
	if err != nil {
		return 0, fmt.Errorf("%w: invalid snapshot object [%s]: %w", ErrInconsistentIndexedFile, id, err)
	}
	if expected != nil {
		// 缓存中的版本和磁盘记录可能不一致。旧 ID 也必须逐项匹配本次快照中的文件。
		if actual.Updated != expected.Updated || !equalSyncFileVersion(actual, expected) {
			return 0, fmt.Errorf("%w: snapshot file mismatch [%s]", ErrInconsistentIndexedFile, id)
		}
		// 回执可能保留到整批上传结束，复用已有记录，避免长期持有反序列化时生成的第二份分块列表。
		actual = expected
	} else {
		legacy := actual.ContentID() != id
		if actual.Path == "" || actual.Size < 0 || len(actual.Chunks) == 0 || legacy && entity.NewFile(actual.Path, actual.Size, actual.Updated).ID != id {
			return 0, fmt.Errorf("%w: invalid repair file [%s]", ErrInconsistentIndexedFile, id)
		}
		if reported := checks.chunks[id]; (legacy || reported != nil) && !slices.Equal(actual.Chunks, reported) {
			return 0, errUnconfirmedRepair
		}
		if legacy {
			conflicts, err := checks.conflicts()
			if err != nil {
				return 0, err
			}
			if conflicts[id] {
				return 0, errUnconfirmedRepair
			}
		}
	}
	return repo.uploadEncodedObject(id, encoded, actual, receipt)
}

func (repo *Repo) uploadFiles(upsertFiles []*entity.File, receipts []syncUploadReceipt, context map[string]interface{}) (uploadBytes int64, err error) {
	if 1 > len(upsertFiles) {
		return
	}

	waitGroup := &sync.WaitGroup{}
	var uploadErr error
	uploadErrLock := sync.Mutex{}
	uploadBytesAtomic := atomic.Int64{}
	poolSize := repo.cloud.GetConcurrentReqs()
	if poolSize > len(upsertFiles) {
		poolSize = len(upsertFiles)
	}
	var count atomic.Int32
	total := len(upsertFiles)
	p, err := ants.NewPoolWithFunc(poolSize, func(arg interface{}) {
		defer waitGroup.Done()
		uploadErrLock.Lock()
		if nil != uploadErr {
			uploadErrLock.Unlock()
			return // 快速失败
		}
		uploadErrLock.Unlock()

		eventbus.Publish(eventbus.EvtCloudBeforeUploadFile, context, int(count.Add(1)), total)
		i := arg.(int)
		file := upsertFiles[i]
		length, uoErr := repo.uploadCheckedObject(file.ID, file, nil, &receipts[i])
		if nil != uoErr {
			uploadErrLock.Lock()
			if nil == uploadErr {
				uploadErr = uoErr
			}
			uploadErrLock.Unlock()
			return
		}
		uploadBytesAtomic.Add(length)
	})
	if nil != err {
		return
	}

	eventbus.Publish(eventbus.EvtCloudBeforeUploadFiles, context, total)
	for i := range upsertFiles {
		waitGroup.Add(1)
		if err = p.Invoke(i); nil != err {
			waitGroup.Done()
			logging.LogErrorf("invoke failed: %s", err)
			break
		}
	}
	waitGroup.Wait()
	p.Release()
	uploadBytes = uploadBytesAtomic.Load()
	if nil != err {
		return
	}
	uploadErrLock.Lock()
	err = uploadErr
	uploadErrLock.Unlock()
	return
}

func (repo *Repo) uploadChunks(upsertChunkIDs []string, verified map[string]int64, receipts []syncUploadReceipt, context map[string]interface{}) (uploadBytes int64, err error) {
	if 1 > len(upsertChunkIDs) {
		return
	}

	waitGroup := &sync.WaitGroup{}
	var uploadErr error
	uploadErrLock := sync.Mutex{}
	uploadBytesAtomic := atomic.Int64{}
	// 核验期间同时持有分块和编码数据，限制大分块并发时的内存峰值。
	poolSize := min(repo.cloud.GetConcurrentReqs(), len(upsertChunkIDs), 8)
	var count atomic.Int32
	total := len(upsertChunkIDs)
	p, err := ants.NewPoolWithFunc(poolSize, func(arg interface{}) {
		defer waitGroup.Done()
		uploadErrLock.Lock()
		if nil != uploadErr {
			uploadErrLock.Unlock()
			return // 快速失败
		}
		uploadErrLock.Unlock()

		i := arg.(int)
		upsertChunkID := upsertChunkIDs[i]
		eventbus.Publish(eventbus.EvtCloudBeforeUploadChunk, context, int(count.Add(1)), total)
		chunk, encoded, uoErr := repo.store.readChunk(upsertChunkID)
		var length int64
		if uoErr == nil {
			uploadErrLock.Lock()
			verified[upsertChunkID] = int64(len(chunk.Data))
			uploadErrLock.Unlock()
			length, uoErr = repo.uploadEncodedObject(upsertChunkID, encoded, nil, &receipts[i])
		}
		if nil != uoErr {
			uploadErrLock.Lock()
			if nil == uploadErr {
				uploadErr = uoErr
			}
			uploadErrLock.Unlock()
			return
		}
		uploadBytesAtomic.Add(length)
	})
	if nil != err {
		return
	}

	eventbus.Publish(eventbus.EvtCloudBeforeUploadChunks, context, total)
	for i := range upsertChunkIDs {
		waitGroup.Add(1)
		if err = p.Invoke(i); nil != err {
			waitGroup.Done()
			logging.LogErrorf("invoke failed: %s", err)
			break
		}
	}
	waitGroup.Wait()
	p.Release()
	uploadBytes = uploadBytesAtomic.Load()
	if nil != err {
		return
	}
	uploadErrLock.Lock()
	err = uploadErr
	uploadErrLock.Unlock()
	return
}

func (repo *Repo) localNotFoundChunks(chunkIDs []string) (ret []string, err error) {
	for _, chunkID := range chunkIDs {
		if _, getChunkErr := repo.store.Stat(chunkID); nil != getChunkErr {
			if isNoSuchFileOrDirErr(getChunkErr) {
				ret = append(ret, chunkID)
				continue
			}
			err = getChunkErr
			return
		}
	}
	ret = gulu.Str.RemoveDuplicatedElem(ret)
	return
}

func (repo *Repo) localNotFoundFiles(fileIDs []string) (ret []string, err error) {
	for _, fileID := range fileIDs {
		if _, getFileErr := repo.store.Stat(fileID); nil != getFileErr {
			if isNoSuchFileOrDirErr(getFileErr) {
				ret = append(ret, fileID)
				continue
			}
			err = getFileErr
			return
		}
	}
	ret = gulu.Str.RemoveDuplicatedElem(ret)
	return
}

func (repo *Repo) getChunks(files []*entity.File) (chunkIDs []string) {
	if len(files) == 0 {
		return nil
	}
	seen := make(map[string]struct{}, len(files))
	chunkIDs = make([]string, 0, len(files))
	for _, file := range files {
		for _, id := range file.Chunks {
			if _, ok := seen[id]; !ok {
				seen[id] = struct{}{}
				chunkIDs = append(chunkIDs, id)
			}
		}
	}
	return
}

func (repo *Repo) localUpsertFiles(latest *entity.Index, cloudLatest *entity.Index) (ret []*entity.File, err error) {
	files := map[string]bool{}
	for _, file := range latest.Files {
		files[file] = true
	}

	for _, cloudFileID := range cloudLatest.Files {
		delete(files, cloudFileID)
	}

	for fileID := range files {
		file, getErr := repo.store.GetFile(fileID)
		if nil != getErr {
			logging.LogErrorf("get file [%s] failed: %s", fileID, getErr)
			return nil, getErr
		}
		if nil == file {
			logging.LogErrorf("file [%s] not found", fileID)
			return nil, ErrNotFoundObject
		}

		ret = append(ret, file)
	}
	return
}

func (repo *Repo) UpdateLatestSync(index *entity.Index) (err error) {
	defer func() {
		// 按需下载还需保存延期清单，待整批状态落盘并关闭日志后再清理。
		if err == nil && (repo.assetDownloads == nil || !repo.assetDownloads.state.Pending.writesFiles()) {
			repo.clearCheckoutLog()
		}
	}()
	refs := filepath.Join(repo.Path, "refs")
	name := filepath.Join(refs, "latest-sync")
	if current, readErr := os.ReadFile(name); readErr == nil && string(current) == index.ID {
		return nil
	}
	err = os.MkdirAll(refs, 0755)
	if nil != err {
		return
	}
	err = gulu.File.WriteFileSafer(name, []byte(index.ID), 0644)
	if nil != err {
		return
	}
	logging.LogInfof("updated latest sync [%s]", index.String())
	return
}

func (repo *Repo) uploadCloud(context map[string]interface{},
	latest, cloudLatest *entity.Index, cloudFiles []*entity.File, trafficStat *TrafficStat, links syncLinkView) (*entity.Index, error) {
	upserts, err := repo.localUpsertFiles(latest, cloudLatest)
	if err != nil {
		return nil, err
	}
	upserts = links.unlinked(upserts)
	replacements := map[string]*entity.File{}
	if err = repo.uploadSyncObjects(upserts, trafficStat, context, syncUploadOptions{cloudFiles: cloudFiles, replacements: replacements, initial: cloudLatest.ID == ""}); err != nil {
		return nil, err
	}
	if len(replacements) != 0 {
		latest = reuseCloudFileVersions(latest, cloudLatest, replacements)
		if err = repo.UpdateLatest(latest); err != nil {
			return nil, err
		}
	}
	return latest, nil
}

type syncUploadOptions struct {
	existing       *entity.Index
	initial        bool
	legacyCreates  []string
	verifiedChunks map[string]int64
	cloudFiles     []*entity.File
	replacements   map[string]*entity.File
	backup         bool
	checkAll       bool
}

func (repo *Repo) uploadSyncObjects(upserts []*entity.File, trafficStat *TrafficStat, context map[string]interface{}, options syncUploadOptions) error {
	replacements := options.replacements
	if len(upserts) == 0 {
		return nil
	}
	chunkIDs := repo.getChunks(upserts)
	for _, id := range chunkIDs {
		if !util.IsValidID(id) {
			return errInvalidObjectID
		}
	}
	objectIDs := make([]string, 0, len(upserts)+len(chunkIDs))
	objectIDs = append(objectIDs, chunkIDs...)
	files := make([]*entity.File, len(upserts))
	var checks errgroup.Group
	var mu sync.Mutex
	var historical []*entity.File
	var legacy s3LegacyVerification
	var creates map[string][]string
	official := repo.isCloudSiYuan()
	bindTimestamp := !official && (options.existing == nil || options.backup)
	checks.SetLimit(max(1, repo.cloud.GetConcurrentReqs()))
	check := repo.newLegacyFileCheck(options.existing, false)
	defer check.addTraffic(trafficStat)
	for i, file := range upserts {
		version := file.ContentID()
		if file.ID == version {
			objectIDs = append(objectIDs, file.ID)
			continue
		}
		trafficStat.hasLegacyFiles = true
		// 仅复用本次持锁期间已核对的完整版本。历史同名记录、变更后的版本和缺失记录仍走原校验。
		if proof := trafficStat.s3Legacy; proof != nil && proof.manual {
			// 没有版本摘要的同一快照等遇到旧文件再批查，全是内容 ID 的快照无需多扫描一次。
			if proof.repairMissing && proof.versions == nil {
				if err := repo.verifyLegacySyncFiles(upserts[i:], nil, trafficStat, context, nil, options.existing, nil); err != nil {
					return err
				}
			}
			if proof.versions[file.ID].Content == version {
				continue
			}
			if proof.missing[file.ID] && options.existing != nil && len(options.existing.FileVersionsMAC) > 0 {
				// 仅当快照摘要已核实待补写的确切版本时复用缺失结果。无摘要的旧快照仍须独立复读，
				// 防止服务端短暂误报缺失并忽略条件创建时覆盖同名历史对象。
				files[i] = file
				continue
			}
		}
		trafficStat.APIGet++
		checks.Go(func() error {
			remote, record, n, err := repo.readLegacyFileVersion(file.ID)
			mu.Lock()
			trafficStat.DownloadBytes += n
			mu.Unlock()
			if err != nil {
				return err
			}
			if err = check.verify(file, remote == nil); err != nil {
				return err
			}
			if remote == nil {
				files[i] = file
				if official {
					mu.Lock()
					if creates == nil {
						creates = make(map[string][]string)
					}
					creates[file.ID] = file.Chunks
					mu.Unlock()
				}
			} else if same := equalSyncFileVersion(file, remote); !same || (bindTimestamp && file.Updated != remote.Updated) {
				// 旧 ID 只区分秒，快照摘要包含毫秒。单向上传仅允许为内容完全相同的时间差异换用内容 ID。
				if replacements == nil || (options.checkAll && !same) || !isLegacySyncConflict(file, remote) || repo.deferredVersion(file) {
					return fmt.Errorf("%w [%s]", ErrCloudHistoryMismatch, file.ID)
				}
				mu.Lock()
				if historical == nil {
					historical = make([]*entity.File, len(upserts))
				}
				historical[i] = remote
				mu.Unlock()
			} else if trafficStat.s3Legacy != nil && record.Size > 0 {
				mu.Lock()
				legacy.remember(file.ID, record)
				mu.Unlock()
			}
			return nil
		})
	}
	if err := checks.Wait(); err != nil {
		return err
	}
	for id, record := range legacy.versions {
		trafficStat.s3Legacy.remember(id, record)
	}
	if len(creates) > 0 {
		readHead := options.backup || options.existing == nil && !options.initial
		conflicts, err := repo.conflictingLegacyWrites(creates, options.existing, readHead, trafficStat, context)
		if err != nil {
			return err
		}
		for id := range conflicts {
			return fmt.Errorf("%w: inconsistent retained snapshot for file %s", ErrCloudHistoryMismatch, id)
		}
	}
	// 保留当前和历史快照的原对象，仅为新上传版本换用内容 ID。
	for i, remote := range historical {
		if remote == nil {
			continue
		}
		local := upserts[i]
		if err := repo.verifyLegacyPair(local, remote, context, nil); err != nil {
			return err
		}
		promoted := *local
		if err := repo.putRecoveredFile(&promoted); err != nil {
			return err
		}
		replacements[local.ID] = &promoted
		objectIDs = append(objectIDs, promoted.ID)
	}
	// 旧记录的 ID 不含内容。GET 误报缺失时，不能用新版本覆盖旧快照依赖的同名记录。
	if _, ok := repo.cloud.(cloud.SyncObjectLookup); ok {
		for _, file := range files {
			if file != nil {
				options.legacyCreates = append(options.legacyCreates, file.ID)
			}
		}
		objectIDs = append(objectIDs, options.legacyCreates...)
	}
	verified := make(map[string]int64, len(chunkIDs))
	options.verifiedChunks = verified
	missing, err := repo.missingSyncObjects(objectIDs, chunkIDs, trafficStat, options, context)
	if err != nil {
		return err
	}
	// 首次同步时可能只有备份，直接备份时也可能没有读过主引用。不能依赖同名对象探测来发现仓库密钥不一致。
	if (repo.isCloudS3() || repo.isCloudWebDAV()) && len(missing) > 0 {
		if options.initial {
			err = repo.checkTaggedSyncSources("", false, trafficStat, context)
		} else if options.backup {
			err = repo.checkSyncWriteSource(trafficStat, context, false)
		}
		if err != nil {
			return err
		}
	}
	for i, file := range upserts {
		if replacement := replacements[file.ID]; replacement != nil {
			file = replacement
		}
		if missing[file.ID] {
			files[i] = file
		}
	}
	chunkIDs = slices.DeleteFunc(chunkIDs, func(id string) bool { return !missing[id] })
	var checkSizes []*entity.File
	for i, file := range upserts {
		if !slices.ContainsFunc(file.Chunks, func(id string) bool { return missing[id] }) {
			// 所有分块都复用时也校验文件总长度，沿用解码结果，避免再次读盘。
			// 旧版官方云只返回缺失清单，此时只核对本次新增且非按需下载的文件。
			unverified := slices.ContainsFunc(file.Chunks, func(id string) bool {
				_, ok := verified[id]
				return !ok
			})
			if !unverified || (files[i] != nil && !repo.deferredVersion(file)) {
				if err := repo.checkFileChunkSizes(file, verified); err != nil {
					return err
				}
			}
			continue
		}
		if repo.assetDownloads != nil || options.backup {
			if err := repo.fetchMissingFileChunks(file, context); err != nil {
				return err
			}
		}
		checkSizes = append(checkSizes, file)
	}

	files = slices.DeleteFunc(files, func(file *entity.File) bool { return file == nil })
	receipts := make([]syncUploadReceipt, len(chunkIDs)+len(files))
	var chunkBytes, fileBytes int64
	_, local := repo.cloud.(*cloud.Local)
	if len(chunkIDs) > 0 && len(files) > 0 && len(chunkIDs)+len(files) <= repo.cloud.GetConcurrentReqs() &&
		(local || repo.isCloudS3() || repo.isCloudWebDAV()) {
		// 小批量对象共用并发额度；必须等两类对象都写完才发布快照。
		var uploads errgroup.Group
		uploads.Go(func() error {
			var err error
			chunkBytes, err = repo.uploadChunks(chunkIDs, verified, receipts[:len(chunkIDs)], context)
			return err
		})
		uploads.Go(func() error {
			var err error
			fileBytes, err = repo.uploadFiles(files, receipts[len(chunkIDs):], context)
			return err
		})
		if err := uploads.Wait(); err != nil {
			return err
		}
	} else {
		if chunkBytes, err = repo.uploadChunks(chunkIDs, verified, receipts[:len(chunkIDs)], context); err != nil {
			return err
		}
		if fileBytes, err = repo.uploadFiles(files, receipts[len(chunkIDs):], context); err != nil {
			return err
		}
	}
	for _, file := range checkSizes {
		if err = repo.checkFileChunkSizes(file, verified); err != nil {
			return err
		}
	}
	trafficStat.UploadChunkCount += len(chunkIDs)
	trafficStat.UploadFileCount += len(files)
	trafficStat.UploadBytes += chunkBytes + fileBytes
	trafficStat.APIPut += len(chunkIDs) + len(files)
	return repo.confirmSyncUploads(receipts, trafficStat)
}

const syncObjectBatchSize = 16000

func (repo *Repo) missingSyncObjects(ids, chunks []string, trafficStat *TrafficStat, options syncUploadOptions, context map[string]interface{}) (map[string]bool, error) {
	if len(ids) == 0 {
		return nil, nil
	}
	if _, local := repo.cloud.(*cloud.Local); local {
		return repo.checkStoredSyncObjects(ids, len(chunks), nil, options.verifiedChunks, trafficStat, context)
	}
	if backend, ok := repo.cloud.(cloud.SyncObjectLookup); ok {
		if trafficStat.s3Legacy != nil && trafficStat.s3Legacy.manual {
			start, reads, bytes := time.Now(), trafficStat.APIGet, trafficStat.DownloadBytes
			defer func() {
				logging.LogInfof("S3 sync object verification [objects=%d, chunks=%d, reused=%d, prefetched=%d, requests=%d, downloaded=%d, cost=%s]",
					len(ids), len(chunks), trafficStat.s3Legacy.reusedObjects, trafficStat.s3Legacy.prefetchedObjects, trafficStat.APIGet-reads, trafficStat.DownloadBytes-bytes, time.Since(start))
			}()
			eventbus.Publish(eventbus.EvtCloudBeforeFixObjects, context, 0, len(ids))
		}
		objects, err := repo.lookupPendingObjects(backend, ids, trafficStat)
		if err != nil {
			return nil, err
		}
		for _, id := range options.legacyCreates {
			if _, found := objects[id]; found {
				return nil, ErrCloudSyncChanged
			}
		}
		return repo.checkStoredSyncObjects(ids, len(chunks), objects, options.verifiedChunks, trafficStat, context)
	}
	if backend, ok := repo.cloud.(cloud.SyncObjectSizes); ok {
		sizes, requests := backend.GetSyncObjectSizes(ids)
		trafficStat.APIGet += requests
		objects := make(map[string]cloud.SyncObjectStat, len(sizes))
		for id, size := range sizes {
			objects[id] = cloud.SyncObjectStat{Size: size}
		}
		return repo.checkStoredSyncObjects(ids, len(chunks), objects, options.verifiedChunks, trafficStat, context)
	}

	missing := make(map[string]bool, len(ids))
	if backend, ok := repo.cloud.(*cloud.SiYuan); ok {
		chunkCount := len(chunks)
		if !options.backup && !options.checkAll {
			// 官方云普通新对象直接上传，只批量查询原计划复用的分块。快照清单不能证明分块仍在。
			for _, id := range ids {
				missing[id] = true
			}
			var shared []string
			for _, file := range options.cloudFiles {
				for _, id := range file.Chunks {
					if missing[id] {
						shared = append(shared, id)
						delete(missing, id)
					}
				}
			}
			if len(shared) == 0 {
				return missing, nil
			}
			ids = shared
			chunkCount = len(shared)
		}
		// 限制单次请求和响应的大小。按服务端每组 1000 个对象、最多 4 组并行对齐，不在客户端叠加并发。
		// 分块排在文件之前，一批可能横跨两类对象。全部批次核对完毕前不上传。
		for batch := range slices.Chunk(ids, syncObjectBatchSize) {
			if canceled := repo.checkoutCanceled(); canceled != nil {
				return nil, canceled
			}
			absent, stats, err := backend.GetChunkStats(batch)
			trafficStat.APIGet++
			if err != nil {
				return nil, err
			}
			if canceled := repo.checkoutCanceled(); canceled != nil {
				return nil, canceled
			}
			n := min(chunkCount, len(batch))
			chunkCount -= n
			if len(stats) > 0 {
				checked, err := repo.checkStoredSyncObjects(batch, n, stats, options.verifiedChunks, trafficStat, context)
				if err != nil {
					return nil, err
				}
				maps.Copy(missing, checked)
			} else {
				for _, id := range absent {
					missing[id] = true
				}
			}
		}
		return missing, nil
	}
	missingIDs, err := repo.cloud.GetChunks(ids)
	if canceled := repo.checkoutCanceled(); canceled != nil {
		return nil, canceled
	}
	if err != nil {
		if options.backup {
			return nil, err
		}
		if !errors.Is(err, cloud.ErrUnsupported) {
			logging.LogWarnf("check cloud sync objects failed: %s", err)
		}
		missingIDs = ids
	} else {
		trafficStat.APIGet += len(ids)
	}
	for _, id := range missingIDs {
		missing[id] = true
	}
	return missing, nil
}

// 旧文件 ID 可能对应不同版本；校验已有记录以保留历史快照。
func (repo *Repo) readLegacySyncFile(id string) (*entity.File, error) {
	file, _, _, err := repo.readLegacyFileVersion(id)
	return file, err
}

func (repo *Repo) readLegacyFileVersion(id string) (*entity.File, syncObjectVersion, int64, error) {
	key, err := objectKey(id)
	if err != nil {
		return nil, syncObjectVersion{}, 0, err
	}
	data, err := repo.downloadFileRecord(key)
	n := int64(len(data.encoded))
	if errors.Is(err, cloud.ErrCloudObjectNotFound) {
		return nil, syncObjectVersion{}, n, nil
	}
	if err != nil {
		return nil, syncObjectVersion{}, n, err
	}
	file, err := decodeCloudFile(id, data.decoded)
	if err != nil {
		return nil, syncObjectVersion{}, n, err
	}
	return file, repo.syncVersion(file.ContentID(), data), n, nil
}

func (repo *Repo) latestSync(context map[string]interface{}) (*entity.Index, error) {
	data, err := filelock.ReadFile(filepath.Join(repo.Path, "refs", "latest-sync"))
	if errors.Is(err, os.ErrNotExist) {
		return &entity.Index{}, nil
	}
	if err != nil {
		return nil, err
	}
	return repo.refIndex(strings.TrimSpace(string(data)), context, ErrMissingSyncIndex)
}

func (repo *Repo) downloadCloudChunk(id string, count, total int, context map[string]interface{}) (data downloadedObject, ret *entity.Chunk, err error) {
	if err = repo.checkoutCanceled(); err != nil {
		return
	}
	key, err := objectKey(id)
	if err != nil {
		return
	}
	eventbus.Publish(eventbus.EvtCloudBeforeDownloadChunk, context, count, total)

	data, err = repo.downloadCloudObject(key)
	if nil != err {
		logging.LogErrorf("download cloud chunk [%s] failed: %s", id, err)
		return
	}
	if util.Hash(data.decoded) != id {
		err = ErrCloudChunkMismatch
		logging.LogErrorf("cloud chunk [%s] hash mismatch", id)
		return
	}
	ret = &entity.Chunk{ID: id, Data: data.decoded}
	return
}

func (repo *Repo) downloadSourceChunk(id string) (length int64, ret *entity.Chunk, err error) {
	key, err := objectKey(id)
	if err != nil {
		return
	}
	var decoded []byte
	validate := func(data []byte) (validateErr error) {
		decoded, validateErr = repo.decodeDownloadedData(key, data)
		if nil != validateErr {
			return
		}
		if util.Hash(decoded) != id {
			validateErr = fmt.Errorf("%w: source chunk [%s] hash mismatch", ErrRepoFatal, id)
		}
		return
	}
	data, err := repo.downloadSourceObject(id, validate)
	if nil != err {
		return
	}
	length = int64(len(data))
	ret = &entity.Chunk{ID: id, Data: decoded}
	return
}

func (repo *Repo) downloadSourceFile(id string) (length int64, ret *entity.File, err error) {
	source, ok := repo.chunkSource.(ObjectSource)
	if !ok {
		err = errors.New("object source unavailable")
		return
	}
	key, err := objectKey(id)
	if err != nil {
		return
	}
	validate := func(data []byte) (validateErr error) {
		data, validateErr = repo.decodeDownloadedData(key, data)
		if nil != validateErr {
			return
		}
		file := &entity.File{}
		if validateErr = gulu.JSON.UnmarshalJSON(data, file); nil != validateErr {
			return
		}
		if file.ID != id || (file.ContentID() != id && entity.NewFile(file.Path, file.Size, file.Updated).ID != id) {
			validateErr = fmt.Errorf("%w: source file [%s] ID mismatch", ErrRepoFatal, id)
			return
		}
		ret = file
		return
	}
	data, err := source.DownloadObjectValidated(id, validate)
	if nil != err {
		return
	}
	length = int64(len(data))
	return
}

func (repo *Repo) downloadSourceObject(id string, validate func(data []byte) error) (data []byte, err error) {
	if source, ok := repo.chunkSource.(ValidatingChunkSource); ok {
		return source.DownloadChunkValidated(id, validate)
	}
	data, err = repo.chunkSource.DownloadChunk(id)
	if nil == err {
		err = validate(data)
	}
	return
}

func (repo *Repo) downloadCloudFile(id string, count, total int, context map[string]interface{}) (data downloadedObject, ret *entity.File, err error) {
	if err = repo.checkoutCanceled(); err != nil {
		return
	}
	key, err := objectKey(id)
	if err != nil {
		return
	}
	eventbus.Publish(eventbus.EvtCloudBeforeDownloadFile, context, count, total)

	data, err = repo.downloadFileRecord(key)
	if nil != err {
		logging.LogErrorf("download cloud file [%s] failed: %s", id, err)
		return
	}
	ret, err = decodeCloudFile(id, data.decoded)
	return
}

func decodeCloudFile(id string, data []byte) (*entity.File, error) {
	file := &entity.File{}
	if err := gulu.JSON.UnmarshalJSON(data, file); err != nil {
		return nil, err
	}
	if file.ID != id || file.ContentID() != id && !matchesLegacyFileID(file) {
		return nil, fmt.Errorf("%w [%s]", ErrCloudFileMismatch, id)
	}
	return file, nil
}

func matchesLegacyFileID(file *entity.File) bool {
	// 历史挂件修复记录的 ID 还依赖原始对象 ID，规范化后的路径无法单独还原该值。
	return entity.NewFile(file.Path, file.Size, file.Updated).ID == file.ID ||
		strings.HasPrefix(file.Path, widgetPathPrefix) && validDownloadPath(file.Path)
}

type downloadedObject struct {
	etag    string
	encoded []byte
	decoded []byte
}

func (repo *Repo) downloadFileRecord(key string) (ret downloadedObject, err error) {
	if err = repo.checkoutCanceled(); err != nil {
		return
	}
	switch backend := repo.cloud.(type) {
	case *cloud.WebDAV:
		ret.encoded, ret.etag, err = backend.DownloadFileRecord(key)
	case *cloud.S3:
		ret.encoded, _, ret.etag, err = backend.DownloadFileRecord(key, nil)
	default:
		return repo.downloadCloudObject(key)
	}
	if canceled := repo.checkoutCanceled(); canceled != nil {
		return downloadedObject{}, canceled
	}
	if err == nil {
		ret.decoded, err = repo.decodeDownloadedData(key, ret.encoded)
	}
	return
}

func (repo *Repo) downloadCloudObject(filePath string) (ret downloadedObject, err error) {
	if err = repo.checkoutCanceled(); err != nil {
		return
	}
	data, err := repo.cloud.DownloadObject(filePath)
	if canceled := repo.checkoutCanceled(); canceled != nil {
		return downloadedObject{}, canceled
	}
	if nil != err {
		return
	}

	ret.decoded, err = repo.decodeDownloadedData(filePath, data)
	if err == nil {
		ret.encoded = data
	}
	return
}

func (repo *Repo) decodeDownloadedData(key string, data []byte) (ret []byte, err error) {
	ret = data
	if strings.Contains(key, "objects") {
		ret, err = repo.store.decodeData(ret)
		if nil != err {
			logging.LogErrorf("decode downloaded data [%s] failed: %s", key, err)
			return
		}
	} else if strings.Contains(key, "indexes") {
		ret, err = util.DecodeCloudMetadata(ret)
	}
	if nil != err {
		logging.LogErrorf("decode downloaded data [%s] failed: %s", key, err)
		return
	}
	return
}

func (repo *Repo) downloadCloudIndex(id string, context map[string]interface{}) (downloadBytes int64, index *entity.Index, err error) {
	return repo.readCloudIndex(id, context, repo.cloud.DownloadObject)
}

func (repo *Repo) readCloudIndex(id string, context map[string]interface{}, fetch func(string) ([]byte, error)) (downloadBytes int64, index *entity.Index, err error) {
	if !util.IsValidID(id) {
		err = errInvalidIndexID
		logging.LogErrorf("got invalid index ID [%s]", id)
		return
	}
	eventbus.Publish(eventbus.EvtCloudBeforeDownloadIndex, context, id)
	index = &entity.Index{}

	key := path.Join("indexes", id)
	downloadBytes, err = readCloudIndexData(key, fetch, func(data []byte) error {
		parsed, parseErr := cloud.DecodeIndex(id, data)
		if parseErr != nil {
			return parseErr
		}
		index = parsed
		return nil
	})
	if nil != err {
		return
	}

	if !index.VerifyAESKey(repo.store.AesKey) {
		err = cloud.ErrDecryptFailed
		logging.LogErrorf("cloud index [%s] verify AES key failed", index.String())
		return
	}
	return
}

type cloudIndexMode int

const (
	cloudIndexFresh cloudIndexMode = iota
	cloudIndexPreview
	cloudIndexVerified
)

var downloadCloudLatestLock sync.Mutex

// 只保留最近一次通过 ID 和密钥校验的远端索引，由 downloadCloudLatestLock 保护。
var verifiedHead struct {
	owner *Store
	scope string
	id    string
	etag  string
	index *entity.Index
}

type conditionalCloudReader interface {
	DownloadObjectIfChanged(key, etag string) ([]byte, string, bool, error)
}

func (repo *Repo) verifiedCloudIndex(id string, context map[string]interface{}) (int64, *entity.Index, error) {
	reader, ok := repo.cloud.(conditionalCloudReader)
	if !ok {
		return repo.downloadCloudIndex(id, context)
	}
	scope := repo.store.cachePrefix + repo.syncSource
	etag, cached := repo.cachedSyncIndex(id)
	key := "indexes/" + id
	var data []byte
	var current string
	var unchanged bool
	var err error
	if read, _ := context[syncIndexReadKey].(*syncIndexRead); read != nil && read.repo == repo &&
		read.source == repo.syncSource && read.id == id && read.etag == etag {
		data, current, unchanged, err = read.data, read.current, read.unchanged, read.err
	} else {
		data, current, unchanged, err = reader.DownloadObjectIfChanged(key, etag)
	}
	if err != nil {
		return 0, nil, err
	}
	if unchanged {
		if etag == "" || current != etag {
			return 0, nil, cloud.ErrCloudCheckFailed
		}
		return 0, cached, nil
	}
	// 首次响应也走常规解析和重试；重试直接读取时丢弃已失效的版本标记。
	first := true
	length, index, err := repo.readCloudIndex(id, context, func(key string) ([]byte, error) {
		if first {
			first = false
			return data, nil
		}
		current = ""
		return repo.cloud.DownloadObject(key)
	})
	if err == nil {
		verifiedHead.owner, verifiedHead.index, verifiedHead.etag = nil, nil, ""
		if tag := usableCloudSnapshotETag(current); tag != "" && !strings.HasPrefix(tag, "W/") {
			verifiedHead.scope, verifiedHead.id = scope, id
			verifiedHead.etag, verifiedHead.index = tag, index
			repo.rememberSyncIndex(index, tag)
			if repo.syncSource == "" {
				verifiedHead.owner = repo.store
			}
		}
	}
	return length, index, err
}

func (repo *Repo) downloadCloudLatest(context map[string]interface{}) (downloadBytes int64, index *entity.Index, err error) {
	return repo.downloadCloudLatest0(context, cloudIndexFresh, nil)
}

func (repo *Repo) downloadCloudLatestFast(context map[string]interface{}) (downloadBytes int64, index *entity.Index, err error) {
	return repo.downloadCloudLatest0(context, cloudIndexPreview, nil)
}

func (repo *Repo) downloadCloudLatest0(context map[string]interface{}, mode cloudIndexMode, base *cloudSyncBase) (downloadBytes int64, index *entity.Index, err error) {
	downloadCloudLatestLock.Lock()
	defer downloadCloudLatestLock.Unlock()

	start := time.Now()
	index = &entity.Index{}
	isS3OrSiYuan := repo.isCloudS3() || repo.isCloudSiYuan()
	var localLatest *entity.Index
	if mode == cloudIndexPreview {
		localLatest, _ = repo.Latest()
	}

	var sequenceCh chan cloudSyncSequence
	startGetSeqNumLatest := func() {
		sequenceCh = make(chan cloudSyncSequence, 1)
		go func() {
			// 确认下载到的是最新索引 https://github.com/siyuan-note/siyuan/issues/12991
			sequenceCh <- repo.getSeqNumLatest()
		}()
	}
	if isS3OrSiYuan && (localLatest != nil || mode == cloudIndexVerified) {
		startGetSeqNumLatest()
	}

	ref, err := repo.readCloudSyncRef(context, base != nil || isS3OrSiYuan)
	if err != nil {
		logging.LogErrorf("download cloud latest failed: %s", err)
		return
	}
	latestID := ref.id
	var sequence cloudSyncSequence
	if base != nil {
		base.ref = ref
	}
	if ref.exists && !util.IsValidID(latestID) {
		return 0, index, errInvalidIndexID
	}
	if !ref.exists {
		if isS3OrSiYuan {
			if sequenceCh == nil {
				startGetSeqNumLatest()
			}
			sequence = <-sequenceCh
			sequenceCh = nil
			if base != nil {
				base.sequence = sequence
			}
			if sequence.err != nil {
				return 0, index, sequence.err
			}
			if sequence.listedLatest {
				return 0, index, ErrCloudSyncChanged
			}
			latestID = sequence.id
		}
		if latestID == "" {
			// 已发布的索引列表能区分丢失主引用与首次初始化或首次上传中断。
			if base != nil {
				data, listErr := repo.cloud.DownloadObject("indexes-v2.json")
				if listErr == nil {
					data, listErr = util.DecodeCloudMetadata(data)
					var list *cloud.Indexes
					if listErr == nil {
						list, listErr = cloud.DecodeIndexes(data)
					}
					if listErr == nil && (list == nil || len(list.Indexes) != 0) {
						listErr = fmt.Errorf("%w: cloud latest missing with existing indexes", cloud.ErrCloudCheckFailed)
					}
				}
				if listErr != nil && !errors.Is(listErr, cloud.ErrCloudObjectNotFound) {
					return 0, index, listErr
				}
			}
			return
		}
	}
	if !util.IsValidID(latestID) {
		err = errInvalidIndexID
		logging.LogErrorf("got invalid cloud latest [%s]", latestID)
		return
	}

	if isS3OrSiYuan && sequenceCh == nil && sequence.id == "" {
		startGetSeqNumLatest()
	}
	readIndex := func(id string) (int64, *entity.Index, error) {
		if localLatest != nil && localLatest.ID == id {
			return 0, localLatest, nil
		}
		if mode == cloudIndexVerified {
			return repo.verifiedCloudIndex(id, context)
		}
		return repo.downloadCloudIndex(id, context)
	}
	downloadBytes, index, err = readIndex(latestID)
	if sequenceCh != nil {
		sequence = <-sequenceCh
	}
	if base != nil {
		base.sequence = sequence
	}
	if err != nil {
		return
	}
	if sequence.err != nil && mode != cloudIndexPreview {
		return downloadBytes, index, sequence.err
	}

	if repo.cloudVersionMismatch(sequence.latestETag, ref.etag) {
		return downloadBytes, nil, ErrCloudSyncChanged
	}
	if sequence.id != "" && latestID != sequence.id {
		// 序号引用在主引用之后发布，可能因上次发布中断而滞后。不同设备的快照创建时间不能确定提交顺序。
		if err = repo.confirmCloudSyncRef(ref, sequence); err != nil {
			return downloadBytes, index, err
		}
	}

	if !index.VerifyAESKey(repo.store.AesKey) {
		err = cloud.ErrDecryptFailed
		logging.LogErrorf("cloud latest [%s] verify AES key failed", index.String())
		return
	}
	if err = validateSyncIndex(index); err != nil {
		return
	}

	logging.LogInfof("got cloud latest [%s], cost [%s]", index.String(), time.Since(start))
	return
}

func (repo *Repo) getSeqNumLatest() (sequence cloudSyncSequence) {
	refs, listErr := repo.cloud.ListObjects("refs/")
	if repo.onCloudIndexList != nil {
		repo.onCloudIndexList(listErr)
	}
	if nil != listErr {
		logging.LogErrorf("list refs failed: %s", listErr)
		sequence.err = listErr
		return
	}
	if latest := refs["latest"]; latest != nil {
		sequence.listedLatest = true
		sequence.latestETag = latest.ETag
	}
	for _, ref := range refs {
		if !strings.HasPrefix(ref.Path, "latest-") {
			continue
		}

		p := strings.TrimPrefix(ref.Path, "latest-")
		parts := strings.Split(p, "-")
		if 2 > len(parts) {
			sequence.refs = append(sequence.refs, "refs/"+ref.Path)
			continue
		}
		if !util.IsValidID(parts[1]) {
			logging.LogWarnf("ignore invalid seq num latest [%s]", ref.Path)
			continue
		}

		seqNum, _ := strconv.Atoi(parts[0])
		if seqNum > sequence.number || (seqNum > 0 && seqNum == sequence.number && parts[1] > sequence.id) {
			sequence.number = seqNum
			sequence.id = parts[1]
		}

		sequence.refs = append(sequence.refs, "refs/"+ref.Path)
	}
	return
}

const syncHistoryTimeFormat = "2006-01-02-150405"

// 历史目录名兼容既有的秒级时间格式。同一秒内多次合并时为每次合并独占一个目录，临时副本与历史使用相同时间。
func (repo *Repo) syncHistoryDir(merge *MergeResult) (string, error) {
	if len(merge.HistoryPaths) > 0 {
		return filepath.Join(repo.HistoryPath, merge.Time.Format(syncHistoryTimeFormat)+"-sync"), nil
	}
	if err := os.MkdirAll(repo.HistoryPath, 0755); err != nil {
		return "", err
	}
	for {
		dir := filepath.Join(repo.HistoryPath, merge.Time.Format(syncHistoryTimeFormat)+"-sync")
		err := os.Mkdir(dir, 0755)
		if !errors.Is(err, os.ErrExist) {
			return dir, err
		}
		merge.Time = merge.Time.Add(time.Second)
	}
}

func (repo *Repo) archiveSyncConflicts(files []*entity.File, merge *MergeResult, context map[string]interface{}) error {
	if len(files) == 0 {
		return nil
	}
	history, err := repo.syncHistoryDir(merge)
	if err != nil {
		return fmt.Errorf("%w: %w", ErrCloudGenerateConflictHistory, err)
	}
	temp := filepath.Join(repo.TempPath, "repo", "sync", "conflicts", merge.Time.Format(syncHistoryTimeFormat))
	for i, file := range files {
		if err = repo.checkoutCanceled(); err != nil {
			return err
		}
		if repo.assetDownloads != nil {
			if err = repo.ensureFileChunks(file, context); err != nil {
				return err
			}
		}
		// 直接按合并选定的版本写入并刷盘。临时文件会被应用层改写，不能与历史文件共用内容。
		historyPath := filepath.Join(history, file.Path)
		if _, err = os.Lstat(historyPath); !errors.Is(err, os.ErrNotExist) {
			if err == nil {
				return fmt.Errorf("%w: duplicate conflict path %q", ErrCloudGenerateConflictHistory, file.Path)
			}
			return err
		}
		if err = repo.checkoutFile(file, history, i+1, len(files), context); err != nil {
			return err
		}
		if err = gulu.File.Copy(historyPath, filepath.Join(temp, file.Path)); err != nil {
			return fmt.Errorf("%w: %w", ErrCloudGenerateConflictHistory, err)
		}
		merge.HistoryPaths = append(merge.HistoryPaths, file.Path)
	}
	return nil
}

func (repo *Repo) CheckoutFilesFromCloud(files []*entity.File, context map[string]interface{}) (stat *DownloadTrafficStat, err error) {
	lock.Lock()
	defer lock.Unlock()
	stat = &DownloadTrafficStat{}
	if err = repo.checkAssetState(); err != nil {
		return
	}

	chunkIDs := repo.getChunks(files)
	chunkIDs, err = repo.localNotFoundChunks(chunkIDs)
	if nil != err {
		return
	}

	downloadStat, downloadErr := repo.downloadCloudChunksPut(chunkIDs, context)
	err = downloadErr
	if nil != err {
		return
	}
	stat.DownloadBytes = downloadStat.CloudBytes
	stat.DownloadChunkCount += len(chunkIDs)
	stat.PeerDownloadBytes += downloadStat.PeerBytes
	stat.PeerDownloadChunkCount += downloadStat.PeerCount
	stat.PeerFallbackCount += downloadStat.PeerFallbackCount

	if err = repo.preflightCheckout(files, nil, context); err != nil {
		return
	}
	err = repo.checkoutFiles(files, context)
	return
}

func (repo *Repo) RemoveCloudRepo(name string) (err error) {
	lock.Lock()
	defer lock.Unlock()

	// 删除的目录可以与当前同步目录不同。为目标建立独立的锁上下文，不改变正在使用的云端配置。
	target := repo
	switch backend := repo.cloud.(type) {
	case *cloud.SiYuan:
		conf := *backend.GetConf()
		conf.Dir = name
		c := cloud.NewSiYuan(&cloud.BaseCloud{Conf: &conf})
		c.SetContext(backend.Context())
		target = &Repo{Path: repo.Path, cloud: c, checkoutHooks: repo.checkoutHooks}
	case *cloud.Local:
		conf := *backend.GetConf()
		conf.Dir = name
		c := cloud.NewLocal(&cloud.BaseCloud{Conf: &conf})
		c.SetContext(backend.Context())
		target = &Repo{Path: repo.Path, cloud: c, checkoutHooks: repo.checkoutHooks}
	}
	context := map[string]interface{}{eventbus.CtxPushMsg: eventbus.CtxPushMsgToStatusBar}
	err = target.tryLockCloud("", context)
	if nil != err {
		return
	}
	defer target.unlockCloud(context)

	if err = target.checkCloudLease("before-remove-repo"); err != nil {
		return err
	}
	if backend, ok := target.cloud.(*cloud.SiYuan); ok {
		lease := target.cloudLease
		lease.mu.Lock()
		id := lease.record.LeaseID
		lease.mu.Unlock()
		return backend.RemoveRepoWithLease(name, id)
	}
	return target.cloud.RemoveRepo(name)
}

func (repo *Repo) CreateCloudRepo(name string) (err error) {
	lock.Lock()
	defer lock.Unlock()

	// 思源云在服务端创建目录。预先写入 lock-sync 会让尚未创建的当前目录出现在目录列表中。
	if backend, ok := repo.cloud.(*cloud.SiYuan); ok {
		return backend.CreateRepo(name)
	}

	context := map[string]interface{}{eventbus.CtxPushMsg: eventbus.CtxPushMsgToStatusBar}
	err = repo.tryLockCloud("create", context)
	if nil != err {
		return
	}
	defer repo.unlockCloud(context)

	return repo.cloud.CreateRepo(name)
}

func (repo *Repo) GetCloudRepos() (repos []*cloud.Repo, size int64, err error) {
	return repo.cloud.GetRepos()
}

func (repo *Repo) GetCloudAvailableSize() (ret int64) {
	return repo.cloud.GetAvailableSize()
}

func (repo *Repo) GetCloudRepoStat() (stat *cloud.Stat, err error) {
	return repo.cloud.GetStat()
}
