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
	"github.com/88250/lute"
	"github.com/88250/lute/ast"
	"github.com/88250/lute/parse"
	"github.com/panjf2000/ants/v2"
	ignore "github.com/sabhiram/go-gitignore"
	"github.com/siyuan-note/dataparser"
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
)

type MergeResult struct {
	Time                        time.Time
	Upserts, Removes, Conflicts []*entity.File
	ConflictDetails             []*ConflictDetail
	HistoryPaths                []string // 已生成同步历史的文件路径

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
	DownloadTrafficStat
	UploadTrafficStat
	APITrafficStat

	m *sync.Mutex
}

func (repo *Repo) GetSyncCloudFiles(cloudLatest *entity.Index, context map[string]interface{}) (fetchedFiles []*entity.File, err error) {
	lock.Lock()
	defer lock.Unlock()

	fetchedFiles, _, err = repo.getSyncCloudFiles(cloudLatest, context)
	return
}

func (repo *Repo) GetSyncCloudFilesWithTraffic(cloudLatest *entity.Index, context map[string]interface{}) (fetchedFiles []*entity.File, trafficStat *DownloadTrafficStat, err error) {
	lock.Lock()
	defer lock.Unlock()

	fetchedFiles, trafficStat, err = repo.getSyncCloudFiles(cloudLatest, context)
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
	if !skipCloudPreflight && pendingPublication == nil {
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
		if err = repo.checkSyncSource(cloudLatest.ID); err != nil {
			return
		}
		if cloudLatest.ID == latest.ID {
			// 数据一致时不获取云端锁，减少无变更同步的远程请求。
			if repo.assetDownloads != nil || repo.syncSource != "" {
				err = repo.updateLatestSyncSource(latest)
				if err == nil && repo.assetDownloads != nil && !repo.assetDownloads.onDemand {
					err = repo.ensureAllAssets(context)
				}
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

	mergeResult, trafficStat, err = repo.sync(context)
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

func (repo *Repo) sync(context map[string]interface{}) (mergeResult *MergeResult, trafficStat *TrafficStat, err error) {
	mergeResult = &MergeResult{Time: time.Now()}
	trafficStat = &TrafficStat{m: &sync.Mutex{}}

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
	if err = repo.checkSyncSource(cloudLatest.ID); err != nil {
		return
	}
	if err = repo.reconcilePendingSiYuanPublication(base, cloudLatest.ID, context); err != nil {
		return
	}

	if cloudLatest.ID == latest.ID {
		// 数据一致，直接返回
		if repo.assetDownloads != nil || repo.syncSource != "" {
			err = repo.updateLatestSyncSource(latest)
			if err == nil && repo.assetDownloads != nil && !repo.assetDownloads.onDemand {
				err = repo.ensureAllAssets(context)
			}
		}
		return
	}

	availableSize := repo.cloud.GetAvailableSize()
	if availableSize <= cloudLatest.Size || availableSize <= latest.Size {
		err = ErrCloudStorageSizeExceeded
		return
	}

	conflicts := legacySyncConflicts{}
	cloudFiles, err := repo.fetchSyncFiles(cloudLatest, trafficStat, context, conflicts)
	if err != nil {
		return
	}
	err = repo.sync0(context, base, cloudLatest, latest, cloudFiles, conflicts, mergeResult, trafficStat, false)
	return
}

// sync0 在应用前重新索引时，复用本轮锁内已经核对的云端文件。
func (repo *Repo) sync0(context map[string]interface{}, base cloudSyncBase, cloudLatest, latest *entity.Index, cloudLatestFiles []*entity.File,
	conflicts legacySyncConflicts, mergeResult *MergeResult, trafficStat *TrafficStat, rechecked bool) (err error) {
	originalCloudFiles := cloudLatestFiles
	// 旧版文件 ID 没有绑定分块。即使已缓存文件校验结果，新增文件复用其分块时也要走云端对象检查和补传。
	// 这里只筛选上传时可直接跳过的分块，下载及按需资源恢复仍使用完整清单。
	var cloudChunkIDs []string
	for _, file := range cloudLatestFiles {
		if conflicts[file.Path] == nil && file.ID == file.ContentID() {
			cloudChunkIDs = append(cloudChunkIDs, file.Chunks...)
		}
	}
	downloadPaths, err := repo.planDownloadPaths(cloudLatestFiles)
	if err != nil {
		return err
	}

	if !rechecked {
		fetchChunkIDs, err := repo.localNotFoundChunks(repo.getChunks(repo.downloadedCloudFiles(cloudLatestFiles)))
		if err != nil {
			logging.LogErrorf("get local not found chunks failed: %s", err)
			return err
		}
		downloadStat, err := repo.downloadCloudChunksPut(fetchChunkIDs, context)
		if err != nil {
			logging.LogErrorf("download cloud chunks put failed: %s", err)
			return err
		}
		trafficStat.DownloadBytes += downloadStat.CloudBytes
		trafficStat.DownloadChunkCount += len(fetchChunkIDs)
		trafficStat.APIGet += len(fetchChunkIDs) - downloadStat.PeerCount
		trafficStat.PeerDownloadBytes += downloadStat.PeerBytes
		trafficStat.PeerDownloadChunkCount += downloadStat.PeerCount
		trafficStat.PeerFallbackCount += downloadStat.PeerFallbackCount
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
	if latestSync.ID != cloudLatest.ID {
		latestSyncFiles, err = repo.readSyncIndexFiles(latestSync)
		err = conflicts.checkSize(latestSync, latestSyncFiles, err)
		if err != nil {
			logging.LogErrorf("get latest sync files failed: %s", err)
			return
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
	cloudLatestFiles, latestSyncFiles = downloadPaths.files, baseDownloadPaths.files

	nowStr := mergeResult.Time.Format("2006-01-02-150405")
	cloudMergeFiles := cloudLatestFiles
	if "" == cloudLatest.ID {
		// 云端仓库尚未初始化时使用当前本地版本，避免将缺失的云端 latest 误判为云端删除。
		cloudMergeFiles = latestFiles
	}
	versionsList := classifySyncFileVersions(latestSyncFiles, latestFiles, cloudMergeFiles)
	logSyncDiff(versionsList)
	localChanged := len(conflicts) != 0
	var historyFiles []*entity.File
	legacyTimes := map[string]int64{}
	cloudFileVersions := map[string]*entity.File{}
	var cloudUpsertIgnore *entity.File
	for _, versions := range versionsList {
		if links.paths[versions.Path] {
			continue
		}
		if syncFileUnchanged != versions.LocalDelta {
			localChanged = true
		}
		if "/.siyuan/syncignore" == versions.Path && nil != versions.Cloud &&
			!equalSyncFileVersion(versions.Local, versions.Cloud) {
			cloudUpsertIgnore = versions.Cloud
		}

		decision := decideSyncFile(versions)
		if original := conflicts[versions.Path]; original != nil {
			decision = decideLegacySyncFile(versions, original)
		} else if ConflictTypeLocalUpsertCloudUpsert == decision.ConflictType &&
			repo.ignoreLocalUpsert(versions.Local, versions.Base, nowStr, context) {
			// 本地仅变更了折叠属性，使用云端内容进行合并
			decision = syncFileDecision{Winner: syncFileWinnerCloud, HistoryFile: versions.Local}
		}
		resolvedDecision := resolveTmpSyncFile(versions, decision)
		if decision.Winner != resolvedDecision.Winner {
			logging.LogWarnf("ignored tmp file [%s]", versions.Path)
		}
		decision = resolvedDecision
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
	logSyncFiles("sync merge upsert", mergeResult.Upserts)
	logSyncFiles("sync merge remove", mergeResult.Removes)
	// 云端如果更新了忽略文件则使用其规则过滤 remove，避免后面误删本地文件 https://github.com/siyuan-note/siyuan/issues/5497
	var ignoreLines []string
	if nil != cloudUpsertIgnore {
		coDir := filepath.Join(repo.TempPath, "repo", "sync", "ignore")
		if err = repo.checkoutFile(cloudUpsertIgnore, coDir, 1, 1, context); nil != err {
			logging.LogErrorf("checkout ignore file failed: %s", err)
			return
		}
		data, readErr := filelock.ReadFile(filepath.Join(coDir, cloudUpsertIgnore.Path))
		if nil != readErr {
			logging.LogErrorf("read ignore file failed: %s", readErr)
			err = readErr
			return
		}
		dataStr := string(data)
		dataStr = strings.ReplaceAll(dataStr, "\r\n", "\n")
		ignoreLines = strings.Split(dataStr, "\n")
		//logging.LogInfof("sync merge ignore rules: \n  %s", strings.Join(ignoreLines, "\n  "))
	}

	ignoreMatcher := ignore.CompileIgnoreLines(ignoreLines...)
	ignoredAssets, err := repo.materializeIgnoredAssets(ignoreMatcher, context)
	if err != nil {
		return
	}
	for _, file := range latestFiles {
		if ignoreMatcher.MatchesPath(file.Path) {
			ignoredAssets[file.Path] = true
		}
	}
	var mergeResultRemovesTmp []*entity.File
	for _, remove := range mergeResult.Removes {
		if !ignoreMatcher.MatchesPath(remove.Path) {
			mergeResultRemovesTmp = append(mergeResultRemovesTmp, remove)
			continue
		}
		// logging.LogInfof("sync merge ignore remove [%s]", remove.Path)
	}
	mergeResult.Removes = mergeResultRemovesTmp
	if mergeResult.DataChanged() && repo.checkoutHooks.Apply != nil && !rechecked {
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
		if fresh.ID != latest.ID {
			next := &MergeResult{Time: mergeResult.Time}
			err = repo.sync0(context, base, cloudLatest, fresh, originalCloudFiles, conflicts, next, trafficStat, true)
			*mergeResult = *next
			return
		}
	}

	// 被合并策略舍弃的文件复制到数据历史文件夹
	if err = repo.archiveDiscardedDownloadPaths(downloadPaths.discarded, mergeResult, context); err != nil {
		return err
	}
	if 0 < len(historyFiles) {
		temp := filepath.Join(repo.TempPath, "repo", "sync", "conflicts", nowStr)
		for i, file := range historyFiles {
			if repo.assetDownloads != nil {
				if err = repo.ensureFileChunks(file, context); err != nil {
					return
				}
			}
			var checkoutTmp *entity.File
			checkoutTmp, err = repo.store.GetFile(file.ID)
			if nil != err {
				logging.LogErrorf("get file failed: %s", err)
				return
			}

			err = repo.checkoutFile(checkoutTmp, temp, i+1, len(historyFiles), context)
			if nil != err {
				logging.LogErrorf("checkout file failed: %s", err)
				return
			}

			absPath := filepath.Join(temp, checkoutTmp.Path)
			err = repo.genSyncHistory(nowStr, file.Path, absPath)
			if nil != err {
				logging.LogErrorf("generate sync history failed: %s", err)
				err = ErrCloudGenerateConflictHistory
				return
			}
			mergeResult.HistoryPaths = append(mergeResult.HistoryPaths, file.Path)
		}
	}

	if len(legacyTimes) != 0 {
		latest, _, err = repo.adjustLegacyDownloadTimes(latest, latestFiles, legacyTimes)
		if err != nil {
			return err
		}
	}

	// 数据变更后还原文件
	if repo.usesAssetDownloads() {
		err = repo.finishAssetSync(mergeResult, localChanged, true, latest, cloudLatest, cloudChunkIDs, trafficStat, context, ignoredAssets, links, len(downloadPaths.targets) > 0, base, cloudFileVersions)
		if err == nil {
			go repo.cloud.AddTraffic(&cloud.Traffic{UploadBytes: trafficStat.UploadBytes, DownloadBytes: trafficStat.DownloadBytes,
				APIGet: trafficStat.APIGet, APIPut: trafficStat.APIPut})
			gulu.File.RemoveEmptyDirs(repo.DataPath, removeEmptyDirExcludes...)
		}
		return
	}
	err = repo.restoreFiles(mergeResult, base, context)
	if nil != err {
		logging.LogErrorf("restore files failed: %s", err)
		return
	}

	// 处理合并
	applied := repo.downloadPathIndex(downloadPaths, latestFiles, mergeResult)
	if len(conflicts) != 0 {
		// 同秒同大小时重新扫描可能复用旧记录，按本轮实际采用的文件生成独立快照。
		applied = repo.newSyncMergeIndex(appliedSyncFiles(latestFiles, mergeResult))
	}
	err = repo.mergeSync(mergeResult, localChanged, true, latest, cloudLatest, applied, cloudChunkIDs, trafficStat, context, links, base, cloudFileVersions)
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

	// 移除空目录
	gulu.File.RemoveEmptyDirs(repo.DataPath, removeEmptyDirExcludes...)
	return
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
	next.Files = append([]string(nil), index.Files...)
	for i, id := range next.Files {
		if replacement, ok := adjusted[id]; ok {
			next.Files[i] = replacement
		}
	}
	if err := repo.UpdateLatest(&next); err != nil {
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

func (repo *Repo) ignoreLocalUpsert(localUpsert, latestSyncFile *entity.File, now string, context map[string]interface{}) bool {
	if !strings.HasSuffix(localUpsert.Path, ".sy") {
		return false // 非 .sy 文件目前不做内容对比，直接认为本地 upsert 是最新的
	}

	if nil == latestSyncFile {
		return false // 本地 upsert 是新增的文件
	}

	// 如果是变更 .sy 文件则需要解析并进行内容对比

	luteEngine := lute.New()
	temp := filepath.Join(repo.TempPath, "repo", "sync", "resolves", now)
	localTree, err := repo.checkoutTree(localUpsert, temp, luteEngine, context)
	if nil != err {
		return false
	}
	localLastSyncTree, err := repo.checkoutTree(latestSyncFile, temp, luteEngine, context)
	if nil != err {
		return false
	}

	localNodes, localLastSyncNodes := map[string]*ast.Node{}, map[string]*ast.Node{}
	ast.Walk(localTree.Root, func(node *ast.Node, entering bool) ast.WalkStatus {
		if !entering || !node.IsBlock() || ast.NodeDocument == node.Type {
			return ast.WalkContinue
		}

		localNodes[node.ID] = node
		return ast.WalkContinue
	})
	ast.Walk(localLastSyncTree.Root, func(node *ast.Node, entering bool) ast.WalkStatus {
		if !entering || !node.IsBlock() || ast.NodeDocument == node.Type {
			return ast.WalkContinue
		}

		localLastSyncNodes[node.ID] = node
		return ast.WalkContinue
	})

	if len(localNodes) != len(localLastSyncNodes) {
		return false // 本地变更导致块数量不相同
	}

	for id, localNode := range localNodes {
		if lastSyncNode, ok := localLastSyncNodes[id]; !ok || localNode.ID != lastSyncNode.ID || localNode.Type != lastSyncNode.Type {
			return false // 本地变更导致块不相同
		}

		localLastSyncNode := localLastSyncNodes[id]
		if !onlyChangeFoldIAL(localNode, localLastSyncNode) {
			return false // 本地变更导致块不相同
		}
	}
	return true // 本地仅变更了折叠属性，并且云端也有更新的 upsert，所以忽略本地的折叠变更
}

func onlyChangeFoldIAL(n1, n2 *ast.Node) bool {
	if n1.Content() != n2.Content() {
		return false
	}

	n1Attrs := parse.IAL2Map(n1.KramdownIAL)
	n2Attrs := parse.IAL2Map(n2.KramdownIAL)

	// 移除折叠属性
	delete(n1Attrs, "fold")
	delete(n1Attrs, "heading-fold")
	delete(n2Attrs, "fold")
	delete(n2Attrs, "heading-fold")

	// 移除更新时间
	delete(n1Attrs, "updated")
	delete(n2Attrs, "updated")

	if len(n1Attrs) != len(n2Attrs) {
		return false
	}

	for k, v1 := range n1Attrs {
		if v2, ok := n2Attrs[k]; !ok || v1 != v2 {
			return false
		}
	}
	return true
}

func (repo *Repo) checkoutTree(file *entity.File, checkoutDir string, luteEngine *lute.Lute, context map[string]interface{}) (ret *parse.Tree, err error) {
	checkoutTmp, err := repo.store.GetFile(file.ID)
	if nil != err {
		logging.LogErrorf("get file failed: %s", err)
		return
	}
	if err = repo.checkoutFile(checkoutTmp, checkoutDir, 1, 1, context); nil != err {
		logging.LogErrorf("checkout file failed: %s", err)
		return
	}
	absPath := filepath.Join(checkoutDir, checkoutTmp.Path)
	data, err := os.ReadFile(absPath)
	if nil != err {
		logging.LogErrorf("read file failed: %s", err)
		return
	}
	ret, err = dataparser.ParseJSONWithoutFix(data, luteEngine.ParseOptions)
	if nil != err {
		logging.LogErrorf("parse tree failed: %s", err)
		return
	}
	return
}

func (repo *Repo) restoreFiles(mergeResult *MergeResult, base cloudSyncBase, context map[string]interface{}) (err error) {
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
	before := filesByPath(files)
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
	err = repo.checkoutFiles(mergeResult.Upserts, context, before)
	if nil != err {
		logging.LogErrorf("checkout files failed: %s", err)
		return
	}
	err = repo.removeFiles(mergeResult.Removes, renames, context, before)
	if nil != err {
		logging.LogErrorf("remove files failed: %s", err)
		return
	}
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

// 沿用云端等价文件的引用，避免重新上传对象，也无需改写工作区文件。
func reuseCloudFileVersions(index, cloudLatest *entity.Index, cloudFileVersions map[string]*entity.File) *entity.Index {
	if len(cloudFileVersions) == 0 || index.ID == cloudLatest.ID {
		return index
	}
	var ids []string
	for i, id := range index.Files {
		if cloudFile := cloudFileVersions[id]; cloudFile != nil {
			if ids == nil {
				ids = slices.Clone(index.Files)
			}
			ids[i] = cloudFile.ID
		}
	}
	if ids == nil {
		return index
	}
	if len(ids) == len(cloudLatest.Files) {
		localIDs := make(map[string]bool, len(ids))
		for _, id := range ids {
			localIDs[id] = true
		}
		for _, id := range cloudLatest.Files {
			delete(localIDs, id)
		}
		if len(localIDs) == 0 {
			return cloudLatest
		}
	}
	// 生成新索引以保留既有快照的文件引用。
	next := *index
	next.ID, next.CheckIndexID = util.RandHash(), ""
	next.Files = ids
	return &next
}

func (repo *Repo) mergeSync(mergeResult *MergeResult, localChanged, needSyncCloud bool, latest, cloudLatest, applied *entity.Index, cloudChunkIDs []string, trafficStat *TrafficStat, context map[string]interface{}, links syncLinkView, base cloudSyncBase, cloudFileVersions map[string]*entity.File) (err error) {
	if applied != nil {
		latest = applied
		if err = repo.store.PutIndex(latest); err != nil {
			return
		}
	} else if mergeResult.DataChanged() {
		if localChanged || len(links.cloud) > 0 {
			logging.LogInfof("creating merge index [%s]", latest.ID)
			mergeStart := time.Now()
			mergedLatest, mergeIndexErr := repo.index("[Sync] Cloud sync merge", false, context)
			if nil != mergeIndexErr {
				logging.LogErrorf("merge index failed: %s", mergeIndexErr)
				err = mergeIndexErr
				return
			}

			diff, mergeIndexErr := repo.diffIndex(mergedLatest, latest)
			if nil != mergeIndexErr {
				logging.LogErrorf("diff index failed: %s", mergeIndexErr)
				err = mergeIndexErr
				return
			}
			logSyncFiles("merge index add", diff.AddsLeft)
			logSyncFiles("merge index update", diff.UpdatesLeft)

			latest = mergedLatest
			mergeElapsed := time.Since(mergeStart)
			mergeMemo := fmt.Sprintf("[Sync] Cloud sync merge, completed in %.2fs", mergeElapsed.Seconds())
			latest.Memo = mergeMemo
			err = repo.store.PutIndex(latest)
			if nil != err {
				logging.LogErrorf("put merge index failed: %s", err)
				return
			}
			logging.LogInfof("created merge index [%s]", latest.ID)

		} else { // 只有云端改变了，本地没有改变，则直接使用云端索引作为本地最新索引
			latest = cloudLatest
		}
	}
	latest = reuseCloudFileVersions(latest, cloudLatest, cloudFileVersions)
	publish := cloudLatest.ID == "" || (localChanged && needSyncCloud && latest.ID != cloudLatest.ID)

	// 合并索引必须在编辑保护内固定，上传期间的新输入留给下一轮快照。
	if err = repo.UpdateLatest(latest); err != nil {
		return
	}
	if mergeResult.DataChanged() && publish && cloudLatest.ID != "" {
		// 保留已应用的云端合并基点，使发布被拒绝后的重试能区分同步结果和本地编辑。
		if err = repo.updateLatestSyncSource(cloudLatest); err != nil {
			return
		}
	}
	repo.completeCheckout()
	if publish {
		if latest, err = repo.uploadCloud(context, latest, cloudLatest, cloudChunkIDs, trafficStat); err != nil {
			return
		}
		return repo.updateCloudIndexes(latest, trafficStat, context, links, base)
	}

	// 更新本地同步点
	err = repo.updateLatestSyncSource(latest)
	if nil != err {
		logging.LogErrorf("update latest sync failed: %s", err)
		return
	}
	return
}

func (repo *Repo) updateCloudIndexes(latest *entity.Index, trafficStat *TrafficStat, context map[string]interface{}, links syncLinkView, base cloudSyncBase) (err error) {
	// 生成校验索引
	files, getErr := repo.syncIndexFiles(latest)
	if nil != getErr {
		logging.LogErrorf("get files failed: %s", getErr)
		err = getErr
		return
	}

	// 云端索引保留本机联接路径下已有的云端文件，本地快照仍只描述可扫描内容。
	local := latest
	latest, files = links.publishedIndex(local, files)
	if len(files) == 0 {
		return ErrEmptyIndex
	}
	checkIndex := &entity.CheckIndex{ID: util.RandHash(), IndexID: latest.ID}
	for _, file := range files {
		checkIndex.Files = append(checkIndex.Files, &entity.CheckIndexFile{ID: file.ID, Chunks: file.Chunks})
	}

	// 更新本地 latest 的关联的 checkIndexID，后续会将本地 latest 上传到云端
	latest.CheckIndexID = checkIndex.ID
	if err = repo.store.PutIndex(latest); nil != err {
		logging.LogErrorf("put index failed: %s", err)
		return
	}

	// 校验索引与数据索引可先上传，只有成功发布主引用后才更新可见的辅助引用。
	if err = repo.updateCloudCheckIndex(checkIndex, context); err != nil {
		return
	}
	length, err := repo.uploadIndex(latest, context)
	if err != nil {
		return err
	}
	trafficStat.UploadFileCount++
	trafficStat.UploadBytes += length
	trafficStat.APIPut++

	length, err = repo.publishCloudSyncRef(base, latest.ID, local == latest, context)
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
	baselineErr := repo.updateLatestSyncSource(local)
	if err = repo.checkCloudLease("before-auxiliary-indexes"); err != nil {
		// 主引用已成功提交，后续设备将使用自己的锁更新辅助信息。
		logging.LogWarnf("cloud snapshot published, skip auxiliary indexes: %s", err)
		return baselineErr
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
			seqNum := base.sequence.number + 1
			_, uploadErr := repo.cloud.UploadBytes("refs/latest-"+strconv.Itoa(seqNum)+"-"+latest.ID, []byte(latest.ID), true)
			if uploadErr != nil {
				logging.LogErrorf("update cloud [refs/latest-%d] failed: %s", seqNum, uploadErr)
				errLock.Lock()
				errs = append(errs, uploadErr)
				errLock.Unlock()
				return
			}
			go func() {
				for _, seqRef := range base.sequence.refs {
					if deleteErr := repo.cloud.RemoveObject(seqRef); deleteErr != nil {
						logging.LogWarnf("delete cloud [%s] failed: %s", seqRef, deleteErr)
					}
				}
			}()
		}()
	}

	// 更新云端索引列表
	waitGroup.Add(1)
	go func() {
		defer waitGroup.Done()

		downloadBytes, uploadBytes, uploadErr := repo.updateCloudIndexesV2(latest, context)
		if nil != uploadErr {
			logging.LogErrorf("update cloud indexes failed: %s", uploadErr)
			errLock.Lock()
			errs = append(errs, uploadErr)
			errLock.Unlock()
			return
		}

		trafficStat.m.Lock()
		trafficStat.DownloadFileCount++
		trafficStat.DownloadBytes += downloadBytes
		trafficStat.UploadFileCount++
		trafficStat.UploadBytes += uploadBytes
		trafficStat.APIGet++
		trafficStat.APIPut++
		trafficStat.m.Unlock()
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

func (repo *Repo) getSyncCloudFiles(cloudLatest *entity.Index, context map[string]interface{}) (fetchedFiles []*entity.File, trafficStat *DownloadTrafficStat, err error) {
	trafficStat = &DownloadTrafficStat{}
	latest, err := repo.Latest()
	if nil != err {
		logging.LogErrorf("get latest failed: %s", err)
		return
	}

	if cloudLatest.ID == latest.ID {
		// 数据一致，直接返回
		return
	}

	availableSize := repo.cloud.GetAvailableSize()
	if availableSize <= cloudLatest.Size || availableSize <= latest.Size {
		err = ErrCloudStorageSizeExceeded
		return
	}

	// 计算本地缺失的文件
	fetchFileIDs, err := repo.localNotFoundFiles(cloudLatest.Files)
	if nil != err {
		logging.LogErrorf("get local not found files failed: %s", err)
		return
	}

	// 下载缺失文件并入库
	downloadStat, fetchedFiles, err := repo.downloadCloudFilesPut(fetchFileIDs, context)
	if nil != err {
		logging.LogErrorf("download cloud files put failed: %s", err)
		return
	}
	trafficStat.DownloadBytes += downloadStat.CloudBytes
	trafficStat.DownloadFileCount += len(fetchFileIDs)
	trafficStat.PeerDownloadBytes += downloadStat.PeerBytes
	trafficStat.PeerDownloadFileCount += downloadStat.PeerCount
	trafficStat.PeerFallbackCount += downloadStat.PeerFallbackCount

	// 统计流量
	go repo.cloud.AddTraffic(&cloud.Traffic{
		DownloadBytes: trafficStat.DownloadBytes,
		APIGet:        len(fetchFileIDs) - downloadStat.PeerCount,
	})
	return
}

func (repo *Repo) downloadCloudChunksPut(chunkIDs []string, context map[string]interface{}) (stat *chunkDownloadStat, err error) {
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
			length, chunk, dccErr = repo.downloadCloudChunk(chunkID, int(count.Load()), total, context)
			<-cloudSemaphore
			if nil == dccErr {
				cloudBytes.Add(length)
			}
		}
		if nil != dccErr {
			downloadErrLock.Lock()
			if nil == downloadErr {
				downloadErr = dccErr
			}
			downloadErrLock.Unlock()
			return
		}
		if pcErr := repo.store.PutChunk(chunk); nil != pcErr {
			downloadErrLock.Lock()
			if nil == downloadErr {
				downloadErr = pcErr
			}
			downloadErrLock.Unlock()
			return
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

func (repo *Repo) downloadCloudFilesPut(fileIDs []string, context map[string]interface{}) (stat *chunkDownloadStat, ret []*entity.File, err error) {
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
		var file *entity.File
		var dcfErr error
		if peerFiles[fileID] {
			peerSemaphore <- struct{}{}
			length, file, dcfErr = repo.downloadSourceFile(fileID)
			<-peerSemaphore
			if nil == dcfErr {
				peerBytes.Add(length)
				peerCount.Add(1)
			} else {
				peerFallbackCount.Add(1)
				logging.LogWarnf("download file [%s] from source [%s] failed, falling back to cloud: %s",
					fileID, objectSource.Name(), dcfErr)
			}
		}
		fromCloud := file == nil
		if fromCloud {
			cloudSemaphore <- struct{}{}
			length, file, dcfErr = repo.downloadCloudFile(fileID, int(count.Load()), total, context)
			<-cloudSemaphore
			if nil == dcfErr {
				cloudBytes.Add(length)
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
		if pfErr := repo.store.PutFile(file); nil != pfErr {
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
			if version := file.ContentID(); version != file.ID {
				if stat.CloudFileVersions == nil {
					stat.CloudFileVersions = make(map[string]string)
				}
				stat.CloudFileVersions[file.ID] = version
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

func (repo *Repo) updateCloudRef(ref string, context map[string]interface{}) (uploadBytes int64, err error) {
	eventbus.Publish(eventbus.EvtCloudBeforeUploadRef, context, ref)
	absFilePath := filepath.Join(repo.cloud.GetConf().RepoPath, ref)
	data, err := os.ReadFile(absFilePath)
	if nil != err {
		logging.LogErrorf("read ref [%s] failed: %s", ref, err)
		return
	}

	length, err := repo.cloud.UploadObject(ref, true)
	if nil != err {
		return
	}
	uploadBytes += length
	logging.LogInfof("uploaded cloud ref [%s, id=%s]", ref, data)
	return
}

var uploadedCloudMissingObjects = false

func (repo *Repo) uploadCloudMissingObjects(trafficStat *TrafficStat, context map[string]interface{}) {
	if !repo.isCloudSiYuan() || uploadedCloudMissingObjects {
		return
	}
	uploadedCloudMissingObjects = true

	defer eventbus.Publish(eventbus.EvtCloudAfterFixObjects, context)

	checkReportKey := "check/indexes-report"
	data, err := repo.cloud.DownloadObject(checkReportKey)
	if nil != err {
		if errors.Is(err, cloud.ErrCloudObjectNotFound) {
			return
		}

		logging.LogErrorf("download check report failed: %s", err)
		return
	}
	trafficStat.m.Lock()
	trafficStat.DownloadFileCount++
	trafficStat.DownloadBytes += int64(len(data))
	trafficStat.APIGet++
	trafficStat.m.Unlock()

	data, err = util.DecodeCloudMetadata(data)
	if nil != err {
		logging.LogErrorf("decompress check report failed: %s", err)
		return
	}

	checkReport := &entity.CheckReport{}
	if err = gulu.JSON.UnmarshalJSON(data, checkReport); nil != err {
		logging.LogErrorf("unmarshal check report failed: %s", err)
		return
	}

	if 1 > len(checkReport.MissingObjects) {
		return
	}

	var missingObjects []string
	stillMissingObjects := map[string]bool{}
	for _, missingObject := range checkReport.MissingObjects {
		logging.LogInfof("cloud missing object [%s]", missingObject)
		stillMissingObjects[missingObject] = true

		absFilePath := filepath.Join(repo.Path, "objects", missingObject)
		if _, statErr := os.Stat(absFilePath); statErr != nil {
			logging.LogWarnf("cloud missing object [%s] not found: %s", missingObject, statErr)
			continue
		}
		missingObjects = append(missingObjects, missingObject)
	}
	missingObjects = gulu.Str.RemoveDuplicatedElem(missingObjects)
	if err = repo.repairCloudObjects(missingObjects, stillMissingObjects, trafficStat, context); err != nil {
		logging.LogWarnf("upload cloud missing objects failed: %s", err)
		return
	}

	checkReport.FixCount++
	checkReport.MissingObjects = nil
	for missingObject := range stillMissingObjects {
		checkReport.MissingObjects = append(checkReport.MissingObjects, missingObject)
		logging.LogWarnf("cloud still missing object [%s]", missingObject)
	}

	if 0 < len(checkReport.MissingObjects) {
		eventbus.Publish(eventbus.EvtCloudCorrupted)
		logging.LogWarnf("cloud still missing objects [%d]", len(checkReport.MissingObjects))
	} else {
		logging.LogInfof("cloud missing objects fixed")
	}

	data, err = gulu.JSON.MarshalJSON(checkReport)
	if nil != err {
		logging.LogErrorf("marshal check report failed: %s", err)
		return
	}

	data = repo.store.compressEncoder.EncodeAll(data, nil)

	absPath := filepath.Join(repo.Path, checkReportKey)
	if err = gulu.File.WriteFileSafer(absPath, data, 0644); nil != err {
		logging.LogErrorf("write check report failed: %s", err)
		return
	}

	if _, err = repo.cloud.UploadObject(checkReportKey, true); nil != err {
		logging.LogErrorf("upload check report failed: %s", err)
	}
	return
}

// 即使某个上传失败，也必须在释放同步锁和改写校验报告前等所有已发起的请求退出。
func (repo *Repo) repairCloudObjects(objects []string, missing map[string]bool, traffic *TrafficStat, context map[string]interface{}) error {
	var uploads errgroup.Group
	uploads.SetLimit(max(1, repo.cloud.GetConcurrentReqs()))
	var failed atomic.Bool
	var count atomic.Int32
	for _, name := range objects {
		uploads.Go(func() error {
			if failed.Load() {
				return nil
			}
			key := "objects/" + name
			eventbus.Publish(eventbus.EvtCloudBeforeFixObjects, context, int(count.Add(1)), len(objects))
			length, err := repo.cloud.UploadObject(key, false)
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
	return uploads.Wait()
}

func (repo *Repo) updateCloudCheckIndex(checkIndex *entity.CheckIndex, context map[string]interface{}) (err error) {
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

	if _, err = repo.cloud.UploadObject("check/indexes/"+checkIndex.ID, false); nil != err {
		logging.LogErrorf("upload check index failed: %s", err)
		return
	}
	return
}

func (repo *Repo) updateCloudIndexesV2(latest *entity.Index, context map[string]interface{}) (downloadBytes, uploadBytes int64, err error) {
	eventbus.Publish(eventbus.EvtCloudBeforeUploadIndexes, context)

	indexes := &cloud.Indexes{}
	downloadBytes, err = repo.downloadCloudIndexData("indexes-v2.json", func(data []byte) error {
		var parsed *cloud.Indexes
		if parseErr := gulu.JSON.UnmarshalJSON(data, &parsed); nil != parseErr {
			return parseErr
		}
		if nil == parsed {
			return errors.New("invalid cloud indexes list")
		}
		for _, index := range parsed.Indexes {
			if nil == index {
				return errors.New("invalid cloud indexes entry")
			}
		}
		indexes = parsed
		return nil
	})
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
	data, err := gulu.JSON.MarshalIndentJSON(indexes, "", "\t")
	if nil != err {
		logging.LogErrorf("marshal cloud indexes-v2.json failed: %s", err)
		return
	}

	data = repo.store.compressEncoder.EncodeAll(data, nil)

	if err = gulu.File.WriteFileSafer(filepath.Join(repo.Path, "indexes-v2.json"), data, 0644); nil != err {
		logging.LogErrorf("write indexes-v2.json failed: %s", err)
		return
	}

	length, err := repo.cloud.UploadObject("indexes-v2.json", true)
	uploadBytes = length
	return
}

func (repo *Repo) uploadIndex(index *entity.Index, context map[string]interface{}) (uploadBytes int64, err error) {
	eventbus.Publish(eventbus.EvtCloudBeforeUploadIndex, context, index.ID)
	length, err := repo.cloud.UploadObject(path.Join("indexes", index.ID), false)
	if nil != err {
		return
	}
	if _, local := repo.cloud.(*cloud.Local); local && length == 0 {
		// 本地文件系统不会覆盖同名索引。中断重试可以沿用原索引，但它必须引用同一份文件清单。
		_, existing, readErr := repo.downloadCloudIndex(index.ID, context)
		if readErr != nil {
			return 0, fmt.Errorf("%w: read existing index %s: %w", cloud.ErrCloudCheckFailed, index.ID, readErr)
		}
		if !sameSyncManifest(index, existing) {
			return 0, fmt.Errorf("%w: inconsistent existing index %s", cloud.ErrCloudCheckFailed, index.ID)
		}
	}
	uploadBytes += length
	logging.LogInfof("uploaded index [%s]", index.String())
	return
}

func (repo *Repo) uploadFiles(upsertFiles []*entity.File, context map[string]interface{}) (uploadBytes int64, err error) {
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
	count, uploadedCount := atomic.Int32{}, atomic.Int32{}
	total := len(upsertFiles)
	p, err := ants.NewPoolWithFunc(poolSize, func(arg interface{}) {
		defer waitGroup.Done()
		uploadErrLock.Lock()
		if nil != uploadErr {
			uploadErrLock.Unlock()
			return // 快速失败
		}
		uploadErrLock.Unlock()

		upsertFileID := arg.(string)
		filePath := path.Join("objects", upsertFileID[:2], upsertFileID[2:])
		count.Add(1)
		eventbus.Publish(eventbus.EvtCloudBeforeUploadFile, context, int(count.Load()), total)
		length, uoErr := repo.cloud.UploadObject(filePath, false)
		if nil != uoErr {
			uploadErrLock.Lock()
			if nil == uploadErr {
				uploadErr = uoErr
			}
			uploadErrLock.Unlock()
			return
		}
		uploadBytesAtomic.Add(length)
		uploadedCount.Add(1)
		//logging.LogInfof("uploaded file [%s, %d/%d]", filePath, int(uploadedCount.Load()), total)
	})
	if nil != err {
		return
	}

	eventbus.Publish(eventbus.EvtCloudBeforeUploadFiles, context, total)
	for _, upsertFile := range upsertFiles {
		waitGroup.Add(1)
		if err = p.Invoke(upsertFile.ID); nil != err {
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

func (repo *Repo) uploadChunks(upsertChunkIDs []string, context map[string]interface{}) (uploadBytes int64, err error) {
	if 1 > len(upsertChunkIDs) {
		return
	}

	waitGroup := &sync.WaitGroup{}
	var uploadErr error
	uploadErrLock := sync.Mutex{}
	uploadBytesAtomic := atomic.Int64{}
	poolSize := repo.cloud.GetConcurrentReqs()
	if poolSize > len(upsertChunkIDs) {
		poolSize = len(upsertChunkIDs)
	}
	count, uploadedCount := atomic.Int32{}, atomic.Int32{}
	total := len(upsertChunkIDs)
	p, err := ants.NewPoolWithFunc(poolSize, func(arg interface{}) {
		defer waitGroup.Done()
		uploadErrLock.Lock()
		if nil != uploadErr {
			uploadErrLock.Unlock()
			return // 快速失败
		}
		uploadErrLock.Unlock()

		upsertChunkID := arg.(string)
		filePath := path.Join("objects", upsertChunkID[:2], upsertChunkID[2:])
		count.Add(1)
		eventbus.Publish(eventbus.EvtCloudBeforeUploadChunk, context, int(count.Load()), total)
		length, uoErr := repo.cloud.UploadObject(filePath, false)
		if nil != uoErr {
			uploadErrLock.Lock()
			if nil == uploadErr {
				uploadErr = uoErr
			}
			uploadErrLock.Unlock()
			return
		}
		uploadBytesAtomic.Add(length)
		uploadedCount.Add(1)
		//logging.LogInfof("uploaded chunk [%s, %d/%d]", filePath, int(uploadedCount.Load()), total)
	})
	if nil != err {
		return
	}

	eventbus.Publish(eventbus.EvtCloudBeforeUploadChunks, context, total)
	for _, upsertChunkID := range upsertChunkIDs {
		waitGroup.Add(1)
		if err = p.Invoke(upsertChunkID); nil != err {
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
	for _, file := range files {
		chunkIDs = append(chunkIDs, file.Chunks...)
	}
	chunkIDs = gulu.Str.RemoveDuplicatedElem(chunkIDs)
	return
}

func (repo *Repo) localUpsertChunkIDs(localFiles []*entity.File, cloudChunkIDs []string) (ret []string) {
	chunks := map[string]bool{}
	for _, file := range localFiles {
		//logging.LogInfof("upsert file [%s, %s, %s] chunk [%s]",
		//	file.ID, file.Path, time.UnixMilli(file.Updated).Format("2006-01-02 15:04:05"), strings.Join(file.Chunks, ","))
		for _, chunkID := range file.Chunks {
			chunks[chunkID] = true
		}
	}

	for _, cloudChunkID := range cloudChunkIDs {
		delete(chunks, cloudChunkID)
	}

	for chunkID := range chunks {
		ret = append(ret, chunkID)
	}

	//for _, c := range ret {
	//	logging.LogInfof("upsert chunk [%s]", c)
	//}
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
			return
		}
		if nil == file {
			logging.LogErrorf("file [%s] not found", fileID)
			err = ErrNotFoundObject
		}

		ret = append(ret, file)
	}
	return
}

func (repo *Repo) UpdateLatestSync(index *entity.Index) (err error) {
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
	latest, cloudLatest *entity.Index, cloudChunkIDs []string, trafficStat *TrafficStat) (*entity.Index, error) {
	upserts, err := repo.localUpsertFiles(latest, cloudLatest)
	if err != nil {
		return nil, err
	}
	replacements := map[string]*entity.File{}
	if err = repo.uploadSyncObjects(upserts, cloudChunkIDs, trafficStat, context, replacements); err != nil {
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

func (repo *Repo) uploadSyncObjects(upserts []*entity.File, cloudChunkIDs []string, trafficStat *TrafficStat, context map[string]interface{}, replacements map[string]*entity.File) error {
	if len(upserts) == 0 {
		return nil
	}
	chunkIDs := repo.localUpsertChunkIDs(upserts, cloudChunkIDs)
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
	checks.SetLimit(max(1, repo.cloud.GetConcurrentReqs()))
	for i, file := range upserts {
		if file.ID == file.ContentID() {
			objectIDs = append(objectIDs, file.ID)
			continue
		}
		trafficStat.APIGet++
		checks.Go(func() error {
			remote, err := repo.readLegacySyncFile(file.ID)
			if err != nil {
				return err
			}
			if remote == nil {
				files[i] = file
			} else if !equalSyncFileVersion(file, remote) {
				if replacements == nil || !isLegacySyncConflict(file, remote) || repo.deferredVersion(file) {
					return fmt.Errorf("%w [%s]", ErrCloudHistoryMismatch, file.ID)
				}
				mu.Lock()
				if historical == nil {
					historical = make([]*entity.File, len(upserts))
				}
				historical[i] = remote
				mu.Unlock()
			}
			return nil
		})
	}
	if err := checks.Wait(); err != nil {
		return err
	}
	// 云端最新快照已不引用此 ID，只有旧快照仍需原对象。沿用合并结果，仅为新上传版本换用内容 ID。
	for i, remote := range historical {
		if remote == nil {
			continue
		}
		local := upserts[i]
		if err := repo.verifyLegacyPair(local, remote, context); err != nil {
			return err
		}
		promoted := *local
		if err := repo.putRecoveredFile(&promoted); err != nil {
			return err
		}
		replacements[local.ID] = &promoted
		objectIDs = append(objectIDs, promoted.ID)
	}
	missing, err := repo.missingSyncObjects(objectIDs, chunkIDs, trafficStat)
	if err != nil {
		return err
	}
	for i, file := range upserts {
		if replacement := replacements[file.ID]; replacement != nil {
			file = replacement
		}
		if missing[file.ID] {
			files[i] = file
		}
	}
	files = slices.DeleteFunc(files, func(file *entity.File) bool { return file == nil })
	chunkIDs = slices.DeleteFunc(chunkIDs, func(id string) bool { return !missing[id] })
	if repo.assetDownloads != nil {
		for _, file := range upserts {
			if slices.ContainsFunc(file.Chunks, func(id string) bool { return missing[id] }) {
				if err := repo.ensureFileChunks(file, context); err != nil {
					return err
				}
			}
		}
	}

	var chunkBytes, fileBytes int64
	if len(chunkIDs) > 0 && len(files) > 0 && len(chunkIDs)+len(files) <= repo.cloud.GetConcurrentReqs() &&
		(repo.isCloudS3() || repo.isCloudWebDAV()) {
		// 小批量对象共用并发额度；必须等两类对象都写完才发布快照。
		var uploads errgroup.Group
		uploads.Go(func() error {
			var err error
			chunkBytes, err = repo.uploadChunks(chunkIDs, context)
			return err
		})
		uploads.Go(func() error {
			var err error
			fileBytes, err = repo.uploadFiles(files, context)
			return err
		})
		if err := uploads.Wait(); err != nil {
			return err
		}
	} else {
		if chunkBytes, err = repo.uploadChunks(chunkIDs, context); err != nil {
			return err
		}
		if fileBytes, err = repo.uploadFiles(files, context); err != nil {
			return err
		}
	}
	trafficStat.UploadChunkCount += len(chunkIDs)
	trafficStat.UploadFileCount += len(files)
	trafficStat.UploadBytes += chunkBytes + fileBytes
	trafficStat.APIPut += len(chunkIDs) + len(files)
	return nil
}

func (repo *Repo) missingSyncObjects(ids, chunks []string, trafficStat *TrafficStat) (map[string]bool, error) {
	missing := make(map[string]bool, len(ids))
	if len(ids) == 0 {
		return missing, nil
	}
	if _, local := repo.cloud.(*cloud.Local); local {
		// 本地同步只创建缺失对象，同名对象损坏时再次上传也不会覆盖它。只检查本次新增引用的对象。
		for i, id := range ids {
			if err := repo.checkoutCanceled(); err != nil {
				return nil, err
			}
			trafficStat.APIGet++
			valid, err := repo.verifySyncObject(id, i < len(chunks))
			if errors.Is(err, cloud.ErrCloudObjectNotFound) {
				missing[id] = true
			} else if err != nil {
				return nil, err
			} else if !valid {
				return nil, fmt.Errorf("%w: invalid existing sync object %s", cloud.ErrCloudCheckFailed, id)
			}
		}
		return missing, nil
	}
	if backend, ok := repo.cloud.(cloud.SyncObjectSizes); ok {
		sizes, requests := backend.GetSyncObjectSizes(ids)
		if err := repo.checkoutCanceled(); err != nil {
			return nil, err
		}
		trafficStat.APIGet += requests
		isChunk := make(map[string]bool, len(chunks))
		for _, id := range chunks {
			isChunk[id] = true
		}
		var verifications errgroup.Group
		verifications.SetLimit(max(1, repo.cloud.GetConcurrentReqs()))
		var mu sync.Mutex
		for _, id := range ids {
			size := sizes[id]
			if size >= minimumEncryptedObjectSize {
				info, err := repo.store.Stat(id)
				if err == nil && info.Size() == size {
					continue
				}
				if err != nil && !errors.Is(err, os.ErrNotExist) {
					_ = verifications.Wait()
					return nil, err
				}
				// 压缩后大小不同不一定损坏。仅核验大小不同或本地尚未缓存的对象。
				trafficStat.APIGet++
				verifications.Go(func() error {
					valid, err := repo.verifySyncObject(id, isChunk[id])
					if errors.Is(err, cloud.ErrCloudObjectNotFound) {
						err = nil
					}
					if err == nil && !valid {
						mu.Lock()
						missing[id] = true
						mu.Unlock()
					}
					return err
				})
				continue
			}
			mu.Lock()
			missing[id] = true
			mu.Unlock()
		}
		if err := verifications.Wait(); err != nil {
			return nil, err
		}
		return missing, nil
	}

	missingIDs := ids
	// 官方云端的对象上传是不可覆盖写入，不为普通改动增加一次查询。
	if !repo.isCloudSiYuan() {
		var err error
		missingIDs, err = repo.cloud.GetChunks(ids)
		if canceled := repo.checkoutCanceled(); canceled != nil {
			return nil, canceled
		}
		if err != nil {
			if !errors.Is(err, cloud.ErrUnsupported) {
				logging.LogWarnf("check cloud sync objects failed: %s", err)
			}
			missingIDs = ids
		} else {
			trafficStat.APIGet += len(ids)
		}
	}
	for _, id := range missingIDs {
		missing[id] = true
	}
	return missing, nil
}

func (repo *Repo) verifySyncObject(id string, chunk bool) (bool, error) {
	key, err := objectKey(id)
	if err != nil {
		return false, err
	}
	data, err := repo.cloud.DownloadObject(key)
	if canceled := repo.checkoutCanceled(); canceled != nil {
		return false, canceled
	}
	if err != nil {
		return false, err
	}
	data, err = repo.store.decodeData(data)
	if err != nil {
		return false, nil
	}
	if chunk {
		return util.Hash(data) == id, nil
	}
	file, err := decodeCloudFile(id, data)
	return err == nil && file.ContentID() == id, nil
}

// 旧文件 ID 可能对应不同版本；校验已有记录以保留历史快照。
func (repo *Repo) readLegacySyncFile(id string) (*entity.File, error) {
	key, err := objectKey(id)
	if err != nil {
		return nil, err
	}
	data, err := repo.downloadCloudObject(key)
	if errors.Is(err, cloud.ErrCloudObjectNotFound) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	return decodeCloudFile(id, data)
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

func (repo *Repo) downloadCloudChunk(id string, count, total int, context map[string]interface{}) (length int64, ret *entity.Chunk, err error) {
	if err = repo.checkoutCanceled(); err != nil {
		return
	}
	key, err := objectKey(id)
	if err != nil {
		return
	}
	eventbus.Publish(eventbus.EvtCloudBeforeDownloadChunk, context, count, total)

	data, err := repo.downloadCloudObject(key)
	if nil != err {
		logging.LogErrorf("download cloud chunk [%s] failed: %s", id, err)
		return
	}
	length = int64(len(data))
	if util.Hash(data) != id {
		err = ErrCloudChunkMismatch
		logging.LogErrorf("cloud chunk [%s] hash mismatch", id)
		return
	}
	ret = &entity.Chunk{ID: id, Data: data}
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

func (repo *Repo) downloadCloudFile(id string, count, total int, context map[string]interface{}) (length int64, ret *entity.File, err error) {
	if err = repo.checkoutCanceled(); err != nil {
		return
	}
	key, err := objectKey(id)
	if err != nil {
		return
	}
	eventbus.Publish(eventbus.EvtCloudBeforeDownloadFile, context, count, total)

	data, err := repo.downloadCloudObject(key)
	if nil != err {
		logging.LogErrorf("download cloud file [%s] failed: %s", id, err)
		return
	}
	length = int64(len(data))
	ret, err = decodeCloudFile(id, data)
	return
}

func decodeCloudFile(id string, data []byte) (*entity.File, error) {
	file := &entity.File{}
	if err := gulu.JSON.UnmarshalJSON(data, file); err != nil {
		return nil, err
	}
	if file.ID != id {
		return nil, fmt.Errorf("%w [%s]", ErrCloudFileMismatch, id)
	}
	return file, nil
}

func (repo *Repo) downloadCloudObject(filePath string) (ret []byte, err error) {
	if err = repo.checkoutCanceled(); err != nil {
		return
	}
	data, err := repo.cloud.DownloadObject(filePath)
	if canceled := repo.checkoutCanceled(); canceled != nil {
		return nil, canceled
	}
	if nil != err {
		return
	}

	ret, err = repo.decodeDownloadedData(filePath, data)
	if nil != err {
		return
	}
	//logging.LogInfof("downloaded object [%s]", filePath)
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
		parsed := &entity.Index{}
		if parseErr := gulu.JSON.UnmarshalJSON(data, parsed); nil != parseErr {
			return parseErr
		}
		if parsed.ID != id {
			return errors.New("cloud index ID mismatch")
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

	ref, err := repo.readCloudSyncRef(context, base != nil)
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
						listErr = gulu.JSON.UnmarshalJSON(data, &list)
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

	if sequence.id != "" && index.ID != "" && latestID != sequence.id {
		logging.LogWarnf("cloud latest [%s] not match seq num latest [%s]", latestID, sequence.id)
		// 以时间较新的为准
		length, seqNumLatest, downloadErr := readIndex(sequence.id)
		downloadBytes += length
		if downloadErr != nil {
			logging.LogWarnf("download seq num latest [%s] failed: %s", sequence.id, downloadErr)
			if mode != cloudIndexPreview {
				return downloadBytes, index, downloadErr
			}
		} else if seqNumLatest.Created > index.Created {
			logging.LogWarnf("use seq num latest [%s] instead of cloud latest [%s]", seqNumLatest, index)
			index = seqNumLatest
		} else {
			logging.LogWarnf("still use cloud latest [%s] rather than seq num latest [%s]", index, seqNumLatest)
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

func (repo *Repo) genSyncHistory(now, relPath, absPath string) (err error) {
	historyDir, err := repo.getHistoryDirNow(now, "sync")
	if nil != err {
		return
	}

	historyPath := filepath.Join(historyDir, relPath)
	if err = gulu.File.Copy(absPath, historyPath); nil != err {
		return
	}
	return
}

func (repo *Repo) getHistoryDirNow(now, suffix string) (ret string, err error) {
	ret = filepath.Join(repo.HistoryPath, now+"-"+suffix)
	err = os.MkdirAll(ret, 0755)
	return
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

	context := map[string]interface{}{eventbus.CtxPushMsg: eventbus.CtxPushMsgToStatusBar}
	err = repo.tryLockCloud("remove", context)
	if nil != err {
		return
	}
	defer repo.unlockCloud(context)

	return repo.cloud.RemoveRepo(name)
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
