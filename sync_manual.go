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
	"sync"
	"time"

	"github.com/siyuan-note/dejavu/cloud"
	"github.com/siyuan-note/dejavu/entity"
	"github.com/siyuan-note/logging"
)

func (repo *Repo) SyncDownload(context map[string]interface{}) (mergeResult *MergeResult, trafficStat *TrafficStat, err error) {
	defer repo.normalizeCheckoutError(&err)
	lock.Lock()
	defer lock.Unlock()
	if err = repo.checkAssetState(); err != nil {
		return
	}
	if _, err = repo.materializeIgnoredAssets(repo.ignoreMatcher(), context); err != nil {
		return
	}

	// 锁定云端，防止其他设备并发上传数据
	err = repo.tryLockCloud(repo.DeviceID, context)
	if nil != err {
		return
	}
	defer repo.unlockCloud(context)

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
	if err = checkSyncSourcePreview(context, latest.ID, cloudLatest.ID); err != nil {
		return
	}
	if mergeResult.RecoveredPublication, err = repo.recoverCloudPublication(&base, cloudLatest, trafficStat, "", context); err != nil {
		return
	}

	if cloudLatest.ID == latest.ID || "" == cloudLatest.ID {
		// 空目录没有可下载的快照，保留原来源和基点，避免下次将新来源中缺少的文件误判为删除。
		if cloudLatest.ID == latest.ID {
			key, changed, sourceErr := repo.syncSourceStatus()
			if sourceErr != nil {
				return mergeResult, trafficStat, sourceErr
			}
			if changed || key != syncHeadKey(cloudLatest) {
				if _, err = repo.fetchSyncFiles(cloudLatest, trafficStat, context, nil); err != nil {
					return
				}
				err = repo.updateVerifiedSyncSource(latest, cloudLatest)
			}
			if err == nil && repo.assetDownloads != nil && !repo.assetDownloads.onDemand {
				err = repo.ensureAllAssets(context)
			}
		}
		return
	}

	cloudLatestFiles, err := repo.fetchSyncFiles(cloudLatest, trafficStat, context, nil)
	if err != nil {
		return
	}

	downloadPaths, err := repo.planDownloadPaths(cloudLatestFiles)
	if err != nil {
		return
	}

	originalCloudFiles := cloudLatestFiles
	cloudLatestFiles = downloadPaths.files

	// 计算本地相比上一个同步点的 upsert 和 remove 差异
	latestFiles, err := repo.getFiles(latest.Files)
	if nil != err {
		logging.LogErrorf("get latest files failed: %s", err)
		return
	}
	latestSync, err := repo.latestSync(context)
	if err != nil {
		return
	}
	latestSyncFiles, sizeErr := repo.readSyncIndexFiles(latestSync)
	if sizeErr != nil && latestSyncFiles == nil {
		return mergeResult, trafficStat, sizeErr
	}
	linked, err := repo.syncLinkedPaths(latestFiles, cloudLatestFiles, latestSyncFiles)
	if err != nil {
		return
	}
	linkDownloadPathAliases(linked, downloadPaths)
	links := buildSyncLinkView(cloudLatestFiles, linked)
	if err = repo.downloadSyncChunks(originalCloudFiles, links, trafficStat, context, nil); err != nil {
		return
	}
	interrupted, removed, err := repo.interruptedCheckout(latestSync.ID)
	if err != nil {
		return mergeResult, trafficStat, err
	}
	localUpserts, localRemoves := repo.diffUpsertRemove(latestFiles, interrupted.overlay(latestSyncFiles))
	localUpserts, localRemoves = links.unlinked(localUpserts), links.unlinked(localRemoves)
	localRemoved := len(localRemoves) > 0 || len(interrupted) != 0
	// 云端摘要中的毫秒时间不同，不能直接把该索引作为本地文件记录的快照。
	localChanged := 0 < len(localUpserts) || 0 < len(localRemoves) || len(trafficStat.legacyTimes) > 0

	// 计算云端最新相比本地最新的 upsert 和 remove 差异
	// 在单向同步的情况下该结果可直接作为合并结果
	mergeResult.Upserts, mergeResult.Removes = repo.diffUpsertRemove(cloudLatestFiles, latestFiles)
	mergeResult.Upserts, mergeResult.Removes = links.unlinked(mergeResult.Upserts), links.unlinked(mergeResult.Removes)
	localPathConflicts, err := downloadPaths.applyDownloadDiff(mergeResult, latestFiles, links)
	if err != nil {
		return
	}
	var ignoredAssets map[string]bool
	// 全量和按需下载都保留云端新忽略的本地文件。预览与实际删除使用同一份规则。
	if repo.usesAssetDownloads() || len(mergeResult.Removes) > 0 || len(mergeResult.Upserts) > 0 {
		matcher, matcherErr := repo.cloudAssetIgnoreMatcher(cloudLatestFiles, context)
		if matcherErr != nil {
			return mergeResult, trafficStat, matcherErr
		}
		if ignoredAssets, err = repo.materializeIgnoredAssets(matcher, context); err != nil {
			return
		}
		before := len(mergeResult.Upserts)
		mergeResult.Upserts = repo.filterIgnoredUpserts(mergeResult.Upserts, matcher)
		// 目标清单不同于旧云端清单；没有其他变化时仍可沿用现有本地快照。
		localChanged = localChanged || len(mergeResult.Upserts) != before
		for _, file := range latestFiles {
			if file.Path != repo.ignoreRulePath && matcher.MatchesPath(file.Path) {
				ignoredAssets[file.Path] = true
			}
		}
		var removes []*entity.File
		for _, file := range mergeResult.Removes {
			if !ignoredAssets[file.Path] {
				removes = append(removes, file)
			}
		}
		mergeResult.Removes = removes
	}

	beforeConfigs := len(mergeResult.Removes)
	mergeResult.Removes = repo.retainSyncConfigs(mergeResult.Removes, cloudLatestFiles)
	localChanged = localChanged || len(mergeResult.Removes) != beforeConfigs

	// 计算冲突的 upsert
	// 冲突的文件以云端 upsert 和 remove 为准
	mergeUpsertsByID := map[string]bool{}
	mergeUpsertsByPath := map[string]bool{}
	for _, upsert := range mergeResult.Upserts {
		mergeUpsertsByID[upsert.ID] = true
		mergeUpsertsByPath[upsert.Path] = true
	}
	mergeRemovesByID := map[string]bool{}
	mergeRemovesByPath := map[string]bool{}
	for _, remove := range mergeResult.Removes {
		mergeRemovesByID[remove.ID] = true
		mergeRemovesByPath[remove.Path] = true
	}
	for _, localUpsert := range localUpserts {
		if mergeUpsertsByID[localUpsert.ID] || mergeUpsertsByPath[localUpsert.Path] ||
			mergeRemovesByID[localUpsert.ID] || mergeRemovesByPath[localUpsert.Path] {
			mergeResult.Conflicts = append(mergeResult.Conflicts, localUpsert)
			logging.LogInfof("sync download conflict [%s, %s, %s]", localUpsert.ID, localUpsert.Path, time.UnixMilli(localUpsert.Updated).Format("2006-01-02 15:04:05"))
		}
	}
	// 旧同步点和本地快照共用的同名对象不会出现在 localUpserts 中。单向下载也要在覆盖前归档分歧。
	if sizeErr != nil || latestSync.ID != "" && latestSync.ID != cloudLatest.ID && mergeResult.DataChanged() {
		key, changed, sourceErr := repo.syncSourceStatus()
		if sourceErr != nil {
			return mergeResult, trafficStat, sourceErr
		}
		if sizeErr != nil || changed || key != syncHeadKey(latestSync) {
			known := filesByPath(mergeResult.Conflicts)
			atRisk := map[string]*entity.File{}
			for _, file := range latestFiles {
				if (mergeUpsertsByPath[file.Path] || mergeRemovesByPath[file.Path]) && known[file.Path] == nil {
					atRisk[file.Path] = file
				}
			}
			// 本机可能已为相同内容重建内容 ID。核对旧同步点引用的对象，归档时仍使用当前本地文件。
			var pending []*entity.File
			for _, file := range latestSyncFiles {
				if _, applied := interrupted[file.Path]; !applied && atRisk[file.Path] != nil && file.ID != file.ContentID() {
					pending = append(pending, file)
				}
			}
			// 切换来源时不能用新仓库的对象证明旧基点，保守归档。
			if changed {
				if sizeErr != nil {
					return mergeResult, trafficStat, sizeErr
				}
				for _, file := range pending {
					mergeResult.Conflicts = append(mergeResult.Conflicts, atRisk[file.Path])
				}
			} else {
				inherited, _, checkErr := repo.legacyBaselineConflicts(latestSync, latestSyncFiles, pending, nil, sizeErr, nil, trafficStat, context)
				if checkErr != nil {
					return mergeResult, trafficStat, checkErr
				}
				for _, file := range pending {
					if inherited[file.Path] {
						mergeResult.Conflicts = append(mergeResult.Conflicts, atRisk[file.Path])
					}
				}
			}
		}
	}
	if len(localPathConflicts) > 0 {
		seen := filesByPath(mergeResult.Conflicts)
		for _, file := range localPathConflicts {
			if existing := seen[file.Path]; existing == nil || existing.ID != file.ID {
				mergeResult.Conflicts = append(mergeResult.Conflicts, file)
				seen[file.Path] = file
			}
		}
	}

	// 冲突文件复制到数据历史文件夹
	unconfigured, err := repo.unconfiguredSyncFiles(mergeResult, cloudLatestFiles, trafficStat, context)
	if err != nil {
		return
	}
	if err = repo.preserveReincludedFiles(latestFiles, mergeResult, false, context); err != nil {
		return
	}
	if err = repo.archiveDiscardedDownloadPaths(links.unlinked(downloadPaths.discarded), mergeResult, context); err != nil {
		return
	}
	if err = repo.archiveSyncConflicts(mergeResult.Conflicts, mergeResult, context); err != nil {
		return
	}
	if err = repo.archiveUncertainSyncRemovals(latestSyncFiles, latestFiles, cloudLatestFiles, interrupted, removed, unconfigured, mergeResult, context); err != nil {
		return
	}

	// 数据变更后还原文件
	if repo.usesAssetDownloads() {
		err = repo.finishAssetSync(mergeResult, localChanged, false, latest, cloudLatest, nil, trafficStat, context, ignoredAssets, links, len(downloadPaths.targets) > 0, base, nil)
		if err == nil {
			go repo.cloud.AddTraffic(&cloud.Traffic{DownloadBytes: trafficStat.DownloadBytes, APIGet: trafficStat.APIGet})
			repo.cleanupSyncDirs(mergeResult, localRemoved)
		}
		return
	}
	if mergeResult.DataChanged() {
		if err = repo.checkDownloadIgnoreRule(latestFiles, links); err != nil {
			return
		}
	}
	err = repo.restoreFiles(mergeResult, base, latestSync.ID, context)
	if nil != err {
		logging.LogErrorf("restore files failed: %s", err)
		return
	}

	// 处理合并
	rebuild := mergeResult.DataChanged() && (localChanged || len(links.paths) > 0)
	applied := repo.appliedSyncIndex(downloadPaths, latestFiles, mergeResult, ignoredAssets, rebuild)
	err = repo.mergeSync(mergeResult, localChanged, false, latest, cloudLatest, applied, nil, trafficStat, context, links, base, nil)
	if nil != err {
		logging.LogErrorf("merge sync failed: %s", err)
		return
	}

	// 统计流量
	go repo.cloud.AddTraffic(&cloud.Traffic{
		DownloadBytes: trafficStat.DownloadBytes,
		APIGet:        trafficStat.APIGet,
	})

	// 移除空目录
	repo.cleanupSyncDirs(mergeResult, localRemoved)
	return
}

func (repo *Repo) SyncUpload(context map[string]interface{}) (trafficStat *TrafficStat, err error) {
	defer repo.normalizeCheckoutError(&err)
	lock.Lock()
	defer lock.Unlock()
	if err = repo.checkAssetState(); err != nil {
		return
	}
	if _, err = repo.materializeIgnoredAssets(repo.ignoreMatcher(), context); err != nil {
		return
	}

	// 锁定云端，防止其他设备并发上传数据
	err = repo.tryLockCloud(repo.DeviceID, context)
	if nil != err {
		return
	}
	defer repo.unlockCloud(context)

	trafficStat = &TrafficStat{m: &sync.Mutex{}}

	defer func() {
		if err == nil {
			go repo.cloud.AddTraffic(&cloud.Traffic{
				UploadBytes: trafficStat.UploadBytes, APIPut: trafficStat.APIPut,
				DownloadBytes: trafficStat.DownloadBytes, APIGet: trafficStat.APIGet,
			})
		}
	}()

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
	if err = checkSyncSourcePreview(context, latest.ID, cloudLatest.ID); err != nil {
		return
	}
	// 上传新快照前补齐上次已发布但未写入历史的快照，否则主引用推进后将无法重试。
	history, err := repo.pendingHistory()
	if err != nil {
		return
	}
	recovered, err := repo.recoverCloudPublication(&base, cloudLatest, trafficStat, history, context)
	if err != nil {
		return
	}

	// 手动单向上传需要确认整个目标快照可以恢复。自动双向同步仍只检查本次新增引用。
	_, local := repo.cloud.(*cloud.Local)
	_, lookup := repo.cloud.(cloud.SyncObjectLookup)
	verifyAll := local || lookup || repo.isCloudSiYuan()
	options := syncUploadOptions{checkAll: true, initial: cloudLatest.ID == ""}
	if repo.isCloudS3() {
		trafficStat.s3Legacy = &s3LegacyVerification{manual: true, repairMissing: cloudLatest.ID == latest.ID}
		defer func() { trafficStat.s3Legacy = nil }()
	}
	if cloudLatest.ID == latest.ID {
		if verifyAll {
			files, readErr := repo.syncIndexFiles(latest)
			if readErr != nil {
				return trafficStat, readErr
			}
			if trafficStat.s3Legacy != nil && len(cloudLatest.FileVersionsMAC) > 0 {
				err = repo.verifyLegacySyncFiles(files, nil, trafficStat, context, nil, cloudLatest, nil)
			} else {
				err = repo.checkFileVersions(cloudLatest, files, nil)
			}
			if err != nil {
				return
			}
			options.existing = cloudLatest
			if err = repo.uploadSyncObjects(files, trafficStat, context, options); err != nil {
				return
			}
			if err = repo.checkCloudSyncBase(base, context, "after-manual-verification"); err != nil {
				return
			}
		}
		if verifyAll {
			err = repo.updateVerifiedSyncSource(latest, cloudLatest)
		} else if repo.syncSource != "" {
			err = repo.updateLatestSyncSource(latest)
		}
		if err == nil && verifyAll && !recovered && base.ref.exists && base.ref.id == cloudLatest.ID {
			// 主引用发布成功后，历史清单仍可能写入失败。手动核验通过后补回缺失的条目，不重复发布主引用。
			err = repo.updateCloudIndexesV2(cloudLatest, trafficStat, context)
		}
		return
	}

	availableSize := repo.cloud.GetAvailableSize()
	if availableSize <= cloudLatest.Size || availableSize <= latest.Size {
		err = ErrCloudStorageSizeExceeded
		return
	}

	cloudFiles, err := repo.fetchSyncFiles(cloudLatest, trafficStat, context, nil)
	if err != nil {
		return
	}
	localFiles, err := repo.getFiles(latest.Files)
	if err != nil {
		return
	}
	linked, err := repo.syncLinkedPaths(localFiles, cloudFiles)
	if err != nil {
		return
	}
	if missing := repo.missingSyncConfigs(cloudFiles, localFiles); len(missing) > 0 {
		matcher := repo.ignoreMatcher()
		for p := range missing {
			if !matcher.MatchesPath(p) {
				linked[p] = true
			}
		}
	}
	links := buildSyncLinkView(cloudFiles, linked)

	byPath := filesByPath(cloudFiles)
	legacyTimes := map[string]int64{}
	for _, local := range links.unlinked(localFiles) {
		remote := byPath[local.Path]
		if remote != nil && local.ID == remote.ID && local.Updated != remote.Updated && equalSyncFileVersion(local, remote) {
			// 保留本地时间，仅将即将上传的文件换用内容 ID，不改写其他快照引用的旧记录。
			legacyTimes[local.ID] = local.Updated
		} else {
			recordLegacyDownloadTime(legacyTimes, local, remote)
		}
	}
	if len(legacyTimes) != 0 {
		latest, _, err = repo.adjustLegacyDownloadTimes(latest, localFiles, legacyTimes)
		if err != nil {
			return
		}
	}

	uploadFiles := links.unlinked(localFiles)
	if !verifyAll {
		remoteIDs := make(map[string]bool, len(cloudLatest.Files))
		for _, id := range cloudLatest.Files {
			remoteIDs[id] = true
		}
		var added []*entity.File
		for _, file := range uploadFiles {
			if !remoteIDs[file.ID] {
				added = append(added, file)
			}
		}
		uploadFiles = added
	}

	// 单向上传需要补齐目标分块；即使最新快照引用了分块，也以对象是否存在为准。
	options.cloudFiles = cloudFiles
	options.replacements = map[string]*entity.File{}
	if err = repo.uploadSyncObjects(uploadFiles, trafficStat, context, options); err != nil {
		return
	}
	if len(options.replacements) != 0 {
		latest = reuseCloudFileVersions(latest, cloudLatest, options.replacements)
		if err = repo.UpdateLatest(latest); err != nil {
			return
		}
	}

	// 更新云端索引信息
	err = repo.updateCloudIndexes(latest, trafficStat, context, links, base)
	if nil != err {
		logging.LogErrorf("update cloud indexes failed: %s", err)
		return
	}

	return
}
