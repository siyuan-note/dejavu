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
	"path/filepath"
	"sync"
	"time"

	"github.com/88250/gulu"
	"github.com/siyuan-note/dejavu/cloud"
	"github.com/siyuan-note/dejavu/entity"
	"github.com/siyuan-note/logging"
)

func (repo *Repo) SyncDownload(context map[string]interface{}) (mergeResult *MergeResult, trafficStat *TrafficStat, err error) {
	defer repo.normalizeCheckoutError(&err)
	lock.Lock()
	defer lock.Unlock()
	defer repo.finishSyncSource(&err)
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
	length, cloudLatest, err := repo.downloadCloudLatest0(context, cloudIndexFresh, &base)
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

	if cloudLatest.ID == latest.ID || "" == cloudLatest.ID {
		// 数据一致或者云端为空，直接返回
		if (repo.assetDownloads != nil || repo.syncSource != "") && cloudLatest.ID == latest.ID {
			err = repo.updateLatestSyncSource(latest)
			if err == nil && repo.assetDownloads != nil && !repo.assetDownloads.onDemand {
				err = repo.ensureAllAssets(context)
			}
		}
		return
	}

	// 计算本地缺失的文件
	fetchFileIDs, err := repo.localNotFoundFiles(cloudLatest.Files)
	if nil != err {
		logging.LogErrorf("get local not found files failed: %s", err)
		return
	}

	// 下载缺失文件并入库
	fileDownloadStat, _, err := repo.downloadCloudFilesPut(fetchFileIDs, context)
	if nil != err {
		logging.LogErrorf("download cloud files put failed: %s", err)
		return
	}
	trafficStat.DownloadFileCount += len(fetchFileIDs)
	trafficStat.DownloadBytes += fileDownloadStat.CloudBytes
	trafficStat.APIGet += len(fetchFileIDs) - fileDownloadStat.PeerCount
	trafficStat.PeerDownloadBytes += fileDownloadStat.PeerBytes
	trafficStat.PeerDownloadFileCount += fileDownloadStat.PeerCount
	trafficStat.PeerFallbackCount += fileDownloadStat.PeerFallbackCount

	// 组装还原云端最新文件列表
	cloudLatestFiles, err := repo.getFiles(cloudLatest.Files)
	if nil != err {
		logging.LogErrorf("get cloud latest files failed: %s", err)
		return
	}

	// 从文件列表中得到去重后的分块列表
	cloudChunkIDs := repo.getChunks(cloudLatestFiles)

	downloadPaths, err := repo.planDownloadPaths(cloudLatestFiles)
	if err != nil {
		return
	}

	// 计算本地缺失的分块
	fetchChunkIDs, err := repo.localNotFoundChunks(repo.getChunks(repo.downloadedCloudFiles(cloudLatestFiles)))
	if nil != err {
		logging.LogErrorf("get local not found chunks failed: %s", err)
		return
	}

	// 下载缺失分块并入库
	downloadStat, downloadErr := repo.downloadCloudChunksPut(fetchChunkIDs, context)
	err = downloadErr
	if nil != err {
		logging.LogErrorf("download chunks put failed: %s", err)
		return
	}
	trafficStat.DownloadBytes += downloadStat.CloudBytes
	trafficStat.DownloadChunkCount += len(fetchChunkIDs)
	trafficStat.APIGet += len(fetchChunkIDs) - downloadStat.PeerCount
	trafficStat.PeerDownloadBytes += downloadStat.PeerBytes
	trafficStat.PeerDownloadChunkCount += downloadStat.PeerCount
	trafficStat.PeerFallbackCount += downloadStat.PeerFallbackCount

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
	latestSyncFiles, err := repo.getFiles(latestSync.Files)
	if nil != err {
		logging.LogErrorf("get latest sync files failed: %s", err)
		return
	}
	linked, err := repo.syncLinkedPaths(latestFiles, cloudLatestFiles, latestSyncFiles)
	if err != nil {
		return
	}
	links := buildSyncLinkView(cloudLatestFiles, linked)
	localUpserts, localRemoves := repo.diffUpsertRemove(latestFiles, latestSyncFiles, false)
	localUpserts, localRemoves = links.unlinked(localUpserts), links.unlinked(localRemoves)
	localChanged := 0 < len(localUpserts) || 0 < len(localRemoves)

	// 计算云端最新相比本地最新的 upsert 和 remove 差异
	// 在单向同步的情况下该结果可直接作为合并结果
	mergeResult.Upserts, mergeResult.Removes = repo.diffUpsertRemove(cloudLatestFiles, latestFiles, false)
	mergeResult.Upserts, mergeResult.Removes = links.unlinked(mergeResult.Upserts), links.unlinked(mergeResult.Removes)
	localPathConflicts, err := downloadPaths.applyDownloadDiff(mergeResult, latestFiles, links)
	if err != nil {
		return
	}
	var ignoredAssets map[string]bool
	if repo.usesAssetDownloads() {
		matcher, matcherErr := repo.cloudAssetIgnoreMatcher(cloudLatestFiles, context)
		if matcherErr != nil {
			return mergeResult, trafficStat, matcherErr
		}
		if ignoredAssets, err = repo.materializeIgnoredAssets(matcher, context); err != nil {
			return
		}
		for _, file := range latestFiles {
			if matcher.MatchesPath(file.Path) {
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
	if err = repo.archiveDiscardedDownloadPaths(downloadPaths.discarded, mergeResult, context); err != nil {
		return
	}
	if 0 < len(mergeResult.Conflicts) {
		now := mergeResult.Time.Format("2006-01-02-150405")
		temp := filepath.Join(repo.TempPath, "repo", "sync", "conflicts", now)
		for i, file := range mergeResult.Conflicts {
			var checkoutTmp *entity.File
			checkoutTmp, err = repo.store.GetFile(file.ID)
			if nil != err {
				logging.LogErrorf("get file failed: %s", err)
				return
			}

			err = repo.checkoutFile(checkoutTmp, temp, i+1, len(mergeResult.Conflicts), context)
			if nil != err {
				logging.LogErrorf("checkout file failed: %s", err)
				return
			}

			absPath := filepath.Join(temp, checkoutTmp.Path)
			err = repo.genSyncHistory(now, file.Path, absPath)
			if nil != err {
				logging.LogErrorf("generate sync history failed: %s", err)
				err = ErrCloudGenerateConflictHistory
				return
			}
			mergeResult.HistoryPaths = append(mergeResult.HistoryPaths, file.Path)
		}
	}

	// 数据变更后还原文件
	if repo.usesAssetDownloads() {
		err = repo.finishAssetSync(mergeResult, localChanged, false, latest, cloudLatest, cloudChunkIDs, trafficStat, context, ignoredAssets, links, len(downloadPaths.targets) > 0, base, nil)
		if err == nil {
			go repo.cloud.AddTraffic(&cloud.Traffic{DownloadBytes: trafficStat.DownloadBytes, APIGet: trafficStat.APIGet})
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
	err = repo.mergeSync(mergeResult, localChanged, false, latest, cloudLatest, applied, cloudChunkIDs, trafficStat, context, links, base, nil)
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
	gulu.File.RemoveEmptyDirs(repo.DataPath, removeEmptyDirExcludes...)
	return
}

func (repo *Repo) SyncUpload(context map[string]interface{}) (trafficStat *TrafficStat, err error) {
	defer repo.normalizeCheckoutError(&err)
	lock.Lock()
	defer lock.Unlock()
	defer repo.finishSyncSource(&err)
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

	latest, err := repo.Latest()
	if nil != err {
		logging.LogErrorf("get latest failed: %s", err)
		return
	}

	// 从云端获取最新索引
	var base cloudSyncBase
	length, cloudLatest, err := repo.downloadCloudLatest0(context, cloudIndexFresh, &base)
	if err != nil {
		logging.LogErrorf("download cloud latest failed: %s", err)
		return
	}
	trafficStat.DownloadFileCount++
	trafficStat.DownloadBytes += length
	trafficStat.APIPut++
	if err = checkSyncSourcePreview(context, latest.ID, cloudLatest.ID); err != nil {
		return
	}

	if cloudLatest.ID == latest.ID {
		// 数据一致，直接返回
		if repo.syncSource != "" {
			err = repo.updateLatestSyncSource(latest)
		}
		return
	}

	availableSize := repo.cloud.GetAvailableSize()
	if availableSize <= cloudLatest.Size || availableSize <= latest.Size {
		err = ErrCloudStorageSizeExceeded
		return
	}

	missing, err := repo.localNotFoundFiles(cloudLatest.Files)
	if err != nil {
		return
	}
	downloaded, _, err := repo.downloadCloudFilesPut(missing, context)
	if err != nil {
		return
	}
	trafficStat.DownloadBytes += downloaded.CloudBytes
	trafficStat.DownloadFileCount += len(missing)
	trafficStat.APIGet += len(missing)
	cloudFiles, err := repo.getFiles(cloudLatest.Files)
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
	links := buildSyncLinkView(cloudFiles, linked)

	byPath := filesByPath(cloudFiles)
	legacyTimes := map[string]int64{}
	for _, local := range links.unlinked(localFiles) {
		recordLegacyDownloadTime(legacyTimes, local, byPath[local.Path])
	}
	if len(legacyTimes) != 0 {
		latest, _, err = repo.adjustLegacyDownloadTimes(latest, localFiles, legacyTimes)
		if err != nil {
			return
		}
	}

	// 计算云端缺失的文件
	remoteIDs := make(map[string]bool, len(cloudLatest.Files))
	for _, id := range cloudLatest.Files {
		remoteIDs[id] = true
	}
	var uploadFiles []*entity.File
	for _, uploadFile := range links.unlinked(localFiles) {
		if !remoteIDs[uploadFile.ID] {
			uploadFiles = append(uploadFiles, uploadFile)
		}
	}

	// 从文件列表中得到去重后的分块列表
	uploadChunkIDs := repo.getChunks(uploadFiles)
	if repo.assetDownloads != nil {
		for _, file := range uploadFiles {
			if err = repo.ensureFileChunks(file, context); err != nil {
				return
			}
		}
	}

	// 这里暂时不计算云端缺失的分块了，因为目前计数云端缺失分块的代价太大
	//uploadChunkIDs, err = repo.cloud.GetChunks(uploadChunkIDs)
	//if nil != err {
	//	logging.LogErrorf("get cloud repo upload chunks failed: %s", err)
	//	return
	//}

	// 上传分块
	length, err = repo.uploadChunks(uploadChunkIDs, context)
	if nil != err {
		logging.LogErrorf("upload chunks failed: %s", err)
		return
	}
	trafficStat.UploadChunkCount += len(uploadChunkIDs)
	trafficStat.UploadBytes += length
	trafficStat.APIPut += len(uploadChunkIDs)

	// 上传文件
	length, err = repo.uploadFiles(uploadFiles, context)
	if nil != err {
		logging.LogErrorf("upload files failed: %s", err)
		return
	}
	trafficStat.UploadFileCount += len(uploadFiles)
	trafficStat.UploadBytes += length
	trafficStat.APIPut += len(uploadFiles)

	// 更新云端索引信息
	err = repo.updateCloudIndexes(latest, trafficStat, context, links, base)
	if nil != err {
		logging.LogErrorf("update cloud indexes failed: %s", err)
		return
	}

	// 更新本地同步点
	err = repo.updateLatestSyncSource(latest)
	if nil != err {
		logging.LogErrorf("update latest sync failed: %s", err)
		return
	}

	// 统计流量
	go repo.cloud.AddTraffic(&cloud.Traffic{
		UploadBytes: trafficStat.UploadBytes,
		APIPut:      trafficStat.APIPut,
	})
	return
}
