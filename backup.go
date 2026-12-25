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
	"os"
	"path"
	"strings"

	"github.com/siyuan-note/dejavu/cloud"
	"github.com/siyuan-note/logging"
)

func (repo *Repo) DownloadIndex(id string, context map[string]interface{}) (downloadFileCount, downloadChunkCount int, downloadBytes int64, err error) {
	lock.Lock()
	defer lock.Unlock()

	downloadFileCount, downloadChunkCount, downloadBytes, err = repo.downloadIndex(id, context)
	return
}

func (repo *Repo) DownloadTagIndex(tag, id string, context map[string]interface{}) (downloadFileCount, downloadChunkCount int, downloadBytes int64, err error) {
	lock.Lock()
	defer lock.Unlock()

	downloadFileCount, downloadChunkCount, downloadBytes, err = repo.downloadIndex(id, context)
	if err != nil {
		return
	}

	// 更新本地标签
	err = repo.addTagLocked(id, tag)
	if nil != err {
		logging.LogErrorf("add tag failed: %s", err)
		return
	}

	return
}

func (repo *Repo) downloadIndex(id string, context map[string]interface{}) (downloadFileCount, downloadChunkCount int, downloadBytes int64, err error) {
	// 从云端下载标签指向的索引
	length, index, err := repo.downloadCloudIndex(id, context)
	if nil != err {
		logging.LogErrorf("download cloud index failed: %s", err)
		return
	}
	downloadFileCount++
	downloadBytes += length
	cloudDownloadBytes := length
	apiGet := 1
	if err = validateSyncIndex(index); err != nil {
		return
	}
	if stored, readErr := repo.store.getIndex(id, false); readErr == nil {
		if stored.ID != id || !sameSyncManifest(stored, index) {
			err = fmt.Errorf("%w: inconsistent existing index %s", cloud.ErrCloudCheckFailed, id)
			return
		}
	} else if !errors.Is(readErr, os.ErrNotExist) {
		err = readErr
		return
	}

	// 计算本地缺失的文件
	fetchFileIDs, err := repo.localNotFoundFiles(index.Files)
	if nil != err {
		logging.LogErrorf("get local not found files failed: %s", err)
		return
	}

	// 下载缺失文件并入库
	downloadStat, _, err := repo.downloadCloudFilesPut(fetchFileIDs, context)
	if nil != err {
		logging.LogErrorf("download cloud files put failed: %s", err)
		return
	}
	downloadBytes += downloadStat.CloudBytes + downloadStat.PeerBytes
	cloudDownloadBytes += downloadStat.CloudBytes
	downloadFileCount += len(fetchFileIDs)
	apiGet += len(fetchFileIDs) - downloadStat.PeerCount

	// 从文件列表中得到去重后的分块列表
	files, err := repo.syncIndexFiles(index)
	if err != nil {
		return
	}
	// 已缓存或来自局域网的旧文件 ID 可能对应另一版内容。无法核对时保留本地历史，不发布下载标签。
	traffic := &TrafficStat{}
	if err = repo.verifyLegacySyncFiles(files, downloadStat.CloudFileVersions, traffic, context, nil, false); err != nil {
		return
	}
	apiGet += traffic.APIGet
	cloudChunkIDs := repo.getChunks(files)

	// 计算本地缺失的分块
	fetchChunkIDs, err := repo.localNotFoundChunks(cloudChunkIDs)
	if nil != err {
		logging.LogErrorf("get local not found chunks failed: %s", err)
		return
	}

	// 下载分块并入库
	downloadStat, downloadErr := repo.downloadCloudChunksPut(fetchChunkIDs, context)
	err = downloadErr
	if nil != err {
		logging.LogErrorf("download chunks put failed: %s", err)
		return
	}
	downloadBytes += downloadStat.CloudBytes + downloadStat.PeerBytes
	cloudDownloadBytes += downloadStat.CloudBytes
	downloadChunkCount = len(fetchChunkIDs)
	apiGet += downloadChunkCount - downloadStat.PeerCount
	for _, file := range files {
		if err = repo.ensureFileChunks(file, context); err != nil {
			return
		}
	}

	// 更新本地索引
	err = repo.store.PutIndex(index)
	if nil != err {
		logging.LogErrorf("put index failed: %s", err)
		return
	}

	// 统计流量
	go repo.cloud.AddTraffic(&cloud.Traffic{DownloadBytes: cloudDownloadBytes, APIGet: apiGet})
	return
}

func (repo *Repo) UploadTagIndex(tag, id string, context map[string]interface{}) (uploadFileCount, uploadChunkCount int, uploadBytes int64, err error) {
	lock.Lock()
	defer lock.Unlock()

	target, err := repo.GetTag(tag)
	if err != nil {
		return
	}
	if target != id {
		err = fmt.Errorf("%w: local snapshot tag changed", ErrCloudSyncChanged)
		return
	}
	if err = repo.tryLockCloud("", context); err != nil {
		return
	}
	defer repo.unlockCloud(context)
	uploadFileCount, uploadChunkCount, uploadBytes, err = repo.uploadTagIndex(tag, id, context)
	if e, ok := err.(*os.PathError); ok && os.IsNotExist(err) {
		p := e.Path
		if !strings.Contains(p, "objects") {
			return
		}

		// 创建快照时存在的文件记录或分块在上传时可能已被外部程序移除。
		logging.LogErrorf("upload tag index failed: %s", err)
		err = ErrMissingBackupData
	}
	return
}

func (repo *Repo) uploadTagIndex(tag, id string, context map[string]interface{}) (uploadFileCount, uploadChunkCount int, uploadBytes int64, err error) {
	index, err := repo.store.getIndex(id, false)
	if err != nil {
		return
	}
	if index.ID != id || !index.VerifyAESKey(repo.store.AesKey) {
		err = cloud.ErrCloudCheckFailed
		return
	}
	files, err := repo.syncIndexFiles(index)
	if err != nil {
		return
	}

	availableSize := repo.cloud.GetAvailableSize()
	if availableSize <= index.Size {
		err = ErrCloudStorageSizeExceeded
		return
	}

	// 获取云端数据仓库统计信息
	cloudRepoSize, cloudBackupCount, err := repo.getCloudRepoStat()
	if nil != err {
		logging.LogErrorf("get cloud repo stat failed: %s", err)
		return
	}
	if 12 <= cloudBackupCount {
		err = ErrCloudBackupCountExceeded
		return
	}

	if availableSize <= cloudRepoSize+index.Size {
		err = ErrCloudStorageSizeExceeded
		return
	}

	// 备份需要独立可恢复。已发布的快照引用不保证文件记录和分块仍存在，也不能证明旧 ID 的版本相同。
	if _, stored, readErr := repo.downloadCloudIndex(id, context); readErr == nil {
		if !sameSyncManifest(stored, index) {
			err = fmt.Errorf("%w: inconsistent existing cloud index %s", cloud.ErrCloudCheckFailed, id)
			return
		}
	} else if !errors.Is(readErr, cloud.ErrCloudObjectNotFound) {
		err = readErr
		return
	}
	traffic := &TrafficStat{}
	traffic.APIGet = 2
	if err = repo.uploadSyncObjects(files, traffic, context, syncUploadOptions{backup: true}); err != nil {
		return
	}
	uploadFileCount, uploadChunkCount, uploadBytes = traffic.UploadFileCount, traffic.UploadChunkCount, traffic.UploadBytes
	apiGet, apiPut := traffic.APIGet, traffic.APIPut

	// 上传索引
	length, err := repo.uploadIndex(index, context)
	if nil != err {
		logging.LogErrorf("upload index failed: %s", err)
		return
	}
	uploadFileCount++
	uploadBytes += length
	apiPut++

	if err = repo.checkCloudLease("before-tag-publish"); err != nil {
		return
	}
	// 上传标签
	length, err = repo.updateCloudRef("refs/tags/"+tag, id, context)
	if nil != err {
		logging.LogErrorf("update cloud tag ref failed: %s", err)
		return
	}
	uploadFileCount++
	uploadBytes += length
	apiPut++

	// 统计流量
	go repo.cloud.AddTraffic(&cloud.Traffic{UploadBytes: uploadBytes, APIGet: apiGet, APIPut: apiPut})
	return
}

func (repo *Repo) getCloudRepoStat() (repoSize int64, backupCount int, err error) {
	repoStat, err := repo.cloud.GetStat()
	if nil != err {
		return
	}

	repoSize = repoStat.Sync.Size + repoStat.Backup.Size
	backupCount = repoStat.Backup.Count
	return
}

func (repo *Repo) RemoveCloudRepoTag(tag string) (err error) {
	key := path.Join("refs", "tags", tag)
	return repo.cloud.RemoveObject(key)
}
