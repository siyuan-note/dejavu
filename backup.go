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
	"os"
	"path"
	"strings"
	"time"

	"github.com/88250/gulu"
	"github.com/siyuan-note/dejavu/cloud"
	"github.com/siyuan-note/dejavu/entity"
	"github.com/siyuan-note/eventbus"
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
	check := repo.newLegacyFileCheck(index, true)
	downloadStat, _, err := repo.downloadCloudFilesPut(fetchFileIDs, check, context)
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
	if err = repo.verifyLegacySyncFiles(files, downloadStat.CloudFileVersions, traffic, context, nil, nil, check); err != nil {
		return
	}
	if err = repo.checkFileVersions(index, files, traffic.legacyTimes); err != nil {
		return
	}
	if len(traffic.legacyTimes) > 0 && len(index.FileVersionsMAC) != 0 {
		// 云端原始摘要已经通过验证。保留本地同内容旧记录，按实际落盘版本生成本地摘要，不改写云端或其他历史。
		local := *index
		local.FileVersionsMAC = repo.fileVersionsMAC(index.ID, files)
		local.LegacyObjectsMAC = nil
		index = &local
	}
	check.addTraffic(traffic)
	downloadFileCount += traffic.DownloadFileCount
	downloadBytes += traffic.DownloadBytes
	cloudDownloadBytes += traffic.DownloadBytes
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
	start := time.Now()
	index, encoded, err := repo.store.readIndex(id, false)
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

	if err = repo.checkFileVersions(index, files, nil); err != nil {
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
	traffic := &TrafficStat{}
	traffic.APIGet = 2
	readBytes, stored, readErr := repo.downloadCloudIndex(id, context)
	traffic.DownloadBytes = readBytes
	if readErr == nil {
		if !sameSyncManifest(stored, index) {
			err = fmt.Errorf("%w: inconsistent existing cloud index %s", cloud.ErrCloudCheckFailed, id)
			return
		}
		if !repo.isCloudS3() && !bytes.Equal(stored.FileVersionsMAC, index.FileVersionsMAC) {
			if err = repo.checkFileVersions(stored, files, nil); err != nil {
				return
			}
		}
	} else if !errors.Is(readErr, cloud.ErrCloudObjectNotFound) {
		err = readErr
		return
	}
	logging.LogInfof("cloud tag preparation [files=%d, index bytes=%d, cost=%s]", len(files), readBytes, time.Since(start))
	verifyStart := time.Now()
	if repo.isCloudS3() {
		// 与单向上传一样，重新列举旧记录和分块。恢复过的快照须按云端原始毫秒时间核对已发布的摘要。
		traffic.s3Legacy = &s3LegacyVerification{manual: true, repairMissing: true, backup: true}
		if len(stored.FileVersionsMAC) != 0 {
			if err = repo.verifyLegacySyncFiles(files, nil, traffic, context, nil, stored, nil); err != nil {
				return
			}
		}
	}
	if err = repo.uploadSyncObjects(files, traffic, context, syncUploadOptions{backup: true, existing: stored}); err != nil {
		return
	}
	logging.LogInfof("cloud tag objects [reads=%d, writes=%d, downloaded=%d, uploaded=%d, cost=%s]", traffic.APIGet-2, traffic.APIPut, traffic.DownloadBytes-readBytes, traffic.UploadBytes, time.Since(verifyStart))
	publishStart := time.Now()
	reads, writes, downloaded := traffic.APIGet, traffic.APIPut, traffic.DownloadBytes
	uploadFileCount, uploadChunkCount, uploadBytes = traffic.UploadFileCount, traffic.UploadChunkCount, traffic.UploadBytes
	// 复用已核实的云端索引。部分后端即使指定不覆盖也会写入，重传本地副本会抹掉摘要或校验清单。
	switch {
	case readErr != nil && repo.isCloudSiYuan():
		err = repo.uploadNewSiYuanBackup(index, files, traffic, context)
	case !repo.isCloudSiYuan() && traffic.hasLegacyFiles && (readErr != nil || len(stored.FileVersionsMAC) == 0):
		snapshot := *index
		if readErr == nil {
			// 旧快照首次用于独立备份。只补充版本摘要，保留云端备注和原有清单引用。
			if err = repo.checkCloudLease("before-backup-index-upgrade"); err != nil {
				return
			}
			snapshot = *stored
		}
		snapshot.LegacyObjectsMAC = nil
		snapshot.FileVersionsMAC = repo.fileVersionsMAC(index.ID, files)
		eventbus.Publish(eventbus.EvtCloudBeforeUploadIndex, context, index.ID)
		err = repo.uploadBackupMetadata("indexes/"+index.ID, &snapshot, traffic, readErr == nil)
	case readErr != nil:
		err = repo.uploadIndex(index, encoded, traffic, context)
	}
	if err != nil {
		return
	}

	if err = repo.checkCloudLease("before-tag-publish"); err != nil {
		return
	}
	ref := "refs/tags/" + tag
	eventbus.Publish(eventbus.EvtCloudBeforeUploadRef, context, ref)
	length, err := repo.cloud.UploadBytes(ref, []byte(id), true)
	if err != nil {
		return
	}
	// 上传接口返回成功仍可能读不到目标或只能读到旧标签。回读确认后再通知调用方备份成功。
	got, err := repo.cloud.DownloadObject(ref)
	if err != nil {
		return
	}
	if string(got) != id {
		err = fmt.Errorf("%w: backup tag readback mismatch", cloud.ErrCloudCheckFailed)
		return
	}
	repo.rememberCloudTag("tags/" + tag)
	logging.LogInfof("cloud tag publication [reads=%d, writes=%d, downloaded=%d, cost=%s, total=%s]", traffic.APIGet-reads+1, traffic.APIPut-writes+1, traffic.DownloadBytes-downloaded+int64(len(got)), time.Since(publishStart), time.Since(start))
	uploadFileCount, uploadBytes = traffic.UploadFileCount+1, traffic.UploadBytes+length
	go repo.cloud.AddTraffic(&cloud.Traffic{
		UploadBytes: uploadBytes, DownloadBytes: traffic.DownloadBytes + int64(len(got)),
		APIGet: traffic.APIGet + 1, APIPut: traffic.APIPut + 1,
	})
	return
}

// 只写入云端副本，不改写本机快照。同名对象必须与本次准备发布的内容一致。
func (repo *Repo) uploadBackupMetadata(key string, value any, traffic *TrafficStat, overwrite bool) error {
	raw, err := gulu.JSON.MarshalJSON(value)
	if err != nil {
		return err
	}
	data := repo.store.compressEncoder.EncodeAll(raw, nil)
	return repo.writeMetadata(key, data, traffic, nil, overwrite)
}

// 官方云按索引里的校验清单保留仍在使用的分块。
func (repo *Repo) uploadNewSiYuanBackup(index *entity.Index, files []*entity.File, traffic *TrafficStat, context map[string]interface{}) error {
	check := newCloudCheckIndex(index.ID, files)
	snapshot := *index
	snapshot.CheckIndexID = check.ID
	eventbus.Publish(eventbus.EvtCloudBeforeUploadCheckIndex, context)
	if err := repo.uploadBackupMetadata("check/indexes/"+check.ID, check, traffic, false); err != nil {
		return err
	}
	eventbus.Publish(eventbus.EvtCloudBeforeUploadIndex, context, index.ID)
	return repo.uploadBackupMetadata("indexes/"+index.ID, &snapshot, traffic, false)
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
