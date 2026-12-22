package dejavu

import (
	"crypto/sha256"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"time"

	"github.com/siyuan-note/dejavu/cloud"
	"github.com/siyuan-note/dejavu/entity"
	"github.com/siyuan-note/dejavu/util"
	"github.com/siyuan-note/logging"
	"golang.org/x/sync/errgroup"
)

func sameSyncManifest(a, b *entity.Index) bool {
	return a.Count == b.Count && a.Size == b.Size && slices.Equal(a.Files, b.Files)
}

// 相同快照 ID 允许备注等元数据不同，文件清单必须一致。快速路径也在推进同步点前核对。
func (repo *Repo) downloadSyncHead(local *entity.Index, context map[string]interface{}, mode cloudIndexMode, base *cloudSyncBase) (int64, *entity.Index, error) {
	length, remote, err := repo.downloadCloudLatest0(context, mode, base)
	if err == nil && remote.ID == local.ID && !sameSyncManifest(remote, local) {
		err = fmt.Errorf("%w: inconsistent sync index %s", cloud.ErrCloudCheckFailed, remote.ID)
	}
	return length, remote, err
}

// 没有引用表示尚未初始化。已发布的空清单不能表示删除全部数据；早期没有校验值的快照可能未记录总数。
func validateSyncIndex(index *entity.Index) error {
	if index.ID == "" {
		return nil
	}
	if len(index.Files) == 0 || index.Size < 0 ||
		((index.Count != 0 || index.AesKeyVerifyVal != "") && index.Count != len(index.Files)) {
		return fmt.Errorf("%w: incomplete sync index %s", cloud.ErrCloudCheckFailed, index.ID)
	}
	return nil
}

// 在路径规整和计算删除差异前检查原始清单，防止重复路径覆盖另一条记录。
func (repo *Repo) syncIndexFiles(index *entity.Index) ([]*entity.File, error) {
	if err := validateSyncIndex(index); err != nil {
		return nil, err
	}
	files := make([]*entity.File, 0, len(index.Files))
	paths := make(map[string]bool, len(index.Files))
	var size int64
	for _, id := range index.Files {
		file, err := repo.store.GetFile(id)
		if err != nil {
			return nil, err
		}
		if file == nil || file.ID != id || file.Path == "" || paths[file.Path] || file.Size < 0 || len(file.Chunks) == 0 {
			return nil, fmt.Errorf("%w: invalid sync file %s in index %s", cloud.ErrCloudCheckFailed, id, index.ID)
		}
		paths[file.Path] = true
		size += file.Size
		files = append(files, file)
	}
	if (index.Size != 0 || index.AesKeyVerifyVal != "") && size != index.Size {
		return nil, fmt.Errorf("%w: inconsistent size in sync index %s", cloud.ErrCloudCheckFailed, index.ID)
	}
	return files, nil
}

func (repo *Repo) fetchSyncFiles(index *entity.Index, traffic *TrafficStat, context map[string]interface{}) ([]*entity.File, error) {
	missing, err := repo.localNotFoundFiles(index.Files)
	if err != nil {
		return nil, err
	}
	stat, _, err := repo.downloadCloudFilesPut(missing, context)
	if err != nil {
		return nil, err
	}
	traffic.DownloadBytes += stat.CloudBytes
	traffic.DownloadFileCount += len(missing)
	traffic.APIGet += len(missing) - stat.PeerCount
	traffic.PeerDownloadBytes += stat.PeerBytes
	traffic.PeerDownloadFileCount += stat.PeerCount
	traffic.PeerFallbackCount += stat.PeerFallbackCount

	files, err := repo.syncIndexFiles(index)
	if err != nil || len(missing) == len(files) {
		return files, err
	}
	// 旧文件 ID 只含路径和整秒时间。首次从当前来源复用本机已有的旧记录时，核对云端正文分块。
	// 同源基点中的记录和本轮刚下载的记录无需再读。无法读取本机基点时保守地重新核对。
	base, err := repo.localSyncBaseline()
	if err != nil {
		return nil, err
	}
	if base.ID == index.ID {
		if !sameSyncManifest(base, index) {
			return nil, cloud.ErrCloudCheckFailed
		}
		return files, nil
	}
	known := make(map[string]bool, len(base.Files)+len(missing))
	for _, id := range base.Files {
		known[id] = true
	}
	for _, id := range missing {
		known[id] = true
	}
	var checks errgroup.Group
	checks.SetLimit(max(1, repo.cloud.GetConcurrentReqs()))
	for _, file := range files {
		if known[file.ID] || file.ID == file.ContentID() {
			continue
		}
		traffic.APIGet++
		checks.Go(func() error {
			absent, err := repo.checkLegacySyncFile(file)
			if absent {
				return fmt.Errorf("%w: missing cloud file %s", cloud.ErrCloudCheckFailed, file.ID)
			}
			return err
		})
	}
	return files, checks.Wait()
}

// 单向上传不依赖旧来源，检查本机已验证的文件记录时不向当前云端请求旧快照。
func (repo *Repo) localSyncBaseline() (*entity.Index, error) {
	changed, err := repo.syncSourceChanged()
	if err != nil || changed {
		return &entity.Index{}, err
	}
	ref, err := os.ReadFile(filepath.Join(repo.Path, "refs", "latest-sync"))
	if err != nil || !validSyncBaseline(string(ref)) {
		return &entity.Index{}, nil
	}
	base, err := repo.store.GetIndex(string(ref))
	if err != nil || base.ID != string(ref) || !base.VerifyAESKey(repo.store.AesKey) || validateSyncIndex(base) != nil {
		return &entity.Index{}, nil
	}
	return base, nil
}

// downloadCloudIndexData 仅对索引解压和解析失败重下两次，不重试鉴权或密钥验证失败。
// validate 每次调用均应解析到新对象，避免失败尝试留下的字段污染后续结果。
func (repo *Repo) downloadCloudIndexData(key string, validate func([]byte) error) (downloadBytes int64, err error) {
	return readCloudIndexData(key, repo.cloud.DownloadObject, validate)
}

func readCloudIndexData(key string, fetch func(string) ([]byte, error), validate func([]byte) error) (downloadBytes int64, err error) {
	for attempt := 1; attempt <= 3; attempt++ {
		if attempt > 1 {
			time.Sleep(time.Duration(attempt-1) * 100 * time.Millisecond)
		}
		data, downloadErr := fetch(key)
		downloadBytes += int64(len(data))
		if nil != downloadErr {
			// 已读到坏对象后出现不存在响应，不能按首次创建处理，否则可能覆盖历史列表。
			if attempt > 1 && errors.Is(downloadErr, cloud.ErrCloudObjectNotFound) {
				return downloadBytes, fmt.Errorf("cloud index [%s] disappeared during retry: %w", key, err)
			}
			return downloadBytes, downloadErr
		}

		decoded, decodeErr := util.DecodeCloudMetadata(data)
		stage := "decompress"
		err = decodeErr
		if errors.Is(err, util.ErrCloudMetadataTooLarge) {
			// 体积超限是确定性错误，重试只会重复下载和解码
			return downloadBytes, err
		}
		if nil == err {
			stage = "parse"
			err = validate(decoded)
		}
		if nil == err {
			return
		}
		// 仅记录长度和摘要，不输出可能包含用户信息的对象正文。
		logging.LogWarnf("read cloud index [%s] failed [attempt=%d/3, stage=%s, bytes=%d, sha256=%x, decodedBytes=%d, decodedSHA256=%x]: %s",
			key, attempt, stage, len(data), sha256.Sum256(data), len(decoded), sha256.Sum256(decoded), err)
	}
	return downloadBytes, fmt.Errorf("read cloud index [%s] failed after 3 attempts: %w", key, err)
}
