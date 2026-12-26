package dejavu

import (
	stdcontext "context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"sync"
	"time"

	"github.com/88250/gulu"
	"github.com/siyuan-note/dejavu/cloud"
	"github.com/siyuan-note/dejavu/entity"
	"github.com/siyuan-note/dejavu/util"
	"github.com/siyuan-note/eventbus"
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
	files, err := repo.readSyncIndexFiles(index)
	if err != nil {
		return nil, err
	}
	return files, nil
}

func (repo *Repo) readSyncIndexFiles(index *entity.Index) ([]*entity.File, error) {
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
		// 本地同 ID 的旧对象可能使总大小不符。只允许用逐个核实的云端版本再校验一次。
		return files, fmt.Errorf("%w: inconsistent size in sync index %s", cloud.ErrCloudCheckFailed, index.ID)
	}
	return files, nil
}

func (repo *Repo) downloadMissingSyncFiles(index *entity.Index, traffic *TrafficStat, check *legacyFileCheck, context map[string]interface{}) ([]*entity.File, map[string]string, error) {
	missing, err := repo.localNotFoundFiles(index.Files)
	if err != nil {
		return nil, nil, err
	}
	stat, files, err := repo.downloadCloudFilesPut(missing, check, context)
	if err != nil {
		return nil, nil, err
	}
	traffic.DownloadBytes += stat.CloudBytes
	traffic.DownloadFileCount += len(missing)
	traffic.APIGet += len(missing) - stat.PeerCount
	traffic.PeerDownloadBytes += stat.PeerBytes
	traffic.PeerDownloadFileCount += stat.PeerCount
	traffic.PeerFallbackCount += stat.PeerFallbackCount
	return files, stat.CloudFileVersions, nil
}

func (repo *Repo) fetchSyncFiles(index *entity.Index, traffic *TrafficStat, context map[string]interface{}, conflicts legacySyncConflicts) ([]*entity.File, error) {
	check := repo.newLegacyFileCheck(index, false)
	defer check.addTraffic(traffic)
	_, downloaded, err := repo.downloadMissingSyncFiles(index, traffic, check, context)
	if err != nil {
		return nil, err
	}

	files, sizeErr := repo.readSyncIndexFiles(index)
	if sizeErr != nil && (files == nil || conflicts == nil) {
		return nil, sizeErr
	}
	base, err := repo.localSyncBaseline()
	if err != nil {
		return nil, err
	}
	if base.ID != "" && base.ID == index.ID && !sameSyncManifest(base, index) {
		return nil, cloud.ErrCloudCheckFailed
	}

	if err = repo.verifyLegacySyncFiles(files, downloaded, traffic, context, conflicts, true, check); err != nil {
		return nil, err
	}
	if err = conflicts.checkSize(index, files, sizeErr); err != nil {
		return nil, err
	}
	if len(conflicts) != 0 {
		if err = repo.prepareLegacySyncFiles(files, conflicts, context); err != nil {
			return nil, err
		}
	}
	return files, nil
}

// EvtVerifyLegacySyncFiles 报告当前快照已核对的旧文件数和总数，包含从同一来源恢复的进度。
const EvtVerifyLegacySyncFiles = "repo.verifyLegacySyncFiles"

func (repo *Repo) verifyLegacySyncFiles(files []*entity.File, downloaded map[string]string, traffic *TrafficStat, context map[string]interface{}, conflicts legacySyncConflicts, cache bool, check *legacyFileCheck) error {
	// 3.9.0 及更早版本的同步基点可能已经复用了同路径、同秒但分块不同的旧文件。
	// 只有当前来源已核实的版本和本轮直接从云端获取的版本可以作为复用分块的依据。
	// 历史快照独立核对，不能覆盖当前同步的断点进度。
	var verified map[string]string
	if cache {
		verified = repo.readLegacySyncFiles()
	}
	current := make(map[string]string)
	var pending []*entity.File
	for _, file := range files {
		version := file.ContentID()
		if file.ID == version {
			continue
		}
		// 缓存可能早于本次校验清单。版本冲突时复读云端，仍允许正常处理本机同 ID 的另一版本。
		if verified[file.ID] == version || downloaded[file.ID] == version {
			err := check.verify(file, false)
			if err != nil && !errors.Is(err, ErrCloudHistoryMismatch) {
				return err
			}
			if err == nil {
				current[file.ID] = version
				continue
			}
		}
		pending = append(pending, file)
	}
	// 中途取消或出错也保留已核实的版本。缓存不推进同步基点，未完成的记录下次仍要核对。
	defer func() {
		if cache && !maps.Equal(verified, current) {
			repo.writeLegacySyncFiles(current)
		}
	}()
	if len(pending) == 0 {
		return repo.checkoutCanceled()
	}

	total := len(current) + len(pending)
	eventbus.Publish(EvtVerifyLegacySyncFiles, context, len(current), total)
	lastSave := time.Now()
	var mu sync.Mutex
	checks, ctx := errgroup.WithContext(stdcontext.Background())
	checks.SetLimit(max(1, repo.cloud.GetConcurrentReqs()))
	for _, file := range pending {
		if ctx.Err() != nil || repo.checkoutCanceled() != nil {
			break
		}
		checks.Go(func() error {
			if err := ctx.Err(); err != nil {
				return err
			}
			remote, err := repo.readLegacySyncFile(file.ID)
			if err != nil {
				return err
			}
			if remote == nil {
				return fmt.Errorf("%w: missing cloud file %s: %w", cloud.ErrCloudCheckFailed, file.ID, cloud.ErrCloudObjectNotFound)
			}
			if err = check.verify(remote, false); err != nil {
				return err
			}
			mu.Lock()
			defer mu.Unlock()
			if !equalSyncFileVersion(file, remote) {
				if conflicts == nil || !isLegacySyncConflict(file, remote) {
					return fmt.Errorf("%w [%s]", ErrCloudHistoryMismatch, file.ID)
				}
				// 不将存在分歧的旧 ID 记入校验缓存，发布失败后必须重新读取云端版本。
				conflicts[file.Path] = remote
			} else {
				current[file.ID] = file.ContentID()
			}
			eventbus.Publish(EvtVerifyLegacySyncFiles, context, len(current)+len(conflicts), total)
			// 移动端进程可能在收到取消信号前被回收，定期保存以限制重试开销。
			if cache && len(current) < total && time.Since(lastSave) >= 15*time.Second {
				repo.writeLegacySyncFiles(current)
				lastSave = time.Now()
			}
			return nil
		})
		traffic.APIGet++
	}
	if err := checks.Wait(); err != nil {
		return err
	}
	return repo.checkoutCanceled()
}

const legacySyncFilesName = "sync-legacy-files.json"

// 只保存当前云端快照中的旧文件。缓存缺失或损坏只会重新核对，不影响旧客户端读取仓库。
type legacySyncFiles struct {
	Versions map[string]string `json:"versions"`
	MAC      []byte            `json:"mac"`
}

func (repo *Repo) legacySyncMAC(versions map[string]string) []byte {
	mac := hmac.New(sha256.New, repo.store.AesKey)
	enc := json.NewEncoder(mac)
	if enc.Encode("siyuan-sync-legacy-files-v1") != nil || enc.Encode(repo.syncSource) != nil || enc.Encode(versions) != nil {
		return nil
	}
	return mac.Sum(nil)
}

func (repo *Repo) readLegacySyncFiles() map[string]string {
	if repo.syncSource == "" || len(repo.store.AesKey) == 0 {
		return nil
	}
	data, err := os.ReadFile(filepath.Join(repo.Path, legacySyncFilesName))
	var cache legacySyncFiles
	if err != nil || json.Unmarshal(data, &cache) != nil || len(cache.MAC) != sha256.Size || !hmac.Equal(cache.MAC, repo.legacySyncMAC(cache.Versions)) {
		return nil
	}
	return cache.Versions
}

func (repo *Repo) writeLegacySyncFiles(versions map[string]string) {
	if repo.syncSource == "" || len(repo.store.AesKey) == 0 {
		return
	}
	cache := legacySyncFiles{Versions: versions, MAC: repo.legacySyncMAC(versions)}
	if data, err := json.Marshal(cache); err == nil {
		_ = gulu.File.WriteFileSafer(filepath.Join(repo.Path, legacySyncFilesName), data, 0600)
	}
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

// readCloudIndexData 仅对索引解压和解析失败重下两次，不重试鉴权或密钥验证失败。
// validate 每次调用均应解析到新对象，避免失败尝试留下的字段污染后续结果。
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
