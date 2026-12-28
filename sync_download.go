package dejavu

import (
	stdcontext "context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"hash"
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
	// 本地同 ID 的旧对象可能使总大小不符。只允许用逐个核实的快照版本再校验一次。
	return files, checkSyncIndexSize(index, size)
}

func checkSyncIndexSize(index *entity.Index, size int64) error {
	if (index.Size != 0 || index.AesKeyVerifyVal != "") && size != index.Size {
		return fmt.Errorf("%w: inconsistent size in sync index %s", cloud.ErrCloudCheckFailed, index.ID)
	}
	return nil
}

func (repo *Repo) downloadMissingSyncFiles(index *entity.Index, traffic *TrafficStat, check *legacyFileCheck, context map[string]interface{}) ([]*entity.File, map[string]legacyFileVersion, error) {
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

const syncPrefetchKey = "dejavuSyncPrefetch"

// 启动预取与后台同步之间会重新打开仓库。只在紧接着的一轮同步中复用直接从云端读取的旧文件记录。
type syncPrefetch struct {
	path, source string
	head         *entity.Index
	versions     map[string]legacyFileVersion
}

func (repo *Repo) fetchSyncFiles(index *entity.Index, traffic *TrafficStat, context map[string]interface{}, recovery *legacySyncRecovery) ([]*entity.File, error) {
	check := repo.newLegacyFileCheck(index, false)
	defer check.addTraffic(traffic)
	_, downloaded, err := repo.downloadMissingSyncFiles(index, traffic, check, context)
	if err != nil {
		return nil, err
	}

	files, sizeErr := repo.readSyncIndexFiles(index)
	if sizeErr != nil && (files == nil || recovery == nil) {
		return nil, sizeErr
	}
	base, err := repo.localSyncBaseline()
	if err != nil {
		return nil, err
	}
	if base.ID != "" && base.ID == index.ID && !sameSyncManifest(base, index) {
		return nil, cloud.ErrCloudCheckFailed
	}

	// 锁内重新读取的来源、快照及清单必须仍然一致。以本轮新下载的记录为准，后续仍核对内容和云端摘要。
	if prefetch, _ := context[syncPrefetchKey].(*syncPrefetch); prefetch != nil && len(prefetch.versions) > 0 &&
		prefetch.path == repo.Path && prefetch.source == repo.syncSource &&
		syncHeadKey(prefetch.head) == syncHeadKey(index) && sameSyncManifest(prefetch.head, index) {
		maps.Copy(prefetch.versions, downloaded)
		downloaded = prefetch.versions
	}
	if err = repo.verifyLegacySyncFiles(files, downloaded, traffic, context, recovery, index, check); err != nil {
		return nil, err
	}
	if recovery == nil || len(recovery.versions) == 0 {
		if sizeErr != nil {
			return nil, sizeErr
		}
		return files, nil
	}
	// 清单可能分别指向本地和远端版本。恢复时按清单选出的整组记录重新核对，不能混用另一版大小。
	if sizeErr != nil || len(recovery.displaced) > 0 {
		if err = recovery.versions.checkSize(index, files); err != nil {
			return nil, err
		}
	}
	if err = repo.prepareLegacySyncFiles(files, recovery, context); err != nil {
		return nil, err
	}
	return files, nil
}

// EvtVerifyLegacySyncFiles 报告当前快照已核对的旧文件数和总数，包含从同一来源恢复的进度。
const EvtVerifyLegacySyncFiles = "repo.verifyLegacySyncFiles"

func (repo *Repo) verifyLegacySyncFiles(files []*entity.File, downloaded map[string]legacyFileVersion, traffic *TrafficStat, context map[string]interface{}, recovery *legacySyncRecovery, index *entity.Index, check *legacyFileCheck) error {
	// 3.9.0 及更早版本的同步基点可能已经复用了同路径、同秒但分块不同的旧文件。
	// 只有当前来源已核实的版本和本轮直接从云端获取的版本可以作为复用分块的依据。
	// 历史快照独立核对，不能覆盖当前同步的断点进度。
	start := time.Now()
	var head string
	if index != nil {
		head = index.ID
	}
	cache := head != "" && repo.syncSource != ""
	var saved legacySyncFiles
	if cache {
		saved = repo.readLegacySyncFiles()
	}
	// 摘要不匹配可能是本地同 ID 的旧文件有分歧。核实后按快照对应的记录再次校验，不能用续传缓存绕过摘要。
	hasProof := index != nil && len(index.FileVersionsMAC) != 0
	matched := hasProof && hmac.Equal(index.FileVersionsMAC, repo.fileVersionsMAC(head, files))
	manual := traffic.s3Legacy != nil && traffic.s3Legacy.manual
	reusable := (!hasProof && saved.Head == head) || matched
	// 不能把本轮与摘要不符的记录写成该快照的续传依据。
	cache = cache && (!hasProof || matched)
	current := make(map[string]legacyFileVersion)
	var conflicts legacySyncConflicts
	if recovery != nil {
		*recovery = legacySyncRecovery{versions: legacySyncConflicts{}}
		conflicts = recovery.versions
	}
	var exactTimes legacySyncConflicts
	finish := func() error {
		if err := repo.checkoutCanceled(); err != nil {
			return err
		}
		if hasProof && len(conflicts) > 0 {
			if err := repo.checkFileVersions(index, files, conflicts); err != nil {
				return err
			}
		} else if len(exactTimes) > 0 {
			// 同秒同内容也必须先按云端原始毫秒时间核验摘要。独立备份由调用方核对，不能复用同步缓存。
			if hasProof {
				if err := repo.checkFileVersions(index, files, exactTimes); err != nil {
					return err
				}
			}
			if manual {
				for i, file := range files {
					if original := exactTimes[file.Path]; original != nil {
						files[i] = original
					}
				}
			} else {
				traffic.legacyTimes = exactTimes
			}
		} else if hasProof && !matched {
			return fmt.Errorf("%w: file versions disagree with snapshot %s", ErrCloudHistoryMismatch, index.ID)
		}
		if traffic.s3Legacy != nil {
			traffic.s3Legacy.versions = current
		}
		return nil
	}
	var pending []*entity.File
	var tagged []string
	var validators map[string]bool
	if !manual && !reusable && repo.isCloudS3() {
		validators = uniqueLegacyValidators(saved.Versions)
	}
	for _, file := range files {
		version := file.ContentID()
		if file.ID == version {
			continue
		}
		traffic.hasLegacyFiles = true
		received := downloaded[file.ID]
		previous := saved.Versions[file.ID]
		// 中断续查限定到同一快照。跨快照时允许复用官方云清单实际核对过的分块，不能只凭同一个来源和旧 ID。
		if received.Content == version || previous.Content == version {
			err := check.verify(file, false)
			if err != nil && !errors.Is(err, ErrCloudHistoryMismatch) {
				return err
			}
			if err == nil {
				if received.Content == version {
					current[file.ID] = received
					continue
				}
				if !reusable && check.hasManifest() {
					reusable = true
				}
				// 单向覆盖上传需要确认旧对象仍在云端，不能只凭同一快照的续验记录跳过检查。
				if reusable && !manual {
					current[file.ID] = previous
					continue
				}
				if (previous.ETag != "" || validators[previous.Validator]) && (!repo.isCloudS3() || previous.Size > 0) {
					tagged = append(tagged, file.ID)
				}
			}
		}
		pending = append(pending, file)
	}
	total := len(current) + len(pending)
	var versions map[string]cloud.SyncObjectStat
	var fromList bool
	var requests, reads, localMatches, missing, batchMatches int
	if total > 0 {
		reused := len(current)
		defer func() {
			logging.LogInfof("legacy sync file verification [total=%d, reused=%d, batch=%d, local=%d, lists/stats=%d, gets=%d, missing=%d, cost=%s]", total, reused, batchMatches, localMatches, requests, reads, missing, time.Since(start))
		}()
	}
	if len(pending) > 0 {
		eventbus.Publish(EvtVerifyLegacySyncFiles, context, len(current), total)
		if err := repo.checkoutCanceled(); err != nil {
			return err
		}
		// S3 批量预取版本。不同设备可能使用不同密文，列表不全或摘要不符时仍读取原始记录。
		// 已有每条记录的可信版本时直接逐项比较，避免再次计算整组摘要。
		batch := matched && len(tagged) < len(pending) && len(index.LegacyObjectsMAC) == sha256.Size && repo.isCloudS3()
		if s3, ok := repo.cloud.(*cloud.S3); ok && (manual || batch || len(tagged) > 0) {
			ids := make([]string, 0, len(pending))
			for _, file := range pending {
				ids = append(ids, file.ID)
			}
			var err error
			versions, requests, err = s3.LookupLegacyObjectVersions(ids, len(validators) > 0, batch)
			fromList = requests > 0
			if err != nil {
				traffic.APIGet += requests
				if errors.Is(err, cloud.ErrCloudObjectChanged) {
					return ErrCloudSyncChanged
				}
				return err
			}
		}
		if backend, ok := repo.cloud.(cloud.SyncObjectLookup); ok && requests == 0 && len(tagged) > 0 {
			versions, requests = backend.GetSyncObjects(tagged)
		}
		traffic.APIGet += requests
		if traffic.s3Legacy != nil {
			traffic.s3Legacy.listed = versions
		}
		if batch && len(versions) >= len(pending) && hmac.Equal(index.LegacyObjectsMAC, repo.legacyObjectsMAC(index, files, current, versions)) {
			for _, file := range pending {
				stat := versions[file.ID]
				current[file.ID] = legacyFileVersion{Content: file.ContentID(), ETag: stat.ETag, Size: stat.Size}
			}
			batchMatches = len(pending)
		} else {
			validators = confirmedLegacyValidators(validators, saved.Versions, versions)
			for _, id := range tagged {
				previous, stat := saved.Versions[id], versions[id]
				if previous.Validator != "" && !validators[previous.Validator] {
					continue
				}
				if previous.matches(stat, repo.isCloudS3()) {
					current[id] = previous
					batchMatches++
				}
			}
		}
		if batchMatches > 0 {
			pending = slices.DeleteFunc(pending, func(file *entity.File) bool { return current[file.ID].Content != "" })
			eventbus.Publish(EvtVerifyLegacySyncFiles, context, len(current), total)
		}
	}
	// 中途取消不推进同步基点，只保存当前快照已经核对的部分。
	defer func() {
		// 清单或摘要已证明跨快照可复用时，不为更新快照 ID 重写整份未变化的缓存。
		if cache && (len(current) > 0 || len(saved.Versions) > 0) && (!reusable || !maps.Equal(saved.Versions, current)) {
			repo.writeLegacySyncFiles(head, current)
		}
	}()
	if len(pending) == 0 {
		return finish()
	}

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
			stat, listed := versions[file.ID]
			var record legacyFileVersion
			var displaced *entity.File
			remote := file
			localMatch := listed && repo.isCloudS3() && repo.matchesStoredLegacyFile(file, stat)
			if localMatch {
				record = legacyFileVersion{Content: file.ContentID(), ETag: stat.ETag, Size: stat.Size}
			} else {
				var n int64
				var err error
				remote, record, n, err = repo.readLegacyFileVersion(file.ID)
				mu.Lock()
				reads++
				traffic.APIGet++
				traffic.DownloadBytes += n
				mu.Unlock()
				if err != nil {
					return err
				}
				if listed && repo.isCloudS3() {
					// LIST 明确给出零长度与 HEAD 不可用时的未知长度不同。
					if record.sameChecksum(stat.ETag) {
						record.ETag = stat.ETag
					}
					if remote == nil || fromList && stat.Size == 0 || stat.ConflictsWith(cloud.SyncObjectStat{Size: n, ETag: record.tag()}) {
						return ErrCloudSyncChanged
					}
				}
				if remote == nil {
					// 同一快照的手动上传可以修补缺失记录，但不能将缺失对象记入已验证集合。
					if !manual || !traffic.s3Legacy.repairMissing || (hasProof && !matched) {
						return fmt.Errorf("%w: missing cloud file %s: %w", cloud.ErrCloudCheckFailed, file.ID, cloud.ErrCloudObjectNotFound)
					}
				} else if err = check.verify(remote, false); err != nil {
					// 旧客户端按本地版本生成清单，但云端同 ID 的对象可能没有被覆盖。仅允许双向同步
					// 用完整匹配该清单的本地旧记录恢复，准备合并时仍须读回并验证双方的全部分块。
					if recovery == nil || !errors.Is(err, ErrCloudHistoryMismatch) ||
						!isLegacySyncConflict(file, remote) || check.verify(file, false) != nil {
						return err
					}
					displaced = remote
				}
			}
			mu.Lock()
			defer mu.Unlock()
			if localMatch {
				localMatches++
			}
			if remote == nil {
				missing++
				if traffic.s3Legacy.missing == nil {
					traffic.s3Legacy.missing = make(map[string]bool)
				}
				traffic.s3Legacy.missing[file.ID] = true
			} else if displaced != nil {
				if recovery.displaced == nil {
					recovery.displaced = make(map[string]*entity.File)
				}
				recovery.displaced[file.Path] = displaced
				conflicts[file.Path] = file
			} else if conflicts == nil && file.Updated != remote.Updated && (manual || hasProof || index == nil) && equalSyncFileVersion(file, remote) && isLegacySyncConflict(file, remote) {
				if exactTimes == nil {
					exactTimes = legacySyncConflicts{}
				}
				exactTimes[file.Path] = remote
				current[file.ID] = record
			} else if !equalSyncFileVersion(file, remote) || (file.Updated != remote.Updated && (conflicts != nil && !repo.isCloudSiYuan() || hasProof)) {
				if conflicts == nil || !isLegacySyncConflict(file, remote) {
					return fmt.Errorf("%w [%s]", ErrCloudHistoryMismatch, file.ID)
				}
				// 同秒内仅毫秒不同也会影响快照摘要。双向合并保留原记录，并为实际云端版本生成内容 ID。
				// 不将存在分歧的旧 ID 记入校验缓存，发布失败后必须重新读取云端版本。
				conflicts[file.Path] = remote
			} else {
				current[file.ID] = record
			}
			eventbus.Publish(EvtVerifyLegacySyncFiles, context, len(current)+len(conflicts)+missing, total)
			// 移动端进程可能在收到取消信号前被回收，定期保存以限制重试开销。
			if cache && len(current) < total && time.Since(lastSave) >= 15*time.Second {
				repo.writeLegacySyncFiles(head, current)
				lastSave = time.Now()
			}
			return nil
		})
	}
	if err := checks.Wait(); err != nil {
		return err
	}
	return finish()
}

// 将版本摘要绑定到快照 ID、文件顺序和实际内容。只在索引中携带摘要，不额外暴露文件路径和分块列表。
// 复用每条记录的编码缓冲区，避免为每个文件生成独立的 JSON 或分块清单。
type fileVersionsDigest struct {
	mac hash.Hash
	buf []byte
}

func (store *Store) newFileVersionsDigest(head string) fileVersionsDigest {
	if len(store.AesKey) == 0 {
		return fileVersionsDigest{}
	}
	mac := hmac.New(sha256.New, store.AesKey)
	mac.Write([]byte("siyuan-sync-file-versions-v1\x00" + head))
	return fileVersionsDigest{mac: mac, buf: make([]byte, 0, 256)}
}

func (d *fileVersionsDigest) add(file *entity.File) {
	buf := append(d.buf[:0], file.ID...)
	buf = binary.LittleEndian.AppendUint64(buf, uint64(len(file.Path)))
	buf = append(buf, file.Path...)
	buf = binary.LittleEndian.AppendUint64(buf, uint64(file.Updated))
	buf = binary.LittleEndian.AppendUint64(buf, uint64(file.Size))
	buf = binary.LittleEndian.AppendUint64(buf, uint64(len(file.Chunks)))
	for _, chunk := range file.Chunks {
		buf = append(buf, chunk...)
	}
	d.mac.Write(buf)
	d.buf = buf
}

func (d *fileVersionsDigest) check(index *entity.Index) error {
	if len(index.FileVersionsMAC) != 0 && (d.mac == nil || !hmac.Equal(index.FileVersionsMAC, d.mac.Sum(nil))) {
		return fmt.Errorf("%w: file versions disagree with snapshot %s", ErrCloudHistoryMismatch, index.ID)
	}
	return nil
}

func (repo *Repo) fileVersionsMAC(head string, files []*entity.File) []byte {
	d := repo.store.newFileVersionsDigest(head)
	if d.mac == nil {
		return nil
	}
	for _, file := range files {
		d.add(file)
	}
	return d.mac.Sum(nil)
}

func (repo *Repo) checkFileVersions(index *entity.Index, files []*entity.File, conflicts legacySyncConflicts) error {
	if len(index.FileVersionsMAC) == 0 {
		return nil
	}
	d := repo.store.newFileVersionsDigest(index.ID)
	if d.mac != nil {
		for _, file := range files {
			if remote := conflicts[file.Path]; remote != nil && remote.ID == file.ID {
				file = remote
			}
			d.add(file)
		}
	}
	return d.check(index)
}

const legacySyncFilesName = "sync-legacy-files.json"

// 只保存当前云端快照中的旧文件。缓存缺失或损坏只会重新核对，不影响旧客户端读取仓库。
type legacyFileVersion struct {
	Content   string `json:"content"`
	ETag      string `json:"etag,omitempty"`
	Size      int64  `json:"size,omitempty"`
	Validator string `json:"validator,omitempty"`
}

type legacySyncFiles struct {
	Head     string                       `json:"head"`
	Versions map[string]legacyFileVersion `json:"versions"`
	MAC      []byte                       `json:"mac"`
}

func (repo *Repo) legacySyncMAC(head string, versions map[string]legacyFileVersion) []byte {
	mac := hmac.New(sha256.New, repo.store.AesKey)
	enc := json.NewEncoder(mac)
	if enc.Encode("siyuan-sync-legacy-files-v2") != nil || enc.Encode(repo.syncSource) != nil || enc.Encode(head) != nil || enc.Encode(versions) != nil {
		return nil
	}
	return mac.Sum(nil)
}

func (repo *Repo) readLegacySyncFiles() legacySyncFiles {
	if repo.syncSource == "" || len(repo.store.AesKey) == 0 {
		return legacySyncFiles{}
	}
	data, err := os.ReadFile(filepath.Join(repo.Path, legacySyncFilesName))
	var cache legacySyncFiles
	if err != nil || json.Unmarshal(data, &cache) != nil || len(cache.MAC) != sha256.Size || !hmac.Equal(cache.MAC, repo.legacySyncMAC(cache.Head, cache.Versions)) {
		return legacySyncFiles{}
	}
	return cache
}

func (repo *Repo) writeLegacySyncFiles(head string, versions map[string]legacyFileVersion) {
	if repo.syncSource == "" || len(repo.store.AesKey) == 0 {
		return
	}
	cache := legacySyncFiles{Head: head, Versions: versions, MAC: repo.legacySyncMAC(head, versions)}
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
