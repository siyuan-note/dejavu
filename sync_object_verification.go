package dejavu

import (
	"bytes"
	"context"
	"crypto/md5"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"maps"
	"os"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/siyuan-note/dejavu/cloud"
	"github.com/siyuan-note/dejavu/entity"
	"github.com/siyuan-note/dejavu/util"
	"github.com/siyuan-note/eventbus"
	"golang.org/x/sync/errgroup"
)

type syncObjectVerification struct {
	valid     bool
	chunkSize int64
}

// 只在 ETag 恰好等于已验证的本地编码字节摘要时省去下载。分段上传、弱标记和不透明版本号走内容核验。
func (repo *Repo) verifyStoredSyncObject(id string, chunk bool, stat cloud.SyncObjectStat) syncObjectVerification {
	data := repo.matchingSyncObject(id, stat)
	if data == nil {
		return syncObjectVerification{}
	}
	return repo.inspectSyncObject(id, chunk, data)
}

func (repo *Repo) matchingSyncObject(id string, stat cloud.SyncObjectStat) []byte {
	if stat.Size < minimumEncryptedObjectSize || !cloud.MayHaveSyncChecksum(stat.ETag) {
		return nil
	}
	_, name, err := repo.store.objectAbsPath(id)
	if err != nil {
		return nil
	}
	data, err := os.ReadFile(name)
	if err != nil || int64(len(data)) != stat.Size || !matchesSyncChecksum(stat.ETag, data) {
		return nil
	}
	return data
}

func matchesSyncChecksum(tag string, data []byte) bool {
	if !cloud.MayHaveSyncChecksum(tag) {
		return false
	}
	tag = tag[1 : len(tag)-1]
	var digest []byte
	if len(tag) == md5.Size*2 {
		hash := md5.New()
		if _, err := hash.Write(data); err != nil {
			return false
		}
		digest = hash.Sum(nil)
	} else {
		sum := sha256.Sum256(data)
		digest = sum[:]
	}
	return strings.EqualFold(tag, hex.EncodeToString(digest))
}

// 历史文件 ID 只含路径和秒级时间。即使密文摘要相同，也要从磁盘重新解码核对具体版本。
func (repo *Repo) matchesStoredLegacyFile(file *entity.File, stat cloud.SyncObjectStat) bool {
	data := repo.matchingSyncObject(file.ID, stat)
	if data == nil {
		return false
	}
	raw, err := repo.store.decodeData(data)
	if err != nil {
		return false
	}
	stored, err := decodeCloudFile(file.ID, raw)
	return err == nil && stored.Updated == file.Updated && equalSyncFileVersion(stored, file)
}

func (repo *Repo) inspectSyncObject(id string, chunk bool, encoded []byte) syncObjectVerification {
	data, err := repo.store.decodeData(encoded)
	if err != nil {
		return syncObjectVerification{}
	}
	if chunk {
		return syncObjectVerification{valid: util.Hash(data) == id, chunkSize: int64(len(data))}
	}
	file, err := decodeCloudFile(id, data)
	return syncObjectVerification{valid: err == nil && file.ContentID() == id}
}

func (repo *Repo) verifySyncObject(id string, chunk bool, stat cloud.SyncObjectStat, version *syncObjectVersion) (syncObjectVerification, int64, error) {
	key, err := objectKey(id)
	if err != nil {
		return syncObjectVerification{}, 0, err
	}
	var data []byte
	var tag string
	if s3, ok := repo.cloud.(*cloud.S3); ok && version != nil {
		data, _, tag, err = s3.DownloadFileRecord(key, nil)
	} else {
		data, err = repo.cloud.DownloadObject(key)
	}
	n := int64(len(data))
	if canceled := repo.checkoutCanceled(); canceled != nil {
		return syncObjectVerification{}, n, canceled
	}
	if err != nil {
		return syncObjectVerification{}, n, err
	}
	match := repo.inspectSyncObject(id, chunk, data)
	if version != nil {
		// 列表和 GET 可能跨越一次改写，不能把旧内容绑定到新版本，也不能据此修复同名对象。
		actual := repo.syncVersion("", downloadedObject{encoded: data, etag: tag})
		if actual.sameChecksum(stat.ETag) {
			actual.ETag = stat.ETag
		}
		if stat.ConflictsWith(cloud.SyncObjectStat{Size: n, ETag: actual.tag()}) {
			return syncObjectVerification{}, n, ErrCloudSyncChanged
		}
		if match.valid && actual.matches(stat, true) {
			actual.Chunk, actual.ChunkSize = chunk, match.chunkSize
			*version = actual
		}
	}
	return match, n, nil
}

// 先批量筛出缺失对象。已有对象即使大小相同也要验证，异构客户端产生的不同编码只要可恢复就继续复用。
func (repo *Repo) checkStoredSyncObjects(ids []string, chunkCount int, objects map[string]cloud.SyncObjectStat, verified map[string]int64, traffic *TrafficStat, syncContext map[string]interface{}) (map[string]bool, error) {
	if err := repo.checkoutCanceled(); err != nil {
		return nil, err
	}
	_, local := repo.cloud.(*cloud.Local)
	needsUpload := make([]bool, len(ids))
	sizes := make([]int64, chunkCount)
	var mu sync.Mutex
	var repair bool
	manual := traffic.s3Legacy != nil && traffic.s3Legacy.manual
	// 单向上传已经重新查询所有对象。缓存只替代逐项解码，不能代替查询或补写缺失对象。
	var saved map[string]syncObjectVersion
	var validators map[string]bool
	var versions []syncObjectVersion
	if manual && repo.isCloudS3() && repo.syncSource != "" {
		traffic.s3Legacy.reusedObjects = 0
		saved = repo.readSyncCache(s3ObjectCache).Versions
		validators = confirmedSyncValidators(uniqueSyncValidators(saved), saved, objects)
		versions = make([]syncObjectVersion, len(ids))
	}
	completed, last := 0, time.Now()
	advance := func() {
		mu.Lock()
		defer mu.Unlock()
		completed++
		if completed == len(ids) || time.Since(last) >= 200*time.Millisecond {
			eventbus.Publish(eventbus.EvtCloudBeforeFixObjects, syncContext, completed, len(ids))
			last = time.Now()
		}
	}
	checks, ctx := errgroup.WithContext(context.Background())
	checks.SetLimit(min(8, max(1, repo.cloud.GetConcurrentReqs())))
	for i, id := range ids {
		if ctx.Err() != nil {
			break
		}
		stat, found := objects[id]
		if !found && !local {
			needsUpload[i] = true
			if manual {
				advance()
			}
			continue
		}
		chunk := i < chunkCount
		var version *syncObjectVersion
		if versions != nil {
			version = &versions[i]
			if prior, ok := saved[id]; ok && prior.Chunk == chunk && prior.matches(stat, true) &&
				(prior.Validator == "" || validators[prior.Validator]) {
				*version = prior
				traffic.s3Legacy.reusedObjects++
				if chunk {
					sizes[i] = prior.ChunkSize
				}
				advance()
				continue
			}
		}
		checks.Go(func() (err error) {
			if manual {
				defer func() {
					if err == nil {
						advance()
					}
				}()
			}
			if err := ctx.Err(); err != nil {
				return err
			}
			if err := repo.checkoutCanceled(); err != nil {
				return err
			}
			if match := repo.verifyStoredSyncObject(id, chunk, stat); match.valid {
				if version != nil {
					*version = syncObjectVersion{Chunk: chunk, ChunkSize: match.chunkSize, Size: stat.Size, ETag: stat.ETag}
				}
				if chunk {
					sizes[i] = match.chunkSize
				}
				return nil
			}
			match, n, err := repo.verifySyncObject(id, chunk, stat, version)
			mu.Lock()
			traffic.APIGet++
			traffic.DownloadBytes += n
			repair = repair || (err == nil && !match.valid)
			mu.Unlock()
			if errors.Is(err, cloud.ErrCloudObjectNotFound) {
				// 已列到对象却读不到内容，可能是并发改写或存储端暂时不一致，不能直接覆盖。
				if stat.Size > 0 || stat.ETag != "" {
					return ErrCloudSyncChanged
				}
				needsUpload[i] = true
				return nil
			}
			if err != nil {
				return err
			}
			// 查询与读取的长度不一致时，无法判定是传输中断还是对象已被替换，不能据此发起修复。
			if stat.Size > 0 && n != stat.Size {
				return ErrCloudSyncChanged
			}
			if (local || repo.isCloudSiYuan()) && !match.valid {
				// 本地同步和官方云仅创建缺失对象，不会覆盖损坏的同名对象。
				return fmt.Errorf("%w: invalid existing sync object %s", cloud.ErrCloudCheckFailed, id)
			}
			if chunk {
				sizes[i] = match.chunkSize
			}
			needsUpload[i] = !match.valid
			return nil
		})
	}
	if err := checks.Wait(); err != nil {
		return nil, err
	}
	if repair {
		if err := repo.checkSyncWriteSource(traffic, syncContext, true); err != nil {
			return nil, err
		}
	}
	if err := repo.checkoutCanceled(); err != nil {
		return nil, err
	}
	missing := make(map[string]bool)
	var current map[string]syncObjectVersion
	// 全部命中且没有待淘汰的条目时，不再复制、比较整张版本表。
	if versions != nil && (len(saved) != len(ids) || traffic.s3Legacy.reusedObjects != len(ids)) {
		current = make(map[string]syncObjectVersion, len(versions))
	}
	for i, needed := range needsUpload {
		if current != nil && versions[i].tag() != "" {
			current[ids[i]] = versions[i]
		}
		if needed {
			missing[ids[i]] = true
		} else if i < chunkCount && verified != nil {
			verified[ids[i]] = sizes[i]
		}
	}
	if current != nil && !maps.Equal(saved, current) {
		repo.writeSyncCache(s3ObjectCache, "", current)
	}
	return missing, repo.checkoutCanceled()
}

// 解码失败也可能是另一套仓库密钥。同一分块在不同仓库中使用相同的 ID，覆盖前必须核对同步和备份引用。
func (repo *Repo) checkSyncWriteSource(traffic *TrafficStat, syncContext map[string]interface{}, repair bool) error {
	n, head, err := repo.downloadCloudLatest0(syncContext, cloudIndexFresh, &cloudSyncBase{})
	traffic.APIGet++
	traffic.DownloadBytes += n
	if err != nil {
		return err
	}
	if repair && head.ID != "" && head.AesKeyVerifyVal == "" {
		return fmt.Errorf("%w: cannot confirm repository key for legacy sync index", cloud.ErrCloudCheckFailed)
	}
	if !repair && head.ID != "" && head.AesKeyVerifyVal != "" {
		return nil
	}
	return repo.checkTaggedSyncSources(head.ID, repair, traffic, syncContext)
}

// 旧快照没有密钥校验值，允许继续添加新对象，但不能据此确认已有对象已损坏并覆盖它。
func (repo *Repo) checkTaggedSyncSources(headID string, repair bool, traffic *TrafficStat, syncContext map[string]interface{}) error {
	tags, err := repo.cloud.GetTags()
	traffic.APIGet++
	if err != nil {
		return err
	}
	// 同一快照可能有多个标签，只需下载一次。检查失败时等待已启动的读取退出，不能开始写入。
	seen := map[string]bool{headID: true}
	var ids []string
	for _, tag := range tags {
		if tag == nil || !util.IsValidID(tag.ID) {
			return cloud.ErrCloudCheckFailed
		}
		if !seen[tag.ID] {
			seen[tag.ID] = true
			ids = append(ids, tag.ID)
		}
	}
	var mu sync.Mutex
	err = cloud.ReadMetadataBatch(repo.cloud, len(ids), func(i int) error {
		if canceled := repo.checkoutCanceled(); canceled != nil {
			return canceled
		}
		length, index, readErr := repo.downloadCloudIndex(ids[i], syncContext)
		mu.Lock()
		traffic.APIGet++
		traffic.DownloadBytes += length
		mu.Unlock()
		if readErr != nil {
			return readErr
		}
		if repair && index.AesKeyVerifyVal == "" {
			return fmt.Errorf("%w: cannot confirm repository key for legacy backup index", cloud.ErrCloudCheckFailed)
		}
		return nil
	})
	if err != nil {
		return err
	}
	if !repair && len(tags) == 0 {
		return nil
	}
	return repo.checkCloudLease("before-object-write")
}

// 同一批上传的各个工作协程只写自己的回执。已核验的同名对象无需再查。
type syncUploadReceipt struct {
	legacyChecksum bool
	id             string
	size           int64
	tag            string
	file           *entity.File
	readBytes      int64
}

func (repo *Repo) uploadEncodedObject(id string, encoded []byte, file *entity.File, receipt *syncUploadReceipt) (int64, error) {
	key, err := objectKey(id)
	if err != nil {
		return 0, err
	}
	var length int64
	var tag string
	writer, conditional := repo.cloud.(conditionalCloudRef)
	legacy := conditional && file != nil && file.ID != file.ContentID()
	if legacy {
		// 查询后仍可能有其他设备抢先写入同一旧 ID，创建冲突时保留已有版本。
		length, tag, err = uploadConditionalBytes(writer, key, encoded, "", false)
		if errors.Is(err, cloud.ErrCloudObjectChanged) {
			return 0, ErrCloudSyncChanged
		}
		if errors.Is(err, cloud.ErrCloudConditionalWriteUnsupported) {
			old, readErr := repo.readLegacySyncFile(id)
			if readErr != nil {
				return 0, readErr
			}
			if old != nil {
				return 0, ErrCloudSyncChanged
			}
			if readErr = repo.checkCloudLease("before-legacy-create"); readErr != nil {
				return 0, readErr
			}
			if dav, ok := repo.cloud.(*cloud.WebDAV); ok {
				return uploadWebDAVObject(dav, key, id, encoded, file, receipt)
			}
			length, err = repo.cloud.UploadBytes(key, encoded, false)
		} else if err == nil && repo.isCloudWebDAV() {
			// 条件创建已回读并逐字节比较，无需重复查询。
			receipt.readBytes = length
			return length, nil
		}
	} else if dav, ok := repo.cloud.(*cloud.WebDAV); ok {
		return uploadWebDAVObject(dav, key, id, encoded, file, receipt)
	} else if s3, ok := repo.cloud.(*cloud.S3); ok {
		length, tag, err = s3.UploadBytesWithVersion(key, encoded, false)
	} else {
		length, err = repo.cloud.UploadBytes(key, encoded, false)
	}
	if err != nil {
		return 0, err
	}
	_, local := repo.cloud.(*cloud.Local)
	if length == 0 && (local || repo.isCloudSiYuan()) {
		// 只创建不可变对象时，同名对象必须能还原本次要上传的内容。
		receipt.readBytes, err = repo.verifyExistingSyncObject(id, file)
		return 0, err
	}
	if repo.isCloudS3() || repo.isCloudSiYuan() {
		if length != int64(len(encoded)) {
			return 0, fmt.Errorf("%w: incomplete upload %s", cloud.ErrCloudCheckFailed, id)
		}
		if repo.isCloudSiYuan() {
			// 官方云查询可能返回编码字节的 MD5。直接利用待传数据计算，无需再次读盘。
			sum := md5.New()
			if _, err := sum.Write(encoded); err == nil {
				tag = hex.EncodeToString(sum.Sum(nil))
			}
		}
		*receipt = syncUploadReceipt{id: id, size: length, tag: tag, file: file}
		if legacy && repo.isCloudS3() {
			receipt.legacyChecksum = matchesSyncChecksum(tag, encoded)
		}
	}
	return length, nil
}

// 支持内容摘要的 WebDAV 仍批量确认版本。其他服务直接回读新写入的编码字节，取代逐个 PROPFIND，
// 不解密、不重新读取本地文件，已存在且已核验的对象不进入此路径。
func uploadWebDAVObject(dav *cloud.WebDAV, key, id string, encoded []byte, file *entity.File, receipt *syncUploadReceipt) (int64, error) {
	length, tag, err := dav.UploadSyncBytes(key, encoded)
	if err != nil {
		return 0, err
	}
	if length != int64(len(encoded)) {
		return 0, cloud.ErrCloudCheckFailed
	}
	if len(strongFileETag(tag)) == md5.Size*2+2 {
		digest := md5.New()
		if _, err = digest.Write(encoded); err == nil && strings.EqualFold(tag[1:len(tag)-1], hex.EncodeToString(digest.Sum(nil))) {
			*receipt = syncUploadReceipt{id: id, size: length, tag: tag, file: file}
			return length, nil
		}
	}
	got, _, err := dav.DownloadFileRecord(key)
	receipt.readBytes = int64(len(got))
	if err != nil {
		return 0, fmt.Errorf("%w: read uploaded object %s: %w", cloud.ErrCloudCheckFailed, id, err)
	}
	if !bytes.Equal(got, encoded) {
		return 0, fmt.Errorf("%w: inconsistent uploaded object %s", cloud.ErrCloudCheckFailed, id)
	}
	return length, nil
}

func (repo *Repo) verifyExistingSyncObject(id string, file *entity.File) (int64, error) {
	key, err := objectKey(id)
	if err != nil {
		return 0, err
	}
	data, err := repo.downloadCloudObject(key)
	if err != nil {
		return 0, err
	}
	n := int64(len(data.encoded))
	if file == nil {
		if util.Hash(data.decoded) == id {
			return n, nil
		}
	} else {
		remote, err := decodeCloudFile(id, data.decoded)
		if err != nil {
			return n, err
		}
		if remote.Updated == file.Updated && equalSyncFileVersion(file, remote) {
			return n, nil
		}
	}
	return n, fmt.Errorf("%w: inconsistent existing sync object %s", cloud.ErrCloudCheckFailed, id)
}

// 上传接口返回成功不代表对象已经可见。发布引用或清除修复报告前只批量检查本轮新增的数据。
// 目录查询不提供长度时回读正文。无变化或只复用已有对象时不发起额外查询。
func (repo *Repo) confirmSyncUploads(receipts []syncUploadReceipt, traffic *TrafficStat) error {
	for i := range receipts {
		if receipts[i].readBytes > 0 {
			traffic.APIGet++
			traffic.DownloadBytes += receipts[i].readBytes
		}
	}
	receipts = slices.DeleteFunc(receipts, func(receipt syncUploadReceipt) bool {
		return receipt.id == ""
	})
	if len(receipts) == 0 {
		return nil
	}
	if err := repo.checkoutCanceled(); err != nil {
		return err
	}
	ids := make([]string, len(receipts))
	for i := range receipts {
		ids[i] = receipts[i].id
	}
	if backend, ok := repo.cloud.(*cloud.SiYuan); ok {
		for i := 0; i < len(ids); i += syncObjectBatchSize {
			if err := repo.checkoutCanceled(); err != nil {
				return err
			}
			end := min(i+syncObjectBatchSize, len(ids))
			missing, stats, err := backend.GetChunkStats(ids[i:end])
			traffic.APIGet++
			if err != nil {
				return err
			}
			if len(missing) > 0 {
				return fmt.Errorf("%w: uploaded object missing %s", cloud.ErrCloudCheckFailed, missing[0])
			}
			// 旧服务只返回缺失清单。
			if stats != nil {
				if err = repo.checkUploadReceipts(receipts[i:end], stats, traffic); err != nil {
					return err
				}
			}
		}
		return repo.checkoutCanceled()
	}
	backend, ok := repo.cloud.(cloud.SyncObjectLookup)
	if !ok {
		return cloud.ErrCloudCheckFailed
	}
	stats, err := repo.lookupUploadObjects(backend, ids, traffic)
	if err != nil {
		return err
	}
	if err := repo.checkUploadReceipts(receipts, stats, traffic); err != nil {
		return err
	}
	if traffic.s3Legacy != nil {
		for _, receipt := range receipts {
			if !receipt.legacyChecksum {
				continue
			}
			stat := stats[receipt.id]
			if strings.EqualFold(stat.ETag, receipt.tag) && stat.Size == receipt.size {
				traffic.s3Legacy.remember(receipt.id, syncObjectVersion{Content: receipt.file.ContentID(), ETag: stat.ETag, Size: stat.Size})
			}
		}
	}
	return nil
}

func (repo *Repo) checkUploadReceipts(receipts []syncUploadReceipt, stats map[string]cloud.SyncObjectStat, traffic *TrafficStat) error {
	if err := repo.checkoutCanceled(); err != nil {
		return err
	}
	var unread []syncUploadReceipt
	for _, receipt := range receipts {
		stat, ok := stats[receipt.id]
		if !ok || (stat.Size > 0 && stat.Size != receipt.size) {
			return fmt.Errorf("%w: missing or truncated uploaded object %s", cloud.ErrCloudCheckFailed, receipt.id)
		}
		if stat.ETag != "" && receipt.tag != "" && !strings.HasPrefix(stat.ETag, "W/") && !strings.HasPrefix(receipt.tag, "W/") {
			matches := strings.Trim(stat.ETag, "\"") == strings.Trim(receipt.tag, "\"")
			if repo.isCloudSiYuan() {
				matches = strings.EqualFold(strings.Trim(stat.ETag, "\""), receipt.tag)
			}
			if !matches && repo.isCloudS3() && cloud.MayHaveSyncChecksum(stat.ETag) && strings.EqualFold(stat.ETag, receipt.tag) {
				// PUT 和 LIST 的摘要大小写可能不同，只有与实际编码字节匹配才能放行。
				matches = receipt.legacyChecksum || repo.matchingSyncObject(receipt.id, stat) != nil
			}
			if !matches {
				return fmt.Errorf("%w: uploaded object version changed %s", cloud.ErrCloudCheckFailed, receipt.id)
			}
		}
		if stat.Size <= 0 || (repo.isCloudWebDAV() && (strongFileETag(stat.ETag) == "" || strongFileETag(receipt.tag) == "")) {
			unread = append(unread, receipt)
		}
	}
	if len(unread) == 0 {
		return nil
	}
	var mu sync.Mutex
	return cloud.ReadMetadataBatch(repo.cloud, len(unread), func(i int) error {
		receipt := unread[i]
		n, err := repo.verifyExistingSyncObject(receipt.id, receipt.file)
		mu.Lock()
		traffic.APIGet++
		traffic.DownloadBytes += n
		mu.Unlock()
		if err != nil {
			return fmt.Errorf("%w: read uploaded object %s: %w", cloud.ErrCloudCheckFailed, receipt.id, err)
		}
		return nil
	})
}
