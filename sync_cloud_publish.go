package dejavu

import (
	"context"
	"errors"
	"fmt"
	"path/filepath"
	"strings"
	"time"

	"github.com/88250/gulu"
	"github.com/siyuan-note/dejavu/cloud"
	"github.com/siyuan-note/dejavu/util"
	"github.com/siyuan-note/eventbus"
	"github.com/siyuan-note/logging"
)

const cloudLatestRef = "refs/latest"
const siYuanReadbackRetryTimeout = 7 * time.Second

// ErrSiYuanSyncPublishPending 表示旧引用仍可见，暂时无法确认最近一次官方云发布。
var ErrSiYuanSyncPublishPending = fmt.Errorf("waiting for the official cloud to confirm the published snapshot: %w", ErrCloudSyncChanged)

type cloudSyncRef struct {
	id     string
	etag   string
	exists bool
}

type cloudSyncSequence struct {
	listedLatest bool
	latestETag   string
	id           string
	number       int
	refs         []string
	err          error
}

type cloudSyncBase struct {
	ref          cloudSyncRef
	sequence     cloudSyncSequence
	verifiedHead string
}

type conditionalCloudRef interface {
	DownloadObjectIfChanged(key, etag string) ([]byte, string, bool, error)
	UploadBytesIfUnchanged(key string, data []byte, etag string, exists bool) (int64, error)
}

// S3 能返回本次条件写的版本，WebDAV 在条件写内完成逐字节核对。
func uploadConditionalBytes(writer conditionalCloudRef, key string, data []byte, tag string, exists bool) (int64, string, error) {
	if s3, ok := writer.(*cloud.S3); ok {
		return s3.UploadBytesIfUnchangedWithVersion(key, data, tag, exists)
	}
	length, err := writer.UploadBytesIfUnchanged(key, data, tag, exists)
	return length, "", err
}

func (repo *Repo) readCloudSyncRef(context map[string]interface{}, versioned bool) (ref cloudSyncRef, err error) {
	if err = repo.checkoutCanceled(); err != nil {
		return
	}
	eventbus.Publish(eventbus.EvtCloudBeforeDownloadRef, context, cloudLatestRef)
	var data []byte
	if dav, ok := repo.cloud.(*cloud.WebDAV); versioned && ok {
		data, ref.etag, err = dav.DownloadSyncRef(cloudLatestRef)
	} else if backend, ok := repo.cloud.(conditionalCloudReader); versioned && ok {
		data, ref.etag, _, err = backend.DownloadObjectIfChanged(cloudLatestRef, "")
	} else {
		data, err = repo.cloud.DownloadObject(cloudLatestRef)
	}
	if canceled := repo.checkoutCanceled(); canceled != nil {
		return ref, canceled
	}
	if errors.Is(err, cloud.ErrCloudObjectNotFound) {
		return cloudSyncRef{}, nil
	}
	if err != nil {
		return ref, err
	}
	ref.id = strings.TrimSpace(string(data))
	ref.exists = true
	return ref, nil
}

// 目录和 GET 提供的版本相互矛盾时，即使旧缓存的主引用恰好与序号相同，也不能推进同步点。
// 七牛 SDK 对压缩传输的 ETag 去掉 .gz 后缀，S3 等其他服务的版本标记仍按原值比较。
func (repo *Repo) cloudVersionMismatch(listed, got string) bool {
	if listed == "" || got == "" || strings.HasPrefix(listed, "W/") {
		return false
	}
	got = strings.Trim(got, "\"")
	if repo.isCloudSiYuan() {
		got = strings.TrimSuffix(got, ".gz")
	}
	return strings.Trim(listed, "\"") != got
}

// 主引用与序号引用分歧或条件写入冲突时，优先用对象列表独立确认 GET 读到的版本。
func (repo *Repo) confirmCloudSyncRef(ref cloudSyncRef, sequence cloudSyncSequence) error {
	if err := repo.checkoutCanceled(); err != nil {
		return err
	}
	if sequence.latestETag != "" && ref.etag != "" && !strings.HasPrefix(sequence.latestETag, "W/") {
		if repo.cloudVersionMismatch(sequence.latestETag, ref.etag) {
			return ErrCloudSyncChanged
		}
		return nil
	}
	// 部分存储的列表没有 ETag。重新向服务端验证主引用，遇到缓存切换则从头重试。
	reader, ok := repo.cloud.(conditionalCloudReader)
	if !ok {
		return ErrCloudSyncChanged
	}
	data, _, unchanged, err := reader.DownloadObjectIfChanged(cloudLatestRef, ref.etag)
	if err != nil {
		return err
	}
	if !unchanged && strings.TrimSpace(string(data)) != ref.id {
		return ErrCloudSyncChanged
	}
	return repo.checkoutCanceled()
}

// checkCloudSyncBase 在跨过下载、编辑确认或上传阶段后核对用于合并的云端版本。
func (repo *Repo) checkCloudSyncBase(base cloudSyncBase, context map[string]interface{}, stage string) error {
	if repo.isCloudS3() || repo.isCloudSiYuan() {
		sequence := repo.getSeqNumLatest()
		if sequence.err != nil {
			return sequence.err
		}
		if sequence.number != base.sequence.number || sequence.id != base.sequence.id ||
			repo.cloudVersionMismatch(sequence.latestETag, base.ref.etag) ||
			repo.cloudVersionMismatch(sequence.latestETag, base.sequence.latestETag) ||
			(sequence.listedLatest && !base.ref.exists) {
			logging.LogWarnf("cloud sync validation failed [stage=%s, reason=sequence-changed, expected=%d, observed=%d, snapshot_changed=%t]",
				stage, base.sequence.number, sequence.number, sequence.id != base.sequence.id)
			return ErrCloudSyncChanged
		}
	}
	return repo.checkCloudSyncRefAndLease(base.ref, context, stage)
}

func (repo *Repo) checkCloudSyncRefAndLease(expected cloudSyncRef, context map[string]interface{}, stage string) error {
	ref, err := repo.readCloudSyncRef(context, true)
	if err != nil {
		return err
	}
	if ref != expected {
		logging.LogWarnf("cloud sync validation failed [stage=%s, reason=reference-changed, existence_changed=%t, snapshot_changed=%t, etag_changed=%t]",
			stage, ref.exists != expected.exists, ref.id != expected.id, ref.etag != expected.etag)
		return ErrCloudSyncChanged
	}
	return repo.checkCloudLease(stage)
}

func (repo *Repo) publishCloudSyncRef(base cloudSyncBase, id string, context map[string]interface{}) (int64, error) {
	eventbus.Publish(eventbus.EvtCloudBeforeUploadRef, context, cloudLatestRef)
	if err := repo.checkCloudSyncBase(base, context, "before-publish"); err != nil {
		return 0, err
	}
	data := []byte(id)
	if backend, ok := repo.cloud.(conditionalCloudRef); ok {
		length, err := backend.UploadBytesIfUnchanged(cloudLatestRef, data, base.ref.etag, base.ref.exists)
		if errors.Is(err, cloud.ErrCloudObjectChanged) {
			if s3, ok := repo.cloud.(*cloud.S3); ok {
				return repo.resolveS3PublishConflict(s3, base, id, context, err)
			}
			logging.LogWarnf("cloud sync validation failed [stage=publish, reason=conditional-write-conflict]")
			return 0, ErrCloudSyncChanged
		}
		if err == nil && repo.isCloudS3() {
			// 条件写成功也需要核对主引用。WebDAV 已在条件写方法内完成回读。
			return length, repo.verifyPublishedCloudSyncRef(base.ref, id)
		}
		if !errors.Is(err, cloud.ErrCloudConditionalWriteUnsupported) {
			return length, err
		}
		// 服务不支持条件 PUT 时，重试前再次核对用于合并的版本和锁。
		if err = repo.checkCloudSyncBase(base, context, "before-fallback-publish"); err != nil {
			return 0, err
		}
	}
	// 发布已核实的快照 ID，避免重读本地 refs/latest 时把另一份未上传的快照发布到云端。
	length, err := repo.cloud.UploadBytes(cloudLatestRef, data, true)
	if err != nil {
		return length, err
	}
	return length, repo.verifyPublishedCloudSyncRef(base.ref, id)
}

// 条件写入的成功响应可能丢失，SDK 重发同一请求后会遇到冲突。先核对主引用和独立的对象列表，
// 只有它们与同步基点一致且仍持有锁时才允许按原条件重试。冲突本身不能授权普通覆盖。
func (repo *Repo) resolveS3PublishConflict(s3 *cloud.S3, base cloudSyncBase, id string, context map[string]interface{}, writeErr error) (int64, error) {
	probeZOS := false
	for attempt := range 2 {
		retry := attempt == 0 && errors.Is(writeErr, cloud.ErrS3WriteRetryable)
		if retry {
			ctx := s3.Context()
			select {
			case <-ctx.Done():
				return 0, ctx.Err()
			case <-time.After(200 * time.Millisecond):
			}
		}
		ref, err := repo.readCloudSyncRef(context, true)
		if err != nil {
			return 0, err
		}
		sequence := repo.getSeqNumLatest()
		if sequence.err != nil {
			return 0, sequence.err
		}
		published := ref.exists && ref.id == id && ref.id != base.ref.id
		sequenceChanged := sequence.number != base.sequence.number || sequence.id != base.sequence.id
		logging.LogInfof("S3 conditional write readback [exists=%t, listed=%t, matches_base=%t, matches_target=%t, sequence_changed=%t, retried=%t]",
			ref.exists, sequence.listedLatest, ref == base.ref, published, sequenceChanged, attempt > 0)
		if sequenceChanged || sequence.listedLatest != ref.exists {
			break
		}
		if !published && ((!retry && !probeZOS) || ref != base.ref) {
			break
		}
		if ref.exists {
			if err = repo.confirmCloudSyncRef(ref, sequence); err != nil {
				return 0, err
			}
		}
		if err = repo.checkCloudLease("s3-conflict-readback"); err != nil {
			return 0, err
		}
		if published {
			return int64(len(id)), nil
		}
		if probeZOS {
			if !matchesZOSBase(sequence, base) {
				break
			}
			length, err := repo.uploadZOSFallback(s3, cloudLatestRef, []byte(id), base.ref.etag, func() error {
				current := repo.getSeqNumLatest()
				if current.err != nil {
					return current.err
				}
				if !matchesZOSBase(current, base) {
					return ErrCloudSyncChanged
				}
				return repo.checkCloudSyncRefAndLease(base.ref, context, "before-zos-publish")
			})
			if err != nil {
				return length, err
			}
			return length, repo.verifyPublishedCloudSyncRef(base.ref, id)
		}
		etag := base.ref.etag
		unquoted, ok := errors.AsType[*cloud.S3UnquotedETagError](writeErr)
		if ok {
			etag = unquoted.ETag
			logging.LogInfof("retrying S3 conditional write with unquoted If-Match [stage=publish]")
		}
		length, err := s3.UploadBytesIfUnchanged(cloudLatestRef, []byte(id), etag, base.ref.exists)
		if err == nil {
			return length, repo.verifyPublishedCloudSyncRef(base.ref, id)
		}
		if errors.Is(err, cloud.ErrCloudConditionalWriteUnsupported) {
			break
		}
		if !errors.Is(err, cloud.ErrCloudObjectChanged) {
			return length, err
		}
		probeZOS = ok && errors.Is(err, cloud.ErrS3UnquotedETagRejected)
	}
	logging.LogWarnf("cloud sync validation failed [stage=publish, reason=conditional-write-conflict]")
	return 0, ErrCloudSyncChanged
}

// 兼容覆盖要求列表明确给出与原始 GET 一致的强版本，不能仅凭序号未变就确认原版本。
func matchesZOSBase(sequence cloudSyncSequence, base cloudSyncBase) bool {
	return sequence.listedLatest && sequence.number == base.sequence.number && sequence.id == base.sequence.id &&
		(sequence.latestETag == base.ref.etag || sequence.latestETag == strings.Trim(base.ref.etag, "\""))
}

func (repo *Repo) uploadZOSFallback(s3 *cloud.S3, key string, data []byte, etag string, check func() error) (int64, error) {
	lease := repo.cloudLease
	if lease == nil {
		return 0, ErrCloudSyncChanged
	}
	if lease.zosFallback == nil {
		lease.zosFallback = s3.ProbeZOSIfMatch()
	}
	if err := s3.Context().Err(); err != nil {
		return 0, err
	}
	if lease.zosFallback == nil {
		return 0, ErrCloudSyncChanged
	}
	length, err := lease.zosFallback.UploadBytes(key, data, etag, check)
	if errors.Is(err, cloud.ErrCloudObjectChanged) {
		return 0, ErrCloudSyncChanged
	}
	return length, err
}

func (repo *Repo) verifyPublishedCloudSyncRef(base cloudSyncRef, id string) error {
	var got []byte
	var err error
	backend, isSiYuan := repo.cloud.(*cloud.SiYuan)
	if isSiYuan {
		got, err = backend.DownloadPublishedSyncRef()
	} else {
		got, err = repo.cloud.DownloadObject(cloudLatestRef)
	}
	if err != nil {
		return err
	}
	if string(got) == id {
		return repo.checkCloudLease("after-publish")
	}
	if isSiYuan && matchesPreviousSyncRef(base, id, got) {
		return repo.retryPublishedSiYuanSyncRef(backend, base, id)
	}
	return cloudSyncReadbackMismatch(base, id, got)
}

func matchesPreviousSyncRef(base cloudSyncRef, id string, got []byte) bool {
	return base.exists && base.id != "" && base.id != id && strings.TrimSpace(string(got)) == base.id
}

func cloudSyncReadbackMismatch(base cloudSyncRef, id string, got []byte) error {
	logging.LogWarnf("cloud sync validation failed [stage=after-publish, reason=reference-readback-mismatch, matches_previous_snapshot=%t, matches_uploaded_snapshot=%t]",
		matchesPreviousSyncRef(base, id, got), strings.TrimSpace(string(got)) == id)
	return ErrCloudSyncChanged
}

// retryPublishedSiYuanSyncRef 在旧引用短暂可见时重读，所有回读与锁检查共用一个时限。
func (repo *Repo) retryPublishedSiYuanSyncRef(backend *cloud.SiYuan, base cloudSyncRef, id string) (err error) {
	parent := backend.Context()
	ctx, cancel := context.WithTimeout(parent, siYuanReadbackRetryTimeout)
	defer cancel()
	defer func() {
		if parentErr := parent.Err(); parentErr != nil {
			err = parentErr
		} else if ctx.Err() != nil {
			logging.LogWarnf("cloud sync validation failed [stage=after-publish, reason=reference-readback-retry-timeout]")
			err = ErrSiYuanSyncPublishPending
		}
	}()

	started := time.Now()
	offsets := [...]time.Duration{1500 * time.Millisecond, 4 * time.Second, 6 * time.Second}
	for attempt, offset := range offsets {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(time.Until(started.Add(offset))):
		}
		if err := ctx.Err(); err != nil {
			return err
		}
		if err := repo.checkSiYuanReadbackLease(ctx, backend, "before-readback-retry"); err != nil {
			return err
		}
		got, err := backend.DownloadPublishedSyncRefWithContext(ctx)
		if err != nil {
			return err
		}
		if string(got) == id {
			if err := repo.checkSiYuanReadbackLease(ctx, backend, "after-publish"); err != nil {
				return err
			}
			logging.LogInfof("SiYuan sync ref readback recovered [retries=%d, elapsed=%s]", attempt+1, time.Since(started))
			return nil
		}
		if !matchesPreviousSyncRef(base, id, got) {
			return cloudSyncReadbackMismatch(base, id, got)
		}
	}
	logging.LogWarnf("cloud sync validation failed [stage=after-publish, reason=reference-readback-retries-exhausted]")
	return ErrSiYuanSyncPublishPending
}

const cloudHistoryKey = "indexes-v2.json"

type cloudHistoryVersion struct {
	digest string
	etag   string
}

func strongMetadataETag(tag string) string {
	if len(tag) <= 2 || strings.HasPrefix(tag, "W/") {
		return ""
	}
	return usableCloudSnapshotETag(tag)
}

// 历史清单由同步和清理共同维护。版本必须与本次解码的字节来自同一次读取。
func (repo *Repo) readCloudHistory() ([]byte, cloudHistoryVersion, error) {
	var data []byte
	var tag string
	var err error
	if reader, ok := repo.cloud.(conditionalCloudReader); ok {
		var unchanged bool
		data, tag, unchanged, err = reader.DownloadObjectIfChanged(cloudHistoryKey, "")
		if err == nil && unchanged {
			return nil, cloudHistoryVersion{}, ErrCloudSyncChanged
		}
	} else {
		data, err = repo.cloud.DownloadObject(cloudHistoryKey)
	}
	if err != nil {
		return nil, cloudHistoryVersion{}, err
	}
	return data, cloudHistoryVersion{digest: util.Hash(data), etag: strongMetadataETag(tag)}, nil
}

func (repo *Repo) checkCloudHistory(v cloudHistoryVersion, traffic *TrafficStat) error {
	traffic.APIGet++
	var data []byte
	var err error
	if reader, ok := repo.cloud.(conditionalCloudReader); ok && v.etag != "" {
		var current string
		var unchanged bool
		data, current, unchanged, err = reader.DownloadObjectIfChanged(cloudHistoryKey, v.etag)
		if err == nil && unchanged {
			if current != v.etag {
				return ErrCloudSyncChanged
			}
			return nil
		}
	} else {
		data, err = repo.cloud.DownloadObject(cloudHistoryKey)
	}
	if errors.Is(err, cloud.ErrCloudObjectNotFound) {
		if v.digest == "" {
			return nil
		}
		return ErrCloudSyncChanged
	}
	if err != nil {
		return err
	}
	traffic.DownloadBytes += int64(len(data))
	if util.Hash(data) != v.digest {
		return ErrCloudSyncChanged
	}
	return nil
}

// 条件写冲突后重新获取清单，内容和版本均未变化且仍持有锁时才允许重试。
func (repo *Repo) checkCloudHistoryRetry(prior cloudHistoryVersion, traffic *TrafficStat) error {
	traffic.APIGet++
	data, version, err := repo.readCloudHistory()
	if errors.Is(err, cloud.ErrCloudObjectNotFound) {
		return ErrCloudSyncChanged
	}
	if err != nil {
		return err
	}
	traffic.DownloadBytes += int64(len(data))
	if version != prior {
		return ErrCloudSyncChanged
	}
	return repo.checkCloudLease("before-history-retry")
}

func (repo *Repo) writeCloudHistory(indexes *cloud.Indexes, prior cloudHistoryVersion, traffic *TrafficStat) error {
	data, err := gulu.JSON.MarshalIndentJSON(indexes, "", "\t")
	if err != nil {
		return err
	}
	data = repo.store.compressEncoder.EncodeAll(data, nil)
	if err = gulu.File.WriteFileSafer(filepath.Join(repo.Path, cloudHistoryKey), data, 0644); err != nil {
		return err
	}

	exists := prior.digest != ""
	var length int64
	var tag string
	writer, conditional := repo.cloud.(conditionalCloudRef)
	zosFallback := false
	if conditional && (!exists || prior.etag != "") {
		if err = repo.checkCloudLease("before-history-publish"); err != nil {
			return err
		}
		traffic.APIPut++
		length, tag, err = uploadConditionalBytes(writer, cloudHistoryKey, data, prior.etag, exists)
		if unquoted, ok := errors.AsType[*cloud.S3UnquotedETagError](err); ok {
			if err = repo.checkCloudHistoryRetry(prior, traffic); err != nil {
				return err
			}
			logging.LogInfof("retrying S3 conditional write with unquoted If-Match [stage=history]")
			traffic.APIPut++
			length, tag, err = uploadConditionalBytes(writer, cloudHistoryKey, data, unquoted.ETag, true)
			if s3, ok := writer.(*cloud.S3); ok && errors.Is(err, cloud.ErrS3UnquotedETagRejected) {
				check := func() error { return repo.checkCloudHistoryRetry(prior, traffic) }
				if err = check(); err != nil {
					return err
				}
				length, err = repo.uploadZOSFallback(s3, cloudHistoryKey, data, prior.etag, check)
				if err != nil {
					return err
				}
				traffic.APIPut++
				// 强制回读清单内容，不能仅依靠服务端对条件请求的响应。
				tag = ""
				zosFallback = true
			}
			if errors.Is(err, cloud.ErrCloudConditionalWriteUnsupported) {
				return ErrCloudSyncChanged
			}
		}
		if errors.Is(err, cloud.ErrCloudObjectChanged) {
			return ErrCloudSyncChanged
		}
	} else {
		err = cloud.ErrCloudConditionalWriteUnsupported
	}
	if errors.Is(err, cloud.ErrCloudConditionalWriteUnsupported) {
		// 未提供强版本或不支持条件写时，尽量缩小重新核对清单、校验租约和写入之间的间隔。
		if err = repo.checkCloudHistory(prior, traffic); err != nil {
			return err
		}
		if err = repo.checkCloudLease("before-history-fallback"); err != nil {
			return err
		}
		traffic.APIPut++
		if versioned, ok := repo.cloud.(versionedIndexWriter); ok {
			length, tag, err = versioned.UploadBytesWithVersion(cloudHistoryKey, data, exists)
		} else {
			length, err = repo.cloud.UploadBytes(cloudHistoryKey, data, exists)
		}
	} else if _, ok := writer.(*cloud.WebDAV); ok && err == nil {
		// WebDAV 条件写已逐字节回读。
		traffic.APIGet++
		traffic.DownloadBytes += length
		traffic.UploadBytes += length
		traffic.UploadFileCount++
		return nil
	}
	if err != nil {
		return err
	}
	traffic.UploadBytes += length
	traffic.UploadFileCount++
	// 确认历史清单已生效后才能删除它曾经引用的对象。
	if length == 0 {
		tag = ""
	}
	if err = repo.confirmCloudMetadata(cloudHistoryKey, data, tag, traffic); err != nil {
		return fmt.Errorf("%w: %w", ErrCloudSyncChanged, err)
	}
	if zosFallback {
		return repo.checkCloudLease("after-zos-history")
	}
	return nil
}
