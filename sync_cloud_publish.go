package dejavu

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/siyuan-note/dejavu/cloud"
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
	ref      cloudSyncRef
	sequence cloudSyncSequence
}

type conditionalCloudRef interface {
	DownloadObjectIfChanged(key, etag string) ([]byte, string, bool, error)
	UploadBytesIfUnchanged(key string, data []byte, etag string, exists bool) (int64, error)
}

func (repo *Repo) readCloudSyncRef(context map[string]interface{}, versioned bool) (ref cloudSyncRef, err error) {
	if err = repo.checkoutCanceled(); err != nil {
		return
	}
	eventbus.Publish(eventbus.EvtCloudBeforeDownloadRef, context, cloudLatestRef)
	var data []byte
	if backend, ok := repo.cloud.(conditionalCloudReader); versioned && ok {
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

// confirmCloudSyncRef 仅在主引用与序号引用分歧时调用。优先用对象列表独立确认 GET 读到的版本。
func (repo *Repo) confirmCloudSyncRef(ref cloudSyncRef, sequence cloudSyncSequence) error {
	if err := repo.checkoutCanceled(); err != nil {
		return err
	}
	if sequence.latestETag != "" && ref.etag != "" && !strings.HasPrefix(sequence.latestETag, "W/") {
		if strings.Trim(sequence.latestETag, `"`) != strings.Trim(ref.etag, `"`) {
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
		if sequence.number != base.sequence.number || sequence.id != base.sequence.id {
			logging.LogWarnf("cloud sync validation failed [stage=%s, reason=sequence-changed, expected=%d, observed=%d, snapshot_changed=%t]",
				stage, base.sequence.number, sequence.number, sequence.id != base.sequence.id)
			return ErrCloudSyncChanged
		}
	}
	ref, err := repo.readCloudSyncRef(context, true)
	if err != nil {
		return err
	}
	if ref != base.ref {
		logging.LogWarnf("cloud sync validation failed [stage=%s, reason=reference-changed, existence_changed=%t, snapshot_changed=%t, etag_changed=%t]",
			stage, ref.exists != base.ref.exists, ref.id != base.ref.id, ref.etag != base.ref.etag)
		return ErrCloudSyncChanged
	}
	return repo.checkCloudLease(stage)
}

func (repo *Repo) publishCloudSyncRef(base cloudSyncBase, id string, localRef bool, context map[string]interface{}) (int64, error) {
	eventbus.Publish(eventbus.EvtCloudBeforeUploadRef, context, cloudLatestRef)
	if err := repo.checkCloudSyncBase(base, context, "before-publish"); err != nil {
		return 0, err
	}
	data := []byte(id)
	if backend, ok := repo.cloud.(conditionalCloudRef); ok {
		length, err := backend.UploadBytesIfUnchanged(cloudLatestRef, data, base.ref.etag, base.ref.exists)
		if errors.Is(err, cloud.ErrCloudObjectChanged) {
			logging.LogWarnf("cloud sync validation failed [stage=publish, reason=conditional-write-conflict]")
			return 0, ErrCloudSyncChanged
		}
		if !errors.Is(err, cloud.ErrCloudConditionalWriteUnsupported) {
			return length, err
		}
		// 服务不支持条件 PUT 时，重试前再次核对用于合并的版本和锁。
		if err = repo.checkCloudSyncBase(base, context, "before-fallback-publish"); err != nil {
			return 0, err
		}
	}
	var length int64
	var err error
	if localRef {
		length, err = repo.cloud.UploadObject(cloudLatestRef, true)
	} else {
		length, err = repo.cloud.UploadBytes(cloudLatestRef, data, true)
	}
	if err != nil {
		return length, err
	}
	return length, repo.verifyPublishedCloudSyncRef(base.ref, id)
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
