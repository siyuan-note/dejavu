package dejavu

import (
	"bytes"
	"errors"
	"strings"

	"github.com/siyuan-note/dejavu/cloud"
	"github.com/siyuan-note/eventbus"
	"github.com/siyuan-note/logging"
)

const cloudLatestRef = "refs/latest"

type cloudSyncRef struct {
	id     string
	etag   string
	exists bool
}

type cloudSyncSequence struct {
	id     string
	number int
	refs   []string
	err    error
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
	if backend, ok := repo.cloud.(conditionalCloudRef); versioned && ok {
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
	var got []byte
	if backend, ok := repo.cloud.(*cloud.SiYuan); ok {
		got, err = backend.DownloadPublishedSyncRef()
	} else {
		got, err = repo.cloud.DownloadObject(cloudLatestRef)
	}
	if err != nil {
		return length, err
	}
	if !bytes.Equal(data, got) {
		readbackID := strings.TrimSpace(string(got))
		matchesPrevious := base.ref.exists && base.ref.id != id && readbackID == base.ref.id
		logging.LogWarnf("cloud sync validation failed [stage=after-publish, reason=reference-readback-mismatch, matches_previous_snapshot=%t, matches_uploaded_snapshot=%t]",
			matchesPrevious, readbackID == id)
		return length, ErrCloudSyncChanged
	}
	return length, repo.checkCloudLease("after-publish")
}
