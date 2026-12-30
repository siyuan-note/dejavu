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
	stdcontext "context"
	"errors"
	"net"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"github.com/88250/gulu"
	"github.com/siyuan-note/dejavu/cloud"
	"github.com/siyuan-note/dejavu/util"
	"github.com/siyuan-note/eventbus"
	"github.com/siyuan-note/logging"
)

var (
	ErrLockCloudFailed = errors.New("lock cloud repo failed")
	ErrCloudLocked     = errors.New("cloud repo is locked")
	// ErrCloudSyncChanged 表示本轮同步的云端版本或锁已变化，需要重新同步。
	ErrCloudSyncChanged = errors.New("cloud sync changed; retry sync")
)

const (
	lockSyncKey  = "lock-sync"
	cloudLockTTL = 65 * time.Second
)

type cloudLockRecord struct {
	DeviceID string `json:"deviceID"`
	Time     int64  `json:"time"`
	LeaseID  string `json:"leaseID,omitempty"`
}

func (record cloudLockRecord) expired() bool {
	// 按绝对时间检查，覆盖系统挂起期间未执行续期的时间。
	return record.Time <= time.Now().Add(-cloudLockTTL).UnixMilli()
}

type cloudSyncLease struct {
	mu     sync.Mutex
	record cloudLockRecord
	stop   chan struct{}
	done   chan struct{}
	// 仅发布主引用和历史清单的同步流程读写，释放锁后不跨轮次沿用探测结论。
	zosFallback *cloud.ZOSFallback
}

// cloudLockError 保留错误链供调用方分类，默认文本不包含请求凭据或签名地址。
type cloudLockError struct {
	cause error
}

func (err *cloudLockError) Error() string {
	return ErrLockCloudFailed.Error()
}

func (err *cloudLockError) Unwrap() error {
	return err.cause
}

func (err *cloudLockError) Is(target error) bool {
	return target == ErrLockCloudFailed
}

func (repo *Repo) unlockCloud(context map[string]interface{}) {
	lease := repo.cloudLease
	close(lease.stop)
	<-lease.done
	repo.cloudLease = nil
	// 清理云端锁必须独立于用户取消；后续仓库阶段仍使用原取消信号。
	if backend, ok := repo.cloud.(interface{ SetContext(stdcontext.Context) }); ok {
		ctx, cancel := stdcontext.WithTimeout(stdcontext.Background(), 5*time.Second)
		defer cancel()
		backend.SetContext(ctx)
		defer backend.SetContext(repo.checkoutHooks.Context)
	}
	var err error
	for i := 0; i < 3; i++ {
		eventbus.Publish(eventbus.EvtCloudUnlock, context)
		if err = checkCloudLock(lease.record, "release-lock", repo.readCloudLock); err != nil {
			if errors.Is(err, ErrCloudSyncChanged) {
				return
			}
			break
		}
		err = repo.cloud.RemoveObject(lockSyncKey)
		if nil == err {
			return
		}
	}

	if errors.Is(err, cloud.ErrCloudAuthFailed) {
		return
	}

	logging.LogErrorf("unlock cloud repo failed: %s", err)
	return
}

func (repo *Repo) tryLockCloud(currentDeviceID string, context map[string]interface{}) (err error) {
	const attempts = 3
	for i := 0; i < attempts; i++ {
		err = repo.lockCloud(currentDeviceID, context)
		if nil != err {
			if errors.Is(err, ErrCloudLocked) && i+1 < attempts {
				logging.LogInfof("cloud repo is locked, retry after 5s")
				ctx := repo.checkoutHooks.Context
				if ctx == nil {
					time.Sleep(5 * time.Second)
				} else {
					select {
					case <-ctx.Done():
						return ctx.Err()
					case <-time.After(5 * time.Second):
					}
				}
				continue
			}
			return
		}

		go repo.refreshCloudLock(repo.cloudLease)

		return
	}
	return
}

func (repo *Repo) refreshCloudLock(lease *cloudSyncLease) {
	defer close(lease.done)
	ticker := time.NewTicker(30 * time.Second)
	defer ticker.Stop()
	for {
		select {
		case <-lease.stop:
			return
		case <-ticker.C:
			err := repo.renewCloudLock(lease)
			if errors.Is(err, ErrCloudSyncChanged) {
				return
			}
			if err != nil {
				logging.LogErrorf("refresh cloud repo lock failed: %s", err)
			}
		}
	}
}

func (repo *Repo) renewCloudLock(lease *cloudSyncLease) error {
	lease.mu.Lock()
	defer lease.mu.Unlock()
	next := lease.record
	next.Time = time.Now().UnixMilli()
	if err := checkCloudLock(lease.record, "renew-lock", repo.readCloudLock); err != nil {
		return err
	}
	if err := repo.uploadCloudLock(next); err != nil {
		return err
	}
	lease.record = next
	return nil
}

func (repo *Repo) checkCloudLease(stage string) error {
	lease := repo.cloudLease
	if lease == nil {
		logging.LogWarnf("cloud sync validation failed [stage=%s, reason=local-lease-missing]", stage)
		return ErrCloudSyncChanged
	}
	lease.mu.Lock()
	defer lease.mu.Unlock()
	return checkCloudLock(lease.record, stage, repo.readCloudLock)
}

// checkSiYuanReadbackLease 用回读时限校验云端锁，锁正在续期时结束本轮回读。
func (repo *Repo) checkSiYuanReadbackLease(ctx stdcontext.Context, backend *cloud.SiYuan, stage string) error {
	lease := repo.cloudLease
	if lease == nil || !lease.mu.TryLock() {
		logging.LogWarnf("cloud sync validation failed [stage=%s, reason=local-lease-unavailable]", stage)
		return ErrCloudSyncChanged
	}
	defer lease.mu.Unlock()
	return checkCloudLock(lease.record, stage, func() (cloudLockRecord, error) {
		data, err := backend.DownloadObjectWithContext(ctx, lockSyncKey)
		return decodeCloudLock(data, err)
	})
}

func checkCloudLock(record cloudLockRecord, stage string, readLock func() (cloudLockRecord, error)) error {
	if record.expired() {
		logging.LogWarnf("cloud sync validation failed [stage=%s, reason=lease-expired]", stage)
		return ErrCloudSyncChanged
	}
	current, err := readLock()
	if errors.Is(err, cloud.ErrCloudObjectNotFound) {
		logging.LogWarnf("cloud sync validation failed [stage=%s, reason=cloud-lock-missing]", stage)
		return ErrCloudSyncChanged
	}
	if err != nil {
		return err
	}
	if current != record {
		logging.LogWarnf("cloud sync validation failed [stage=%s, reason=cloud-lock-changed, same_device=%t, same_lease=%t, older_timestamp=%t]",
			stage, current.DeviceID == record.DeviceID, current.LeaseID == record.LeaseID, current.Time < record.Time)
		return ErrCloudSyncChanged
	}
	if record.expired() {
		logging.LogWarnf("cloud sync validation failed [stage=%s, reason=lease-expired-during-read]", stage)
		return ErrCloudSyncChanged
	}
	return nil
}

// lockCloud 获取云端锁，tryLockCloud 负责续期和清理。
func (repo *Repo) lockCloud(currentDeviceID string, context map[string]interface{}) (err error) {
	eventbus.Publish(eventbus.EvtCloudLock, context)
	leaseID := util.RandHash()
	if currentDeviceID == "" {
		currentDeviceID = leaseID
	}
	current, err := repo.readCloudLock()
	if err != nil && !errors.Is(err, cloud.ErrCloudObjectNotFound) {
		return err
	}
	if err == nil && !current.expired() && current.DeviceID != currentDeviceID {
		lockTime := time.UnixMilli(current.Time)
		logging.LogWarnf("cloud repo is locked by device [%s] at [%s]", current.DeviceID, lockTime.Format("2006-01-02 15:04:05"))
		return ErrCloudLocked
	}
	record := cloudLockRecord{DeviceID: currentDeviceID, Time: time.Now().UnixMilli(), LeaseID: leaseID}
	if err = repo.uploadCloudLock(record); err != nil {
		return err
	}
	repo.cloudLease = &cloudSyncLease{record: record, stop: make(chan struct{}), done: make(chan struct{})}
	return nil
}

func (repo *Repo) readCloudLock() (cloudLockRecord, error) {
	data, err := repo.cloud.DownloadObject(lockSyncKey)
	return decodeCloudLock(data, err)
}

func decodeCloudLock(data []byte, err error) (cloudLockRecord, error) {
	var record cloudLockRecord
	if err != nil {
		return record, err
	}
	if err := gulu.JSON.UnmarshalJSON(data, &record); err != nil {
		logging.LogErrorf("unmarshal lock sync failed: %s", err)
		return record, err
	}
	if record.DeviceID == "" || record.Time <= 0 {
		return record, errors.New("invalid cloud sync lock")
	}
	return record, nil
}

func (repo *Repo) uploadCloudLock(record cloudLockRecord) (err error) {
	if !gulu.File.IsDir(repo.Path) {
		if err = os.MkdirAll(repo.Path, 0755); nil != err {
			logging.LogErrorf("create repo dir failed: %s", err)
			return
		}
	}

	lockSyncPath := filepath.Join(repo.Path, lockSyncKey)
	data, err := gulu.JSON.MarshalJSON(record)
	if nil != err {
		logging.LogErrorf("marshal lock sync failed: %s", err)
		err = &cloudLockError{cause: err}
		return
	}
	err = gulu.File.WriteFileSafer(lockSyncPath, data, 0644)
	if nil != err {
		logging.LogErrorf("write lock sync failed: %s", err)
		err = &cloudLockError{cause: err}
		return
	}

	_, err = repo.cloud.UploadBytes(lockSyncKey, data, true)
	if nil != err {
		if errors.Is(err, cloud.ErrSystemTimeIncorrect) || errors.Is(err, cloud.ErrCloudAuthFailed) || errors.Is(err, cloud.ErrDeprecatedVersion) ||
			errors.Is(err, cloud.ErrCloudCheckFailed) || errors.Is(err, cloud.ErrCloudServiceUnavailable) ||
			errors.Is(err, cloud.ErrCloudForbidden) || errors.Is(err, cloud.ErrCloudTooManyRequests) {
			return
		}

		logging.LogErrorf("upload lock sync failed: %s", err)
		// 网络错误保留类型和原因，避免把地址中的数字误判为 HTTP 状态码。
		var networkErr net.Error
		if errors.As(err, &networkErr) {
			return &cloudLockError{cause: err}
		}
		if ok, retErr := parseErr(err); ok {
			return retErr
		}

		err = &cloudLockError{cause: err}
		return
	}
	return
}

func parseErr(err error) (bool, error) {
	if nil == err {
		return true, nil
	}

	msg := strings.ToLower(err.Error())
	if strings.Contains(msg, "requesttimetooskewed") || strings.Contains(msg, "request time and the current time is too large") {
		return true, cloud.ErrSystemTimeIncorrect
	} else if strings.Contains(msg, "500") || strings.Contains(msg, "internal server error") || strings.Contains(msg, "503") || strings.Contains(msg, "unavailable") {
		return true, cloud.ErrCloudServiceUnavailable
	} else if strings.Contains(msg, "401") || strings.Contains(msg, "unauthorized") ||
		strings.Contains(msg, "403") || strings.Contains(msg, "forbidden") {
		return true, cloud.ErrCloudForbidden
	} else if strings.Contains(msg, "429") || strings.Contains(msg, "too many requests") {
		return true, cloud.ErrCloudTooManyRequests
	}
	return false, err
}
