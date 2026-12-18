package dejavu

import (
	"errors"
	"fmt"
	"os"
)

// 保留 ErrRepoFatal 供现有调用方判断，细分错误使界面无需解析日志中的路径或对象 ID。
var (
	ErrInvalidSnapshotRef      = fmt.Errorf("%w: invalid snapshot reference", ErrRepoFatal)
	ErrMissingSnapshotIndex    = fmt.Errorf("%w: missing snapshot index", ErrRepoFatal)
	ErrMissingLatestIndex      = fmt.Errorf("%w: latest snapshot index missing locally and remotely", ErrRepoFatal)
	ErrMissingSyncIndex        = fmt.Errorf("%w: last sync index missing locally and remotely", ErrRepoFatal)
	ErrSnapshotIndexMismatch   = fmt.Errorf("%w: referenced index mismatch", ErrRepoFatal)
	ErrInvalidSnapshotIndex    = fmt.Errorf("%w: invalid snapshot index", ErrRepoFatal)
	ErrMissingSnapshotFile     = fmt.Errorf("%w: missing snapshot file record", ErrRepoFatal)
	ErrMissingSnapshotChunk    = fmt.Errorf("%w: missing snapshot chunk", ErrRepoFatal)
	ErrRepoReadPermission      = fmt.Errorf("%w: repository read permission denied", ErrRepoFatal)
	ErrSnapshotFileRead        = fmt.Errorf("%w: cannot read snapshot file record", ErrRepoFatal)
	ErrInconsistentIndexedFile = fmt.Errorf("%w: inconsistent indexed file", ErrRepoFatal)
	ErrCloudFileMismatch       = fmt.Errorf("%w: cloud file ID mismatch", ErrRepoFatal)
	ErrCloudChunkMismatch      = fmt.Errorf("%w: cloud chunk hash mismatch", ErrRepoFatal)
	ErrCloudHistoryMismatch    = fmt.Errorf("%w: different history at cloud file", ErrRepoFatal)
	ErrMissingSyncData         = fmt.Errorf("%w: missing sync data", ErrRepoFatal)
	ErrMissingBackupData       = fmt.Errorf("%w: missing backup data", ErrRepoFatal)
)

func snapshotFileReadError(err error) error {
	switch {
	case errors.Is(err, os.ErrNotExist):
		return ErrMissingSnapshotFile
	case errors.Is(err, os.ErrPermission):
		return ErrRepoReadPermission
	default:
		return ErrSnapshotFileRead
	}
}
