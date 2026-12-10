package cloud

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"runtime"

	"golang.org/x/sys/unix"
)

func publishLocalUpload(source, target string) error {
	err := unix.RenamexNp(source, target, unix.RENAME_EXCL)
	if !localUploadOperationUnsupported(err) {
		return err
	}

	err = os.Link(source, target)
	if runtime.GOOS != "darwin" || !localUploadOperationUnsupported(err) {
		return err
	}
	var fs unix.Statfs_t
	if unix.Statfs(filepath.Dir(target), &fs) != nil ||
		fs.Flags&unix.MNT_LOCAL == 0 || unix.ByteSliceToString(fs.Fstypename[:]) != "exfat" {
		return err
	}

	// 在主机文件系统上锁定，以便同一台 Mac 上使用该卷的进程共用一把锁。
	// 保留锁文件，确保等待中的进程与后续打开者锁定同一个文件。
	lockPath := fmt.Sprintf("/private/var/tmp/org.b3log.siyuan-dejavu-exfat-%08x-%08x.lock",
		uint32(fs.Fsid.Val[0]), uint32(fs.Fsid.Val[1]))
	lock, err := os.OpenFile(lockPath, os.O_CREATE|os.O_RDONLY|unix.O_NOFOLLOW|unix.O_NONBLOCK, 0644)
	if err != nil {
		return err
	}
	defer lock.Close()
	info, err := lock.Stat()
	if err != nil {
		return err
	}
	if !info.Mode().IsRegular() {
		return &os.PathError{Op: "flock", Path: lockPath, Err: unix.EINVAL}
	}
	for {
		err = unix.Flock(int(lock.Fd()), unix.LOCK_EX)
		if !errors.Is(err, unix.EINTR) {
			break
		}
	}
	if err != nil {
		return &os.PathError{Op: "flock", Path: lockPath, Err: err}
	}

	// 思源专用同步目录中，持锁检查后将写完的临时文件重命名为目标文件。
	if _, err = os.Lstat(target); err == nil {
		return &os.LinkError{Op: "rename", Old: source, New: target, Err: os.ErrExist}
	} else if !errors.Is(err, os.ErrNotExist) {
		return err
	}
	return os.Rename(source, target)
}

func localUploadOperationUnsupported(err error) bool {
	return errors.Is(err, unix.EINVAL) || errors.Is(err, unix.ENOTSUP) || errors.Is(err, unix.EOPNOTSUPP)
}
