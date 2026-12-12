//go:build darwin || linux

package cloud

import (
	"errors"
	"os"

	"golang.org/x/sys/unix"
)

func publishLocalUploadWithLock(lock *os.File, source, target string) error {
	var err error
	for {
		err = unix.Flock(int(lock.Fd()), unix.LOCK_EX)
		if !errors.Is(err, unix.EINTR) {
			break
		}
	}
	if err != nil {
		return &os.PathError{Op: "flock", Path: lock.Name(), Err: err}
	}

	// 思源专用同步目录中，持锁检查后将写完的临时文件重命名为目标文件。
	if _, err = os.Lstat(target); err == nil {
		return &os.LinkError{Op: "rename", Old: source, New: target, Err: os.ErrExist}
	} else if !errors.Is(err, os.ErrNotExist) {
		return err
	}
	return os.Rename(source, target)
}
