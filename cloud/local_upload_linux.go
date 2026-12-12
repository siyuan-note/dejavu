package cloud

import (
	"errors"
	"os"
	"path/filepath"
	"runtime"

	"golang.org/x/sys/unix"
)

func publishLocalUpload(source, target string) error {
	err := unix.Renameat2(unix.AT_FDCWD, source, unix.AT_FDCWD, target, unix.RENAME_NOREPLACE)
	if !errors.Is(err, unix.ENOSYS) && !errors.Is(err, unix.EINVAL) && !errors.Is(err, unix.EOPNOTSUPP) {
		return err
	}

	linkErr := os.Link(source, target)
	if runtime.GOOS != "linux" || (!errors.Is(linkErr, unix.ENOSYS) && !errors.Is(linkErr, unix.EOPNOTSUPP)) {
		return linkErr
	}

	dir, err := os.Open(filepath.Dir(target))
	if err != nil {
		return err
	}
	defer dir.Close()

	// fuseblk 使用块设备的设备号，普通 FUSE 挂载的匿名设备主设备号为 0。
	fd := int(dir.Fd())
	var fs unix.Statfs_t
	var stat unix.Stat_t
	if unix.Fstatfs(fd, &fs) != nil || fs.Type != unix.FUSE_SUPER_MAGIC ||
		unix.Fstat(fd, &stat) != nil || unix.Major(uint64(stat.Dev)) == 0 {
		return linkErr
	}
	return publishLocalUploadWithLock(dir, source, target)
}
