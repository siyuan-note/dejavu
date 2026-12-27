//go:build linux || darwin

package dejavu

import (
	"context"

	"golang.org/x/sys/unix"
)

// 同一目录的对象共用目录描述符，避免为每个分块拼接完整路径和分配文件信息。
// 只查询当前快照所需的对象。打开目录或查询失败时，调用方仍按完整路径检查和处理错误。
func checkIndexDirectory(ctx context.Context, dir string, pending map[string]bool) {
	fd, err := unix.Open(dir, unix.O_RDONLY|unix.O_DIRECTORY|unix.O_CLOEXEC, 0)
	if err != nil {
		return
	}
	defer unix.Close(fd)
	var info unix.Stat_t
	for suffix := range pending {
		if ctx.Err() != nil {
			return
		}
		if unix.Fstatat(fd, suffix, &info, 0) == nil && info.Mode&unix.S_IFMT == unix.S_IFREG && info.Size >= minimumEncryptedObjectSize {
			delete(pending, suffix)
		}
	}
}
