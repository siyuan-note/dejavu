//go:build !linux && !darwin

package dejavu

import (
	"context"
	"os"
	"runtime"
)

// Windows 列目录时已返回对象大小。其他平台没有批量查询时，由调用方逐个检查。
// 历史快照可能远大于当前清单，限制每个目录的读取量。未确认的对象回退到单独查询。
func checkIndexDirectory(ctx context.Context, dir string, pending map[string]bool) {
	if runtime.GOOS != "windows" || ctx.Err() != nil {
		return
	}
	f, err := os.Open(dir)
	if err != nil {
		return
	}
	defer f.Close()
	for left := 4 * len(pending); left > 0 && len(pending) > 0 && ctx.Err() == nil; {
		entries, err := f.Readdir(min(512, left))
		for _, entry := range entries {
			if entry.Mode().IsRegular() && entry.Size() >= minimumEncryptedObjectSize {
				delete(pending, entry.Name())
			}
		}
		if err != nil || len(entries) == 0 {
			return
		}
		left -= len(entries)
	}
}
