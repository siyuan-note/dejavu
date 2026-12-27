package dejavu

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"testing"

	"github.com/siyuan-note/dejavu/entity"
)

func TestIndexDirectoryPendingObjects(t *testing.T) {
	dir := t.TempDir()
	valid, short, folder, missing := fmt.Sprintf("%038x", 1), fmt.Sprintf("%038x", 2), fmt.Sprintf("%038x", 3), fmt.Sprintf("%038x", 4)
	for name, size := range map[string]int{valid: minimumEncryptedObjectSize, short: minimumEncryptedObjectSize - 1} {
		if err := os.WriteFile(filepath.Join(dir, name), make([]byte, size), 0644); err != nil {
			t.Fatal(err)
		}
	}
	if err := os.Mkdir(filepath.Join(dir, folder), 0755); err != nil {
		t.Fatal(err)
	}
	pending := map[string]bool{valid: false, short: true, folder: false, missing: true}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	checkIndexDirectory(ctx, dir, pending)
	if len(pending) != 4 {
		t.Fatalf("checked objects after cancellation: %v", pending)
	}
	checkIndexDirectory(context.Background(), filepath.Join(dir, "absent"), pending)
	if len(pending) != 4 {
		t.Fatalf("accepted objects in absent directory: %v", pending)
	}
	checkIndexDirectory(context.Background(), dir, pending)
	if _, ok := pending[valid]; ok && (runtime.GOOS == "linux" || runtime.GOOS == "android" || runtime.GOOS == "darwin" || runtime.GOOS == "ios" || runtime.GOOS == "windows") {
		t.Error("regular file not confirmed")
	}
	for name, record := range map[string]bool{short: true, folder: false, missing: true} {
		if got, ok := pending[name]; !ok || got != record {
			t.Fatalf("wrong fallback for %s: %v", name, pending)
		}
	}
}

func TestIndexObjectDirectoryFallback(t *testing.T) {
	repo := newAssetTestRepo(t, t.TempDir(), t.TempDir(), "local", false)
	var files []*entity.File
	// 同一目录中放入多个文件和共享分块，覆盖批量列目录与逐个查询两种路径。
	id := func(i int) string { return fmt.Sprintf("ab%038x", i) }
	for i := 0; i <= 12; i++ {
		dir, name := repo.store.AbsPath(id(i))
		if err := os.MkdirAll(dir, 0755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(name, make([]byte, minimumEncryptedObjectSize), 0644); err != nil {
			t.Fatal(err)
		}
		if i > 0 {
			files = append(files, &entity.File{ID: id(i), Chunks: []string{id(0)}})
		}
	}
	if err := repo.checkIndexObjects(files); err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		id   string
		want error
	}{{id(0), ErrMissingSnapshotChunk}, {id(7), ErrMissingSnapshotFile}} {
		_, name := repo.store.AbsPath(tc.id)
		if err := os.Remove(name); err != nil {
			t.Fatal(err)
		}
		if err := repo.checkIndexObjects(files); !errors.Is(err, tc.want) {
			t.Fatalf("missing %s: got %v, want %v", tc.id, err, tc.want)
		}
		if err := os.WriteFile(name, make([]byte, minimumEncryptedObjectSize), 0644); err != nil {
			t.Fatal(err)
		}
	}
}

func TestIndexMissingSnapshotObjects(t *testing.T) {
	for _, want := range []error{ErrMissingSnapshotFile, ErrMissingSnapshotChunk} {
		t.Run(want.Error(), func(t *testing.T) {
			base := t.TempDir()
			repo := newAssetTestRepo(t, base, filepath.Join(base, "cloud"), "local", false)
			index, err := repo.Latest()
			if err != nil {
				t.Fatal(err)
			}
			file, err := repo.store.GetFile(index.Files[0])
			if err != nil {
				t.Fatal(err)
			}
			id := file.ID
			if want == ErrMissingSnapshotChunk {
				id = file.Chunks[0]
			}
			if err = repo.store.Remove(id); err != nil {
				t.Fatal(err)
			}
			if _, err = repo.Index("cached", true, nil); !errors.Is(err, want) || !errors.Is(err, ErrRepoFatal) {
				t.Errorf("cached snapshot hid missing object: %v, want %v", err, want)
			}
			if err = os.Remove(filepath.Join(repo.Path, "full-latest.json")); err != nil {
				t.Fatal(err)
			}
			fileCache.Wait()
			fileCache.Del(repo.store.cachePrefix + file.ID)
			if _, err = repo.Index("check", true, nil); !errors.Is(err, want) || !errors.Is(err, ErrRepoFatal) {
				t.Fatalf("got %v, want %v", err, want)
			}
		})
	}
}

func TestSnapshotFileReadError(t *testing.T) {
	for _, tc := range []struct{ cause, want error }{
		{os.ErrPermission, ErrRepoReadPermission},
		{os.ErrNotExist, ErrMissingSnapshotFile},
		{errors.New("decode failed"), ErrSnapshotFileRead},
	} {
		got := snapshotFileReadError(&os.PathError{Op: "open", Path: "private", Err: tc.cause})
		if !errors.Is(got, tc.want) || !errors.Is(got, ErrRepoFatal) {
			t.Fatalf("cause %v: got %v, want %v", tc.cause, got, tc.want)
		}
	}
}

func TestIndexRejectsTruncatedSnapshotObjects(t *testing.T) {
	repo := newAssetTestRepo(t, t.TempDir(), t.TempDir(), "local", false)
	file := assetTestFile(t, repo, "/seed.txt")
	for _, id := range []string{file.ID, file.Chunks[0]} {
		dir, name := repo.store.AbsPath(id)
		original, err := os.ReadFile(name)
		if err != nil {
			t.Fatal(err)
		}
		for _, size := range []int{0, minimumEncryptedObjectSize - 1} {
			if err := os.WriteFile(name, original[:size], 0644); err != nil {
				t.Fatal(err)
			}
			pending := map[string]bool{id[2:]: true}
			checkIndexDirectory(context.Background(), dir, pending)
			if len(pending) == 0 {
				t.Error("directory listing accepted truncated object")
			}
			if _, err := repo.Index("cached", true, nil); !errors.Is(err, ErrRepoFatal) {
				t.Fatalf("cached index accepted truncated object: %v", err)
			}
		}
		if err := os.WriteFile(name, original, 0644); err != nil {
			t.Fatal(err)
		}
		if _, err := repo.Index("restored", true, nil); err != nil {
			t.Fatal(err)
		}
	}
}
