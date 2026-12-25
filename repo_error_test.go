package dejavu

import (
	"errors"
	"os"
	"path/filepath"
	"testing"
)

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
			checkIndexDirectory(dir, pending)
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
