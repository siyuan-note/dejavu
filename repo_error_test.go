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
