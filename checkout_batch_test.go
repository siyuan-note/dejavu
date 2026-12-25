package dejavu

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/siyuan-note/dejavu/entity"
)

func newCheckoutAdditions(t *testing.T, count int) (*Repo, []*entity.File) {
	t.Helper()
	base := t.TempDir()
	repo := newAssetTestRepo(t, base, filepath.Join(base, "cloud"), "client", false)
	seed := assetTestFile(t, repo, "/seed.txt")
	files := make([]*entity.File, count)
	for i := range files {
		f := *seed
		f.Path = fmt.Sprintf("/add-%03d.txt", i)
		f.ID = f.ContentID()
		files[i] = &f
	}
	return repo, files
}

func requireCheckoutAdditions(t *testing.T, repo *Repo, files []*entity.File, count int, edited int) {
	t.Helper()
	entries, err := os.ReadDir(repo.DataPath)
	if err != nil {
		t.Fatal(err)
	}
	for _, entry := range entries {
		if strings.HasPrefix(entry.Name(), ".siyuan-checkout-") {
			t.Fatal("temporary file left behind")
		}
	}
	for i, f := range files {
		b, err := os.ReadFile(repo.absPath(f.Path))
		switch {
		case i == edited:
			if err != nil || string(b) != "new local edit" {
				t.Fatalf("local edit lost at %d: %q %v", i, b, err)
			}
		case i < count:
			if err != nil || string(b) != "seed" {
				t.Fatalf("missing checkout at %d: %q %v", i, b, err)
			}
		default:
			if !errors.Is(err, os.ErrNotExist) {
				t.Fatalf("unexpected checkout at %d: %q %v", i, b, err)
			}
		}
	}
}

func TestSyncCheckoutStagesSmallAdditions(t *testing.T) {
	repo, files := newCheckoutAdditions(t, 9)
	blocked := errors.New("disk full")
	checked, committed := 0, 0
	repo.SetCheckoutHooks(CheckoutHooks{
		Before: func(batch []*entity.File) error {
			if len(batch) != 1 || batch[0] != files[checked] {
				t.Fatal("unexpected preparation order")
			}
			checked++
			if checked == 3 {
				return blocked
			}
			return nil
		},
		Committed: func(f *entity.File) { committed++ },
	})
	if err := repo.checkoutFiles(files, nil, map[string]*entity.File{}); !errors.Is(err, blocked) || committed != 0 {
		t.Fatalf("failed preparation installed %d files: %v", committed, err)
	}
	requireCheckoutAdditions(t, repo, files, 0, -1)
	checked = 0
	repo.SetCheckoutHooks(CheckoutHooks{Before: func(batch []*entity.File) error {
		checked++
		if checked-committed > 4 {
			t.Fatal("too many staged files")
		}
		return nil
	}, Committed: func(f *entity.File) {
		if f != files[committed] {
			t.Fatal("out of order checkout")
		}
		committed++
	}})
	if err := repo.checkoutFiles(files, nil, map[string]*entity.File{}); err != nil || committed != len(files) || checked != len(files) {
		t.Fatalf("retry failed: %d %d %v", checked, committed, err)
	}
	requireCheckoutAdditions(t, repo, files, len(files), -1)
}

func TestSyncCheckoutProtectsPendingAdditions(t *testing.T) {
	for _, mode := range []string{"cancel", "during-write", "edit", "size"} {
		t.Run(mode, func(t *testing.T) {
			repo, files := newCheckoutAdditions(t, 5)
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			completed, edited := 0, -1
			want := context.Canceled
			if mode == "size" {
				files[2].Size++
				want = ErrInconsistentIndexedFile
			}
			if mode == "edit" {
				want = ErrIndexFileChanged
			}
			repo.SetCheckoutHooks(CheckoutHooks{Context: ctx, Progress: func(p CheckoutProgress) {
				if mode == "during-write" && p.Count == 2 && p.Written > 0 {
					cancel()
				}
			}, Committed: func(f *entity.File) {
				completed++
				if completed != 1 {
					t.Fatal("unexpected commit")
				}
				switch mode {
				case "cancel":
					cancel()
				case "edit":
					edited = 1
					if err := os.WriteFile(repo.absPath(files[edited].Path), []byte("new local edit"), 0600); err != nil {
						t.Fatal(err)
					}
				}
			}})
			err := repo.checkoutFiles(files, nil, map[string]*entity.File{})
			if !errors.Is(err, want) {
				t.Fatalf("unexpected result: %v, want %v", err, want)
			}
			expected := 1
			if mode == "size" || mode == "during-write" {
				expected = 0
			}
			if completed != expected {
				t.Fatalf("%d committed, want %d", completed, expected)
			}
			requireCheckoutAdditions(t, repo, files, expected, edited)
		})
	}
}

func TestCheckoutBatchBoundaries(t *testing.T) {
	files := make([]*entity.File, 6)
	for i := range files {
		files[i] = &entity.File{Path: fmt.Sprintf("/new-%d.txt", i)}
	}
	prior := map[string]*entity.File{files[1].Path: files[1]}
	files[4].Size = 1<<20 + 1
	for i, want := range []int{1, 1, 2, 1, 1, 1} {
		if got := syncCheckoutBatchSize(files[i:], prior); got != want {
			t.Fatalf("start=%d got=%d want=%d", i, got, want)
		}
	}
}

func TestFlushCheckoutTempsWaitsAfterFailure(t *testing.T) {
	dir := t.TempDir()
	create := func() *os.File {
		f, err := os.CreateTemp(dir, "batch-*")
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { f.Close() })
		return f
	}
	ok, closed := create(), create()
	if err := closed.Close(); err != nil {
		t.Fatal(err)
	}
	if err := flushCheckoutTemps([]*os.File{ok, closed}); !errors.Is(err, os.ErrClosed) {
		t.Fatalf("sync error lost: %v", err)
	}
	if err := ok.Sync(); !errors.Is(err, os.ErrClosed) {
		t.Fatalf("sibling flush did not finish: %v", err)
	}
}

func TestSyncCheckoutKeepsMatchingFileBetweenAdditions(t *testing.T) {
	repo, files := newCheckoutAdditions(t, 9)
	existing := files[4]
	path := repo.absPath(existing.Path)
	if err := os.WriteFile(path, []byte("seed"), 0644); err != nil {
		t.Fatal(err)
	}
	old := *existing
	old.Updated -= 60000
	old.ID = old.ContentID()
	stamp := time.UnixMilli(old.Updated)
	if err := os.Chtimes(path, stamp, stamp); err != nil {
		t.Fatal(err)
	}
	stat := func() os.FileInfo {
		t.Helper()
		f, err := os.Open(path)
		if err != nil {
			t.Fatal(err)
		}
		defer f.Close()
		info, err := f.Stat()
		if err != nil {
			t.Fatal(err)
		}
		return info
	}
	before := stat()
	committed := map[string]bool{}
	repo.SetCheckoutHooks(CheckoutHooks{Committed: func(f *entity.File) {
		if f.Path == existing.Path || committed[f.Path] {
			t.Fatalf("unexpected replacement %s", f.Path)
		}
		committed[f.Path] = true
	}})
	if err := repo.checkoutFiles(files, nil, map[string]*entity.File{existing.Path: &old}); err != nil {
		t.Fatal(err)
	}
	after := stat()
	if len(committed) != 8 || !os.SameFile(before, after) || after.ModTime().UnixMilli() != existing.Updated {
		t.Fatalf("matching file was not aligned in place: replacements=%d time=%v", len(committed), after.ModTime())
	}
	requireCheckoutAdditions(t, repo, files, len(files), -1)
}
