package dejavu

import (
	"context"
	"encoding/json"
	"io/fs"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
)

func TestPurgeWithoutObjectsDirectory(t *testing.T) {
	store, err := NewStore(t.TempDir(), nil)
	if err != nil {
		t.Fatal(err)
	}
	stat, err := store.Purge(context.Background())
	if err != nil || stat == nil || stat.Indexes != 0 || stat.Objects != 0 || stat.Size != 0 {
		t.Fatalf("purge of empty store: stat=%+v err=%v", stat, err)
	}

	objects := filepath.Join(store.Path, "objects")
	if err = os.WriteFile(objects, []byte("keep"), 0600); err != nil {
		t.Fatal(err)
	}
	if _, err = store.Purge(context.Background()); err == nil {
		t.Fatal("purge accepted a regular file as the objects directory")
	}
	if data, err := os.ReadFile(objects); err != nil || string(data) != "keep" {
		t.Fatalf("purge modified the objects file: %q %v", data, err)
	}
}

func purgeRepoFiles(t *testing.T, repo *Repo) map[string]string {
	t.Helper()
	ret := map[string]string{}
	if err := filepath.WalkDir(repo.Path, func(path string, entry fs.DirEntry, err error) error {
		if err != nil || entry.IsDir() {
			return err
		}
		data, err := os.ReadFile(path)
		ret[path] = string(data)
		return err
	}); err != nil {
		t.Fatal(err)
	}
	return ret
}

func TestPurgePreservesDataWithMalformedRefs(t *testing.T) {
	for _, ref := range []string{"latest", "tags/keep"} {
		for _, content := range []string{"", "truncated", strings.Repeat("a", 43), strings.Repeat("g", 40)} {
			t.Run(ref+"/"+content, func(t *testing.T) {
				base := t.TempDir()
				repo := newAssetTestRepo(t, base, filepath.Join(base, "cloud"), "purge-refs", false)
				old, err := repo.Latest()
				if err != nil {
					t.Fatal(err)
				}
				if err := repo.AddTag(old.ID, "keep"); err != nil {
					t.Fatal(err)
				}
				writeAssetTestFile(t, repo, "/seed.txt", "new version", 2)
				if _, err := repo.Index("new", true, nil); err != nil {
					t.Fatal(err)
				}
				if err := os.WriteFile(filepath.Join(repo.Path, "refs", filepath.FromSlash(ref)), []byte(content), 0600); err != nil {
					t.Fatal(err)
				}
				before := purgeRepoFiles(t, repo)
				if _, err := repo.Purge(context.Background()); err == nil {
					t.Fatal("purge accepted an incomplete retention-root set")
				}
				if !reflect.DeepEqual(purgeRepoFiles(t, repo), before) {
					t.Fatal("failed purge modified recovery data")
				}
			})
		}
	}
}

type purgeOnCheck struct {
	context.Context
	action    func()
	remaining int
}

func (c *purgeOnCheck) Done() <-chan struct{} {
	c.remaining--
	if c.remaining == 0 {
		c.action()
	}
	return c.Context.Done()
}

func TestPurgeStopsScanningFilesInRetainedIndexOnCancellation(t *testing.T) {
	base := t.TempDir()
	repo := newAssetTestRepo(t, base, filepath.Join(base, "cloud"), "purge-cancel", false)
	index, err := repo.Latest()
	if err != nil {
		t.Fatal(err)
	}
	index.Files = append(index.Files, strings.Repeat("0", 40))
	index.Count = len(index.Files)
	if err := repo.PutIndex(index); err != nil {
		t.Fatal(err)
	}
	before := purgeRepoFiles(t, repo)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	// 在已检查索引目录、引用、保留索引和第一个文件后取消，第二个文件不存在。
	scan := &purgeOnCheck{Context: ctx, action: cancel, remaining: 5}
	if _, err := repo.Purge(scan); err != nil || ctx.Err() != context.Canceled {
		t.Fatalf("purge did not stop before reading the second file: %v, context error: %v", err, ctx.Err())
	}
	if !reflect.DeepEqual(purgeRepoFiles(t, repo), before) {
		t.Fatal("canceled purge modified the repository")
	}
}

func TestReadRefsAcceptsExistingLineEndings(t *testing.T) {
	base := t.TempDir()
	repo := newAssetTestRepo(t, base, filepath.Join(base, "cloud"), "ref-lines", false)
	index, err := repo.Latest()
	if err != nil {
		t.Fatal(err)
	}
	for _, suffix := range []string{"", "\n", "\r\n"} {
		if err := os.WriteFile(filepath.Join(repo.Path, "refs", "latest"), []byte(index.ID+suffix), 0600); err != nil {
			t.Fatal(err)
		}
		refs, latest, err := repo.store.readRefs()
		if err != nil || latest != index.ID || refs[index.ID].name != "latest" {
			t.Fatalf("existing reference line ending rejected: %q, %v", suffix, err)
		}
	}
}

func TestPurgeChecksDiskBeforeDeletingHistory(t *testing.T) {
	for _, damage := range []string{"missing latest", "missing index", "wrong index", "incomplete index", "missing file", "wrong file", "empty chunks", "missing chunk", "truncated chunk"} {
		t.Run(damage, func(t *testing.T) {
			base := t.TempDir()
			repo := newAssetTestRepo(t, base, filepath.Join(base, "cloud"), "check-retained", false)
			old, err := repo.Latest()
			if err != nil {
				t.Fatal(err)
			}
			if err = repo.AddTag(old.ID, "keep"); err != nil {
				t.Fatal(err)
			}
			indexSyncUploadFile(t, repo, "/seed.txt", "unused", 2)
			file := indexSyncUploadFile(t, repo, "/seed.txt", "latest", 3)
			index, err := repo.Latest()
			if err != nil {
				t.Fatal(err)
			}
			_, idx := repo.store.IndexAbsPath(index.ID)
			_, obj := repo.store.AbsPath(file.ID)
			indexCache.Wait()
			fileCache.Wait()
			switch damage {
			case "missing latest":
				err = os.Remove(filepath.Join(repo.Path, "refs", "latest"))
			case "missing index":
				err = os.Remove(idx)
			case "wrong index", "incomplete index":
				bad := *index
				if damage == "wrong index" {
					bad.ID = old.ID
				} else {
					bad.Files = nil
				}
				data, marshalErr := json.Marshal(bad)
				if marshalErr != nil {
					t.Fatal(marshalErr)
				}
				err = os.WriteFile(idx, repo.store.compressEncoder.EncodeAll(data, nil), 0600)
			case "missing chunk", "truncated chunk":
				_, chunk := repo.store.AbsPath(file.Chunks[0])
				if damage == "missing chunk" {
					err = os.Remove(chunk)
				} else {
					err = os.WriteFile(chunk, []byte("short"), 0600)
				}
			case "missing file":
				err = os.Remove(obj)
			case "wrong file", "empty chunks":
				bad := *file
				if damage == "wrong file" {
					bad.ID = old.Files[0]
				} else {
					bad.Chunks = nil
				}
				data, marshalErr := json.Marshal(bad)
				if marshalErr != nil {
					t.Fatal(marshalErr)
				}
				data, encodeErr := repo.store.encodeData(data)
				if encodeErr != nil {
					t.Fatal(encodeErr)
				}
				err = os.WriteFile(obj, data, 0600)
			}
			if err != nil {
				t.Fatal(err)
			}
			before := purgeRepoFiles(t, repo)
			if _, err = repo.Purge(t.Context()); err == nil {
				t.Error("purge trusted missing or damaged retention data")
			}
			if !reflect.DeepEqual(before, purgeRepoFiles(t, repo)) {
				t.Error("purge modified recovery data")
			}
		})
	}
}

func TestPurgeReadsRetainedRecordsFromDisk(t *testing.T) {
	for _, legacy := range []bool{false, true} {
		t.Run(map[bool]string{false: "index", true: "legacy file"}[legacy], func(t *testing.T) {
			base := t.TempDir()
			repo := newAssetTestRepo(t, base, filepath.Join(base, "cloud"), "purge-cached", false)
			first := assetTestFile(t, repo, "/seed.txt")
			file := indexSyncUploadFile(t, repo, "/seed.txt", "live", 2)
			if legacy {
				file = useLegacySyncUploadFile(t, repo, file)
			}
			index, err := repo.Latest()
			if err != nil {
				t.Fatal(err)
			}
			// 模拟恢复磁盘后，内存里仍是同一 ID 的旧文件列表或旧版文件记录。
			if legacy {
				stale := *file
				stale.Chunks = first.Chunks
				repo.store.cacheFile(&stale)
				fileCache.Wait()
			} else {
				stale := *index
				stale.Files = []string{first.ID}
				indexCache.Set(repo.store.cachePrefix+index.ID, &stale, 256)
				indexCache.Wait()
			}
			if _, err = repo.Purge(t.Context()); err != nil {
				t.Fatal(err)
			}
			if _, err = repo.store.readFile(file.ID); err != nil {
				t.Errorf("retained file lost: %v", err)
			}
			if _, err = repo.store.GetChunk(file.Chunks[0]); err != nil {
				t.Errorf("retained chunk lost: %v", err)
			}
		})
	}
}
