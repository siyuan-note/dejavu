package dejavu

import (
	"bytes"
	"errors"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"testing"

	"github.com/siyuan-note/dejavu/entity"
	"github.com/siyuan-note/dejavu/util"
)

// 旧版沿用下载的文件对象，下一次创建快照时却用路径和秒级时间重新计算了未修改文件的 ID。
// 写入 latest 后构建完整索引失败，latest-sync 仍指向原来的同步快照。
func legacySnapshotFixture(t *testing.T, syncCloud bool) (*Repo, *entity.Index, *entity.Index) {
	t.Helper()
	root := t.TempDir()
	repo := newAssetTestRepo(t, root, filepath.Join(root, "cloud"), "desktop", false)
	writeAssetTestFile(t, repo, "/note.txt", "initial", 2)
	if syncCloud {
		syncAssetTestRepo(t, repo)
	} else {
		index, err := repo.Index("before", true, nil)
		if err != nil {
			t.Fatal(err)
		}
		if err = repo.UpdateLatestSync(index); err != nil {
			t.Fatal(err)
		}
	}
	base := requireSyncBaseline(t, repo)
	records, err := repo.GetFiles(base)
	if err != nil {
		t.Fatal(err)
	}
	broken := *base
	broken.ID = util.RandHash()
	broken.Files = nil
	for _, f := range records {
		broken.Files = append(broken.Files, entity.NewFile(f.Path, f.Size, f.Updated).ID)
	}
	// 直接还原旧版中断后的磁盘状态；新版 UpdateLatest 不会发布这类索引。
	if err = repo.store.PutIndex(&broken); err != nil {
		t.Fatal(err)
	}
	if err = os.WriteFile(filepath.Join(repo.Path, "refs", "latest"), []byte(broken.ID), 0644); err != nil {
		t.Fatal(err)
	}
	return repo, base, &broken
}

func TestLegacySnapshotRecovery(t *testing.T) {
	for _, name := range []string{"unchanged", "offline edits", "cached legacy records"} {
		t.Run(name, func(t *testing.T) {
			repo, base, broken := legacySnapshotFixture(t, true)
			edit := name == "offline edits"
			if edit {
				// 同一秒、同样大小的编辑也必须保留。
				writeAssetTestFile(t, repo, "/note.txt", "changed", 2)
				writeAssetTestFile(t, repo, "/offline.txt", "created locally", 3)
				if err := os.Remove(repo.absPath("/seed.txt")); err != nil {
					t.Fatal(err)
				}
			}
			before := snapshotTestFiles(t, repo.Path)
			if changed, err := repo.CheckSnapshot(); err != nil || !changed {
				t.Fatalf("precheck: changed=%v err=%v", changed, err)
			}
			if !reflect.DeepEqual(before, snapshotTestFiles(t, repo.Path)) {
				t.Fatal("precheck changed repository")
			}
			workspace := snapshotTestFiles(t, repo.DataPath)
			if name == "cached legacy records" {
				records, err := repo.GetFiles(base)
				if err != nil {
					t.Fatal(err)
				}
				for i, record := range records {
					legacy := *record
					legacy.ID = broken.Files[i]
					repo.store.cacheFile(&legacy)
				}
				fileCache.Wait()
				if _, err = repo.GetFiles(broken); err != nil {
					t.Fatalf("failed to prime cache: %v", err)
				}
			}
			index, created, err := repo.IndexWithResult("repair", true, nil)
			if err != nil || !created || index.ID == broken.ID || index.ID == base.ID {
				t.Fatalf("repair: index=%v created=%v err=%v", index, created, err)
			}
			if !reflect.DeepEqual(workspace, snapshotTestFiles(t, repo.DataPath)) {
				t.Fatal("workspace changed")
			}
			if requireSyncBaseline(t, repo).ID != base.ID {
				t.Fatal("repair advanced sync baseline")
			}
			for _, id := range broken.Files {
				if _, err = repo.store.Stat(id); !errors.Is(err, os.ErrNotExist) {
					t.Fatalf("unexpected alias: %v", err)
				}
			}
			if got := snapshotFileStateContent(t, repo, base, "/note.txt"); got != "initial" {
				t.Fatalf("baseline changed: %q", got)
			}
			if edit {
				if got := snapshotFileStateContent(t, repo, index, "/note.txt"); got != "changed" {
					t.Fatal(got)
				}
				if got := snapshotFileStateContent(t, repo, index, "/offline.txt"); got != "created locally" || index.Count != 2 {
					t.Fatalf("wrong snapshot: %q, %v", got, index)
				}
			} else if !slices.Equal(index.Files, base.Files) {
				t.Fatalf("unexpected records: %v", index.Files)
			}
			again, created, err := repo.IndexWithResult("repeat", true, nil)
			if err != nil || created || again.ID != index.ID {
				t.Fatalf("repeat: %v %v", again, err)
			}
			if _, _, err = repo.Sync(nil); err != nil {
				t.Fatal(err)
			}
			peer := newAssetTestRepo(t, t.TempDir(), repo.cloud.GetConf().Local.Endpoint, "peer", false)
			syncAssetTestRepo(t, peer)
			if edit {
				requireSyncText(t, peer, "/note.txt", "changed")
				requireSyncText(t, peer, "/offline.txt", "created locally")
			} else {
				requireSyncText(t, peer, "/note.txt", "initial")
			}
		})
	}
}

func TestLegacySnapshotRejectsIncompleteRecovery(t *testing.T) {
	for _, name := range []string{"no baseline", "cached baseline only", "wrong key", "unmatched ID", "duplicate ID",
		"ambiguous version", "size mismatch", "cached file only", "invalid content ID", "missing chunk", "wrong chunk", "existing unreadable record"} {
		t.Run(name, func(t *testing.T) {
			repo, base, broken := legacySnapshotFixture(t, false)
			// 与旧版失败后的下一次启动一致，不依赖完整索引缓存。
			if err := os.Remove(filepath.Join(repo.Path, "full-latest.json")); err != nil {
				t.Fatal(err)
			}
			records, err := repo.GetFiles(base)
			if err != nil {
				t.Fatal(err)
			}
			want := ErrMissingSnapshotFile
			indexCache.Wait()
			fileCache.Wait()
			change := func(index *entity.Index, update func(*entity.Index)) {
				t.Helper()
				next := *index
				next.Files = slices.Clone(index.Files)
				update(&next)
				if err := repo.store.PutIndex(&next); err != nil {
					t.Fatal(err)
				}
				indexCache.Wait()
			}
			switch name {
			case "no baseline":
				err = os.Remove(filepath.Join(repo.Path, "refs", "latest-sync"))
			case "cached baseline only":
				_, path := repo.store.IndexAbsPath(base.ID)
				err = os.Remove(path)
			case "wrong key":
				change(base, func(next *entity.Index) { next.InitAESKeyVerifyVal([]byte("abcdef0123456789")) })
			case "unmatched ID":
				change(broken, func(next *entity.Index) { next.Files[1] = util.RandHash() })
			case "duplicate ID":
				change(broken, func(next *entity.Index) { next.Files[1] = next.Files[0] })
			case "ambiguous version":
				other := *records[0]
				other.Updated++
				other.ID = other.ContentID()
				if err = repo.store.PutFile(&other); err != nil {
					t.Fatal(err)
				}
				change(base, func(next *entity.Index) {
					next.Files = append(next.Files, other.ID)
					next.Count++
					next.Size += other.Size
				})
			case "size mismatch":
				change(broken, func(next *entity.Index) { next.Size++ })
			case "cached file only":
				err = repo.store.Remove(records[0].ID)
			case "invalid content ID":
				invalid := *records[0]
				invalid.ID = util.RandHash()
				if err = repo.store.PutFile(&invalid); err != nil {
					t.Fatal(err)
				}
				change(base, func(next *entity.Index) { next.Files[0] = invalid.ID })
			case "missing chunk":
				err = repo.store.Remove(records[0].Chunks[0])
			case "wrong chunk":
				id := records[0].Chunks[0]
				if err = repo.store.Remove(id); err != nil {
					t.Fatal(err)
				}
				err = repo.store.PutChunk(&entity.Chunk{ID: id, Data: bytes.Repeat([]byte("x"), int(records[0].Size))})
			case "existing unreadable record":
				want = ErrSnapshotFileRead
				dir, file := repo.store.AbsPath(broken.Files[0])
				if err = os.MkdirAll(dir, 0755); err != nil {
					t.Fatal(err)
				}
				err = os.WriteFile(file, []byte("unreadable"), 0644)
			}
			if err != nil {
				t.Fatal(err)
			}
			// 不因本地仓库缺损而访问当前云端或更新同步基点。
			backend := &indexDownloadCloud{}
			repo.cloud = backend
			before := snapshotTestFiles(t, repo.Path)
			if changed, err := repo.CheckSnapshot(); err == nil || changed {
				t.Fatalf("unexpected precheck: %v, %v", changed, err)
			}
			if _, err := repo.Index("repair", false, nil); !errors.Is(err, want) {
				t.Fatalf("got %v, want %v", err, want)
			}
			if backend.downloads+backend.uploads+backend.removes != 0 || !reflect.DeepEqual(before, snapshotTestFiles(t, repo.Path)) {
				t.Fatal("incomplete recovery modified the repository or accessed the cloud")
			}
		})
	}
}
