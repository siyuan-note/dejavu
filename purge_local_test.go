package dejavu

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/siyuan-note/dejavu/entity"
	"github.com/siyuan-note/dejavu/util"
)

func TestPurgeRetentionSelection(t *testing.T) {
	store, err := NewStore(t.TempDir(), nil)
	if err != nil {
		t.Fatal(err)
	}
	now := time.Date(2026, 8, 12, 23, 30, 0, 0, time.FixedZone("local", 8*60*60))
	ids := map[string]bool{}
	put := func(created time.Time) string {
		t.Helper()
		id := fmt.Sprintf("%040x", len(ids)+1)
		ids[id] = true
		if err := store.PutIndex(&entity.Index{ID: id, Created: created.UnixMilli()}); err != nil {
			t.Fatal(err)
		}
		return id
	}
	today := []string{put(now), put(now.Add(-22 * time.Hour)), put(now.Add(-time.Hour))}
	for i := 1; i <= 7; i++ {
		put(now.Add(-24*time.Hour - time.Duration(i)*time.Hour))
	}
	newest := put(now.Add(-24 * time.Hour))
	boundary := put(now.Add(-48 * time.Hour))
	expired := put(now.Add(-48*time.Hour - time.Millisecond))
	for _, daily := range []int{1, 2, 7, 8, 12} {
		selected, err := (indexRetention{2, daily}).selectIndexes(t.Context(), store, ids, now, purgeVersions{})
		if err != nil {
			t.Fatal(err)
		}
		slices.Sort(selected)
		selected = slices.Compact(selected)
		if len(selected) != len(today)+min(8, daily)+1 || slices.Contains(selected, expired) {
			t.Fatalf("unexpected retention for daily=%d: %v", daily, selected)
		}
		for _, expected := range append(today, newest, boundary) {
			if !slices.Contains(selected, expected) {
				t.Fatalf("daily=%d did not retain %s", daily, expected)
			}
		}
	}
}

func TestPurgeRetentionGuards(t *testing.T) {
	root := t.TempDir()
	repo := newAssetTestRepo(t, root, filepath.Join(root, "cloud"), "retention", false)
	base, err := repo.Latest()
	if err != nil {
		t.Fatal(err)
	}
	put := func(created int64, id string) {
		t.Helper()
		copy := *base
		copy.ID = id
		copy.Created = created
		if err := repo.PutIndex(&copy); err != nil {
			t.Fatal(err)
		}
	}
	put(1, strings.Repeat("1", 40))
	before := purgeRepoFiles(t, repo)
	if stat, err := repo.PurgeWithRetention(t.Context(), 180, 2); err != nil || stat.Indexes != 0 {
		t.Fatalf("small history: %+v, %v", stat, err)
	}
	if _, err := repo.PurgeWithRetention(t.Context(), 0, 1); err == nil {
		t.Fatal("invalid retention days accepted")
	}
	if _, err := repo.PurgeWithRetention(t.Context(), 180, 0); err == nil {
		t.Fatal("invalid daily limit accepted")
	}
	if !reflect.DeepEqual(before, purgeRepoFiles(t, repo)) {
		t.Fatal("purge changed a small repository")
	}
	for i := 2; i <= 4; i++ {
		put(base.Created, fmt.Sprintf("%040x", i))
	}
	before = purgeRepoFiles(t, repo)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	scan := &purgeOnCheck{Context: ctx, action: cancel, remaining: 3}
	if _, err = repo.PurgeWithRetention(scan, 180, 2); err != nil || ctx.Err() != context.Canceled {
		t.Fatalf("planning cancellation: %v, %v", err, ctx.Err())
	}
	if !reflect.DeepEqual(before, purgeRepoFiles(t, repo)) {
		t.Fatal("canceled plan modified recovery data")
	}
	put(0, strings.Repeat("f", 40))
	before = purgeRepoFiles(t, repo)
	if _, err = repo.PurgeWithRetention(t.Context(), 180, 2); err == nil {
		t.Fatal("accepted an index without a snapshot time")
	}
	if !reflect.DeepEqual(before, purgeRepoFiles(t, repo)) {
		t.Fatal("incomplete plan modified recovery data")
	}
}

func TestPurgeKeepsUnrelatedFiles(t *testing.T) {
	root := t.TempDir()
	repo := newAssetTestRepo(t, root, filepath.Join(root, "cloud"), "unrelated", false)
	old, err := repo.Latest()
	if err != nil {
		t.Fatal(err)
	}
	indexSyncUploadFile(t, repo, "/seed.txt", "new version", 2)
	checks := filepath.Join(repo.Path, "check", "indexes")
	wrong := strings.Repeat("5", 40)
	keep := strings.Repeat("6", 40)
	encoded, err := json.Marshal(&entity.CheckIndex{ID: keep, IndexID: old.ID})
	if err != nil {
		t.Fatal(err)
	}
	_, folder := repo.store.AbsPath(strings.Repeat("7", 40))
	paths := map[string][]byte{
		filepath.Join(checks, wrong):   repo.store.compressEncoder.EncodeAll(encoded, nil),
		filepath.Join(checks, keep):    []byte("other check"),
		filepath.Join(folder, "child"): []byte("untouched"),
	}
	for path, data := range paths {
		if err := os.MkdirAll(filepath.Dir(path), 0755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(path, data, 0600); err != nil {
			t.Fatal(err)
		}
	}
	stat, err := repo.Purge(t.Context())
	if err != nil || stat.Indexes != 1 {
		t.Fatalf("purge: %+v, %v", stat, err)
	}
	for path, data := range paths {
		if got, err := os.ReadFile(path); err != nil || string(data) != string(got) {
			t.Errorf("unrelated file modified: %s, %v", path, err)
		}
	}
}

func TestPurgeRetainsBoundBaseDuringSourceTransition(t *testing.T) {
	root := t.TempDir()
	repo := newAssetTestRepo(t, root, filepath.Join(root, "cloud"), "interrupted", false)
	if err := repo.ConfigureSyncSource("original"); err != nil {
		t.Fatal(err)
	}
	syncAssetTestRepo(t, repo)
	base, err := repo.Latest()
	if err != nil {
		t.Fatal(err)
	}
	indexSyncUploadFile(t, repo, "/seed.txt", "later", 2)
	next, err := repo.Latest()
	if err != nil {
		t.Fatal(err)
	}
	if err = repo.UpdateLatestSync(next); err != nil {
		t.Fatal(err)
	}
	// 上次同步引用已更新，来源绑定仍记录原来的基点。
	if _, err = repo.Purge(t.Context()); err != nil {
		t.Fatal(err)
	}
	if got := snapshotFileStateContent(t, repo, base, "/seed.txt"); got != "seed" {
		t.Fatalf("lost bound base: %s", got)
	}
	if err = repo.writeSyncSource(); err != nil {
		t.Fatal(err)
	}
	if _, err = repo.Purge(t.Context()); err != nil {
		t.Fatal(err)
	}
	if _, err = repo.store.getIndex(base.ID, false); !os.IsNotExist(err) {
		t.Fatalf("old base remained after matching source was committed: %v", err)
	}
}

func TestPurgeAllowsDeferredAssetChunks(t *testing.T) {
	root := t.TempDir()
	cloud := filepath.Join(root, "cloud")
	full := newAssetTestRepo(t, root, cloud, "full", false)
	writeAssetTestFile(t, full, "/assets/example.bin", "deferred", 2)
	syncAssetTestRepo(t, full)
	repo := newAssetTestRepo(t, root, cloud, "partial", true)
	syncAssetTestRepo(t, repo)
	file := assetTestFile(t, repo, "/assets/example.bin")
	if _, err := repo.store.Stat(file.Chunks[0]); !os.IsNotExist(err) {
		t.Fatalf("asset chunk not deferred: %v", err)
	}
	if _, err := repo.Purge(t.Context()); err != nil {
		t.Fatal(err)
	}
	if downloaded, err := repo.EnsureAsset("assets/example.bin", nil); err != nil || !downloaded {
		t.Fatalf("hydrate: %v, %v", downloaded, err)
	}
}

func TestPurgeStopsWhenLocalRootsChange(t *testing.T) {
	for _, change := range []string{"tag", "index", "head", "promoted tag"} {
		t.Run(change, func(t *testing.T) {
			root := t.TempDir()
			repo := newAssetTestRepo(t, root, filepath.Join(root, "cloud"), "changed", false)
			base, err := repo.Latest()
			if err != nil {
				t.Fatal(err)
			}
			indexSyncUploadFile(t, repo, "/seed.txt", "latest", 2)
			if change == "promoted tag" {
				if err = repo.AddTag(base.ID, "keep"); err != nil {
					t.Fatal(err)
				}
				indexSyncUploadFile(t, repo, "/seed.txt", "another", 3)
			}
			var before map[string]string
			// 用独立的磁盘写入模拟耗时扫描期间又出现了引用或快照。
			scan := &purgeOnCheck{Context: t.Context(), remaining: 3, action: func() {
				switch change {
				case "tag":
					tags := filepath.Join(repo.Path, "refs", "tags")
					if err := os.MkdirAll(tags, 0755); err != nil {
						t.Fatal(err)
					}
					err = os.WriteFile(filepath.Join(tags, "new"), []byte(base.ID), 0644)
				case "promoted tag":
					err = os.WriteFile(filepath.Join(repo.Path, "refs", "latest-sync"), []byte(base.ID), 0644)
				case "head":
					err = os.WriteFile(filepath.Join(repo.Path, "refs", "latest"), []byte(base.ID), 0644)
				case "index":
					other := *base
					other.ID = strings.Repeat("e", 40)
					err = repo.store.PutIndex(&other)
				}
				if err != nil {
					t.Fatal(err)
				}
				before = purgeRepoFiles(t, repo)
			}}
			if _, err = repo.Purge(scan); err == nil || before == nil {
				t.Errorf("purge missed changed %s", change)
			}
			if !reflect.DeepEqual(before, purgeRepoFiles(t, repo)) {
				t.Error("purge removed data after the retention set changed")
			}
		})
	}
}

func TestPurgeStopsWhenRetainedMetadataChanges(t *testing.T) {
	for _, mode := range []string{"index", "legacy file"} {
		t.Run(mode, func(t *testing.T) {
			root := t.TempDir()
			repo := newAssetTestRepo(t, root, filepath.Join(root, "cloud"), "overwritten", false)
			prior := assetTestFile(t, repo, "/seed.txt")
			file := indexSyncUploadFile(t, repo, "/seed.txt", "live", 2)
			if mode == "legacy file" {
				file = useLegacySyncUploadFile(t, repo, file)
			}
			index, err := repo.Latest()
			if err != nil {
				t.Fatal(err)
			}
			var before map[string]string
			// 已标记最新快照，开始枚举对象时，模拟另一进程原位恢复同一 ID 的索引或旧版文件记录。
			scan := &purgeOnCheck{Context: t.Context(), remaining: 5, action: func() {
				if mode == "index" {
					replacement := *index
					replacement.Files = []string{prior.ID}
					err = repo.store.PutIndex(&replacement)
				} else {
					replacement := *file
					replacement.Chunks = prior.Chunks
					if err = repo.store.Remove(file.ID); err == nil {
						err = repo.store.PutFile(&replacement)
					}
				}
				if err != nil {
					t.Fatal(err)
				}
				before = purgeRepoFiles(t, repo)
			}}
			stat, err := repo.Purge(scan)
			if err == nil || before == nil || !reflect.DeepEqual(before, purgeRepoFiles(t, repo)) {
				_, chunkErr := repo.store.GetChunk(prior.Chunks[0])
				t.Fatalf("replacement missed: stat=%+v chunk retained=%v err=%v", stat, chunkErr == nil, err)
			}
		})
	}
}

func TestPurgeStopsWhenExpiredIndexIsRefreshed(t *testing.T) {
	root := t.TempDir()
	repo := newAssetTestRepo(t, root, filepath.Join(root, "cloud"), "changed", false)
	head, err := repo.Latest()
	if err != nil {
		t.Fatal(err)
	}
	clone := *head
	for i := 1; i <= 3; i++ {
		clone.ID = fmt.Sprintf("%040x", i)
		if i == 3 {
			clone.Created -= 365 * dayMillis
		}
		if err = repo.store.PutIndex(&clone); err != nil {
			t.Fatal(err)
		}
	}
	var before map[string]string
	// 读完四份快照的创建时间后，过期索引在原路径被恢复成近期快照。
	scan := &purgeOnCheck{Context: t.Context(), remaining: 6, action: func() {
		clone.Created = head.Created
		if err = repo.store.PutIndex(&clone); err != nil {
			t.Fatal(err)
		}
		before = purgeRepoFiles(t, repo)
	}}
	stat, err := repo.PurgeWithRetention(scan, 180, 2)
	if err == nil || before == nil || !reflect.DeepEqual(before, purgeRepoFiles(t, repo)) {
		t.Fatalf("refreshed snapshot was not protected: %+v %v", stat, err)
	}
}

func TestPurgeVerifiesAvailableLegacyCheckIndex(t *testing.T) {
	for _, source := range []string{"check", "full", "tag"} {
		t.Run(source, func(t *testing.T) {
			root := t.TempDir()
			repo := newAssetTestRepo(t, root, filepath.Join(root, "cloud"), "legacy-check", false)
			earlier := assetTestFile(t, repo, "/seed.txt")
			file := useLegacySyncUploadFile(t, repo, indexSyncUploadFile(t, repo, "/seed.txt", "live", 2))
			index, err := repo.Latest()
			if err != nil {
				t.Fatal(err)
			}
			head := *index
			if source != "full" {
				writePurgeCheckIndex(t, repo, &head, file)
			} else {
				head.CheckIndexID = util.RandHash()
			}
			if err := repo.UpdateLatest(&head); err != nil {
				t.Fatal(err)
			}
			if source == "tag" {
				if err := repo.AddTag(head.ID, "retained"); err != nil {
					t.Fatal(err)
				}
				next := head
				next.ID = util.RandHash()
				next.CheckIndexID = ""
				if err := repo.UpdateLatest(&next); err != nil {
					t.Fatal(err)
				}
			}
			if source != "full" {
				if err := os.Remove(filepath.Join(repo.Path, "full-latest.json")); err != nil {
					t.Fatal(err)
				}
			}
			replace := func(record *entity.File) {
				t.Helper()
				if err := repo.store.Remove(record.ID); err != nil {
					t.Fatal(err)
				}
				if err := repo.store.PutFile(record); err != nil {
					t.Fatal(err)
				}
			}
			// 清理开始前，同 ID 的旧记录已被另一版替换。此前发布的清单仍能辨认正确的分块。
			other := *file
			other.Chunks = earlier.Chunks
			replace(&other)
			before := purgeRepoFiles(t, repo)
			stat, err := repo.Purge(t.Context())
			if err == nil || !reflect.DeepEqual(before, purgeRepoFiles(t, repo)) {
				_, chunkErr := repo.store.GetChunk(file.Chunks[0])
				t.Fatalf("purge missed existing conflict: stat=%+v retained=%v err=%v", stat, chunkErr == nil, err)
			}
			replace(file)
			if _, err := repo.Purge(t.Context()); err != nil {
				t.Fatal(err)
			}
			if _, err := repo.store.GetChunk(file.Chunks[0]); err != nil {
				t.Fatal(err)
			}
		})
	}
}

func writePurgeCheckIndex(t *testing.T, repo *Repo, index *entity.Index, files ...*entity.File) {
	t.Helper()
	manifest := newCloudCheckIndex(index.ID, files)
	index.CheckIndexID = manifest.ID
	raw, err := json.Marshal(manifest)
	if err != nil {
		t.Fatal(err)
	}
	name := filepath.Join(repo.Path, "check", "indexes", manifest.ID)
	if err = os.MkdirAll(filepath.Dir(name), 0755); err != nil {
		t.Fatal(err)
	}
	if err = os.WriteFile(name, repo.store.compressEncoder.EncodeAll(raw, nil), 0644); err != nil {
		t.Fatal(err)
	}
}

func TestPurgeLegacySnapshotSize(t *testing.T) {
	for _, mode := range []string{"tag", "retention", "latest", "baseline", "content ID", "missing file", "wrong count",
		"no manifest", "missing manifest", "missing chunk", "wrong chunk", "wrong file size", "changed after mark"} {
		t.Run(mode, func(t *testing.T) {
			root := t.TempDir()
			repo := newAssetTestRepo(t, root, filepath.Join(root, "cloud"), "size", false)
			file := indexSyncUploadFile(t, repo, "/seed.txt", "tagged", 2)
			if mode != "content ID" {
				file = useLegacySyncUploadFile(t, repo, file)
			}
			old, err := repo.Latest()
			if err != nil {
				t.Fatal(err)
			}
			if mode != "latest" {
				indexSyncUploadFile(t, repo, "/seed.txt", "new", 3)
			}
			damaged := *old
			damaged.Size += 421525
			if mode == "wrong count" {
				damaged.Count++
			}
			switch mode {
			case "no manifest":
				damaged.CheckIndexID = ""
			case "missing manifest":
				damaged.CheckIndexID = util.RandHash()
			default:
				writePurgeCheckIndex(t, repo, &damaged, file)
			}
			if err = repo.PutIndex(&damaged); err != nil {
				t.Fatal(err)
			}
			if mode != "retention" {
				if err = repo.AddTag(old.ID, ".siyuan-appearance-v1"); err != nil {
					t.Fatal(err)
				}
			}
			if mode == "baseline" {
				if err = repo.UpdateLatestSync(old); err != nil {
					t.Fatal(err)
				}
			}
			replaceChunk := func() {
				t.Helper()
				_, target := repo.store.AbsPath(file.Chunks[0])
				wrong, encodeErr := repo.store.encodeData([]byte("forged"))
				if encodeErr != nil {
					t.Fatal(encodeErr)
				}
				if writeErr := os.WriteFile(target, wrong, 0644); writeErr != nil {
					t.Fatal(writeErr)
				}
			}
			switch mode {
			case "missing file":
				err = repo.store.Remove(file.ID)
			case "missing chunk":
				err = repo.store.Remove(file.Chunks[0])
			case "wrong chunk":
				replaceChunk()
			case "wrong file size":
				changed := *file
				changed.Size++
				if err = repo.store.Remove(file.ID); err == nil {
					err = repo.store.PutFile(&changed)
				}
			}
			if err != nil {
				t.Fatal(err)
			}
			before := purgeRepoFiles(t, repo)
			var stat *entity.PurgeStat
			if mode == "retention" {
				expired := *old
				expired.Created, expired.ID = 1, util.RandHash()
				if err = repo.PutIndex(&expired); err != nil {
					t.Fatal(err)
				}
				stat, err = repo.PurgeWithRetention(t.Context(), 90, 8)
			} else if mode == "changed after mark" {
				stat, err = repo.store.purge(t.Context(), nil, nil, nil, func(context.Context, map[string]bool) error {
					// 分块路径、明文长度都没变，必须复核标记时读到的版本。
					replaceChunk()
					before = purgeRepoFiles(t, repo)
					return nil
				})
			} else {
				stat, err = repo.Purge(t.Context())
			}
			if mode != "tag" && mode != "retention" {
				if err == nil || !reflect.DeepEqual(before, purgeRepoFiles(t, repo)) {
					t.Fatalf("unsafe purge: %+v, %v", stat, err)
				}
				return
			}
			if err != nil || stat == nil || stat.Indexes == 0 || mode == "tag" && stat.Objects == 0 {
				t.Fatalf("purge: %+v, %v", stat, err)
			}
			after := purgeRepoFiles(t, repo)
			for path, data := range before {
				if mode == "retention" || strings.HasSuffix(path, old.ID) || strings.HasSuffix(path, damaged.CheckIndexID) ||
					strings.HasSuffix(path, ".siyuan-appearance-v1") {
					if after[path] != data {
						t.Fatalf("changed %s", path)
					}
				}
			}
			if _, err = repo.store.Stat(file.ID); err != nil {
				t.Fatal(err)
			}
			indexCache.Clear()
			fileCache.Clear()
			if _, _, err = repo.Checkout(old.ID, nil); err != nil {
				t.Fatal(err)
			}
			data, err := os.ReadFile(repo.absPath(file.Path))
			if err != nil || string(data) != "tagged" {
				t.Fatalf("lost tagged data: %q, %v", data, err)
			}
		})
	}
}

// 清理前，旧 ID 已指向同路径同秒的另一版。原分块仍能从待清理的快照恢复。
// 没有独立清单时，不能将剩余文件记录自洽误作历史版本完整。
func TestPurgeKeepsRecoverySourceAfterLegacyFileReplacement(t *testing.T) {
	for _, mode := range []string{"tag", "retention"} {
		t.Run(mode, func(t *testing.T) {
			root := t.TempDir()
			repo := newAssetTestRepo(t, root, filepath.Join(root, "cloud"), "replaced", false)
			original, err := repo.Latest()
			if err != nil {
				t.Fatal(err)
			}
			file := useLegacySyncUploadFile(t, repo, assetTestFile(t, repo, "/seed.txt"))
			retained, err := repo.Latest()
			if err != nil {
				t.Fatal(err)
			}
			current := indexSyncUploadFile(t, repo, file.Path, "updated", 3)
			other := entity.NewFile(file.Path, current.Size, file.Updated+1)
			other.Chunks = current.Chunks
			if other.ID != file.ID || other.Size == file.Size {
				t.Fatal("expected different versions under the same legacy ID")
			}
			if err = repo.store.Remove(file.ID); err != nil {
				t.Fatal(err)
			}
			if err = repo.store.PutFile(other); err != nil {
				t.Fatal(err)
			}
			if mode == "tag" {
				if err = repo.AddTag(retained.ID, "keep"); err != nil {
					t.Fatal(err)
				}
			} else {
				expired := *original
				expired.Created = 1
				if err = repo.PutIndex(&expired); err != nil {
					t.Fatal(err)
				}
				head, err := repo.Latest()
				if err != nil {
					t.Fatal(err)
				}
				extra := *head
				extra.ID = util.RandHash()
				if err = repo.PutIndex(&extra); err != nil {
					t.Fatal(err)
				}
			}
			before := purgeRepoFiles(t, repo)
			if mode == "tag" {
				_, err = repo.Purge(t.Context())
			} else {
				_, err = repo.PurgeWithRetention(t.Context(), 90, 8)
			}
			if !errors.Is(err, ErrInvalidSnapshotIndex) || !reflect.DeepEqual(before, purgeRepoFiles(t, repo)) {
				t.Fatalf("purge did not protect the original version: %v", err)
			}
			fileCache.Clear()
			indexCache.Clear()
			if _, _, err = repo.Checkout(original.ID, nil); err != nil {
				t.Fatal(err)
			}
			data, err := os.ReadFile(repo.absPath(file.Path))
			if err != nil || string(data) != "seed" {
				t.Fatalf("lost original: %q, %v", data, err)
			}
		})
	}
}
