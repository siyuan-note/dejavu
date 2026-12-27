package dejavu

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"sync"
	"testing"

	"github.com/siyuan-note/dejavu/cloud"
	"github.com/siyuan-note/dejavu/entity"
	"github.com/siyuan-note/dejavu/util"
)

type syncObjectRequests struct {
	cloud.Cloud
	mu   sync.Mutex
	puts map[string]int
}

func (backend *syncObjectRequests) UploadObject(key string, overwrite bool) (int64, error) {
	backend.mu.Lock()
	backend.puts[key]++
	backend.mu.Unlock()
	return backend.Cloud.UploadObject(key, overwrite)
}

func (backend *syncObjectRequests) UploadBytes(key string, data []byte, overwrite bool) (int64, error) {
	backend.mu.Lock()
	backend.puts[key]++
	backend.mu.Unlock()
	return backend.Cloud.UploadBytes(key, data, overwrite)
}

func TestSyncHiddenConfigVerification(t *testing.T) {
	for _, onDemand := range []bool{false, true} {
		t.Run(fmt.Sprintf("onDemand=%t", onDemand), func(t *testing.T) {
			root := t.TempDir()
			remote := filepath.Join(root, "cloud")
			writer := newAssetTestRepo(t, root, remote, "writer", false)
			reader := newAssetTestRepo(t, root, remote, "reader", onDemand)
			const rule, config, doc = "/.siyuan/syncignore", "/book/meta", "/book/body.sy"
			reader.syncDirectoryFromConfig = func(p string) string {
				if p == config {
					return "book"
				}
				return ""
			}
			reader.syncConfigForDocument = func(p string) string {
				if p == doc {
					return config
				}
				return ""
			}
			must := func(err error) {
				t.Helper()
				if err != nil {
					t.Fatal(err)
				}
			}
			must(reader.ConfigureSyncSource("source"))
			must(reader.BindLegacySyncSource())
			writeAssetTestFile(t, writer, rule, "", 2)
			writeAssetTestFile(t, writer, config, "config", 2)
			writeAssetTestFile(t, writer, doc, "original", 2)
			syncAssetTestRepo(t, writer)
			syncAssetTestRepo(t, reader)
			must(os.Remove(writer.absPath(rule)))
			must(os.Remove(writer.absPath(config)))
			writeAssetTestFile(t, writer, doc, "new", 3)
			syncAssetTestRepo(t, writer)
			syncAssetTestRepo(t, reader)

			verify := func(local, head *entity.Index, want bool) {
				t.Helper()
				ok, err := reader.SyncViewVerified(local, head)
				must(err)
				if ok != want {
					t.Fatalf("verified=%v, want %v", ok, want)
				}
			}
			idle := func() (*entity.Index, *entity.Index) {
				t.Helper()
				local, err := reader.Latest()
				must(err)
				head, err := reader.GetCloudLatestFast(nil)
				must(err)
				if local.ID == head.ID {
					t.Fatal("missing local-only configuration")
				}
				verify(local, head, true)
				// 锁的写入不计入流量统计，检查后端收到的实际请求。
				meter := &syncObjectRequests{Cloud: reader.cloud, puts: map[string]int{}}
				reader.cloud = meter
				m, _, err := reader.Sync(nil)
				reader.cloud = meter.Cloud
				must(err)
				meter.mu.Lock()
				defer meter.mu.Unlock()
				if m.DataChanged() || len(meter.puts) != 0 {
					t.Fatalf("unchanged sync wrote to the backend: %v", meter.puts)
				}
				return local, head
			}
			local, head := idle()
			changed := func(index *entity.Index) *entity.Index {
				other := *index
				other.Files = slices.Clone(index.Files)
				other.Files[0] = util.RandHash()
				return &other
			}
			verify(changed(local), head, false)
			verify(local, changed(head), false)
			must(reader.ConfigureSyncSource("other"))
			verify(local, head, false)
			must(reader.ConfigureSyncSource("source"))
			writeAssetTestFile(t, reader, config, "private", 4)
			writeAssetTestFile(t, reader, "/other.txt", "shared", 4)
			syncAssetTestRepo(t, reader)
			idle()
			syncAssetTestRepo(t, writer)
			requireSyncText(t, writer, "/other.txt", "shared")
			writeAssetTestFile(t, writer, doc, "changed", 5)
			syncAssetTestRepo(t, writer)
			syncAssetTestRepo(t, reader)
			requireSyncText(t, reader, doc, "changed")
			requireSyncText(t, reader, config, "private")
			local, head = idle()
			must(reader.savePendingHistory(head.ID))
			verify(local, head, false)
		})
	}
}

func TestSyncReusesEquivalentCloudFileVersions(t *testing.T) {
	for _, onDemand := range []bool{false, true} {
		for _, localEdits := range []bool{false, true} {
			t.Run(fmt.Sprintf("onDemand=%t/edits=%t", onDemand, localEdits), func(t *testing.T) {
				root := t.TempDir()
				remote := filepath.Join(root, "cloud")
				a := newAssetTestRepo(t, root, remote, "a", onDemand)
				b := newAssetTestRepo(t, root, remote, "b", onDemand)
				const doc = "/docs/unchanged.txt"
				for _, repo := range []*Repo{a, b} {
					repo.SetCheckoutHooks(CheckoutHooks{Apply: func() error { return nil }})
					writeAssetTestFile(t, repo, doc, "same content", 2)
					if _, err := repo.Index("initial", true, nil); err != nil {
						t.Fatal(err)
					}
				}
				current := assetTestFile(t, a, doc)
				legacy := *current
				legacy.ID = entity.NewFile(legacy.Path, legacy.Size, legacy.Updated).ID
				if err := a.store.PutFile(&legacy); err != nil {
					t.Fatal(err)
				}
				initial, err := a.Latest()
				if err != nil {
					t.Fatal(err)
				}
				old := *initial
				old.ID = util.RandHash()
				old.Files = append([]string(nil), initial.Files...)
				for pos, id := range old.Files {
					if id == current.ID {
						old.Files[pos] = legacy.ID
					}
				}
				if err := a.store.PutIndex(&old); err != nil {
					t.Fatal(err)
				}
				if err := a.UpdateLatest(&old); err != nil {
					t.Fatal(err)
				}
				syncAssetTestRepo(t, a)

				for _, repo := range []*Repo{a, b} {
					repo.cloud = &syncObjectRequests{Cloud: repo.cloud, puts: map[string]int{}}
				}
				syncRepo := func(repo *Repo) (*MergeResult, *TrafficStat) {
					t.Helper()
					if _, err := repo.Index("before sync", true, nil); err != nil {
						t.Fatal(err)
					}
					backend := repo.cloud.(*syncObjectRequests)
					backend.mu.Lock()
					clear(backend.puts)
					backend.mu.Unlock()
					merge, traffic, err := repo.Sync(nil)
					if err != nil {
						t.Fatal(err)
					}
					key, _ := objectKey(current.ID)
					backend.mu.Lock()
					uploads := backend.puts[key]
					backend.mu.Unlock()
					if uploads != 0 || assetTestFile(t, repo, doc).ID != legacy.ID {
						t.Fatalf("client %s did not reuse cloud file, equivalent uploads=%d", repo.DeviceID, uploads)
					}
					return merge, traffic
				}
				if localEdits {
					writeAssetTestFile(t, a, "/a.txt", "edit on a", 3)
					syncRepo(a)
					writeAssetTestFile(t, b, "/b.txt", "edit on b", 4)
				}
				merge, traffic := syncRepo(b)
				if !localEdits {
					latest, err := b.Latest()
					if err != nil || latest.ID != old.ID || merge.DataChanged() || traffic.UploadFileCount != 0 {
						t.Fatalf("metadata-only sync did not adopt published head %s: merge=%+v traffic=%+v error=%v", old.ID, merge, traffic, err)
					}
				} else {
					if len(merge.Upserts) != 1 || merge.Upserts[0].Path != "/a.txt" {
						t.Fatalf("expected only the remote edit to be checked out: %+v", merge.Upserts)
					}
					f := assetTestFile(t, b, "/b.txt")
					key, _ := objectKey(f.ID)
					backend := b.cloud.(*syncObjectRequests)
					backend.mu.Lock()
					uploads := backend.puts[key]
					backend.mu.Unlock()
					if uploads != 1 {
						t.Fatalf("new file uploaded %d times, want one", uploads)
					}
				}
				if _, err := b.Purge(context.Background()); err != nil {
					t.Fatal(err)
				}
				if _, err := b.store.Stat(legacy.ID); err != nil {
					t.Fatal("current cloud record was lost after purge", err)
				}
				if localEdits {
					writeAssetTestFile(t, a, "/next.txt", "next edit on a", 5)
					syncRepo(a)
					syncRepo(b)
					requireSyncText(t, a, "/b.txt", "edit on b")
					requireSyncText(t, b, "/next.txt", "next edit on a")
				}
				_, traffic = syncRepo(b)
				if traffic.UploadFileCount != 0 || traffic.DownloadFileCount > 1 {
					t.Fatalf("unexpected traffic after convergence: %+v", traffic)
				}
				previous, err := a.store.GetIndex(old.ID)
				if err != nil || previous.ID != old.ID {
					t.Fatal("previous index is unavailable", err)
				}
				if saved, err := a.store.GetFile(legacy.ID); err != nil || !equalSyncFileVersion(saved, &legacy) {
					t.Fatal("historical file is unavailable", err)
				}
			})
		}
	}
}

func TestSyncConvergesWithoutRepublishing(t *testing.T) {
	for _, mode := range []string{"identical", "on-demand", "download", "legacy"} {
		t.Run(mode, func(t *testing.T) {
			root := t.TempDir()
			remote := filepath.Join(root, "cloud")
			writer := newAssetTestRepo(t, root, remote, "writer", false)
			reader := newAssetTestRepo(t, root, remote, "reader", mode == "on-demand")
			if err := reader.ConfigureSyncSource("same-source"); err != nil {
				t.Fatal(err)
			}
			counter := &countingLocalCloud{Local: reader.cloud.(*cloud.Local)}
			reader.cloud = counter
			if mode == "on-demand" {
				syncAssetTestRepo(t, reader)
			}
			if mode != "identical" {
				writeAssetTestFile(t, writer, "/assets/test.bin", "remote", 2)
			}
			if mode == "legacy" {
				useLegacySyncUploadFile(t, writer, indexSyncUploadFile(t, writer, "/old.txt", "legacy", 3))
			}
			syncAssetTestRepo(t, writer)
			head := requireSyncBaseline(t, writer)
			syncOp := reader.Sync
			if mode == "download" {
				syncOp = reader.SyncDownload
			}
			_, traffic, err := syncOp(nil)
			if err != nil {
				t.Fatal(err)
			}
			if traffic.APIPut != 0 || requireSyncBaseline(t, reader).ID != head.ID {
				t.Errorf("failed to adopt matching cloud snapshot: puts=%d", traffic.APIPut)
			}
			if verified, err := reader.SyncHeadVerified(head.ID); err != nil || !verified {
				t.Errorf("synchronized head not verified: %v", err)
			}
			counter.lockUploads.Store(0)
			counter.indexDownloads.Store(0)
			syncAssetTestRepo(t, reader)
			if locks, reads := counter.lockUploads.Load(), counter.indexDownloads.Load(); locks != 0 || reads != 1 {
				t.Errorf("unchanged sync: lock writes=%d index reads=%d", locks, reads)
			}
			if mode == "on-demand" {
				if _, err := reader.EnsureAsset("/assets/test.bin", nil); err != nil {
					t.Fatal(err)
				}
			}
			if mode != "identical" {
				requireSyncText(t, reader, "/assets/test.bin", "remote")
			}
			if mode == "legacy" {
				requireSyncText(t, reader, "/old.txt", "legacy")
			}
		})
	}
}

func TestSyncPreservesDownloadedLegacyIDsDuringMerge(t *testing.T) {
	backend, writer, reader := newSyncUploadS3Repos(t)
	syncAssetTestRepo(t, writer)
	syncAssetTestRepo(t, reader)
	legacy := useLegacySyncUploadFile(t, writer, indexSyncUploadFile(t, writer, "/old.txt", "legacy", 2))
	syncAssetTestRepo(t, writer)
	backend.requireUploads(t, legacy, 1, 1)
	local := indexSyncUploadFile(t, reader, "/local.txt", "local", 3)
	syncAssetTestRepo(t, reader)
	if got := assetTestFile(t, reader, legacy.Path); got.ID != legacy.ID {
		t.Fatalf("downloaded file reindexed as %s, expected %s", got.ID, legacy.ID)
	}
	backend.requireUploads(t, local, 1, 1)
	syncAssetTestRepo(t, writer)
	requireSyncText(t, writer, local.Path, "local")
	requireSyncText(t, reader, legacy.Path, "legacy")
}

func TestSyncKeepsNewerMetadataForMatchingContent(t *testing.T) {
	for _, onDemand := range []bool{false, true} {
		t.Run(fmt.Sprintf("onDemand=%t", onDemand), func(t *testing.T) {
			root := t.TempDir()
			remote := filepath.Join(root, "cloud")
			older := newAssetTestRepo(t, root, remote, "older", onDemand)
			newer := newAssetTestRepo(t, root, remote, "newer", onDemand)
			const shared = "/same.txt"
			older.SetCheckoutHooks(CheckoutHooks{Apply: func() error { return nil }})
			newer.SetCheckoutHooks(CheckoutHooks{Apply: func() error { return nil }})
			writeAssetTestFile(t, older, shared, "same content", 2)
			writeAssetTestFile(t, newer, shared, "same content", 3)
			syncAssetTestRepo(t, older)
			syncAssetTestRepo(t, newer)
			old := assetTestFile(t, older, shared)
			want := assetTestFile(t, newer, shared)
			if old.SecUpdated() >= want.SecUpdated() || !equalFileContent(old, want) {
				t.Fatalf("want identical content with a newer timestamp: old=%+v newer=%+v", old, want)
			}
			oldKey, _ := objectKey(old.ID)
			newKey, _ := objectKey(want.ID)

			for _, repo := range []*Repo{older, newer} {
				repo.cloud = &syncObjectRequests{Cloud: repo.cloud, puts: map[string]int{}}
			}
			for round := 0; round < 2; round++ {
				for _, repo := range []*Repo{older, newer} {
					path := "/" + repo.DeviceID + ".txt"
					body := fmt.Sprintf("%s edit %d", repo.DeviceID, round)
					writeAssetTestFile(t, repo, path, body, int64(4+round))
					backend := repo.cloud.(*syncObjectRequests)
					backend.mu.Lock()
					clear(backend.puts)
					backend.mu.Unlock()

					syncAssetTestRepo(t, repo)
					backend.mu.Lock()
					puts := backend.puts[oldKey] + backend.puts[newKey]
					backend.mu.Unlock()
					if got := assetTestFile(t, repo, shared); got.ID != want.ID || puts != 0 {
						t.Fatalf("round %d client %s kept %s, want %s; uploaded matching file records %d times",
							round, repo.DeviceID, got.ID, want.ID, puts)
					}
					head, err := repo.GetCloudLatest(nil)
					if err != nil {
						t.Fatal(err)
					}
					if !slices.Contains(head.Files, want.ID) || slices.Contains(head.Files, old.ID) {
						t.Fatalf("round %d client %s published the wrong file version: %+v", round, repo.DeviceID, head)
					}
				}
			}
			syncAssetTestRepo(t, older)
			requireSyncText(t, older, "/newer.txt", "newer edit 1")
			requireSyncText(t, newer, "/older.txt", "older edit 1")
			for _, repo := range []*Repo{older, newer} {
				info, err := os.Stat(repo.absPath(shared))
				if err != nil {
					t.Fatal(err)
				}
				if info.ModTime().UnixMilli() != want.Updated {
					t.Fatalf("client %s kept file time %d, want %d", repo.DeviceID, info.ModTime().UnixMilli(), want.Updated)
				}
			}
		})
	}
}
