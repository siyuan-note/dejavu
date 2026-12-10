package dejavu

import (
	"context"
	"fmt"
	"path/filepath"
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
