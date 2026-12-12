package dejavu

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"
)

func newCachedSyncRepo(t *testing.T, root string) (*Repo, *verifiedIndexCloud) {
	t.Helper()
	r := newAssetTestRepo(t, root, filepath.Join(root, "cloud"), "a", false)
	if err := r.ConfigureSyncSource("test-source"); err != nil {
		t.Fatal(err)
	}
	syncAssetTestRepo(t, r)
	c := &verifiedIndexCloud{Cloud: r.cloud, etag: "\"version-1\""}
	r.cloud = c
	if _, _, err := r.Sync(nil); err != nil {
		t.Fatal(err)
	}
	if c.bodies != 1 {
		t.Fatal(c.bodies)
	}
	return r, c
}

func forgetVerifiedHead() {
	downloadCloudLatestLock.Lock()
	defer downloadCloudLatestLock.Unlock()
	verifiedHead.scope, verifiedHead.id, verifiedHead.etag = "", "", ""
	verifiedHead.owner, verifiedHead.index = nil, nil
}

func TestSyncIndexCheckAfterRestart(t *testing.T) {
	r, c := newCachedSyncRepo(t, t.TempDir())
	forgetVerifiedHead()
	markers := []string{filepath.Join(r.Path, "refs", "latest-sync"), filepath.Join(r.Path, "sync-source.json"), filepath.Join(r.Path, syncIndexCacheFile)}
	stamp := time.Unix(1700000000, 0)
	for _, path := range markers {
		if err := os.Chtimes(path, stamp, stamp); err != nil {
			t.Fatal(err)
		}
	}
	ctx := map[string]any{}
	wait := r.StartSyncIndexCheck(ctx)
	_, err := r.Index("unchanged", true, nil)
	wait()
	if err != nil {
		t.Fatal(err)
	}
	if c.unchanged != 1 {
		t.Fatalf("index check missed disk cache: %d", c.unchanged)
	}
	_, traffic, err := r.Sync(ctx)
	if err != nil || traffic.DownloadBytes != 0 || c.unchanged != 1 || c.bodies != 1 {
		t.Fatalf("unexpected fetch: %+v %+v %v", c, traffic, err)
	}
	for _, path := range markers {
		if info, err := os.Stat(path); err != nil || !info.ModTime().Equal(stamp) {
			t.Fatalf("rewrote %s: %v", path, err)
		}
	}
	c.etag = "\"version-2\""
	if _, err := c.UploadBytes("indexes/"+requireSyncBaseline(t, r).ID, []byte("invalid"), true); err != nil {
		t.Fatal(err)
	}
	if _, _, err = r.Sync(ctx); err == nil {
		t.Fatal("reused a consumed check")
	}
}

func TestSyncIndexCheckCanceledBeforeUse(t *testing.T) {
	r, c := newCachedSyncRepo(t, t.TempDir())
	ctx := map[string]any{}
	checkout, cancel := context.WithCancel(context.Background())
	r.SetCheckoutHooks(CheckoutHooks{Context: checkout})
	r.StartSyncIndexCheck(ctx)()
	cancel()
	if _, _, err := r.Sync(ctx); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	r.SetCheckoutHooks(CheckoutHooks{})
	if _, _, err := r.Sync(ctx); err != nil || c.unchanged != 2 {
		t.Fatalf("canceled check reused: %v, %d", err, c.unchanged)
	}
}

func TestSyncIndexCacheRejectsInvalidEntry(t *testing.T) {
	for _, tc := range []string{"source", "key", "index", "etag", "weak", "corrupt", "missing"} {
		t.Run(tc, func(t *testing.T) {
			r, c := newCachedSyncRepo(t, t.TempDir())
			baseline := requireSyncBaseline(t, r)
			forgetVerifiedHead()
			path := filepath.Join(r.Path, syncIndexCacheFile)
			var tag syncIndexTag
			data, err := os.ReadFile(path)
			if err != nil || json.Unmarshal(data, &tag) != nil {
				t.Fatal(err)
			}
			switch tc {
			case "source":
				r.syncSource = "different"
			case "key":
				r.store.AesKey = []byte("different")
			case "index":
				modified := *baseline
				modified.Memo += "!"
				if err := r.PutIndex(&modified); err != nil {
					t.Fatal(err)
				}
			case "etag", "weak":
				tag.ETag = "\"other\""
				if tc == "weak" {
					tag.ETag = "W/" + tag.ETag
					tag.MAC = r.syncIndexMAC(baseline, tag.ETag)
				}
				data, _ = json.Marshal(tag)
				if err := os.WriteFile(path, data, 0600); err != nil {
					t.Fatal(err)
				}
			case "corrupt":
				if err := os.WriteFile(path, []byte("{"), 0600); err != nil {
					t.Fatal(err)
				}
			case "missing":
				if err := os.Remove(path); err != nil {
					t.Fatal(err)
				}
			}
			r.StartSyncIndexCheck(map[string]any{})()
			if c.unchanged != 0 || c.bodies != 1 {
				t.Fatal("invalid cache used")
			}
			if tc == "missing" || tc == "corrupt" || tc == "weak" || tc == "etag" {
				if _, _, err := r.Sync(nil); err != nil || c.bodies != 2 {
					t.Fatalf("full fallback failed: %v, %d", err, c.bodies)
				}
			}
		})
	}
}

func TestSyncIndexCheckReadsNewRemoteHead(t *testing.T) {
	root := t.TempDir()
	r, c := newCachedSyncRepo(t, root)
	ctx := map[string]any{}
	r.StartSyncIndexCheck(ctx)()
	if c.unchanged != 1 {
		t.Fatal("expected a completed conditional check")
	}
	other := newAssetTestRepo(t, root, filepath.Join(root, "cloud"), "b", false)
	syncAssetTestRepo(t, other)
	writeAssetTestFile(t, other, "/new.txt", "remote", 3)
	syncAssetTestRepo(t, other)
	if _, _, err := r.Sync(ctx); err != nil {
		t.Fatal(err)
	}
	requireSyncText(t, r, "/new.txt", "remote")
}
