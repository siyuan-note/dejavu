package dejavu

import (
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/siyuan-note/dejavu/cloud"
	"github.com/siyuan-note/dejavu/entity"
	"github.com/studio-b12/gowebdav"
	"golang.org/x/net/webdav"
)

func requireLegacyHistory(t *testing.T, r *Repo, m *MergeResult, path, want string) {
	t.Helper()
	if !slices.Contains(m.HistoryPaths, path) || !slices.Contains(m.ConflictPaths(), path) {
		t.Fatalf("missing conflict notice or history for %s: %+v", path, m)
	}
	data, err := os.ReadFile(filepath.Join(r.HistoryPath, m.Time.Format("2006-01-02-150405")+"-sync", path))
	if err != nil || string(data) != want {
		t.Fatalf("archived %s = %q, want %q, err=%v", path, data, want, err)
	}
}

func timedLegacyFile(t *testing.T, r *Repo, path, body string, updated int64) *entity.File {
	t.Helper()
	writeAssetTestFile(t, r, path, body, 2)
	stamp := time.UnixMilli(updated)
	if err := os.Chtimes(r.absPath(path), stamp, stamp); err != nil {
		t.Fatal(err)
	}
	if _, err := r.Index("legacy", true, nil); err != nil {
		t.Fatal(err)
	}
	return useLegacySyncUploadFile(t, r, assetTestFile(t, r, path))
}

func TestLegacySyncAdvancedHead(t *testing.T) {
	for _, mode := range []string{"delete", "replace", "proof", "unchanged", "verified", "matching proof", "purged",
		"manual-delete", "manual-replace", "different-size", "manual-size", "manual-verified", "manual-proof",
		"manual-reindexed-delete", "manual-reindexed-replace", "invalid-size", "manual-invalid-size"} {
		t.Run(mode, func(t *testing.T) {
			backend, a, b := newSyncUploadS3Repos(t)
			for _, r := range []*Repo{a, b} {
				// 两端都使用默认共享规则，确保这里测的是明确删除，历史副本仅由内容分歧产生。
				writeAssetTestFile(t, r, "/.siyuan/syncignore", "", 1)
				if err := r.ConfigureSyncSource("source"); err != nil {
					t.Fatal(err)
				}
			}
			const p = "/legacy.txt"
			first := useLegacySyncUploadFile(t, a, indexSyncUploadFile(t, a, p, "remote", 2))
			syncAssetTestRepo(t, a)
			body := "edited"
			unchanged := mode == "unchanged" || strings.HasSuffix(mode, "verified") || mode == "matching proof"
			if strings.HasSuffix(mode, "-size") {
				body = "longer edit"
			}
			if unchanged {
				body = "remote"
			}
			indexSyncUploadFile(t, b, p, body, 2)
			modern, err := b.Latest()
			if err != nil {
				t.Fatal(err)
			}
			local := useLegacySyncUploadFile(t, b, assetTestFile(t, b, p))
			if first.ID != local.ID || (first.Chunks[0] == local.Chunks[0]) != unchanged {
				t.Fatal("unexpected legacy fixture")
			}
			head := requireSyncBaseline(t, a)
			if !strings.HasSuffix(mode, "proof") {
				head = uploadIndexWithoutVersionsProof(t, a, head)
			} else if len(head.FileVersionsMAC) == 0 {
				t.Fatal("missing proof")
			}
			// 旧客户端只留下同步点，基点对象和本地对象共用同一旧 ID。
			if strings.HasSuffix(mode, "invalid-size") {
				head.Size++
			}
			if err := b.UpdateLatest(head); err != nil {
				t.Fatal(err)
			}
			var verified *entity.Index
			if strings.HasSuffix(mode, "verified") {
				verified = head
			}
			if err := b.updateVerifiedSyncSource(head, verified); err != nil {
				t.Fatal(err)
			}
			if strings.HasSuffix(mode, "replace") {
				writeAssetTestFile(t, a, p, "later", 5)
			} else if err := os.Remove(a.absPath(p)); err != nil {
				t.Fatal(err)
			}
			syncAssetTestRepo(t, a)
			if got, err := b.Index("normal scan", false, nil); err != nil || got.ID != head.ID {
				t.Fatalf("unexpected rescan: %v %v", got, err)
			}
			if strings.Contains(mode, "reindexed") {
				// 新版重建了相同正文和时间的内容 ID，旧同步点仍引用有分歧的旧 ID。
				if err := b.UpdateLatest(modern); err != nil {
					t.Fatal(err)
				}
			}
			backend.mu.Lock()
			if mode == "purged" {
				key, _ := objectKey(first.ID)
				delete(backend.objects, "repo/"+key)
			}
			before := backend.objectReads
			backend.mu.Unlock()
			syncOp := b.Sync
			if strings.HasPrefix(mode, "manual-") {
				syncOp = b.SyncDownload
			}
			result, _, err := syncOp(nil)
			if strings.HasSuffix(mode, "invalid-size") {
				if !errors.Is(err, cloud.ErrCloudCheckFailed) {
					t.Fatalf("unexplained size mismatch: %v", err)
				}
				requireSyncText(t, b, p, body)
				if requireSyncBaseline(t, b).ID != head.ID {
					t.Fatal("invalid baseline advanced")
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			backend.mu.Lock()
			reads := backend.objectReads - before
			backend.mu.Unlock()
			if (verified != nil || len(head.FileVersionsMAC) != 0) && reads != 0 {
				t.Errorf("unexpected object downloads: %d", reads)
			}
			if !unchanged {
				requireLegacyHistory(t, b, result, p, body)
			} else if len(result.HistoryPaths) > 0 || result.ConflictCount() != 0 {
				t.Fatalf("false conflict: %+v", result)
			}
			if strings.HasSuffix(mode, "replace") {
				requireSyncText(t, b, p, "later")
			} else if _, err = os.Stat(b.absPath(p)); !errors.Is(err, os.ErrNotExist) {
				t.Fatalf("deletion not applied: %v", err)
			}
			if requireSyncBaseline(t, b).ID != requireSyncBaseline(t, a).ID {
				t.Fatal("did not converge")
			}
		})
	}
}

func TestLegacySyncRecoveryVersions(t *testing.T) {
	root := t.TempDir()
	dir := filepath.Join(root, "cloud")
	a := newAssetTestRepo(t, root, dir, "a", false)
	b := newAssetTestRepo(t, root, dir, "b", true)
	cases := []struct {
		path          string
		local, remote int64
		keepLocal     bool
	}{
		{"/local.txt", 1700000002900, 1700000002100, true},
		{"/remote.txt", 1700000002100, 1700000002900, false},
		{"/snippets/QYLconfig.json", 1748253193, 1748253007, false},
	}
	for _, tc := range cases {
		remote := timedLegacyFile(t, a, tc.path, "remote data", tc.remote)
		local := timedLegacyFile(t, b, tc.path, "edited", tc.local)
		if remote.ID != local.ID {
			t.Fatalf("not a collision: %v %v", remote, local)
		}
	}
	syncAssetTestRepo(t, a)
	m, _, err := b.Sync(nil)
	if err != nil {
		t.Fatal(err)
	}
	if m.ConflictCount() != len(cases) {
		t.Fatalf("conflicts: %+v", m)
	}
	c := newAssetTestRepo(t, root, dir, "c", false)
	syncAssetTestRepo(t, c)
	syncAssetTestRepo(t, a)
	for _, tc := range cases {
		keep, archive := "remote data", "edited"
		if tc.keepLocal {
			keep, archive = archive, keep
		}
		requireLegacyHistory(t, b, m, tc.path, archive)
		for _, r := range []*Repo{a, b, c} {
			requireSyncText(t, r, tc.path, keep)
			f := assetTestFile(t, r, tc.path)
			if f.ID != f.ContentID() {
				t.Fatalf("old ID still referenced: %v", f)
			}
		}
	}
	syncAssetTestRepo(t, b)
	if _, _, err = b.Sync(nil); err != nil {
		t.Fatal(err)
	}
}

func TestLegacySyncRecoveryDeletion(t *testing.T) {
	backend, a, b := newSyncUploadS3Repos(t)
	const name = "/snippets/QYLconfig.json"
	remote := timedLegacyFile(t, a, name, "remote", 1748253007)
	local := timedLegacyFile(t, b, name, "edit", 1748253193)
	if remote.ID != local.ID || local.ID != "321880e68940d15acb5f7f7b48ad8f4864ecab8f" {
		t.Fatal("unexpected old ID")
	}
	// 模拟旧客户端以上传方的本地大小发布了索引，云端原对象没有被覆盖。
	syncAssetTestRepo(t, a)
	head := *requireSyncBaseline(t, a)
	head.Size += local.Size - remote.Size
	if err := b.store.PutIndex(&head); err != nil {
		t.Fatal(err)
	}
	if _, err := b.cloud.UploadObject("indexes/"+head.ID, true); err != nil {
		t.Fatal(err)
	}
	if err := b.updateLatestSyncSource(&head); err != nil {
		t.Fatal(err)
	}
	if err := os.Remove(b.absPath(name)); err != nil {
		t.Fatal(err)
	}
	if _, err := b.Index("removed", true, nil); err != nil {
		t.Fatal(err)
	}
	backend.mu.Lock()
	backend.rejectSnapshot = true
	backend.mu.Unlock()
	if _, _, err := b.Sync(nil); !errors.Is(err, ErrCloudSyncChanged) {
		t.Fatalf("rejected publication: %v", err)
	}
	backend.mu.Lock()
	backend.rejectSnapshot = false
	backend.mu.Unlock()
	m, _, err := b.Sync(nil)
	if err != nil {
		t.Fatal(err)
	}
	requireLegacyHistory(t, b, m, name, "remote")
	if _, err = os.Stat(b.absPath(name)); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("deletion lost: %v", err)
	}
	if slices.Contains(requireSyncBaseline(t, b).Files, local.ID) {
		t.Fatal("stale reference published")
	}
}

func TestLegacySyncRecoveryFailsClosed(t *testing.T) {
	backend, a, b := newSyncUploadS3Repos(t)
	const name = "/legacy.txt"
	remote := useLegacySyncUploadFile(t, a, indexSyncUploadFile(t, a, name, "remote", 2))
	syncAssetTestRepo(t, a)
	local := useLegacySyncUploadFile(t, b, indexSyncUploadFile(t, b, name, "edit", 2))
	head := requireSyncBaseline(t, a)
	wrong := *head
	wrong.Size++
	if _, err := b.fetchSyncFiles(&wrong, &TrafficStat{}, nil, legacySyncConflicts{}); !errors.Is(err, cloud.ErrCloudCheckFailed) {
		t.Fatalf("unexplained size: %v", err)
	}
	key, _ := objectKey(remote.Chunks[0])
	backend.mu.Lock()
	delete(backend.objects, "repo/"+key)
	backend.mu.Unlock()
	if _, _, err := b.Sync(nil); err == nil {
		t.Fatal("missing chunk accepted")
	}
	if current, err := a.GetCloudLatest(nil); err != nil || current.ID != head.ID || requireSyncBaseline(t, b).ID != "" {
		t.Fatal("advanced on failure")
	}
	requireSyncText(t, b, name, "edit")
	fake := *remote
	fake.Path = "/other.txt"
	if isLegacySyncConflict(local, &fake) {
		t.Fatal("unrelated path accepted")
	}
}

func TestLegacySyncRecoveryWebDAV(t *testing.T) {
	root := t.TempDir()
	server := httptest.NewServer(&webdav.Handler{FileSystem: webdav.Dir(t.TempDir()), LockSystem: webdav.NewMemLS()})
	t.Cleanup(server.Close)
	open := func(device string) *Repo {
		r := newAssetTestRepo(t, root, filepath.Join(root, "unused"), device, false)
		r.cloud = cloud.NewWebDAV(&cloud.BaseCloud{Conf: &cloud.Conf{Dir: "main", RepoPath: r.Path, AvailableSize: 1 << 30, WebDAV: &cloud.ConfWebDAV{ConcurrentReqs: 3}}}, gowebdav.NewClient(server.URL, "", ""))
		return r
	}
	a, b := open("a"), open("b")
	const path = "/doc.txt"
	timedLegacyFile(t, a, path, "original cloud", 1700000002100)
	timedLegacyFile(t, b, path, "local", 1700000002200)
	syncAssetTestRepo(t, a)
	base := requireSyncBaseline(t, a)
	if err := b.store.PutIndex(base); err != nil {
		t.Fatal(err)
	}
	if err := b.updateLatestSyncSource(base); err != nil {
		t.Fatal(err)
	}
	// 原基点及新快照均引用冲突 ID，本地另有晚于该基点的编辑。
	indexSyncUploadFile(t, b, path, "edited after sync", 6)
	writeAssetTestFile(t, a, "/another.txt", "another", 4)
	syncAssetTestRepo(t, a)
	m, _, err := b.Sync(nil)
	if err != nil {
		t.Fatal(err)
	}
	requireLegacyHistory(t, b, m, path, "original cloud")
	requireSyncText(t, b, "/another.txt", "another")
	syncAssetTestRepo(t, a)
	requireSyncText(t, a, path, "edited after sync")
}

func TestLegacySyncRecoverySiYuanRead(t *testing.T) {
	root := t.TempDir()
	dir := filepath.Join(root, "unused")
	a, b := newAssetTestRepo(t, root, dir, "a", false), newAssetTestRepo(t, root, dir, "b", false)
	const path = "/snippets/QYLconfig.json"
	remote := timedLegacyFile(t, a, path, strings.Repeat("r", 686), 1748253007)
	local := timedLegacyFile(t, b, path, strings.Repeat("l", 684), 1748253193)
	head, err := a.Latest()
	if err != nil {
		t.Fatal(err)
	}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/apis/siyuan/dejavu/addTraffic" {
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte("{\"code\":0}"))
			return
		}
		for _, id := range []string{remote.ID, remote.Chunks[0]} {
			key, _ := objectKey(id)
			if r.URL.Path == "/siyuan/test/repo/main/"+key {
				http.ServeFile(w, r, filepath.Join(a.Path, key))
				return
			}
		}
		http.NotFound(w, r)
	}))
	t.Cleanup(server.Close)
	b.cloud = cloud.NewSiYuan(&cloud.BaseCloud{Conf: &cloud.Conf{Server: server.URL, Endpoint: server.URL + "/", UserID: "test", Dir: "main", RepoPath: b.Path}})
	conflicts := legacySyncConflicts{}
	files, err := b.fetchSyncFiles(head, &TrafficStat{}, nil, conflicts)
	if err != nil {
		t.Fatal(err)
	}
	f := filesByPath(files)[path]
	if f == nil || f.ID != remote.ContentID() || !equalFileContent(f, remote) || !equalFileContent(conflicts[path], remote) {
		t.Fatal("lost cloud version")
	}
	old, err := b.GetFile(local.ID)
	if err != nil || !equalFileContent(old, local) {
		t.Fatalf("changed local history: %v", err)
	}
}
