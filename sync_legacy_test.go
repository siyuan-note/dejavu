package dejavu

import (
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/siyuan-note/dejavu/cloud"
	"github.com/siyuan-note/dejavu/entity"
	"github.com/siyuan-note/dejavu/util"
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
	if _, err := b.fetchSyncFiles(&wrong, &TrafficStat{}, nil, &legacySyncRecovery{}); !errors.Is(err, cloud.ErrCloudCheckFailed) {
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
	b.cloud = legacySiYuanServer(t, a, b, nil, remote.ID, remote.Chunks[0])
	recovery := &legacySyncRecovery{}
	files, err := b.fetchSyncFiles(head, &TrafficStat{}, nil, recovery)
	if err != nil {
		t.Fatal(err)
	}
	f := filesByPath(files)[path]
	if f == nil || f.ID != remote.ContentID() || !equalFileContent(f, remote) || !equalFileContent(recovery.versions[path], remote) {
		t.Fatal("lost cloud version")
	}
	old, err := b.GetFile(local.ID)
	if err != nil || !equalFileContent(old, local) {
		t.Fatalf("changed local history: %v", err)
	}
}

func legacySiYuanServer(t *testing.T, source, reader *Repo, manifest *entity.CheckIndex, ids ...string) *cloud.SiYuan {
	t.Helper()
	var packed []byte
	if manifest != nil {
		raw, err := json.Marshal(manifest)
		if err != nil {
			t.Fatal(err)
		}
		packed = source.store.compressEncoder.EncodeAll(raw, nil)
	}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/apis/siyuan/dejavu/addTraffic" {
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte("{\"code\":0}"))
			return
		}
		if manifest != nil && r.URL.Path == "/siyuan/test/repo/main/check/indexes/"+manifest.ID {
			_, _ = w.Write(packed)
			return
		}
		for _, id := range ids {
			key, _ := objectKey(id)
			if r.URL.Path == "/siyuan/test/repo/main/"+key {
				http.ServeFile(w, r, filepath.Join(source.Path, key))
				return
			}
		}
		http.NotFound(w, r)
	}))
	t.Cleanup(server.Close)
	return cloud.NewSiYuan(&cloud.BaseCloud{Conf: &cloud.Conf{Server: server.URL, Endpoint: server.URL + "/", UserID: "test", Dir: "main", RepoPath: reader.Path}})
}

func TestSiYuanLegacySyncMixedManifest(t *testing.T) {
	root := t.TempDir()
	dir := filepath.Join(root, "cloud")
	a, b := newAssetTestRepo(t, root, dir, "a", false), newAssetTestRepo(t, root, dir, "b", false)
	x := timedLegacyFile(t, a, "/x.txt", "old x", 1700000005000)
	y := timedLegacyFile(t, a, "/y.txt", "cloud y", 1700000006000)
	local := timedLegacyFile(t, b, x.Path, "local x", x.Updated)
	old := timedLegacyFile(t, b, y.Path, "old y", y.Updated)
	head, err := b.Latest()
	if err != nil {
		t.Fatal(err)
	}
	index := *head
	records, err := b.syncIndexFiles(&index)
	if err != nil {
		t.Fatal(err)
	}
	for i, file := range records {
		if file.ID == y.ID {
			records[i] = y
		}
	}
	manifest := newCloudCheckIndex(index.ID, records)
	index.CheckIndexID = manifest.ID
	index.FileVersionsMAC = b.fileVersionsMAC(index.ID, records)
	b.cloud = legacySiYuanServer(t, a, b, manifest, x.ID, y.ID, x.Chunks[0], y.Chunks[0])
	// 本地总大小恰好与索引一致，也不能代替清单选出的两个版本的总大小。
	if _, err = b.fetchSyncFiles(&index, &TrafficStat{}, nil, &legacySyncRecovery{}); !errors.Is(err, cloud.ErrCloudCheckFailed) {
		t.Fatalf("accepted local size despite mixed manifest: %v", err)
	}
	index.Size += y.Size - old.Size
	recovery := &legacySyncRecovery{}
	files, err := b.fetchSyncFiles(&index, &TrafficStat{}, nil, recovery)
	if err != nil {
		t.Fatal(err)
	}
	got := filesByPath(files)
	if !equalFileContent(got[x.Path], local) || !equalFileContent(got[y.Path], y) ||
		len(recovery.displaced) != 1 || !equalFileContent(recovery.displaced[x.Path], x) {
		t.Fatal("did not select the manifest version per file")
	}
}

func TestSiYuanLegacyDisplacedChunks(t *testing.T) {
	root := t.TempDir()
	dir := filepath.Join(root, "cloud")
	a, b := newAssetTestRepo(t, root, dir, "a", false), newAssetTestRepo(t, root, dir, "b", false)
	remote := timedLegacyFile(t, a, "/ordinary.txt", "first", 1700000005000)
	local := timedLegacyFile(t, b, remote.Path, "second", remote.Updated)
	key, _ := objectKey(remote.Chunks[0])
	missing, invalid, unavailable := util.RandHash(), util.RandHash(), util.RandHash()
	badKey, _ := objectKey(invalid)
	unavailableKey, _ := objectKey(unavailable)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/siyuan/test/repo/main/" + key, "/siyuan/test/repo/main/" + badKey:
			http.ServeFile(w, r, filepath.Join(a.Path, key))
		case "/siyuan/test/repo/main/" + unavailableKey:
			http.Error(w, "", http.StatusForbidden)
		default:
			http.NotFound(w, r)
		}
	}))
	t.Cleanup(server.Close)
	b.cloud = cloud.NewSiYuan(&cloud.BaseCloud{Conf: &cloud.Conf{Server: server.URL, Endpoint: server.URL + "/", UserID: "test", Dir: "main", RepoPath: b.Path}})
	ctx := map[string]any{assetTrafficContextKey: &cloud.Traffic{}}
	other := *remote
	other.Chunks = []string{missing, remote.Chunks[0]}
	other.Size++
	absent := map[string]bool{}
	if err := b.verifyLegacyPair(local, &other, ctx, absent); err != nil || len(absent) != 1 || !absent[missing] {
		t.Fatalf("wrong missing chunks %v: %v", absent, err)
	}
	if _, err := b.store.GetChunk(remote.Chunks[0]); err != nil {
		t.Fatal(err)
	}
	if err := b.verifyLegacyPair(local, &other, ctx, nil); !errors.Is(err, cloud.ErrCloudObjectNotFound) {
		t.Fatalf("strict verification accepted missing chunk: %v", err)
	}
	for _, id := range []string{invalid, unavailable} {
		other.Chunks = []string{missing, id}
		err := b.verifyLegacyPair(local, &other, ctx, map[string]bool{})
		if !errors.Is(err, ErrCloudHistoryMismatch) || errors.Is(err, cloud.ErrCloudObjectNotFound) ||
			id == invalid && !errors.Is(err, ErrCloudChunkMismatch) {
			t.Fatalf("ignored download error for %s: %v", id, err)
		}
	}
	if err := os.WriteFile(filepath.Join(b.Path, key), []byte("corrupt"), 0600); err != nil {
		t.Fatal(err)
	}
	other.Chunks = []string{missing, remote.Chunks[0]}
	if err := b.verifyLegacyPair(local, &other, ctx, map[string]bool{}); !errors.Is(err, ErrCloudHistoryMismatch) {
		t.Fatalf("ignored corrupt cached chunk: %v", err)
	}
}

func TestSiYuanLegacySyncManifestRecovery(t *testing.T) {
	for _, scenario := range []string{"keep", "delete", "edit", "same size", "previous baseline",
		"manual", "unknown", "size", "proof", "missing cloud chunk", "missing local chunk",
		"confirmed keep", "confirmed delete", "confirmed edit", "confirmed same size", "confirmed previous baseline",
		"confirmed shared", "confirmed manual", "confirmed no manifest", "confirmed missing local chunk", "lookup failed"} {
		t.Run(scenario, func(t *testing.T) {
			mode, confirmed := strings.CutPrefix(scenario, "confirmed ")
			root := t.TempDir()
			dir := filepath.Join(root, "cloud")
			a, b := newAssetTestRepo(t, root, dir, "a", false), newAssetTestRepo(t, root, dir, "b", mode == "same size")
			const path = "/ordinary.txt"
			older, current := "first version", "second version"
			if mode == "same size" {
				older = "first version!"
			}
			remote := timedLegacyFile(t, a, path, older, 1700000005000)
			if mode == "shared" {
				writeAssetTestFile(t, b, "/assets/shared.txt", older, 2)
			}
			local := timedLegacyFile(t, b, path, current, 1700000005000)
			if local.ID != remote.ID {
				t.Fatal("expected colliding legacy IDs")
			}
			// 旧客户端按本地版本生成快照和校验清单，云端旧 ID 下仍是另一份文件。
			index, err := b.Latest()
			if err != nil {
				t.Fatal(err)
			}
			head := *index
			records, err := b.syncIndexFiles(&head)
			if err != nil {
				t.Fatal(err)
			}
			manifest := newCloudCheckIndex(head.ID, records)
			head.CheckIndexID = manifest.ID
			switch mode {
			case "no manifest":
				head.CheckIndexID = ""
				head.Size += remote.Size - local.Size
			case "shared":
				key, _ := objectKey(remote.Chunks[0])
				if err = os.Remove(filepath.Join(b.Path, key)); err != nil {
					t.Fatal(err)
				}
			case "unknown":
				for _, entry := range manifest.Files {
					if entry.ID == local.ID {
						entry.Chunks = []string{util.RandHash()}
					}
				}
			case "size":
				head.Size += remote.Size - local.Size
			case "proof":
				for i, file := range records {
					if file.ID == local.ID {
						records[i] = remote
					}
				}
				head.FileVersionsMAC = b.fileVersionsMAC(head.ID, records)
			case "missing local chunk":
				key, _ := objectKey(local.Chunks[0])
				if err = os.Remove(filepath.Join(b.Path, key)); err != nil {
					t.Fatal(err)
				}
			}
			if err = b.store.PutIndex(&head); err != nil {
				t.Fatal(err)
			}
			baseIndex := &head
			if mode == "previous baseline" {
				baseIndex, err = a.Latest()
				if err != nil {
					t.Fatal(err)
				}
				if err = b.store.PutIndex(baseIndex); err != nil {
					t.Fatal(err)
				}
			}
			if err = b.updateLatestSyncSource(baseIndex); err != nil {
				t.Fatal(err)
			}
			if mode == "delete" || mode == "edit" {
				if mode == "edit" {
					writeAssetTestFile(t, b, path, "new local edit", 5)
				} else if err = os.Remove(b.absPath(path)); err != nil {
					t.Fatal(err)
				}
				if _, err = b.Index("changed after sync", true, nil); err != nil {
					t.Fatal(err)
				}
			}
			ids := []string{remote.ID}
			if !confirmed && mode != "missing cloud chunk" && mode != "lookup failed" {
				ids = append(ids, remote.Chunks...)
			}
			backend := b.cloud
			b.cloud = legacySiYuanServer(t, a, b, manifest, ids...)
			lookup := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.Header().Set("Content-Type", "application/json")
				if r.URL.Path == "/apis/siyuan/dejavu/addTraffic" {
					_, _ = w.Write([]byte(`{"code":0}`))
					return
				}
				var request struct{ Chunks []string }
				if r.URL.Path != "/apis/siyuan/dejavu/getRepoUploadChunks" || json.NewDecoder(r.Body).Decode(&request) != nil ||
					!slices.Equal(request.Chunks, remote.Chunks) || mode == "missing local chunk" || mode == "no manifest" || mode == "manual" {
					t.Errorf("unexpected lookup %s for %v", r.URL.Path, request.Chunks)
					http.Error(w, "", http.StatusBadRequest)
					return
				}
				if mode == "lookup failed" {
					http.Error(w, "", http.StatusUnauthorized)
					return
				}
				missing := []string{}
				if confirmed {
					missing = request.Chunks
				}
				_ = json.NewEncoder(w).Encode(map[string]any{"code": 0, "data": map[string]any{"chunks": missing}})
			}))
			t.Cleanup(lookup.Close)
			b.cloud.GetConf().Server = lookup.URL
			recovery := &legacySyncRecovery{}
			if mode == "manual" {
				recovery = nil
			}
			stats := &TrafficStat{m: &sync.Mutex{}}
			files, err := b.fetchSyncFiles(&head, stats, nil, recovery)
			b.cloud = backend
			switch mode {
			case "keep", "delete", "edit", "same size", "previous baseline":
				if err != nil {
					t.Fatal(err)
				}
			default:
				want := ErrCloudHistoryMismatch
				if mode == "size" {
					want = cloud.ErrCloudCheckFailed
				}
				if files != nil || !errors.Is(err, want) || requireSyncBaseline(t, b).ID != head.ID {
					t.Fatalf("unsafe recovery: %v", err)
				}
				requireSyncText(t, b, path, current)
				return
			}
			if got := filesByPath(files)[path]; got == nil || got.ID != local.ContentID() || !equalFileContent(got, local) {
				t.Fatalf("did not recover manifest version: %+v", got)
			}
			// 复用本地后端验证后续合并、发布和新设备下载，无需真实官方云账号。
			syncAssetTestRepo(t, a)
			if confirmed {
				key, _ := objectKey(remote.Chunks[0])
				if err = backend.RemoveObject(key); err != nil {
					t.Fatal(err)
				}
			}
			if _, err = backend.UploadObject("indexes/"+head.ID, true); err != nil {
				t.Fatal(err)
			}
			if _, err = backend.UploadBytes(cloudLatestRef, []byte(head.ID), true); err != nil {
				t.Fatal(err)
			}
			if err = b.tryLockCloud(b.DeviceID, nil); err != nil {
				t.Fatal(err)
			}
			merge := &MergeResult{Time: time.Now()}
			func() {
				defer b.unlockCloud(nil)
				latest, err := b.Latest()
				if err != nil {
					t.Fatal(err)
				}
				var base cloudSyncBase
				if _, _, err = b.downloadSyncHead(latest, nil, cloudIndexFresh, &base); err != nil {
					t.Fatal(err)
				}
				if err = b.sync0(nil, base, &head, latest, files, recovery, merge, stats, nil); err != nil {
					t.Fatal(err)
				}
			}()
			if merge.IncompleteHistory != confirmed {
				t.Fatalf("incomplete history = %v, want %v", merge.IncompleteHistory, confirmed)
			}
			want := current
			if mode != "delete" && mode != "edit" {
				if confirmed {
					if len(merge.HistoryPaths) > 0 || merge.ConflictCount() != 0 {
						t.Fatalf("reported unavailable history: %+v", merge)
					}
				} else {
					requireLegacyHistory(t, b, merge, path, older)
				}
			} else {
				want = "new local edit"
				requireLegacyHistory(t, b, merge, path, current)
				if confirmed {
					if !merge.AdditionalHistoryTime.IsZero() {
						t.Fatal("created a second history for an unavailable version")
					}
				} else {
					extra := filepath.Join(b.HistoryPath, merge.AdditionalHistoryTime.Format(syncHistoryTimeFormat)+"-sync", path)
					if data, err := os.ReadFile(extra); err != nil || string(data) != older {
						t.Fatalf("missing other version in history: %q %v", data, err)
					}
				}
			}
			if got := requireSyncBaseline(t, b); got.ID == head.ID || slices.Contains(got.Files, local.ID) {
				t.Fatalf("published ambiguous ID: %+v", got)
			}
			original, err := b.store.readFile(local.ID)
			if err != nil || !equalFileContent(original, local) {
				t.Fatalf("overwrote original local file: %v", err)
			}
			if _, original, err = b.downloadCloudFile(remote.ID, 1, 1, nil); err != nil || !equalFileContent(original, remote) {
				t.Fatalf("overwrote original cloud file: %v", err)
			}
			if confirmed {
				repeat, _, err := b.Sync(nil)
				if err != nil || repeat.IncompleteHistory || repeat.DataChanged() {
					t.Fatalf("unexpected repeated recovery: %+v, %v", repeat, err)
				}
				key, _ := objectKey(remote.Chunks[0])
				if _, err := backend.DownloadObject(key); !errors.Is(err, cloud.ErrCloudObjectNotFound) {
					t.Fatalf("replaced an unavailable historical chunk: %v", err)
				}
			}
			c := newAssetTestRepo(t, root, dir, "c", false)
			syncAssetTestRepo(t, c)
			for _, r := range []*Repo{b, c} {
				if mode == "delete" {
					if _, err := os.Stat(r.absPath(path)); !errors.Is(err, os.ErrNotExist) {
						t.Fatalf("resurrected deleted file: %v", err)
					}
				} else {
					requireSyncText(t, r, path, want)
					if mode == "same size" && equalFile(assetTestFile(t, r, path), remote) {
						t.Fatal("legacy client would skip the changed content")
					}
				}
			}
		})
	}
}
