package dejavu

import (
	"bytes"
	"crypto/md5"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/88250/gulu"
	"github.com/klauspost/compress/zstd"
	"github.com/siyuan-note/dejavu/cloud"
	"github.com/siyuan-note/dejavu/util"
	"github.com/studio-b12/gowebdav"
	"golang.org/x/net/webdav"
)

type webDAVTestTransport struct{}

func (webDAVTestTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	response, err := http.DefaultTransport.RoundTrip(req)
	if err == nil {
		cloud.ObserveWebDAVResponse(req, response)
	}
	return response, err
}

func newInterceptedWebDAVRepo(t *testing.T, intercept func(http.ResponseWriter, *http.Request) bool) (*Repo, string) {
	root := t.TempDir()
	remote := filepath.Join(root, "cloud")
	if err := os.MkdirAll(remote, 0755); err != nil {
		t.Fatal(err)
	}
	handler := &webdav.Handler{FileSystem: webdav.Dir(remote), LockSystem: webdav.NewMemLS()}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if intercept(w, r) {
			return
		}
		handler.ServeHTTP(w, r)
	}))
	t.Cleanup(server.Close)
	r := newAssetTestRepo(t, root, filepath.Join(root, "unused"), "a", false)
	client := gowebdav.NewClient(server.URL, "", "")
	client.SetTransport(webDAVTestTransport{})
	r.cloud = cloud.NewWebDAV(&cloud.BaseCloud{Conf: &cloud.Conf{Dir: "main", RepoPath: r.Path, AvailableSize: 1 << 30, WebDAV: &cloud.ConfWebDAV{ConcurrentReqs: 3}}}, client)
	return r, filepath.Join(remote, "main", "siyuan", "repo")
}

func TestPurgeWebDAVRetainsLiveChunkAfterStaleGET(t *testing.T) {
	var key string
	var old []byte
	var ready, served atomic.Bool
	r, remote := newInterceptedWebDAVRepo(t, func(w http.ResponseWriter, req *http.Request) bool {
		if ready.Load() && req.Method == "GET" && strings.HasSuffix(req.URL.Path, key) && req.Header.Get("If-Match") == "" && served.CompareAndSwap(false, true) {
			w.Header().Set("ETag", `"stale"`)
			w.Write(old)
			return true
		}
		return false
	})
	legacy := useLegacySyncUploadFile(t, r, indexSyncUploadFile(t, r, "/doc.txt", "before", 2))
	if _, err := r.SyncUpload(nil); err != nil {
		t.Fatal(err)
	}
	key, _ = objectKey(legacy.ID)
	var err error
	old, err = os.ReadFile(filepath.Join(remote, key))
	if err != nil {
		t.Fatal(err)
	}
	next := *legacy
	next.Chunks = []string{util.Hash([]byte("second"))}
	ck, _ := objectKey(next.Chunks[0])
	upload := func(name string, plain []byte) {
		b, e := r.store.encodeData(plain)
		if e != nil {
			t.Fatal(e)
		}
		if _, e = r.cloud.UploadBytes(name, b, true); e != nil {
			t.Fatal(e)
		}
	}
	upload(ck, []byte("second"))
	record, _ := json.Marshal(next)
	upload(key, record)
	objs, err := r.cloud.ListObjects("objects/")
	if err != nil {
		t.Fatal(err)
	}
	if objs[strings.TrimPrefix(key, "objects/")].ETag == "" {
		t.Fatal("missing directory ETag")
	}
	ready.Store(true)
	stat, err := r.PurgeCloud()
	if !served.Load() || err == nil || stat != nil && stat.Objects != 0 {
		t.Fatalf("purge=%+v error=%v staleGET=%v", stat, err, served.Load())
	}
	_, current, err := r.downloadCloudFile(next.ID, 0, 1, nil)
	if err != nil || current.Chunks[0] != next.Chunks[0] {
		t.Fatalf("unexpected live record %v", err)
	}
	if _, e := os.Stat(filepath.Join(remote, ck)); e != nil {
		t.Fatalf("removed live chunk of retained file: %v", e)
	}
}

func TestSyncRetriesUnpublishedHistory(t *testing.T) {
	var reject atomic.Bool
	reject.Store(true)
	r, remote := newInterceptedWebDAVRepo(t, func(w http.ResponseWriter, req *http.Request) bool {
		if req.Method == "PUT" && strings.HasSuffix(req.URL.Path, "/indexes-v2.json") && reject.Load() {
			http.Error(w, "transient", 503)
			return true
		}
		return false
	})
	indexSyncUploadFile(t, r, "/doc.txt", "abc", 2)
	_, _, err := r.Sync(nil)
	if err == nil {
		t.Fatal("expected transient write error")
	}
	if current, getErr := r.GetCloudLatest(nil); getErr != nil || len(current.FileVersionsMAC) > 0 {
		t.Fatalf("unexpected legacy proof on modern snapshot: %v", getErr)
	}
	if _, e := os.Stat(filepath.Join(remote, "refs", "latest")); e != nil {
		t.Fatalf("head not published: %v; %v", e, err)
	}

	reject.Store(false)
	for i := 0; i < 2; i++ {
		result, traffic, e := r.Sync(nil)
		if e != nil {
			t.Fatal(e)
		}
		if result.RecoveredPublication != (i == 0) || i == 1 && traffic.APIPut != 0 {
			t.Fatalf("retry %d recovered=%v puts=%d", i, result.RecoveredPublication, traffic.APIPut)
		}
	}
	logs, _, total, e := r.GetCloudRepoLogs(1)
	if total != 1 || len(logs) != 1 || e != nil {
		t.Fatalf("history after retries: total=%d entries=%d err=%v", total, len(logs), e)
	}
	if _, e := os.Stat(filepath.Join(remote, "indexes-v2.json")); e != nil {
		t.Fatal("successful sync retries never republished history")
	}
}

func TestSyncUploadRecoversHistoryBeforePublishingNextEdit(t *testing.T) {
	var reject atomic.Bool
	reject.Store(true)
	r, _ := newInterceptedWebDAVRepo(t, func(w http.ResponseWriter, req *http.Request) bool {
		if req.Method == http.MethodPut && strings.HasSuffix(req.URL.Path, "/indexes-v2.json") && reject.Load() {
			http.Error(w, "transient", http.StatusServiceUnavailable)
			return true
		}
		return false
	})
	indexSyncUploadFile(t, r, "/doc.txt", "first", 2)
	if _, err := r.SyncUpload(nil); err == nil {
		t.Fatal("expected transient history write error")
	}
	first, err := r.pendingHistory()
	if err != nil || first == "" {
		t.Fatalf("missing history retry: %v", err)
	}
	reject.Store(false)
	indexSyncUploadFile(t, r, "/doc.txt", "second", 3)
	if _, err = r.SyncUpload(nil); err != nil {
		t.Fatal(err)
	}
	logs, _, total, err := r.GetCloudRepoLogs(1)
	if err != nil || total != 2 || len(logs) != 2 || logs[1].ID != first {
		t.Fatalf("previously published snapshot missing from history: total=%d err=%v", total, err)
	}
	if pending, err := r.pendingHistory(); err != nil || pending != "" {
		t.Fatalf("uncleared retry: %s %v", pending, err)
	}
}

func TestSyncSkipsSupersededHistoryRetry(t *testing.T) {
	var puts atomic.Int32
	repo, _ := newInterceptedWebDAVRepo(t, func(_ http.ResponseWriter, req *http.Request) bool {
		if req.Method == http.MethodPut && strings.HasSuffix(req.URL.Path, "/indexes-v2.json") {
			puts.Add(1)
		}
		return false
	})
	syncAssetTestRepo(t, repo)
	if err := repo.savePendingHistory(util.RandHash()); err != nil {
		t.Fatal(err)
	}
	puts.Store(0)
	result, _, err := repo.Sync(nil)
	if err != nil || result.RecoveredPublication || puts.Load() != 0 {
		t.Fatalf("unexpected retry err=%v puts=%d", err, puts.Load())
	}
	if pending, err := repo.pendingHistory(); err != nil || pending != "" {
		t.Fatal("stale retry not cleared")
	}
}

func TestSyncLegacyCacheMustFollowCloudHead(t *testing.T) {
	root := t.TempDir()
	cloudDir := filepath.Join(root, "cloud")
	open := func(n string) *Repo {
		r := newAssetTestRepo(t, root, cloudDir, n, false)
		if e := r.ConfigureSyncSource("source"); e != nil {
			t.Fatal(e)
		}
		return r
	}
	a, b, c := open("a"), open("b"), open("c")
	before := timedLegacyFile(t, a, "/doc.txt", "before", 1700000002100)
	if _, e := a.SyncUpload(nil); e != nil {
		t.Fatal(e)
	}
	if _, _, e := b.SyncDownload(nil); e != nil {
		t.Fatal(e)
	}
	requireSyncText(t, b, "/doc.txt", "before")
	if b.readLegacySyncFiles().Versions[before.ID].Content != before.ContentID() {
		t.Fatal("cache not populated")
	}
	if e := os.Remove(a.absPath("/doc.txt")); e != nil {
		t.Fatal(e)
	}
	syncAssetTestRepo(t, a)
	if _, e := a.PurgeCloud(); e != nil {
		t.Fatal(e)
	}
	if f, e := a.readLegacySyncFile(before.ID); e != nil || f != nil {
		t.Fatalf("old record still present %v %v", f, e)
	}
	next := timedLegacyFile(t, c, "/doc.txt", "second", 1700000002900)
	if next.ID != before.ID {
		t.Fatal("not legacy collision")
	}
	if _, e := c.SyncUpload(nil); e != nil {
		t.Fatal(e)
	}
	newest, e := c.GetCloudLatest(nil)
	if e != nil {
		t.Fatal(e)
	}
	cold := open("cold")
	if _, _, e := cold.SyncDownload(nil); e != nil {
		t.Fatal(e)
	}
	requireSyncText(t, cold, "/doc.txt", "second")
	m, _, e := b.Sync(nil)
	if e != nil {
		t.Fatalf("rejoin %v", e)
	}
	local, e := os.ReadFile(b.absPath("/doc.txt"))
	if e != nil {
		t.Fatal(e)
	}
	if m.ConflictCount() == 0 && requireSyncBaseline(t, b).ID != newest.ID {
		t.Fatal("different sync baseline")
	}
	if string(local) != "second" && m.ConflictCount() == 0 {
		t.Fatal("successful sync retained wrong legacy content")
	}
}

func TestWebDAVRejectsSameLengthCorruption(t *testing.T) {
	var changed atomic.Bool
	var ck string
	var ready atomic.Bool
	r, remote := newInterceptedWebDAVRepo(t, func(w http.ResponseWriter, req *http.Request) bool {
		if req.Method == "PUT" && ready.Load() && strings.HasSuffix(req.URL.Path, ck) && changed.CompareAndSwap(false, true) {
			b, e := io.ReadAll(req.Body)
			if e != nil {
				t.Error(e)
				return false
			}
			b[len(b)-1] ^= 1
			req.Body = io.NopCloser(bytes.NewReader(b))
		}
		return false
	})
	f := indexSyncUploadFile(t, r, "/doc.txt", "abc", 2)
	ck, _ = objectKey(f.Chunks[0])
	ready.Store(true)
	_, _, err := r.Sync(nil)
	if !errors.Is(err, cloud.ErrCloudCheckFailed) || !changed.Load() {
		t.Fatalf("corrupt upload accepted: %v", err)
	}
	if _, e := os.Stat(filepath.Join(remote, "refs", "latest")); !os.IsNotExist(e) {
		t.Fatalf("unexpected published ref: %v", e)
	}
	if _, _, err = r.Sync(nil); err != nil {
		t.Fatalf("retry failed: %v", err)
	}
	cold := newAssetTestRepo(t, t.TempDir(), t.TempDir(), "cold", false)
	cold.cloud = r.cloud
	if _, _, err = cold.SyncDownload(nil); err != nil {
		t.Fatal(err)
	}
	requireSyncText(t, cold, "/doc.txt", "abc")
}

func TestPurgeS3RetainsLiveChunkWithoutGETTag(t *testing.T) {
	s := &purgeS3{syncUploadS3: &syncUploadS3{objects: map[string][]byte{}, puts: map[string]int{}}}
	var ready, served atomic.Bool
	var key string
	var stale []byte
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		if ready.Load() && req.Method == "GET" && strings.HasSuffix(req.URL.Path, key) && req.Header.Get("If-Match") == "" && served.CompareAndSwap(false, true) {
			w.Write(stale)
			return
		}
		s.ServeHTTP(w, req)
	}))
	defer server.Close()
	root := t.TempDir()
	a, b := newSyncUploadS3Repo(t, root, "a", server, false), newSyncUploadS3Repo(t, root, "b", server, false)
	old := useLegacySyncUploadFile(t, a, indexSyncUploadFile(t, a, "/doc.txt", "before", 2))
	if _, err := a.SyncUpload(nil); err != nil {
		t.Fatal(err)
	}
	key, _ = objectKey(old.ID)
	s.mu.Lock()
	stale = s.objects["repo/"+key]
	s.mu.Unlock()
	next := useLegacySyncUploadFile(t, b, indexSyncUploadFile(t, b, "/doc.txt", "second", 2))
	if next.ID != old.ID {
		t.Fatal("setup")
	}
	ck, _ := objectKey(next.Chunks[0])
	if _, e := b.cloud.UploadObject(ck, true); e != nil {
		t.Fatal(e)
	}
	// 让两条独立文件记录的编码长度一致，使长度校验无法识别旧响应。
	var encoded []byte
	for i := 0; i < 200; i++ {
		next.Updated = old.Updated + int64(i)
		raw, _ := json.Marshal(next)
		var err error
		encoded, err = b.store.encodeData(raw)
		if err != nil {
			t.Fatal(err)
		}
		if len(encoded) == len(stale) {
			break
		}
	}
	if len(stale) != len(encoded) {
		t.Fatalf("setup: want %d got %d", len(stale), len(encoded))
	}
	if _, e := b.cloud.UploadBytes(key, encoded, true); e != nil {
		t.Fatal(e)
	}
	ready.Store(true)
	stat, err := a.PurgeCloud()
	if !served.Load() || err == nil || stat != nil && stat.Objects != 0 {
		t.Fatalf("purge=%+v error=%v staleGET=%v", stat, err, served.Load())
	}
	_, current, e := a.downloadCloudFile(next.ID, 0, 1, nil)
	if e != nil || current.Chunks[0] != util.Hash([]byte("second")) {
		t.Fatalf("live record error %v", e)
	}
	s.mu.Lock()
	_, exists := s.objects["repo/"+ck]
	s.mu.Unlock()
	if !exists {
		t.Fatal("deleted chunk referenced by the current file, GET omitted ETag")
	}
}

func TestSiYuanReportDoesNotCacheConflictsAsHealthy(t *testing.T) {
	old := lastHealthyReport.Swap(nil)
	defer lastHealthyReport.Store(old)
	z, err := zstd.NewWriter(nil)
	if err != nil {
		t.Fatal(err)
	}
	defer z.Close()
	data := z.EncodeAll([]byte(`{"checkTime":1700000000,"missingObjects":[],"conflictingFiles":["aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"]}`), nil)
	var calls atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if !strings.HasSuffix(r.URL.Path, "/check/indexes-report") || r.Method != http.MethodGet {
			t.Errorf("unexpected %s %s", r.Method, r.URL.Path)
			w.WriteHeader(400)
			return
		}
		calls.Add(1)
		w.Header().Set("ETag", `"conflicts"`)
		_, _ = w.Write(data)
	}))
	defer srv.Close()
	repo := &Repo{Path: t.TempDir(), cloud: cloud.NewSiYuan(&cloud.BaseCloud{Conf: &cloud.Conf{Server: srv.URL, Endpoint: srv.URL + "/", Dir: "main", UserID: "synthetic"}})}
	for i := 0; i < 2; i++ {
		repo.uploadCloudMissingObjects(&TrafficStat{m: &sync.Mutex{}}, nil)
	}
	if got := lastHealthyReport.Load(); got != nil && got.workspace == repo.Path {
		t.Fatalf("report with unresolved file conflict cached as healthy; requests=%d/2", calls.Load())
	}
	if calls.Load() != 2 {
		t.Fatalf("requests=%d", calls.Load())
	}
}
func TestSiYuanReportPreservesConflictsAfterRepair(t *testing.T) {
	report := &cloudCheckReport{}
	data := []byte(`{"missingObjects":["bb/bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"],"conflictingFiles":["aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"]}`)
	if err := gulu.JSON.UnmarshalJSON(data, report); err != nil {
		t.Fatal(err)
	}
	if len(report.MissingObjects) != 1 {
		t.Fatal("missing fixture")
	}
	report.MissingObjects = nil
	rewritten, err := gulu.JSON.MarshalJSON(report)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(rewritten), "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa") {
		t.Fatalf("conflict absent after clearing unrelated missing object: %s", rewritten)
	}
}

func TestSnapshotVersionProofPreventsSubstitution(t *testing.T) {
	root := t.TempDir()
	dir := filepath.Join(root, "remote")
	a := newAssetTestRepo(t, root, dir, "writer", false)
	b := newAssetTestRepo(t, root, dir, "other", false)
	c := newAssetTestRepo(t, root, dir, "reader", false)
	for _, r := range []*Repo{a, b, c} {
		if err := r.ConfigureSyncSource("source"); err != nil {
			t.Fatal(err)
		}
	}
	first := useLegacySyncUploadFile(t, a, indexSyncUploadFile(t, a, "/doc.txt", "before", 2))
	if _, err := a.SyncUpload(nil); err != nil {
		t.Fatal(err)
	}
	head, err := a.GetCloudLatest(nil)
	if err != nil || len(head.FileVersionsMAC) == 0 {
		t.Fatalf("missing file version proof: %v", err)
	}
	second := useLegacySyncUploadFile(t, b, indexSyncUploadFile(t, b, "/doc.txt", "second", 2))
	if first.ID != second.ID || first.Chunks[0] == second.Chunks[0] {
		t.Fatal("expected legacy collision")
	}
	if err = a.AddTag(head.ID, "retained"); err != nil {
		t.Fatal(err)
	}
	indexSyncUploadFile(t, a, "/doc.txt", "latest edit", 5)
	for _, id := range []string{second.Chunks[0], second.ID} {
		key, _ := objectKey(id)
		if _, err = b.cloud.UploadObject(key, true); err != nil {
			t.Fatal(err)
		}
		data, err := os.ReadFile(filepath.Join(b.Path, key))
		if err != nil {
			t.Fatal(err)
		}
		target := filepath.Join(a.Path, key)
		if err = os.MkdirAll(filepath.Dir(target), 0755); err != nil {
			t.Fatal(err)
		}
		if err = os.WriteFile(target, data, 0644); err != nil {
			t.Fatal(err)
		}
	}
	if _, _, err = c.SyncDownload(nil); !errors.Is(err, ErrCloudHistoryMismatch) {
		t.Errorf("download: %v", err)
	}
	if _, _, _, err = c.DownloadIndex(head.ID, nil); !errors.Is(err, ErrCloudHistoryMismatch) {
		t.Errorf("restore: %v", err)
	}
	if _, _, _, err = a.UploadTagIndex("retained", head.ID, nil); !errors.Is(err, ErrCloudHistoryMismatch) {
		t.Errorf("backup: %v", err)
	}
	if _, err = c.PurgeCloud(); !errors.Is(err, ErrCloudHistoryMismatch) {
		t.Errorf("cloud purge: %v", err)
	}
	if _, err = a.Purge(t.Context()); !errors.Is(err, ErrCloudHistoryMismatch) {
		t.Errorf("local purge: %v", err)
	}
	key, _ := objectKey(first.Chunks[0])
	if _, err = os.Stat(filepath.Join(a.Path, key)); err != nil {
		t.Error(err)
	}
	if _, err = c.cloud.DownloadObject(key); err != nil {
		t.Error(err)
	}
}

type repairTrafficS3 struct {
	*cloud.S3
	recorded chan *cloud.Traffic
}

func (s *repairTrafficS3) AddTraffic(stat *cloud.Traffic) {
	s.recorded <- stat
}

func TestSyncUploadReportsRepairTraffic(t *testing.T) {
	backend, a, _ := newSyncUploadS3Repos(t)
	syncAssetTestRepo(t, a)
	file := assetTestFile(t, a, "/seed.txt")
	key, _ := objectKey(file.Chunks[0])
	backend.mu.Lock()
	delete(backend.objects, "repo/"+key)
	backend.mu.Unlock()
	spy := &repairTrafficS3{a.cloud.(*cloud.S3), make(chan *cloud.Traffic, 2)}
	a.cloud = spy
	stat, err := a.SyncUpload(nil)
	if err != nil || stat.UploadChunkCount != 1 {
		t.Fatalf("repair: %+v %v", stat, err)
	}
	select {
	case got := <-spy.recorded:
		if got.UploadBytes != stat.UploadBytes || got.APIPut != stat.APIPut || got.APIGet != stat.APIGet || got.DownloadBytes != stat.DownloadBytes || got.APIGet == 0 {
			t.Fatalf("reported %+v for %+v", got, stat)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("missing repair traffic")
	}
}

func TestPurgeRejectsUntaggedS3Metadata(t *testing.T) {
	s := &purgeS3{syncUploadS3: &syncUploadS3{objects: map[string][]byte{}, puts: map[string]int{}}}
	var ready, served atomic.Bool
	var stale string
	const tag = "refs/tags/reserved"
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		if ready.Load() && req.Method == http.MethodGet && strings.HasSuffix(req.URL.Path, "/"+tag) {
			served.Store(true)
			_, _ = io.WriteString(w, stale)
			return
		}
		s.ServeHTTP(w, req)
	}))
	defer server.Close()
	r := newSyncUploadS3Repo(t, t.TempDir(), "a", server, false)
	syncAssetTestRepo(t, r)
	first := requireSyncBaseline(t, r)
	writeAssetTestFile(t, r, "/seed.txt", "new", 4)
	syncAssetTestRepo(t, r)
	stale = requireSyncBaseline(t, r).ID
	if _, err := r.cloud.UploadBytes(tag, []byte(first.ID), true); err != nil {
		t.Fatal(err)
	}
	ready.Store(true)
	if stat, err := r.PurgeCloud(); !served.Load() || !errors.Is(err, ErrCloudSyncChanged) {
		t.Fatalf("stale S3 tag: %+v %v", stat, err)
	}
	if _, err := r.cloud.DownloadObject("indexes/" + first.ID); err != nil {
		t.Fatal(err)
	}
}

func TestWebDAVSyncRefVerification(t *testing.T) {
	for _, mode := range []string{"tag", "range", "conditional", "stale first", "stale all", "unsupported If-Match", "unsupported range", "stale missing", "stale range"} {
		t.Run(mode, func(t *testing.T) {
			var requests atomic.Int32
			id := strings.Repeat("a", 40)
			r, remote := newInterceptedWebDAVRepo(t, func(w http.ResponseWriter, q *http.Request) bool {
				if !strings.HasSuffix(q.URL.Path, "/refs/latest") {
					return false
				}
				requests.Add(1)
				if q.Method != http.MethodGet || mode == "tag" {
					return false
				}
				if tag := q.Header.Get("If-None-Match"); tag != "" && mode != "stale all" && mode != "stale range" {
					w.WriteHeader(http.StatusNotModified)
					return true
				}
				match := q.Header.Get("If-Match") != ""
				if mode == "stale missing" {
					w.WriteHeader(http.StatusNotFound)
					return true
				}
				if mode == "unsupported range" && q.Header.Get("Range") != "" {
					w.WriteHeader(http.StatusRequestedRangeNotSatisfiable)
					return true
				}
				if mode == "unsupported If-Match" && match {
					w.WriteHeader(http.StatusNotImplemented)
					return true
				}
				if mode == "stale all" || mode == "stale first" && match {
					_, _ = io.WriteString(w, strings.Repeat("b", 40))
					return true
				}
				if q.Header.Get("If-Range") != "" && q.Header.Get("Range") != "" && (mode == "range" || mode == "stale range") {
					w.Header().Set("Content-Range", "bytes 0-39/40")
					w.WriteHeader(http.StatusPartialContent)
				}
				_, _ = io.WriteString(w, id)
				return true
			})
			if err := os.MkdirAll(filepath.Join(remote, "refs"), 0755); err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(filepath.Join(remote, "refs", "latest"), []byte(id), 0644); err != nil {
				t.Fatal(err)
			}
			ref, err := r.readCloudSyncRef(nil, true)
			if strings.HasPrefix(mode, "stale") {
				if !errors.Is(err, cloud.ErrCloudObjectChanged) {
					t.Fatalf("stale ref: %+v %v", ref, err)
				}
			} else if err != nil || ref.id != id || ref.etag == "" {
				t.Fatalf("ref: %+v %v", ref, err)
			}
			if mode == "tag" {
				// 首次请求包含客户端的认证协商。复用连接时和原来的普通条件读取对比。
				first := requests.Swap(0)
				if _, _, _, err = r.cloud.(*cloud.WebDAV).DownloadObjectIfChanged(cloudLatestRef, ""); err != nil {
					t.Fatal(err)
				}
				regular := requests.Swap(0)
				if _, err = r.readCloudSyncRef(nil, true); err != nil {
					t.Fatal(err)
				}
				if regular != 3 || requests.Load() != regular || first > regular+1 {
					t.Fatalf("requests: cold %d regular %d verified %d", first, regular, requests.Load())
				}
			}
		})
	}
}

func TestWebDAVSyncRejectsUntaggedStaleRef(t *testing.T) {
	for _, mode := range []string{"stale", "range", "failed stat"} {
		t.Run(mode, func(t *testing.T) {
			var ready, seen atomic.Bool
			var old string
			r, remote := newInterceptedWebDAVRepo(t, func(w http.ResponseWriter, q *http.Request) bool {
				if ready.Load() && mode == "failed stat" && q.Method == "PROPFIND" && strings.HasSuffix(q.URL.Path, "/refs/latest") {
					seen.Store(true)
					w.WriteHeader(http.StatusServiceUnavailable)
					return true
				}
				if ready.Load() && q.Method == http.MethodGet && strings.HasSuffix(q.URL.Path, "/refs/latest") {
					if q.Header.Get("If-Match") != "" {
						seen.Store(true)
					}
					if mode == "range" && q.Header.Get("Range") != "" {
						w.Header().Set("Content-Range", "bytes 0-39/40")
						w.WriteHeader(http.StatusPartialContent)
					}
					_, _ = io.WriteString(w, old)
					return true
				}
				return false
			})
			if err := r.ConfigureSyncSource("same"); err != nil {
				t.Fatal(err)
			}
			syncAssetTestRepo(t, r)
			old = requireSyncBaseline(t, r).ID
			const p = "/live.txt"
			writeAssetTestFile(t, r, p, "keep", 3)
			syncAssetTestRepo(t, r)
			now := requireSyncBaseline(t, r).ID
			if old == now {
				t.Fatal("expected different heads")
			}
			ready.Store(true)
			_, _, err := r.Sync(nil)
			ready.Store(false)
			want := cloud.ErrCloudObjectChanged
			if mode == "failed stat" {
				want = cloud.ErrCloudServiceUnavailable
			}
			if !seen.Load() || !errors.Is(err, want) && !errors.Is(err, ErrCloudSyncChanged) {
				t.Errorf("unguarded ref: %v", err)
			}
			actual, err := os.ReadFile(filepath.Join(remote, "refs", "latest"))
			if err != nil || string(actual) != now || requireSyncBaseline(t, r).ID != now {
				t.Errorf("reference changed: %q %v", actual, err)
			}
			requireSyncText(t, r, p, "keep")
		})
	}
}

func TestWebDAVSyncStatOnlyServer(t *testing.T) {
	var ready atomic.Bool
	var dir string
	var historyReads atomic.Int32
	r, remote := newInterceptedWebDAVRepo(t, func(w http.ResponseWriter, q *http.Request) bool {
		if !ready.Load() || q.Method != http.MethodGet {
			return false
		}
		if strings.HasSuffix(q.URL.Path, "/indexes-v2.json") {
			historyReads.Add(1)
		}
		if !strings.HasSuffix(q.URL.Path, "/refs/latest") {
			return false
		}
		got, err := os.ReadFile(filepath.Join(dir, "refs", "latest"))
		if err != nil {
			t.Error(err)
			http.NotFound(w, q)
			return true
		}
		_, _ = w.Write(got)
		return true
	})
	dir = remote
	syncAssetTestRepo(t, r)
	old := requireSyncBaseline(t, r).ID
	// 模拟重启，不使用本次上传返回的版本。
	dav := r.cloud.(*cloud.WebDAV)
	r.cloud = cloud.NewWebDAV(dav.BaseCloud, dav.Client)
	ready.Store(true)
	for range 2 {
		if ref, err := r.readCloudSyncRef(nil, true); err != nil || ref.id != old {
			t.Fatalf("unexpected ref %+v err=%v", ref, err)
		}
	}
	if reads := historyReads.Load(); reads != 1 {
		t.Fatalf("repeated history reads: %d", reads)
	}
	writeAssetTestFile(t, r, "/live.txt", "keep", 3)
	syncAssetTestRepo(t, r)
	ready.Store(false)
	actual, err := os.ReadFile(filepath.Join(dir, "refs", "latest"))
	if err != nil || string(actual) == old || string(actual) != requireSyncBaseline(t, r).ID {
		t.Fatalf("publish failed: %q %v", actual, err)
	}
}

func TestWebDAVSyncUntaggedHistoryRetry(t *testing.T) {
	var reject, untagged atomic.Bool
	var dir string
	r, remote := newInterceptedWebDAVRepo(t, func(w http.ResponseWriter, q *http.Request) bool {
		if reject.Load() && q.Method == http.MethodPut && strings.HasSuffix(q.URL.Path, "/indexes-v2.json") {
			w.WriteHeader(http.StatusServiceUnavailable)
			return true
		}
		if untagged.Load() && q.Method == http.MethodGet && strings.HasSuffix(q.URL.Path, "/refs/latest") {
			got, err := os.ReadFile(filepath.Join(dir, "refs", "latest"))
			if err != nil {
				t.Error(err)
				http.NotFound(w, q)
				return true
			}
			_, _ = w.Write(got)
			return true
		}
		return false
	})
	dir = remote
	syncAssetTestRepo(t, r)
	indexSyncUploadFile(t, r, "/doc.txt", "current", 3)
	reject.Store(true)
	untagged.Store(true)
	if _, _, err := r.Sync(nil); err == nil {
		t.Fatal("expected interrupted history write")
	}
	reject.Store(false)
	if result, _, err := r.Sync(nil); err != nil || !result.RecoveredPublication {
		t.Fatalf("retry failed: %+v %v", result, err)
	}
}

func TestPurgeRejectsStaleWebDAVResponse(t *testing.T) {
	for _, etag := range []string{`"stale"`, ""} {
		t.Run("etag="+etag, func(t *testing.T) {
			var ready atomic.Bool
			var old string
			r, remote := newInterceptedWebDAVRepo(t, func(w http.ResponseWriter, req *http.Request) bool {
				if ready.Load() && req.Method == http.MethodGet && strings.HasSuffix(req.URL.Path, "/refs/latest") {
					if etag != "" {
						w.Header().Set("ETag", etag)
					}
					_, _ = w.Write([]byte(old))
					return true
				}
				return false
			})
			writeAssetTestFile(t, r, "/old.txt", "old", 1)
			syncAssetTestRepo(t, r)
			old = requireSyncBaseline(t, r).ID
			writeAssetTestFile(t, r, "/next.txt", "new", 4)
			syncAssetTestRepo(t, r)
			head := requireSyncBaseline(t, r).ID
			ready.Store(true)
			if etag != "" {
				if _, _, _, err := r.cloud.(*cloud.WebDAV).DownloadObjectIfChanged("refs/latest", ""); !errors.Is(err, cloud.ErrCloudObjectChanged) {
					t.Fatalf("conditional read accepted stale version: %v", err)
				}
			}
			if stat, err := r.PurgeCloud(); err == nil {
				t.Fatalf("accepted stale latest: %+v", stat)
			}
			if _, err := os.Stat(filepath.Join(remote, "indexes", head)); err != nil {
				t.Fatal(err)
			}
		})
	}
}

func TestSyncLegacyVersionProofRequestCounts(t *testing.T) {
	_, a, b := newSyncUploadS3Repos(t)
	if err := b.ConfigureSyncSource("one"); err != nil {
		t.Fatal(err)
	}
	useLegacySyncUploadFile(t, a, indexSyncUploadFile(t, a, "/doc.txt", "original", 2))
	syncAssetTestRepo(t, a)
	head := requireSyncBaseline(t, a)
	if len(head.FileVersionsMAC) == 0 {
		t.Fatal("no version proof")
	}
	fetch := func(want int) {
		t.Helper()
		traffic := &TrafficStat{}
		if _, err := b.fetchSyncFiles(head, traffic, nil, nil); err != nil || traffic.APIGet != want {
			t.Fatalf("requests=%d want=%d err=%v", traffic.APIGet, want, err)
		}
	}
	fetch(1)
	initial := head.ID
	files, err := a.syncIndexFiles(head)
	if err != nil {
		t.Fatal(err)
	}
	head.ID = util.RandHash()
	head.FileVersionsMAC = a.fileVersionsMAC(head.ID, files)
	fetch(0)
	fetch(0)
	if b.readLegacySyncFiles().Head != initial {
		t.Fatal("rewrote unchanged legacy file cache on a verified snapshot")
	}
	// 属于另一个快照的摘要不能作为恢复依据。旧客户端没有摘要时仍向存储端确认。
	head.ID = util.RandHash()
	if _, err = b.fetchSyncFiles(head, &TrafficStat{}, nil, nil); !errors.Is(err, ErrCloudHistoryMismatch) {
		t.Fatalf("accepted proof for another snapshot: %v", err)
	}
	head.ID = util.RandHash()
	head.FileVersionsMAC = nil
	fetch(1)
	fetch(0)
}

func TestWebDAVUploadProofRequestCounts(t *testing.T) {
	for _, checksum := range []bool{false, true} {
		t.Run(fmt.Sprint(checksum), func(t *testing.T) {
			var reads, stats atomic.Int32
			content := []byte("uploaded")
			tag := fmt.Sprintf(`"%x"`, md5.Sum(content))
			r, _ := newInterceptedWebDAVRepo(t, func(w http.ResponseWriter, req *http.Request) bool {
				if !strings.Contains(req.URL.Path, "/objects/") || !strings.HasSuffix(req.URL.Path, strings.Repeat("a", 38)) {
					return false
				}
				switch req.Method {
				case http.MethodPut:
					if checksum {
						w.Header().Set("ETag", tag)
					}
					w.WriteHeader(http.StatusCreated)
				case http.MethodGet:
					reads.Add(1)
					w.Write(content)
				case "PROPFIND":
					stats.Add(1)
					w.Header().Set("Content-Type", "application/xml")
					w.WriteHeader(http.StatusMultiStatus)
					fmt.Fprintf(w, `<D:multistatus xmlns:D="DAV:"><D:response><D:href>%s</D:href><D:propstat><D:prop><D:getetag>%s</D:getetag><D:getcontentlength>%d</D:getcontentlength></D:prop><D:status>HTTP/1.1 200 OK</D:status></D:propstat></D:response></D:multistatus>`, req.URL.Path, tag, len(content))
				default:
					return false
				}
				return true
			})
			receipts := make([]syncUploadReceipt, 1)
			if _, err := r.uploadEncodedObject(strings.Repeat("a", 40), content, nil, &receipts[0]); err != nil {
				t.Fatal(err)
			}
			traffic := &TrafficStat{}
			if err := r.confirmSyncUploads(receipts, traffic); err != nil {
				t.Fatal(err)
			}
			t.Logf("checksum=%v GET=%d PROPFIND=%d downloadBytes=%d", checksum, reads.Load(), stats.Load(), traffic.DownloadBytes)
			if reads.Load()+stats.Load() != 1 || checksum != (reads.Load() == 0) || traffic.APIGet != 1 {
				t.Fatal("unexpected confirmation requests")
			}
		})
	}
}
