package cloud

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path"
	"path/filepath"
	"slices"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/klauspost/compress/zstd"
	"github.com/studio-b12/gowebdav"
	dav "golang.org/x/net/webdav"
)

type webDAVFixture struct {
	mu        sync.Mutex
	objects   map[string][]byte
	getStatus map[string]int
	getData   map[string][]byte
	reads     map[string]int
	writes    int
}

func TestWebDAVUploadUsesDirectPut(t *testing.T) {
	const key = "objects/test"
	backend := &dav.Handler{FileSystem: dav.NewMemFS(), LockSystem: dav.NewMemLS()}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == "MOVE" {
			t.Error("upload issued a MOVE")
			w.WriteHeader(http.StatusNotImplemented)
			return
		}
		if r.Method == http.MethodPut && (r.URL.Path != "/main/siyuan/repo/"+key || r.Header.Get("If-None-Match") != "") {
			t.Errorf("unexpected PUT destination or condition: %s %q", r.URL.Path, r.Header.Get("If-None-Match"))
		}
		backend.ServeHTTP(w, r)
	}))
	defer server.Close()
	webdav := NewWebDAV(&BaseCloud{Conf: &Conf{Dir: "main", RepoPath: t.TempDir()}}, gowebdav.NewClient(server.URL, "", ""))
	if err := os.MkdirAll(filepath.Join(webdav.RepoPath, "objects"), 0755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(webdav.RepoPath, key), []byte("second"), 0644); err != nil {
		t.Fatal(err)
	}
	if size, err := webdav.UploadBytes(key, []byte("first"), false); size != 5 || err != nil {
		t.Fatalf("create returned %d bytes and error %v", size, err)
	}
	if size, err := webdav.UploadObject(key, false); size != 6 || err != nil {
		t.Fatalf("replace returned %d bytes and error %v", size, err)
	}
	if data, err := webdav.DownloadObject(key); string(data) != "second" || err != nil {
		t.Fatalf("got %q after replacement: %v", data, err)
	}
}

func TestWebDAVDirectoryCanonicalSlash(t *testing.T) {
	root := t.TempDir()
	if err := os.MkdirAll(filepath.Join(root, "main", "siyuan", "repo"), 0755); err != nil {
		t.Fatal(err)
	}
	handler := &dav.Handler{FileSystem: dav.Dir(root), LockSystem: dav.NewMemLS()}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == "PROPFIND" && !strings.HasSuffix(r.URL.Path, "/") {
			http.Redirect(w, r, r.URL.Path+"/", http.StatusMovedPermanently)
			return
		}
		if r.Method == "GET" {
			_, _ = w.Write([]byte("<html>directory listing</html>"))
			return
		}
		handler.ServeHTTP(w, r)
	}))
	defer server.Close()
	client := NewWebDAV(&BaseCloud{Conf: &Conf{Dir: "main", WebDAV: &ConfWebDAV{}}}, gowebdav.NewClient(server.URL, "", ""))
	if _, err := client.UploadBytes("lock-sync", []byte("lock"), true); err != nil {
		t.Fatalf("canonical collection redirect prevented lock upload: %v", err)
	}
	if data, err := os.ReadFile(filepath.Join(root, "main", "siyuan", "repo", "lock-sync")); err != nil || string(data) != "lock" {
		t.Fatalf("lock was not uploaded: %q, %v", data, err)
	}
}

func TestWebDAVDirectoryCreation(t *testing.T) {
	for _, mode := range []string{"first failure", "405 absent", "405 existing", "file parent", "file parent after 404", "file target", "new client", "expired", "failed write", "remove"} {
		t.Run(mode, func(t *testing.T) {
			root := t.TempDir()
			handler := &dav.Handler{FileSystem: dav.Dir(root), LockSystem: dav.NewMemLS()}
			var mu sync.Mutex
			var created []string
			failWrite := false
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				mu.Lock()
				defer mu.Unlock()
				if mode == "file parent after 404" && r.Method == "PROPFIND" && path.Clean(r.URL.Path) == "/main/siyuan/repo" {
					// Reach MKCOL verification regardless of the host's error for a non-directory ancestor.
					w.WriteHeader(http.StatusNotFound)
					return
				}
				if r.Method == "MKCOL" {
					created = append(created, r.URL.Path)
					if mode == "first failure" {
						w.WriteHeader(409)
						return
					}
					if mode == "405 absent" {
						w.WriteHeader(405)
						return
					}
				}
				if failWrite && r.Method == "PUT" {
					w.WriteHeader(403)
					return
				}
				handler.ServeHTTP(w, r)
			}))
			t.Cleanup(server.Close)
			newClient := func() *WebDAV {
				return NewWebDAV(&BaseCloud{Conf: &Conf{Dir: "main", WebDAV: &ConfWebDAV{}}}, gowebdav.NewClient(server.URL, "", ""))
			}
			client := newClient()
			if mode == "405 existing" || mode == "file parent" || mode == "file parent after 404" {
				if err := os.Mkdir(filepath.Join(root, "main"), 0755); err != nil {
					t.Fatal(err)
				}
			}
			if mode == "file parent" || mode == "file parent after 404" {
				if err := os.WriteFile(filepath.Join(root, "main", "siyuan"), []byte("file"), 0644); err != nil {
					t.Fatal(err)
				}
			}
			if mode == "file target" {
				if err := os.MkdirAll(filepath.Join(root, "main", "siyuan"), 0755); err != nil {
					t.Fatal(err)
				}
				if err := os.WriteFile(filepath.Join(root, "main", "siyuan", "repo"), []byte("file"), 0644); err != nil {
					t.Fatal(err)
				}
			}
			_, err := client.UploadBytes("probe", []byte("value"), true)
			switch mode {
			case "first failure":
				var status gowebdav.StatusError
				if !errors.As(err, &status) || status.Status != 409 || len(created) != 1 || created[0] != "/main/" {
					t.Fatalf("lost first failure: %v, MKCOL %v", err, created)
				}
				return
			case "405 absent":
				if !errors.Is(err, ErrWebDAVInvalidResponse) || len(created) != 1 || len(client.dirs) != 0 {
					t.Fatalf("accepted missing collection: %v %v", err, created)
				}
				return
			case "file parent":
				// A non-directory ancestor produces PROPFIND 405 on Unix, but 404 on Windows.
				// The latter reaches MKCOL verification and returns os.ErrExist instead.
				var status gowebdav.StatusError
				var pathErr *os.PathError
				propfind405 := errors.As(err, &pathErr) && pathErr.Op == "PROPFIND" &&
					errors.As(err, &status) && status.Status == http.StatusMethodNotAllowed
				if (!errors.Is(err, os.ErrExist) && !propfind405) || len(client.dirs) != 0 {
					t.Fatalf("accepted file as collection: %v", err)
				}
				return
			case "file parent after 404", "file target":
				if !errors.Is(err, os.ErrExist) || len(client.dirs) != 0 {
					t.Fatalf("accepted file as collection: %v", err)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			if mode == "405 existing" {
				return
			}
			if mode == "new client" {
				client = newClient()
			}
			if mode == "expired" {
				for _, entry := range client.dirs {
					entry.until = time.Now().Add(-time.Second)
				}
			}
			if mode == "failed write" {
				mu.Lock()
				failWrite = true
				mu.Unlock()
				if _, err = client.UploadBytes("probe", []byte("value"), true); err == nil {
					t.Fatal("write unexpectedly succeeded")
				}
				if len(client.dirs) != 0 {
					t.Fatal("failed write retained directories")
				}
				mu.Lock()
				failWrite = false
				mu.Unlock()
			}
			if mode == "remove" {
				if err = client.RemoveObject("probe"); err != nil {
					t.Fatal(err)
				}
				if len(client.dirs) != 0 {
					t.Fatal("remove retained directories")
				}
			}
			if err = os.RemoveAll(filepath.Join(root, "main")); err != nil {
				t.Fatal(err)
			}
			if _, err = client.UploadBytes("probe", []byte("value"), true); err != nil {
				t.Fatal(err)
			}
			if data, err := os.ReadFile(filepath.Join(root, "main", "siyuan", "repo", "probe")); err != nil || string(data) != "value" {
				t.Fatalf("upload not recovered: %q %v", data, err)
			}
		})
	}
}

func TestWebDAVHTMLMetadata(t *testing.T) {
	client, f := newWebDAVFixture(t)
	for _, key := range []string{"refs/latest", "refs/tag", "lock-sync", "objects/ab/ciphertext"} {
		f.objects[path.Base(key)] = []byte(" \n<!DOCTYPE HTML><html>private response</html>")
		data, err := client.DownloadObject(key)
		if strings.HasPrefix(key, "objects/") {
			if err != nil || len(data) == 0 {
				t.Fatalf("encrypted object was inspected: %v", err)
			}
		} else if !errors.Is(err, ErrWebDAVInvalidResponse) || data != nil || strings.Contains(err.Error(), "private response") {
			t.Fatalf("wrong HTML diagnostic: %q %v", data, err)
		}
	}
	for _, status := range []int{200, 401, 403, 404, 500} {
		err := client.parseErr(&os.PathError{Op: "PROPFIND", Path: "private", Err: gowebdav.StatusError{Status: status}})
		if err == nil {
			t.Fatalf("HTTP %d swallowed", status)
		}
	}
}

func TestWebDAVEmptyCollectionResponse(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(207)
		_, _ = w.Write([]byte(`<d:multistatus xmlns:d="DAV:"/>`))
	}))
	defer server.Close()
	client := NewWebDAV(&BaseCloud{Conf: &Conf{Dir: "main"}}, gowebdav.NewClient(server.URL, "", ""))
	if _, err := client.UploadBytes("probe", []byte("test"), true); !errors.Is(err, ErrWebDAVInvalidResponse) {
		t.Fatalf("accepted empty collection response: %v", err)
	}
	if etag := client.objectETag("probe"); etag != "" {
		t.Fatalf("unexpected ETag for empty response: %q", etag)
	}
	id := strings.Repeat("a", 40)
	stats, n := client.GetSyncObjects([]string{id})
	if stat, ok := stats[id]; !ok || n != 1 || stat != (SyncObjectStat{}) {
		t.Fatalf("treated missing properties as a missing object: %+v", stats)
	}
}

func TestWebDAVRepeatedDirectory(t *testing.T) {
	const collection = `<d:response><d:href>%s</d:href><d:propstat><d:prop><d:resourcetype><d:collection/></d:resourcetype></d:prop><d:status>HTTP/1.1 200 OK</d:status></d:propstat></d:response>`
	var traversed atomic.Bool
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusMultiStatus)
		_, _ = fmt.Fprint(w, `<d:multistatus xmlns:d="DAV:">`)
		_, _ = fmt.Fprintf(w, collection, r.URL.Path)
		if strings.HasSuffix(r.URL.Path, "/refs/") {
			for range 2 {
				_, _ = fmt.Fprintf(w, collection, r.URL.Path+"tags/")
			}
		} else {
			traversed.Store(true)
		}
		_, _ = fmt.Fprint(w, `</d:multistatus>`)
	}))
	defer server.Close()
	client := NewWebDAV(&BaseCloud{Conf: &Conf{Dir: "main"}}, gowebdav.NewClient(server.URL, "", ""))
	objects, err := client.ListObjects("refs/")
	if !errors.Is(err, ErrWebDAVInvalidResponse) || objects != nil || traversed.Load() {
		t.Fatalf("repeated collection was traversed: traversed=%v err=%v", traversed.Load(), err)
	}
}

func newWebDAVFixture(t *testing.T) (*WebDAV, *webDAVFixture) {
	t.Helper()
	f := &webDAVFixture{objects: map[string][]byte{}, getStatus: map[string]int{}, getData: map[string][]byte{}, reads: map[string]int{}}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		f.mu.Lock()
		defer f.mu.Unlock()
		key := path.Base(r.URL.Path)
		switch r.Method {
		case "GET":
			f.reads[key]++
			if status := f.getStatus[key]; status != 0 {
				w.WriteHeader(status)
				return
			}
			data, ok := f.objects[key]
			if override, found := f.getData[key]; found {
				data, ok = override, true
			}
			if !ok {
				http.NotFound(w, r)
				return
			}
			_, _ = w.Write(data)
		case "PUT":
			data, err := io.ReadAll(r.Body)
			if err != nil {
				w.WriteHeader(500)
				return
			}
			f.objects[key] = data
			f.writes++
			w.WriteHeader(201)
		case "PROPFIND":
			data, exists := f.objects[key]
			resource := ""
			if key == "refs" {
				resource = "<d:collection/>"
			} else if !exists {
				http.NotFound(w, r)
				return
			}
			w.Header().Set("Content-Type", "application/xml")
			w.WriteHeader(207)
			_, _ = fmt.Fprintf(w, `<?xml version="1.0"?><d:multistatus xmlns:d="DAV:"><d:response><d:href>%s</d:href><d:propstat><d:prop><d:resourcetype>%s</d:resourcetype><d:getcontentlength>%d</d:getcontentlength></d:prop><d:status>HTTP/1.1 200 OK</d:status></d:propstat></d:response></d:multistatus>`, r.URL.Path, resource, len(data))
		default:
			w.WriteHeader(405)
		}
	}))
	t.Cleanup(server.Close)
	return NewWebDAV(&BaseCloud{Conf: &Conf{Dir: "main", RepoPath: t.TempDir(), WebDAV: &ConfWebDAV{ConcurrentReqs: 1}}},
		gowebdav.NewClient(server.URL, "", "")), f
}

func webDAVCompressed(t *testing.T, source string) []byte {
	t.Helper()
	encoder, err := zstd.NewWriter(nil)
	if err != nil {
		t.Fatal(err)
	}
	defer encoder.Close()
	return encoder.EncodeAll([]byte(source), nil)
}

func TestWebDAVIndexesReportReadFailures(t *testing.T) {
	good, bad, file := strings.Repeat("a", 40), strings.Repeat("b", 40), strings.Repeat("c", 40)
	for _, failure := range []string{"get404", "missing", "get403", "empty", "corrupt", "none"} {
		t.Run(failure, func(t *testing.T) {
			webdav, f := newWebDAVFixture(t)
			f.objects["indexes-v2.json"] = webDAVCompressed(t, fmt.Sprintf("{\"indexes\":[{\"id\":%q},{\"id\":%q}]}", good, bad))
			for _, id := range []string{good, bad} {
				f.objects[id] = webDAVCompressed(t, fmt.Sprintf("{\"id\":%q,\"files\":[%q]}", id, file))
			}
			switch failure {
			case "get404":
				f.getStatus[bad] = 404
			case "missing":
				delete(f.objects, bad)
			case "get403":
				f.getStatus[bad] = 403
			case "empty":
				f.objects[bad] = nil
			case "corrupt":
				f.objects[bad] = []byte("invalid compressed index")
			}
			indexes, pages, total, err := webdav.GetIndexes(1)
			if failure == "none" {
				if err != nil || len(indexes) != 2 || indexes[0].Files != nil {
					t.Fatalf("normal indexes: %v %v", indexes, err)
				}
			} else if err == nil || len(indexes) != 0 {
				t.Fatalf("unreadable index accepted: %v %v", indexes, err)
			}
			if pages != 1 || total != 2 {
				t.Fatalf("lost pagination: %d %d", pages, total)
			}
			if f.writes != 0 {
				t.Fatal("reading indexes changed cloud data")
			}
			indexes, _, _, err = webdav.GetIndexes(2)
			if err != nil || len(indexes) != 0 {
				t.Fatalf("out-of-range page is valid: %v", err)
			}
		})
	}
}

func TestWebDAVMissingLatestChecksIndexes(t *testing.T) {
	for _, mode := range []string{"missing", "empty", "populated", "corrupt", "null", "denied", "latest"} {
		t.Run(mode, func(t *testing.T) {
			webdav, f := newWebDAVFixture(t)
			wantMissing := false
			switch mode {
			case "missing":
				wantMissing = true
			case "empty":
				f.objects["indexes-v2.json"] = webDAVCompressed(t, `{"indexes":[]}`)
				wantMissing = true
			case "populated":
				f.objects["latest"] = []byte("stored but unreadable")
				f.getStatus["latest"] = 404
				f.objects["indexes-v2.json"] = webDAVCompressed(t, `{"indexes":[{"id":"existing"}]}`)
			case "corrupt":
				f.objects["indexes-v2.json"] = []byte("invalid")
			case "null":
				f.objects["indexes-v2.json"] = webDAVCompressed(t, "null")
			case "denied":
				f.getStatus["indexes-v2.json"] = 403
			case "latest":
				f.objects["latest"] = []byte("current")
			}
			data, err := webdav.DownloadObject("refs/latest")
			if mode == "latest" {
				if err != nil || string(data) != "current" || f.reads["indexes-v2.json"] != 0 {
					t.Fatalf("normal latest: %q %v", data, err)
				}
			} else if err == nil || errors.Is(err, ErrCloudObjectNotFound) != wantMissing {
				t.Fatalf("wrong missing classification: %v", err)
			}
			if f.writes != 0 {
				t.Fatal("missing latest probe changed cloud data")
			}
		})
	}
}

func TestWebDAVUploadedLatestMustBeReadable(t *testing.T) {
	for _, mode := range []string{"read404", "read500", "normal", "stale", "index"} {
		t.Run(mode, func(t *testing.T) {
			webdav, f := newWebDAVFixture(t)
			ref := "refs/latest"
			if mode == "index" {
				ref = "refs/another"
			}
			file := filepath.Join(webdav.Conf.RepoPath, filepath.FromSlash(ref))
			if err := os.MkdirAll(filepath.Dir(file), 0755); err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(file, []byte("current"), 0644); err != nil {
				t.Fatal(err)
			}
			if strings.HasPrefix(mode, "read") {
				f.getStatus["latest"] = 404
				if mode == "read500" {
					f.getStatus["latest"] = 500
				}
			}
			if mode == "stale" {
				f.getData["latest"] = []byte("previous")
			}
			length, err := webdav.UploadObject(ref, true)
			if strings.HasPrefix(mode, "read") {
				if err == nil || errors.Is(err, ErrCloudObjectNotFound) {
					t.Fatalf("unreadable upload accepted as empty cloud: %v", err)
				}
			} else if err != nil {
				t.Fatal(err)
			}
			if length != 7 || f.writes != 1 || string(f.objects[path.Base(ref)]) != "current" {
				t.Fatal("upload changed data or length")
			}
			if mode == "index" && f.reads["another"] != 0 {
				t.Fatal("extra read for unrelated uploads")
			}
		})
	}
}

func TestWebDAVConditionUsesExactStrongETag(t *testing.T) {
	backend := &dav.Handler{FileSystem: dav.NewMemFS(), LockSystem: dav.NewMemLS()}
	const expected = "\"version-1\""
	var puts atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == "PROPFIND" && strings.HasSuffix(r.URL.Path, "/refs/latest") {
			w.Header().Set("Content-Type", "application/xml")
			w.WriteHeader(207)
			fmt.Fprintf(w, "<multistatus xmlns=\"DAV:\"><response><href>%s</href><propstat><prop><getetag>%s</getetag><resourcetype/></prop><status>HTTP/1.1 200 OK</status></propstat></response></multistatus>", r.URL.Path, expected)
			return
		}
		if r.Method == http.MethodGet && strings.HasSuffix(r.URL.Path, "/refs/latest") {
			if r.Header.Get("If-Match") != expected {
				t.Errorf("GET condition = %q", r.Header.Get("If-Match"))
			}
			_, _ = w.Write([]byte("content"))
			return
		}
		if r.Method == http.MethodPut && strings.HasSuffix(r.URL.Path, "/refs/latest") {
			puts.Add(1)
			if r.Header.Get("If-Match") != expected {
				t.Errorf("PUT condition = %q", r.Header.Get("If-Match"))
			}
			w.WriteHeader(http.StatusPreconditionFailed)
			return
		}
		backend.ServeHTTP(w, r)
	}))
	defer server.Close()
	c := NewWebDAV(&BaseCloud{Conf: &Conf{Dir: "main", RepoPath: t.TempDir(), WebDAV: &ConfWebDAV{}}}, gowebdav.NewClient(server.URL, "", ""))
	data, etag, unchanged, err := c.DownloadObjectIfChanged("refs/latest", "")
	if err != nil || unchanged || etag != expected || string(data) != "content" {
		t.Fatalf("read: %q %q %t %v", data, etag, unchanged, err)
	}
	data, _, unchanged, err = c.DownloadObjectIfChanged("refs/latest", etag)
	if err != nil || !unchanged || data != nil {
		t.Fatalf("unchanged read: %v %t %v", data, unchanged, err)
	}
	if _, err = c.UploadBytesIfUnchanged("refs/latest", []byte("new"), etag, true); !errors.Is(err, ErrCloudObjectChanged) || puts.Load() != 1 {
		t.Fatalf("stale PUT: %v, writes %d", err, puts.Load())
	}
}

func TestWebDAVGetChunksUsesDirectoryListingForDenseShard(t *testing.T) {
	ctx := context.Background()
	fs := dav.NewMemFS()
	for _, dir := range []string{"/main", "/main/siyuan", "/main/siyuan/repo", "/main/siyuan/repo/objects", "/main/siyuan/repo/objects/ab"} {
		if err := fs.Mkdir(ctx, dir, 0755); err != nil {
			t.Fatal(err)
		}
	}
	ids := make([]string, 8)
	for i := range ids {
		ids[i] = fmt.Sprintf("ab%038x", i)
	}
	for _, id := range ids[:7] {
		f, err := fs.OpenFile(ctx, "/main/siyuan/repo/objects/ab/"+id[2:], os.O_WRONLY|os.O_CREATE, 0644)
		if err != nil {
			t.Fatal(err)
		}
		if id != ids[6] {
			if _, err = f.Write([]byte("encrypted object")); err != nil {
				f.Close()
				t.Fatal(err)
			}
		}
		if err = f.Close(); err != nil {
			t.Fatal(err)
		}
	}
	for _, rejectListing := range []bool{false, true} {
		t.Run(fmt.Sprintf("rejectListing=%t", rejectListing), func(t *testing.T) {
			var lists, stats atomic.Int32
			handler := &dav.Handler{FileSystem: fs, LockSystem: dav.NewMemLS()}
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
				if req.Method == "PROPFIND" && strings.HasPrefix(req.URL.Path, "/main/siyuan/repo/objects/") {
					if req.Header.Get("Depth") == "1" {
						lists.Add(1)

						if rejectListing {
							w.WriteHeader(http.StatusMethodNotAllowed)
							return
						}
					} else {
						stats.Add(1)
					}
				}
				handler.ServeHTTP(w, req)
			}))
			t.Cleanup(server.Close)
			client := gowebdav.NewClient(server.URL, "", "")
			if err := client.Connect(); err != nil {
				t.Fatal(err)
			}
			backend := NewWebDAV(&BaseCloud{Conf: &Conf{Dir: "main", WebDAV: &ConfWebDAV{ConcurrentReqs: 4}}},
				client)
			missing, err := backend.GetChunks(ids)
			sort.Strings(missing)
			if err != nil || !slices.Equal(missing, ids[6:]) {
				t.Fatalf("missing=%v error=%v, want %v", missing, err, ids[6:])
			}
			var expectedStats int32
			if rejectListing {
				expectedStats = 8
			}
			if lists.Load() != 1 || stats.Load() != expectedStats {
				t.Fatalf("lists=%d stats=%d, want 1 and %d", lists.Load(), stats.Load(), expectedStats)
			}
		})
	}
}

func TestWebDAVUsesObservedDirectorySizes(t *testing.T) {
	for _, tc := range []struct {
		name              string
		entries           int
		refuse            string
		lists, individual int32
	}{
		{"small", 8, "", 4, 0},
		{"medium", 16, "", 2, 4},
		{"large", 40, "", 1, 8},
		{"no sample", 0, "", 0, 8},
		{"listing failed", 8, "ab", 1, 16},
		{"one small group failed", 8, "cd", 4, 2},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			fs := dav.NewMemFS()
			const root = "/main/siyuan/repo/objects"
			for _, dir := range []string{"/main", "/main/siyuan", "/main/siyuan/repo", root} {
				if err := fs.Mkdir(ctx, dir, 0755); err != nil {
					t.Fatal(err)
				}
			}
			var ids []string
			for prefix, n := range map[string]int{"ab": tc.entries, "cd": 2, "ef": 4, "01": 2} {
				dir := root + "/" + prefix
				if err := fs.Mkdir(ctx, dir, 0755); err != nil {
					t.Fatal(err)
				}
				for i := 0; i < n; i++ {
					name := fmt.Sprintf("%038x", i)
					if i < 8 {
						ids = append(ids, prefix+name)
					}
					f, err := fs.OpenFile(ctx, dir+"/"+name, os.O_CREATE|os.O_WRONLY, 0644)
					if err != nil {
						t.Fatal(err)
					}
					if _, err = f.Write([]byte("data")); err != nil {
						_ = f.Close()
						t.Fatal(err)
					}
					if err = f.Close(); err != nil {
						t.Fatal(err)
					}
				}
			}
			var lists, individual atomic.Int32
			handler := &dav.Handler{FileSystem: fs, LockSystem: dav.NewMemLS()}
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.Method == "PROPFIND" && strings.HasPrefix(r.URL.Path, root+"/") {
					if r.Header.Get("Depth") == "1" {
						lists.Add(1)
						if tc.refuse != "" && strings.TrimRight(r.URL.Path, "/") == root+"/"+tc.refuse {
							w.WriteHeader(http.StatusMethodNotAllowed)
							return
						}
					} else {
						individual.Add(1)
					}
				}
				handler.ServeHTTP(w, r)
			}))
			defer srv.Close()
			client := gowebdav.NewClient(srv.URL, "", "")
			if err := client.Connect(); err != nil {
				t.Fatal(err)
			}
			backend := NewWebDAV(&BaseCloud{Conf: &Conf{Dir: "main", WebDAV: &ConfWebDAV{ConcurrentReqs: 4}}}, client)
			found, calls := backend.GetSyncObjects(ids)
			if len(found) != len(ids) || lists.Load() != tc.lists || individual.Load() != tc.individual || calls != int(tc.lists+tc.individual) {
				t.Fatalf("found %d of %d, lists=%d individual=%d calls=%d", len(found), len(ids), lists.Load(), individual.Load(), calls)
			}
			for _, id := range ids {
				if found[id].Size != 4 {
					t.Fatal("wrong object size")
				}
			}
		})
	}
}

func TestWebDAVParallelDirectories(t *testing.T) {
	ready := make(chan struct{}, 4)
	release := make(chan struct{})
	handler := &dav.Handler{FileSystem: dav.NewMemFS(), LockSystem: dav.NewMemLS()}
	client := gowebdav.NewAuthClient("https://memory.invalid", gowebdav.NewPreemptiveAuth(&gowebdav.BasicAuth{}))
	var probes, creates, writes atomic.Int32
	client.SetTransport(conditionalTransport(func(req *http.Request) (*http.Response, error) {
		if req.Body != nil {
			defer req.Body.Close()
		}
		switch req.Method {
		case "PROPFIND":
			if probes.Add(1) <= 4 {
				ready <- struct{}{}
				<-release
			}
		case "MKCOL":
			creates.Add(1)
		case "PUT":
			writes.Add(1)
		}

		w := httptest.NewRecorder()
		handler.ServeHTTP(w, req)
		return w.Result(), nil
	}))
	store := NewWebDAV(&BaseCloud{Conf: &Conf{Dir: "main", WebDAV: &ConfWebDAV{ConcurrentReqs: 8}}}, client)
	var wg sync.WaitGroup
	for i := range 8 {
		wg.Go(func() {
			key := fmt.Sprintf("objects/%02x/file%d", i%4, i)
			if _, err := store.UploadBytes(key, []byte("body"), false); err != nil {
				t.Error(err)
			}
		})
	}
	// 等待四个分片各自发起检查，避免用请求实际耗时推断是否并行。
	timeout := time.After(5 * time.Second)
	for range 4 {
		select {
		case <-ready:
		case <-timeout:
			close(release)
			wg.Wait()
			t.Fatal("independent directories were serialized")
		}
	}
	close(release)
	wg.Wait()
	// 每个分片查询一次、创建并复核一次。四级父目录各创建且复核一次，最后并发写入。
	if probes.Load() != 12 || creates.Load() != 8 || writes.Load() != 8 {
		t.Fatalf("unexpected directory work: probes=%d creates=%d writes=%d", probes.Load(), creates.Load(), writes.Load())
	}
	if err := store.mkdirAll("main/siyuan/repo/objects/00"); err != nil || probes.Load() != 12 {
		t.Fatalf("did not reuse directory after creation: %v, probes=%d", err, probes.Load())
	}
}

func TestWebDAVForgetPendingDirectory(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		fs := dav.NewMemFS()
		if err := fs.Mkdir(context.Background(), "/main", 0755); err != nil {
			t.Fatal(err)
		}
		handler := &dav.Handler{FileSystem: fs, LockSystem: dav.NewMemLS()}
		client := gowebdav.NewAuthClient("https://memory.invalid", gowebdav.NewPreemptiveAuth(&gowebdav.BasicAuth{}))
		var probes atomic.Int32
		client.SetTransport(conditionalTransport(func(req *http.Request) (*http.Response, error) {
			if req.Body != nil {
				defer req.Body.Close()
			}
			probes.Add(1)
			w := httptest.NewRecorder()
			handler.ServeHTTP(w, req)
			time.Sleep(time.Second)
			return w.Result(), nil
		}))
		store := NewWebDAV(&BaseCloud{Conf: &Conf{Dir: "main"}}, client)
		result := make(chan error, 1)
		go func() { result <- store.mkdirAll("main") }()
		synctest.Wait()
		store.clearDirs()
		if err := <-result; err != nil || len(store.dirs) != 0 {
			t.Fatalf("stale result restored an invalidated entry: %v", err)
		}
		if err := store.mkdirAll("main"); err != nil || probes.Load() != 2 {
			t.Fatalf("did not recheck invalidated collection: %v, probes=%d", err, probes.Load())
		}
	})
}
