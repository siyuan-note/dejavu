package dejavu

import (
	"crypto/sha256"
	"encoding/xml"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"
	"testing"

	"github.com/siyuan-note/dejavu/cloud"
	"github.com/siyuan-note/dejavu/entity"
	"github.com/siyuan-note/dejavu/util"
)

type syncUploadS3 struct {
	mu             sync.Mutex
	objects        map[string][]byte
	puts           map[string]int
	rejectSnapshot bool
	objectChecks   int
}

func (s *syncUploadS3) ServeHTTP(w http.ResponseWriter, req *http.Request) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if (req.Method == http.MethodHead && strings.HasPrefix(req.URL.Path, "/bucket/repo/objects/")) ||
		strings.HasPrefix(req.URL.Query().Get("prefix"), "repo/objects/") {
		s.objectChecks++
	}
	if req.URL.Path == "/bucket" || req.URL.Path == "/bucket/" {
		type object struct {
			Key  string
			Size int
		}
		list := struct {
			XMLName     xml.Name `xml:"ListBucketResult"`
			IsTruncated bool
			Contents    []object
		}{}
		query := req.URL.Query()
		for key, data := range s.objects {
			if strings.HasPrefix(key, query.Get("prefix")) && key > query.Get("marker") {
				list.Contents = append(list.Contents, object{Key: key, Size: len(data)})
			}
		}
		sort.Slice(list.Contents, func(i, j int) bool { return list.Contents[i].Key < list.Contents[j].Key })
		limit := 1000
		if n, err := strconv.Atoi(query.Get("max-keys")); err == nil {
			limit = min(limit, max(0, n))
		}
		list.IsTruncated = len(list.Contents) > limit
		if list.IsTruncated {
			list.Contents = list.Contents[:limit]
		}
		w.Header().Set("Content-Type", "application/xml")
		_ = xml.NewEncoder(w).Encode(list)
		return
	}

	key := strings.TrimPrefix(req.URL.Path, "/bucket/")
	data, exists := s.objects[key]
	etag := fmt.Sprintf("\"%x\"", sha256.Sum256(data))
	switch req.Method {
	case http.MethodHead, http.MethodGet:
		if !exists {
			writeSyncS3Error(w, http.StatusNotFound, "NoSuchKey")
			return
		}
		w.Header().Set("ETag", etag)
		if req.Header.Get("If-None-Match") == etag {
			w.WriteHeader(http.StatusNotModified)
			return
		}
		w.Header().Set("Content-Length", fmt.Sprint(len(data)))
		if req.Method == http.MethodGet {
			_, _ = w.Write(data)
		}
	case http.MethodPut:
		if (key == "repo/refs/latest" && s.rejectSnapshot) ||
			(exists && req.Header.Get("If-None-Match") == "*") ||
			(req.Header.Get("If-Match") != "" && (!exists || req.Header.Get("If-Match") != etag)) {
			writeSyncS3Error(w, http.StatusPreconditionFailed, "PreconditionFailed")
			return
		}
		payload, err := io.ReadAll(req.Body)
		if err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		s.objects[key] = payload
		s.puts[key]++
		w.Header().Set("ETag", fmt.Sprintf("\"%x\"", sha256.Sum256(payload)))
	case http.MethodDelete:
		delete(s.objects, key)
		w.WriteHeader(http.StatusNoContent)
	default:
		w.WriteHeader(http.StatusMethodNotAllowed)
	}
}

func newSyncUploadS3Repos(t *testing.T) (*syncUploadS3, *Repo, *Repo) {
	t.Helper()
	backend := &syncUploadS3{objects: map[string][]byte{}, puts: map[string]int{}}
	server := httptest.NewServer(backend)
	t.Cleanup(server.Close)
	root := t.TempDir()
	a := newAssetTestRepo(t, root, filepath.Join(root, "unused-cloud"), "a", false)
	b := newAssetTestRepo(t, root, filepath.Join(root, "unused-cloud"), "b", false)
	for _, repo := range []*Repo{a, b} {
		repo.cloud = cloud.NewS3(&cloud.BaseCloud{Conf: &cloud.Conf{
			RepoPath: repo.Path, AvailableSize: 1 << 30,
			S3: &cloud.ConfS3{Endpoint: server.URL, Region: "us-east-1", Bucket: "bucket", PathStyle: true,
				AccessKey: "test", SecretKey: "test", Timeout: 5},
		}}, server.Client())
	}
	return backend, a, b
}

func indexSyncUploadFile(t *testing.T, repo *Repo, name, content string, tick int64) *entity.File {
	t.Helper()
	writeAssetTestFile(t, repo, name, content, tick)
	if _, err := repo.Index("before sync", true, nil); err != nil {
		t.Fatal(err)
	}
	return assetTestFile(t, repo, name)
}

func useLegacySyncUploadFile(t *testing.T, repo *Repo, file *entity.File) *entity.File {
	t.Helper()
	legacy := *file
	legacy.ID = entity.NewFile(legacy.Path, legacy.Size, legacy.Updated).ID
	if err := repo.store.PutFile(&legacy); err != nil {
		t.Fatal(err)
	}
	base, err := repo.Latest()
	if err != nil {
		t.Fatal(err)
	}
	index := *base
	index.ID = util.RandHash()
	index.Files = append([]string(nil), base.Files...)
	for pos, id := range index.Files {
		if id == file.ID {
			index.Files[pos] = legacy.ID
		}
	}
	if err := repo.UpdateLatest(&index); err != nil {
		t.Fatal(err)
	}
	return &legacy
}

func (s *syncUploadS3) requireUploads(t *testing.T, file *entity.File, files, chunks int) {
	t.Helper()
	s.mu.Lock()
	defer s.mu.Unlock()
	fileKey, _ := objectKey(file.ID)
	filePuts := s.puts["repo/"+fileKey]
	chunkPuts := 0
	for _, id := range file.Chunks {
		key, _ := objectKey(id)
		chunkPuts += s.puts["repo/"+key]
	}
	if filePuts != files || chunkPuts != chunks {
		t.Fatalf("file puts=%d chunk puts=%d, want %d and %d", filePuts, chunkPuts, files, chunks)
	}
	clear(s.puts)
}

func TestSyncUploadReusesStoredObjects(t *testing.T) {
	const name, content = "/same.txt", "identical file content"
	t.Run("unchanged snapshot performs no object probes", func(t *testing.T) {
		backend, a, _ := newSyncUploadS3Repos(t)
		file := indexSyncUploadFile(t, a, name, content, 2)
		syncAssetTestRepo(t, a)
		backend.requireUploads(t, file, 1, 1)
		backend.mu.Lock()
		previous := backend.objectChecks
		backend.mu.Unlock()
		for range 2 {
			syncAssetTestRepo(t, a)
			backend.requireUploads(t, file, 0, 0)
		}
		backend.mu.Lock()
		defer backend.mu.Unlock()
		if backend.objectChecks != previous {
			t.Fatalf("unchanged snapshot made %d object probes", backend.objectChecks-previous)
		}
	})

	t.Run("alternating manual upload preserves the local version", func(t *testing.T) {
		backend, a, b := newSyncUploadS3Repos(t)
		aFile := useLegacySyncUploadFile(t, a, indexSyncUploadFile(t, a, name, content, 2))
		bFile := indexSyncUploadFile(t, b, name, content, 3)
		for i, repo := range []*Repo{a, b, a, b} {
			file := aFile
			if repo == b {
				file = bFile
			}
			traffic, err := repo.SyncUpload(nil)
			if err != nil {
				t.Fatal(err)
			}
			var filePuts, chunkPuts int
			if i < 2 {
				filePuts = 1
			}
			if i == 0 {
				chunkPuts = 1
			}
			backend.requireUploads(t, file, filePuts, chunkPuts)
			if i > 0 && traffic.UploadChunkCount != chunkPuts {
				t.Fatalf("reported %d chunk uploads, want %d", traffic.UploadChunkCount, chunkPuts)
			}
			index, err := repo.GetCloudLatest(nil)
			if err != nil {
				t.Fatal(err)
			}
			files, err := repo.GetFiles(index)
			if err != nil {
				t.Fatal(err)
			}
			if published := filesByPath(files)[name]; published == nil || published.ID != file.ID {
				t.Fatalf("cloud did not retain local version %s: %+v", file.ID, published)
			}
		}
	})

	t.Run("manual upload restores a missing referenced chunk", func(t *testing.T) {
		backend, a, b := newSyncUploadS3Repos(t)
		file := indexSyncUploadFile(t, a, name, content, 2)
		syncAssetTestRepo(t, a)
		target := indexSyncUploadFile(t, b, name, content, 3)
		key, err := objectKey(file.Chunks[0])
		if err != nil {
			t.Fatal(err)
		}
		backend.mu.Lock()
		delete(backend.objects, "repo/"+key)
		clear(backend.puts)
		backend.mu.Unlock()
		if _, err := b.SyncUpload(nil); err != nil {
			t.Fatal(err)
		}
		backend.requireUploads(t, target, 1, 1)
		syncAssetTestRepo(t, a)
		requireSyncText(t, a, name, content)
	})

	t.Run("retry after snapshot publication failure", func(t *testing.T) {
		backend, a, b := newSyncUploadS3Repos(t)
		syncAssetTestRepo(t, a)
		syncAssetTestRepo(t, b)
		file := indexSyncUploadFile(t, a, name, content, 2)
		indexSyncUploadFile(t, b, name, content, 2)
		backend.mu.Lock()
		clear(backend.puts)
		backend.rejectSnapshot = true
		backend.mu.Unlock()
		for i, repo := range []*Repo{a, b, a, b} {
			_, traffic, err := repo.Sync(nil)
			if !errors.Is(err, ErrCloudSyncChanged) {
				t.Fatalf("expected publication conflict, got %v", err)
			}
			want := 0
			if i == 0 {
				want = 1
			}
			backend.requireUploads(t, file, want, want)
			if traffic.UploadFileCount < want || traffic.UploadChunkCount != want {
				t.Fatalf("unexpected retry traffic: %+v", traffic)
			}
		}
		backend.mu.Lock()
		backend.rejectSnapshot = false
		backend.mu.Unlock()
		syncAssetTestRepo(t, b)
		backend.requireUploads(t, file, 0, 0)
		syncAssetTestRepo(t, a)
		requireSyncText(t, a, name, content)
	})

	t.Run("restore previously deleted file", func(t *testing.T) {
		backend, a, b := newSyncUploadS3Repos(t)
		file := indexSyncUploadFile(t, a, name, content, 2)
		syncAssetTestRepo(t, a)
		syncAssetTestRepo(t, b)
		for _, pair := range [][2]*Repo{{a, b}, {b, a}} {
			remove, restore := pair[0], pair[1]
			if err := os.Remove(remove.absPath(name)); err != nil {
				t.Fatal(err)
			}
			syncAssetTestRepo(t, remove)
			syncAssetTestRepo(t, restore)
			restored := indexSyncUploadFile(t, restore, name, content, 2)
			if restored.ID != file.ID {
				t.Fatalf("restored %s, want %s", restored.ID, file.ID)
			}
			backend.mu.Lock()
			clear(backend.puts)
			backend.mu.Unlock()
			syncAssetTestRepo(t, restore)
			backend.requireUploads(t, file, 0, 0)
			syncAssetTestRepo(t, remove)
			requireSyncText(t, remove, name, content)
		}
	})
}

func TestSyncUploadRejectsDifferentHistoricalLegacyRecord(t *testing.T) {
	backend, a, b := newSyncUploadS3Repos(t)
	const name = "/legacy.txt"
	historical := useLegacySyncUploadFile(t, a, indexSyncUploadFile(t, a, name, "old content", 2))
	syncAssetTestRepo(t, a)
	if err := os.Remove(a.absPath(name)); err != nil {
		t.Fatal(err)
	}
	syncAssetTestRepo(t, a)
	local := useLegacySyncUploadFile(t, b, indexSyncUploadFile(t, b, name, "new content", 2))
	if historical.ID != local.ID || equalFileContent(historical, local) {
		t.Fatal("expected different versions with the same legacy ID")
	}
	if _, err := b.SyncUpload(nil); !errors.Is(err, ErrRepoFatal) {
		t.Fatalf("expected historical record conflict, got %v", err)
	}
	backend.requireUploads(t, historical, 1, 1)
	key, err := objectKey(historical.ID)
	if err != nil {
		t.Fatal(err)
	}
	data, err := a.downloadCloudObject(key)
	if err != nil {
		t.Fatal(err)
	}
	saved, err := decodeCloudFile(historical.ID, data)
	if err != nil || !equalSyncFileVersion(historical, saved) {
		t.Fatalf("historical record was overwritten: %+v, %v", saved, err)
	}
	requireSyncText(t, b, name, "new content")
}
