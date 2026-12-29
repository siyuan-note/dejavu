package dejavu

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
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
	"sync/atomic"
	"testing"

	"github.com/klauspost/compress/zstd"
	"github.com/siyuan-note/dejavu/cloud"
	"github.com/siyuan-note/dejavu/entity"
	"github.com/siyuan-note/dejavu/util"
	"github.com/siyuan-note/encryption"
)

type syncUploadS3 struct {
	mu             sync.Mutex
	objects        map[string][]byte
	puts           map[string]int
	rejectSnapshot bool
	objectChecks   int
	objectReads    int
	objectTag      func([]byte) string
}

func (s *syncUploadS3) tag(key string, data []byte) string {
	if s.objectTag != nil && strings.HasPrefix(key, "repo/objects/") {
		return s.objectTag(data)
	}
	return fmt.Sprintf("\"%x\"", sha256.Sum256(data))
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
			ETag string
		}
		list := struct {
			XMLName     xml.Name `xml:"ListBucketResult"`
			IsTruncated bool
			Contents    []object
		}{}
		query := req.URL.Query()
		for key, data := range s.objects {
			if strings.HasPrefix(key, query.Get("prefix")) && key > query.Get("marker") {
				list.Contents = append(list.Contents, object{Key: key, Size: len(data), ETag: s.tag(key, data)})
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
	if req.Method == http.MethodGet && strings.HasPrefix(key, "repo/objects/") {
		s.objectReads++
	}
	data, exists := s.objects[key]
	etag := s.tag(key, data)
	switch req.Method {
	case http.MethodHead, http.MethodGet:
		if !exists {
			writeSyncS3Error(w, http.StatusNotFound, "NoSuchKey")
			return
		}
		w.Header().Set("ETag", etag)
		if etag != "" && req.Header.Get("If-None-Match") == etag {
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
		w.Header().Set("ETag", s.tag(key, payload))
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
	return backend, newSyncUploadS3Repo(t, root, "a", server, false), newSyncUploadS3Repo(t, root, "b", server, false)
}

func newSyncUploadS3Repo(t *testing.T, root, device string, server *httptest.Server, onDemand bool) *Repo {
	t.Helper()
	repo := newAssetTestRepo(t, root, filepath.Join(root, "unused-cloud"), device, onDemand)
	repo.cloud = cloud.NewS3(&cloud.BaseCloud{Conf: &cloud.Conf{
		RepoPath: repo.Path, AvailableSize: 1 << 30,
		S3: &cloud.ConfS3{Endpoint: server.URL, Region: "us-east-1", Bucket: "bucket", PathStyle: true,
			AccessKey: "test", SecretKey: "test", Timeout: 5},
	}}, server.Client())
	return repo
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

type failingRepairCloud struct {
	cloud.Cloud
	slowKey string
	started chan struct{}
	release chan struct{}
	failure error
}

func (c *failingRepairCloud) GetConcurrentReqs() int { return 2 }

func (c *failingRepairCloud) UploadBytes(key string, data []byte, overwrite bool) (int64, error) {
	if key == c.slowKey {
		close(c.started)
		<-c.release
		return 42, nil
	}
	<-c.started
	close(c.release)
	return 0, c.failure
}

func TestRepairCloudObjectsWaitsForInFlightUploadsOnFailure(t *testing.T) {
	root := t.TempDir()
	r := newAssetTestRepo(t, root, filepath.Join(root, "cloud"), "repair", false)
	file := assetTestFile(t, r, "/seed.txt")
	c := &failingRepairCloud{started: make(chan struct{}), release: make(chan struct{}), failure: errors.New("upload failed")}
	r.cloud = c
	c.slowKey, _ = objectKey(file.Chunks[0])
	failedKey, _ := objectKey(file.ID)
	slow, failed := strings.TrimPrefix(c.slowKey, "objects/"), strings.TrimPrefix(failedKey, "objects/")
	missing := map[string]bool{slow: true, failed: true}
	traffic := &TrafficStat{m: &sync.Mutex{}}
	err := r.repairCloudObjects([]string{slow, failed}, missing, nil, traffic, nil)
	if !errors.Is(err, c.failure) || missing[slow] || !missing[failed] ||
		traffic.UploadBytes != 42 || traffic.UploadFileCount != 1 || traffic.APIPut != 1 {
		t.Fatalf("unexpected repair result: %v, %v, %+v", err, missing, traffic)
	}
}

func TestManualSyncRejectsDivergentLegacyFileInCurrentHead(t *testing.T) {
	_, a, b := newSyncUploadS3Repos(t)
	const name = "/legacy.txt"
	remote := useLegacySyncUploadFile(t, a, indexSyncUploadFile(t, a, name, "remote", 2))
	syncAssetTestRepo(t, a)
	local := useLegacySyncUploadFile(t, b, indexSyncUploadFile(t, b, name, "edited", 2))
	if remote.ID != local.ID || equalFileContent(remote, local) {
		t.Fatal("expected different content with the same old file ID")
	}
	head := requireSyncBaseline(t, a)
	for _, action := range []string{"download", "upload"} {
		var err error
		switch action {
		case "download":
			_, _, err = b.SyncDownload(nil)
		case "upload":
			_, err = b.SyncUpload(nil)
		}
		if !errors.Is(err, ErrCloudHistoryMismatch) {
			t.Fatalf("%s silently accepted a different file under an old ID: %v", action, err)
		}
		if current, err := a.GetCloudLatest(nil); err != nil || current.ID != head.ID || requireSyncBaseline(t, b).ID != "" {
			t.Fatalf("%s advanced the cloud head or local baseline: %v, %v", action, current, err)
		}
		requireSyncText(t, a, name, "remote")
		requireSyncText(t, b, name, "edited")
	}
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
	if _, err := b.SyncUpload(nil); !errors.Is(err, ErrCloudHistoryMismatch) {
		t.Fatalf("expected historical record conflict, got %v", err)
	}
	backend.requireUploads(t, historical, 1, 1)
	syncAssetTestRepo(t, b)
	if assetTestFile(t, b, name).ID != local.ContentID() {
		t.Fatal("a new upload must not alias a historical cloud object")
	}
	syncAssetTestRepo(t, a)
	requireSyncText(t, a, name, "new content")
	key, err := objectKey(historical.ID)
	if err != nil {
		t.Fatal(err)
	}
	data, err := a.downloadCloudObject(key)
	if err != nil {
		t.Fatal(err)
	}
	saved, err := decodeCloudFile(historical.ID, data.decoded)
	if err != nil || !equalSyncFileVersion(historical, saved) {
		t.Fatalf("historical record was overwritten: %+v, %v", saved, err)
	}
	requireSyncText(t, b, name, "new content")
}

func TestSyncRejectsTruncatedLocalObjects(t *testing.T) {
	for _, kind := range []string{"file", "chunk", "empty", "index"} {
		t.Run(kind, func(t *testing.T) {
			root := t.TempDir()
			r := newAssetTestRepo(t, root, filepath.Join(root, "cloud"), "local", false)
			syncAssetTestRepo(t, r)
			base := requireSyncBaseline(t, r)
			file := indexSyncUploadFile(t, r, "/new.txt", "new content", 2)
			id := file.ID
			if kind == "chunk" {
				id = file.Chunks[0]
			}
			key, err := objectKey(id)
			if err != nil {
				t.Fatal(err)
			}
			if kind == "index" {
				head, err := r.Latest()
				if err != nil {
					t.Fatal(err)
				}
				key = "indexes/" + head.ID
			}
			payload, err := os.ReadFile(filepath.Join(r.Path, key))
			if err != nil {
				t.Fatal(err)
			}
			broken := payload[:len(payload)-3]
			if kind == "empty" {
				broken = nil
			}
			if _, err := r.cloud.UploadBytes(key, broken, false); err != nil {
				t.Fatal(err)
			}
			if _, _, err := r.Sync(nil); !errors.Is(err, cloud.ErrCloudCheckFailed) {
				t.Fatalf("published snapshot with incomplete %s: %v", kind, err)
			}
			if head, err := r.cloud.DownloadObject(cloudLatestRef); err != nil || string(head) != base.ID || requireSyncBaseline(t, r).ID != base.ID {
				t.Fatalf("commit advanced with an incomplete object: %s, %v", head, err)
			}
			if stored, err := r.cloud.DownloadObject(key); err != nil || !bytes.Equal(stored, broken) {
				t.Fatalf("existing object was overwritten: %v", err)
			}
			requireSyncText(t, r, "/new.txt", "new content")
		})
	}
}

func TestSyncRetryRepairsTruncatedS3Objects(t *testing.T) {
	for _, kind := range []string{"file record", "chunk"} {
		t.Run(kind, func(t *testing.T) {
			backend, writer, reader := newSyncUploadS3Repos(t)
			syncAssetTestRepo(t, writer)
			const name = "/interrupted.txt"
			content := strings.Repeat("A note and its attachment content must survive a failed PUT. ", 80)
			file := indexSyncUploadFile(t, writer, name, content, 2)
			backend.mu.Lock()
			backend.rejectSnapshot = true
			backend.mu.Unlock()
			if _, _, err := writer.Sync(nil); !errors.Is(err, ErrCloudSyncChanged) {
				t.Fatalf("expected rejected snapshot, got %v", err)
			}

			id := file.ID
			if kind == "chunk" {
				id = file.Chunks[0]
			}
			key, err := objectKey(id)
			if err != nil {
				t.Fatal(err)
			}
			key = "repo/" + key
			backend.mu.Lock()
			original := backend.objects[key]
			if len(original) <= 40 {
				backend.mu.Unlock()
				t.Fatalf("expected nonempty staged object %s", key)
			}
			// 模拟网关中断时留下非空的截断对象，只有大小与本地对象不一致。
			backend.objects[key] = original[:len(original)-5]
			backend.rejectSnapshot = false
			clear(backend.puts)
			backend.mu.Unlock()

			syncAssetTestRepo(t, writer)
			backend.mu.Lock()
			puts := backend.puts[key]
			backend.mu.Unlock()
			if puts != 1 {
				t.Errorf("truncated %s was uploaded %d times, want 1", kind, puts)
			}
			// 另一台设备从未见过该快照，不能靠本机文件掩盖云端损坏。
			syncAssetTestRepo(t, reader)
			requireSyncText(t, reader, name, content)
		})
	}
}

func TestSyncRetryReusesValidS3ObjectOfDifferentSize(t *testing.T) {
	backend, writer, reader := newSyncUploadS3Repos(t)
	syncAssetTestRepo(t, writer)
	const name = "/valid.txt"
	content := strings.Repeat("unchanged content", 100)
	file := indexSyncUploadFile(t, writer, name, content, 2)
	backend.mu.Lock()
	backend.rejectSnapshot = true
	backend.mu.Unlock()
	if _, _, err := writer.Sync(nil); !errors.Is(err, ErrCloudSyncChanged) {
		t.Fatalf("expected rejected snapshot, got %v", err)
	}
	encoder, err := zstd.NewWriter(nil, zstd.WithEncoderPadding(256))
	if err != nil {
		t.Fatal(err)
	}
	defer encoder.Close()
	differentEncoding, err := encryption.AesEncrypt(encoder.EncodeAll([]byte(content), nil), writer.store.AesKey)
	if err != nil {
		t.Fatal(err)
	}
	key, err := objectKey(file.Chunks[0])
	if err != nil {
		t.Fatal(err)
	}
	backend.mu.Lock()
	if old := backend.objects["repo/"+key]; len(old) == len(differentEncoding) {
		backend.mu.Unlock()
		t.Fatal("test needs a different stored length")
	}
	backend.objects["repo/"+key] = differentEncoding
	backend.rejectSnapshot = false
	clear(backend.puts)
	backend.mu.Unlock()

	syncAssetTestRepo(t, writer)
	backend.requireUploads(t, file, 0, 0)
	syncAssetTestRepo(t, reader)
	requireSyncText(t, reader, name, content)
}

func TestSyncResolvedSnapshotRestoresOnFreshS3Client(t *testing.T) {
	backend := &syncUploadS3{objects: map[string][]byte{}, puts: map[string]int{}}
	server := httptest.NewServer(backend)
	t.Cleanup(server.Close)
	root := t.TempDir()
	a := newSyncUploadS3Repo(t, root, "a", server, false)
	b := newSyncUploadS3Repo(t, root, "b", server, true)
	const same = "/same.txt"
	const removed = "/removed.txt"
	indexSyncUploadFile(t, a, removed, "intentionally removed", 2)
	indexSyncUploadFile(t, a, same, "identical content", 2)
	attachment := strings.Repeat("attachment with stable content", 100)
	indexSyncUploadFile(t, a, "/assets/kept.txt", attachment, 3)
	syncAssetTestRepo(t, a)
	syncAssetTestRepo(t, b)

	writeAssetTestFile(t, a, same, "identical content", 5)
	indexSyncUploadFile(t, a, "/only-a.txt", "only device A", 4)
	syncAssetTestRepo(t, a)
	if err := os.Remove(b.absPath(removed)); err != nil {
		t.Fatal(err)
	}
	indexSyncUploadFile(t, b, "/only-b.txt", "only device B", 4)
	syncAssetTestRepo(t, b)
	syncAssetTestRepo(t, a)

	c := newSyncUploadS3Repo(t, root, "c", server, false)
	if _, _, err := c.SyncDownload(nil); err != nil {
		t.Fatal(err)
	}
	for name, content := range map[string]string{
		same: "identical content", "/assets/kept.txt": attachment,
		"/only-a.txt": "only device A", "/only-b.txt": "only device B", "/seed.txt": "seed",
	} {
		data, err := os.ReadFile(c.absPath(name))
		if err != nil || !bytes.Equal(data, []byte(content)) {
			t.Errorf("fresh download for %s: len=%d err=%v", name, len(data), err)
		}
	}
	if _, err := os.Stat(c.absPath(removed)); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("deleted file reappeared: %v", err)
	}

	backend.mu.Lock()
	clear(backend.puts)
	backend.mu.Unlock()
	for range 3 {
		syncAssetTestRepo(t, a)
		syncAssetTestRepo(t, b)
	}
	backend.mu.Lock()
	defer backend.mu.Unlock()
	for key, puts := range backend.puts {
		if strings.HasPrefix(key, "repo/objects/") && puts != 0 {
			t.Errorf("unchanged synchronization reuploaded %s %d times", key, puts)
		}
	}
}

func uploadIndexWithoutVersionsProof(t *testing.T, repo *Repo, index *entity.Index) *entity.Index {
	t.Helper()
	legacy := *index
	legacy.FileVersionsMAC = nil
	raw, err := json.Marshal(legacy)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = repo.cloud.UploadBytes("indexes/"+legacy.ID, repo.store.compressEncoder.EncodeAll(raw, nil), true); err != nil {
		t.Fatal(err)
	}
	return &legacy
}

func TestSyncRecoversSameHeadLegacyCollision(t *testing.T) {
	for _, mode := range []string{"legacy", "with-proof", "unchanged"} {
		t.Run(mode, func(t *testing.T) {
			backend, a, b := newSyncUploadS3Repos(t)
			for _, r := range []*Repo{a, b} {
				if err := r.ConfigureSyncSource("source"); err != nil {
					t.Fatal(err)
				}
			}
			const name = "/legacy.txt"
			useLegacySyncUploadFile(t, a, indexSyncUploadFile(t, a, name, "remote", 2))
			syncAssetTestRepo(t, a)
			text := "edited"
			if mode == "unchanged" {
				text = "remote"
			}
			useLegacySyncUploadFile(t, b, indexSyncUploadFile(t, b, name, text, 2))
			head := requireSyncBaseline(t, a)
			if mode != "with-proof" {
				// 模拟 3.9.0 没有版本摘要的云端索引与本地同步点。
				head = uploadIndexWithoutVersionsProof(t, a, head)
			}
			if err := b.UpdateLatest(head); err != nil {
				t.Fatal(err)
			}
			if err := b.updateLatestSyncSource(head); err != nil {
				t.Fatal(err)
			}
			if got, err := b.Index("normal scan", false, nil); err != nil || got.ID != head.ID {
				t.Fatalf("expected unchanged head: %v %v", got, err)
			}
			if ok, err := b.SyncHeadVerified(head.ID); ok || err != nil {
				t.Fatalf("old baseline marked as verified: %v %v", ok, err)
			}
			if mode == "unchanged" {
				if _, _, err := b.Sync(nil); err != nil {
					t.Fatal(err)
				}
				backend.mu.Lock()
				reads, locks := backend.objectReads, backend.puts["repo/"+lockSyncKey]
				backend.mu.Unlock()
				if _, _, err := b.Sync(nil); err != nil {
					t.Fatal(err)
				}
				backend.mu.Lock()
				defer backend.mu.Unlock()
				if reads == 0 || locks == 0 || backend.objectReads != reads || backend.puts["repo/"+lockSyncKey] != locks {
					t.Fatalf("legacy reads %d -> %d, locks %d -> %d", reads, backend.objectReads, locks, backend.puts["repo/"+lockSyncKey])
				}
				return
			}
			if _, _, err := b.SyncDownload(nil); !errors.Is(err, ErrCloudHistoryMismatch) {
				t.Fatalf("one-way download accepted conflict: %v", err)
			}
			result, _, err := b.Sync(nil)
			if err != nil {
				t.Fatal(err)
			}
			requireLegacyHistory(t, b, result, name, "edited")
			requireSyncText(t, b, name, "remote")
			if ok, err := b.SyncHeadVerified(requireSyncBaseline(t, b).ID); !ok || err != nil {
				t.Fatalf("new baseline unverified: %v %v", ok, err)
			}
		})
	}
}

func TestSyncRecoversInheritedLegacyChunkCollision(t *testing.T) {
	for _, changedHead := range []bool{false, true} {
		t.Run(fmt.Sprintf("advanced=%t", changedHead), func(t *testing.T) {
			_, a, b := newSyncUploadS3Repos(t)
			for _, r := range []*Repo{a, b} {
				if err := r.ConfigureSyncSource("same-source"); err != nil {
					t.Fatal(err)
				}
			}
			const name = "/legacy.txt"
			remote := useLegacySyncUploadFile(t, a, indexSyncUploadFile(t, a, name, "remote", 2))
			syncAssetTestRepo(t, a)
			local := useLegacySyncUploadFile(t, b, indexSyncUploadFile(t, b, name, "edited", 2))
			if remote.ID != local.ID || equalFileContent(remote, local) {
				t.Fatal("fixture needs different content under the same legacy ID")
			}
			// 旧客户端已将同 ID 的本地记录当作同步成功，云端原快照仍可完整下载。
			baseline := requireSyncBaseline(t, a)
			if err := b.store.PutIndex(baseline); err != nil {
				t.Fatal(err)
			}
			if err := b.updateLatestSyncSource(baseline); err != nil {
				t.Fatal(err)
			}
			if changedHead {
				writeAssetTestFile(t, a, "/another.txt", "new", 4)
				syncAssetTestRepo(t, a)
			}
			head := requireSyncBaseline(t, a)
			copyFile := indexSyncUploadFile(t, b, "/copy.txt", "edited", 3)
			if copyFile.Chunks[0] != local.Chunks[0] {
				t.Fatal("copy must need the unuploaded chunk")
			}
			if latest, err := a.GetCloudLatest(nil); err != nil || latest.ID != head.ID || requireSyncBaseline(t, b).ID != baseline.ID {
				t.Fatalf("unexpected publication: %+v, %v", latest, err)
			}
			if _, _, err := b.SyncDownload(nil); !errors.Is(err, ErrCloudHistoryMismatch) {
				t.Fatalf("download accepted collision: %v", err)
			}
			if _, err := b.SyncUpload(nil); !errors.Is(err, ErrCloudHistoryMismatch) {
				t.Fatalf("upload accepted collision: %v", err)
			}
			result, _, err := b.Sync(nil)
			if err != nil {
				t.Fatal(err)
			}
			requireLegacyHistory(t, b, result, name, "edited")
			requireSyncText(t, b, name, "remote")
			published := assetTestFile(t, b, name)
			if requireSyncBaseline(t, b).ID == head.ID || published.ID != published.ContentID() ||
				!equalFileContent(published, remote) || equalFile(published, local) {
				t.Fatal("merged snapshot must be identifiable by both old and new clients")
			}
			// 同时复用未上传的本地分块，另一台设备必须能从云端获取该分块。
			syncAssetTestRepo(t, a)
			requireSyncText(t, a, name, "remote")
			requireSyncText(t, a, "/copy.txt", "edited")
			if old, err := b.store.readFile(local.ID); err != nil || !equalSyncFileVersion(old, local) {
				t.Fatalf("local history changed: %v", err)
			}
			if _, old, err := a.downloadCloudFile(remote.ID, 1, 1, nil); err != nil || !equalSyncFileVersion(old, remote) {
				t.Fatalf("cloud history changed: %v", err)
			}
		})
	}
}

func TestSyncLegacyVerificationScope(t *testing.T) {
	_, a, b := newSyncUploadS3Repos(t)
	const name = "/legacy.txt"
	f := useLegacySyncUploadFile(t, a, indexSyncUploadFile(t, a, name, "remote", 2))
	syncAssetTestRepo(t, a)
	head := requireSyncBaseline(t, a)
	if err := b.ConfigureSyncSource("source"); err != nil {
		t.Fatal(err)
	}
	fetch := func(want int) {
		t.Helper()
		stat := &TrafficStat{}
		if _, err := b.fetchSyncFiles(head, stat, nil, nil); err != nil || stat.APIGet != want {
			t.Fatalf("got %d reads, want %d, err=%v", stat.APIGet, want, err)
		}
	}
	fetch(1)
	if b.readLegacySyncFiles().Versions[f.ID].Content != f.ContentID() {
		t.Fatal("downloaded record not cached")
	}
	fetch(0)
	if err := b.ConfigureSyncSource("other"); err != nil {
		t.Fatal(err)
	}
	fetch(1)
	fetch(0)
	if err := os.WriteFile(b.syncCachePath(legacySyncCache), []byte("bad"), 0600); err != nil {
		t.Fatal(err)
	}
	fetch(1)
	fetch(0)
	if err := b.ConfigureSyncSource("source"); err != nil {
		t.Fatal(err)
	}
	fetch(0)
	// 升级后仍可读原有单来源缓存，不能将其用于其他来源。
	if err := os.Rename(b.syncCachePath(legacySyncCache), filepath.Join(b.Path, legacySyncFilesName)); err != nil {
		t.Fatal(err)
	}
	fetch(0)
	if err := b.ConfigureSyncSource("third"); err != nil {
		t.Fatal(err)
	}
	fetch(1)
}

// 串行请求使取消位置确定，第二条记录已经发出请求但没有完成校验。
type interruptLegacyCloud struct {
	cloud.Cloud
	reads  []string
	cancel context.CancelFunc
}

func (c *interruptLegacyCloud) GetConcurrentReqs() int { return 1 }

func (c *interruptLegacyCloud) DownloadObject(key string) ([]byte, error) {
	c.reads = append(c.reads, key)
	if len(c.reads) == 2 && c.cancel != nil {
		c.cancel()
	}
	return c.Cloud.DownloadObject(key)
}

type prefetchReadCounter struct {
	cloud.Cloud
	key   string
	reads atomic.Int32
}

func (c *prefetchReadCounter) DownloadObject(key string) ([]byte, error) {
	if key == c.key {
		c.reads.Add(1)
	}
	return c.Cloud.DownloadObject(key)
}

func TestSyncReusesBootPrefetchOnlyForSameSourceAndHead(t *testing.T) {
	for _, mode := range []string{"same", "advanced", "switched"} {
		t.Run(mode, func(t *testing.T) {
			_, writer, reader := newSyncUploadS3Repos(t)
			if err := reader.ConfigureSyncSource("source"); err != nil {
				t.Fatal(err)
			}
			legacy := useLegacySyncUploadFile(t, writer, indexSyncUploadFile(t, writer, "/old.txt", "old", 2))
			syncAssetTestRepo(t, writer)
			head := requireSyncBaseline(t, writer)
			key, _ := objectKey(legacy.ID)
			counter := &prefetchReadCounter{Cloud: reader.cloud, key: key}
			reader.cloud = counter
			ctx := map[string]interface{}{}
			if _, _, err := reader.GetSyncCloudFilesWithTraffic(head, ctx); err != nil {
				t.Fatal(err)
			}
			if counter.reads.Load() != 1 {
				t.Fatal("missing legacy prefetch")
			}
			switch mode {
			case "advanced":
				indexSyncUploadFile(t, writer, "/other.txt", "other", 3)
				syncAssetTestRepo(t, writer)
			case "switched":
				if err := reader.ConfigureSyncSource("other"); err != nil {
					t.Fatal(err)
				}
			}
			counter.reads.Store(0)
			if _, _, err := reader.Sync(ctx); err != nil {
				t.Fatal(err)
			}
			if got := counter.reads.Load(); (got > 0) != (mode != "same") {
				t.Fatalf("unexpected legacy record reads after prefetch: %d", got)
			}
			requireSyncText(t, reader, legacy.Path, "old")
		})
	}
}

func TestSyncLegacyResumeAfterCancellation(t *testing.T) {
	_, a, b := newSyncUploadS3Repos(t)
	if err := b.ConfigureSyncSource("source"); err != nil {
		t.Fatal(err)
	}
	for i := range 3 {
		useLegacySyncUploadFile(t, a, indexSyncUploadFile(t, a, fmt.Sprintf("/old%d.txt", i), "remote", 2))
	}
	syncAssetTestRepo(t, a)
	head := requireSyncBaseline(t, a)
	files, err := a.syncIndexFiles(head)
	if err != nil {
		t.Fatal(err)
	}
	var old []*entity.File
	for _, f := range files {
		if err := b.store.PutFile(f); err != nil {
			t.Fatal(err)
		}
		if f.ID != f.ContentID() {
			old = append(old, f)
		}
	}
	if len(old) != 3 {
		t.Fatalf("expected 3 legacy records, got %d", len(old))
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	backend := &interruptLegacyCloud{Cloud: b.cloud, cancel: cancel}
	b.cloud = backend
	b.SetCheckoutHooks(CheckoutHooks{Context: ctx})
	if _, err = b.fetchSyncFiles(head, &TrafficStat{}, nil, nil); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	saved := b.readLegacySyncFiles().Versions
	if len(saved) != 1 || saved[old[0].ID].Content != old[0].ContentID() || len(backend.reads) != 2 {
		t.Fatalf("unexpected checkpoint after cancellation: %v, reads=%v", saved, backend.reads)
	}
	b.SetCheckoutHooks(CheckoutHooks{})
	backend.reads, backend.cancel = nil, nil
	// 未完成的记录不能作为分块已存在的依据。
	key, _ := objectKey(old[1].ID)
	if err = b.cloud.RemoveObject(key); err != nil {
		t.Fatal(err)
	}
	_, err = b.fetchSyncFiles(head, &TrafficStat{}, nil, nil)
	if !errors.Is(err, cloud.ErrCloudCheckFailed) || !errors.Is(err, cloud.ErrCloudObjectNotFound) {
		t.Fatalf("expected a missing cloud object during legacy verification, got %v", err)
	}
	if len(backend.reads) != 1 || backend.reads[0] != key || len(b.readLegacySyncFiles().Versions) != 1 {
		t.Fatalf("retry reused missing file or reread completed files: %v", backend.reads)
	}
	if _, err = a.cloud.UploadObject(key, false); err != nil {
		t.Fatal(err)
	}
	backend.reads = nil
	if _, err = b.fetchSyncFiles(head, &TrafficStat{}, nil, nil); err != nil {
		t.Fatal(err)
	}
	if len(backend.reads) != 2 || len(b.readLegacySyncFiles().Versions) != 3 {
		t.Fatalf("retry reads: %v", backend.reads)
	}
	backend.reads = nil
	if _, err = b.fetchSyncFiles(head, &TrafficStat{}, nil, nil); err != nil || len(backend.reads) != 0 {
		t.Fatalf("cached: %v, %v", backend.reads, err)
	}
}

func TestSyncLegacyMixedDownloads(t *testing.T) {
	_, a, b := newSyncUploadS3Repos(t)
	if err := b.ConfigureSyncSource("source"); err != nil {
		t.Fatal(err)
	}
	fromPeer := useLegacySyncUploadFile(t, a, indexSyncUploadFile(t, a, "/peer.txt", "remote", 2))
	useLegacySyncUploadFile(t, a, indexSyncUploadFile(t, a, "/cloud.txt", "remote", 2))
	syncAssetTestRepo(t, a)
	head := requireSyncBaseline(t, a)
	_, file, err := a.store.objectAbsPath(fromPeer.ID)
	if err != nil {
		t.Fatal(err)
	}
	data, err := os.ReadFile(file)
	if err != nil {
		t.Fatal(err)
	}
	b.SetChunkSource(&testChunkSource{chunks: map[string][]byte{fromPeer.ID: data}})
	stat := &TrafficStat{}
	if _, err = b.fetchSyncFiles(head, stat, nil, nil); err != nil {
		t.Fatal(err)
	}
	if stat.PeerDownloadFileCount != 1 || stat.DownloadFileCount != 2 || stat.APIGet != 2 {
		t.Fatalf("expected one cloud read per record, got %+v", stat)
	}
	// 相同来源、相同旧 ID 但本地分块不同，重复同步也必须拒绝，不得把失败结果记入缓存。
	changed := *fromPeer
	changed.Chunks = []string{util.Hash([]byte("edited"))}
	for range 2 {
		if err = b.verifyLegacySyncFiles([]*entity.File{&changed}, nil, &TrafficStat{}, nil, nil, head, nil); !errors.Is(err, ErrCloudHistoryMismatch) {
			t.Fatalf("cached different version accepted: %v", err)
		}
		if b.readLegacySyncFiles().Versions[changed.ID].Content == changed.ContentID() {
			t.Fatal("cached unverified version")
		}
	}
}

func TestSyncLegacyCacheDoesNotProveChunkPresence(t *testing.T) {
	backend, writer, reader := newSyncUploadS3Repos(t)
	if err := writer.ConfigureSyncSource("source"); err != nil {
		t.Fatal(err)
	}
	const content = "unique legacy content"
	legacy := useLegacySyncUploadFile(t, writer, indexSyncUploadFile(t, writer, "/old.txt", content, 2))
	syncAssetTestRepo(t, writer)
	head := requireSyncBaseline(t, writer)
	if _, err := writer.fetchSyncFiles(head, &TrafficStat{}, nil, nil); err != nil {
		t.Fatal(err)
	}
	if writer.readLegacySyncFiles().Versions[legacy.ID].Content != legacy.ContentID() {
		t.Fatal("missing verification cache")
	}

	// 文件记录已经核实也不能证明分块仍在云端。新文件复用该分块时必须先补齐它。
	key, err := objectKey(legacy.Chunks[0])
	if err != nil {
		t.Fatal(err)
	}
	backend.mu.Lock()
	delete(backend.objects, "repo/"+key)
	clear(backend.puts)
	backend.mu.Unlock()
	copyFile := indexSyncUploadFile(t, writer, "/copy.txt", content, 3)
	if copyFile.Chunks[0] != legacy.Chunks[0] {
		t.Fatal("expected a shared chunk")
	}
	syncAssetTestRepo(t, writer)
	backend.requireUploads(t, copyFile, 1, 1)
	syncAssetTestRepo(t, reader)
	requireSyncText(t, reader, "/copy.txt", content)
	requireSyncText(t, reader, "/old.txt", content)
}

func TestSyncLocalSmallUploadFailure(t *testing.T) {
	for _, tc := range []struct {
		name      string
		limit     int
		breakFile bool
	}{
		{"serial", 1, false},
		{"chunk", 2, false},
		{"file", 2, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			root := t.TempDir()
			r := newAssetTestRepo(t, root, filepath.Join(root, "cloud"), "local", false)
			r.cloud.GetConf().Local.ConcurrentReqs = tc.limit
			syncAssetTestRepo(t, r)
			base := requireSyncBaseline(t, r)
			file := indexSyncUploadFile(t, r, "/new.txt", "new content", 2)

			// 文件记录和分块可同时写入。一项校验失败必须等另一项结束，不能推进引用。
			bad, other := file.Chunks[0], file.ID
			wantChunks := 1
			if tc.breakFile {
				bad, other = other, bad
				wantChunks = 0
			}
			_, p, err := r.store.objectAbsPath(bad)
			if err != nil {
				t.Fatal(err)
			}
			data, err := os.ReadFile(p)
			if err != nil {
				t.Fatal(err)
			}
			damaged := bytes.Clone(data)
			damaged[0] ^= 1
			if err = os.WriteFile(p, damaged, 0644); err != nil {
				t.Fatal(err)
			}
			if _, _, err = r.Sync(nil); err == nil {
				t.Fatal("published invalid object")
			}
			if head, err := r.cloud.DownloadObject(cloudLatestRef); err != nil || string(head) != base.ID || requireSyncBaseline(t, r).ID != base.ID {
				t.Fatalf("commit advanced on upload failure: %s, %v", head, err)
			}
			key, err := objectKey(other)
			if err != nil {
				t.Fatal(err)
			}
			_, err = r.cloud.DownloadObject(key)
			if tc.limit == 1 && !errors.Is(err, cloud.ErrCloudObjectNotFound) {
				t.Fatalf("serial transfer continued after failure: %v", err)
			}
			if tc.limit == 2 && err != nil {
				t.Fatalf("incomplete parallel upload: %v", err)
			}
			if err = os.WriteFile(p, data, 0644); err != nil {
				t.Fatal(err)
			}
			_, stats, err := r.Sync(nil)
			if err != nil {
				t.Fatal(err)
			}
			if stats.UploadChunkCount != wantChunks || requireSyncBaseline(t, r).ID == base.ID {
				t.Fatalf("did not recover on retry: %+v", stats)
			}
			for _, id := range []string{file.ID, file.Chunks[0]} {
				key, err := objectKey(id)
				if err != nil {
					t.Fatal(err)
				}
				body, err := r.cloud.DownloadObject(key)
				if err != nil {
					t.Fatal(err)
				}
				want, err := os.ReadFile(filepath.Join(r.Path, key))
				if err != nil || !bytes.Equal(body, want) {
					t.Fatalf("object mismatch on retry: %v", err)
				}
			}
		})
	}
}
