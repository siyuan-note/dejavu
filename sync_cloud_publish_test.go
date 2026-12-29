package dejavu

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/siyuan-note/dejavu/cloud"
)

type syncPublishCloud struct {
	cloud.Cloud
	beforeIndex func() error
}

func (backend *syncPublishCloud) UploadBytes(key string, data []byte, overwrite bool) (int64, error) {
	if strings.HasPrefix(key, "indexes/") {
		if err := backend.beforeIndex(); err != nil {
			return 0, err
		}
	}
	return backend.Cloud.UploadBytes(key, data, overwrite)
}

func TestSyncRejectsStaleSnapshotAndKeepsBothEdits(t *testing.T) {
	for _, mode := range []string{"expired lease", "changed cloud ref"} {
		for _, assets := range []string{"full assets", "legacy"} {
			t.Run(mode+"/"+assets, func(t *testing.T) {
				dir := t.TempDir()
				remote := filepath.Join(dir, "cloud")
				phone := newAssetTestRepo(t, dir, remote, "phone", false)
				desktop := newAssetTestRepo(t, dir, remote, "desktop", false)
				if assets == "legacy" {
					phone.assetDownloads, desktop.assetDownloads = nil, nil
				}
				writeAssetTestFile(t, phone, "/assets/restored.png", "restored photo", 2)
				syncPublishClient(t, phone)
				syncPublishClient(t, desktop)
				readRef := func() []byte {
					t.Helper()
					ref, err := phone.cloud.DownloadObject(cloudLatestRef)
					if err != nil {
						t.Fatal(err)
					}
					return ref
				}
				if err := os.Remove(desktop.absPath("/assets/restored.png")); err != nil {
					t.Fatal(err)
				}
				syncPublishClient(t, desktop)
				oldRef := readRef()
				writeAssetTestFile(t, desktop, "/assets/restored.png", "restored photo", 3)
				writeAssetTestFile(t, desktop, "/assets/desktop.png", "desktop photo", 4)
				syncPublishClient(t, desktop)
				desktopRef := readRef()
				if bytes.Equal(oldRef, desktopRef) {
					t.Fatal("desktop edit did not produce a new snapshot")
				}
				backend := phone.cloud
				if _, err := backend.UploadBytes(cloudLatestRef, oldRef, true); err != nil {
					t.Fatal(err)
				}
				writeAssetTestFile(t, phone, "/phone.txt", "phone edit", 5)
				if _, err := phone.Index("phone edit", true, nil); err != nil {
					t.Fatal(err)
				}
				advanced := false
				phone.cloud = &syncPublishCloud{Cloud: backend, beforeIndex: func() error {
					if _, err := os.Stat(phone.absPath("/assets/restored.png")); !os.IsNotExist(err) {
						return fmt.Errorf("phone did not apply the earlier remote deletion: %v", err)
					}
					if mode == "expired lease" {
						lease := phone.cloudLease
						lease.mu.Lock()
						lease.record.Time = time.Now().Add(-2 * cloudLockTTL).UnixMilli()
						expired := lease.record
						lease.mu.Unlock()
						if err := phone.uploadCloudLock(expired); err != nil {
							return err
						}
						if err := desktop.lockCloud(desktop.DeviceID, nil); err != nil {
							return err
						}
						if err := phone.renewCloudLock(lease); !errors.Is(err, ErrCloudSyncChanged) {
							return fmt.Errorf("expired sync renewed its lock: %v", err)
						}
					}
					_, err := backend.UploadBytes(cloudLatestRef, desktopRef, true)
					advanced = err == nil
					return err
				}}
				if _, _, err := phone.Sync(nil); !errors.Is(err, ErrCloudSyncChanged) {
					t.Fatalf("want retryable snapshot conflict, got %v", err)
				}
				// 其他设备已推进并清理云端旧快照。重试不能依赖从云端下载已应用的基点。
				if err := backend.RemoveObject("indexes/" + string(oldRef)); err != nil {
					t.Fatal(err)
				}
				if !advanced || !bytes.Equal(readRef(), desktopRef) || requireSyncBaseline(t, phone).ID != string(oldRef) {
					t.Fatal("stale sync replaced the cloud head or lost the applied cloud sync point")
				}
				if mode == "expired lease" {
					current, err := desktop.readCloudLock()
					if err != nil || current != desktop.cloudLease.record {
						t.Fatalf("stale sync disturbed the desktop lock: %v", err)
					}
					if err := desktop.cloud.RemoveObject(lockSyncKey); err != nil {
						t.Fatal(err)
					}
				}
				phone.cloud = backend
				syncPublishClient(t, phone)
				syncPublishClient(t, desktop)
				for _, repo := range []*Repo{phone, desktop} {
					for p, want := range map[string]string{
						"/assets/desktop.png": "desktop photo", "/assets/restored.png": "restored photo", "/phone.txt": "phone edit",
					} {
						data, err := os.ReadFile(repo.absPath(p))
						if err != nil || string(data) != want {
							t.Fatalf("%s did not keep %s after retry: %v", repo.DeviceID, p, err)
						}
					}
				}
			})
		}
	}
}

func syncPublishClient(t *testing.T, repo *Repo) {
	t.Helper()
	if repo.assetDownloads != nil {
		syncAssetTestRepo(t, repo)
		return
	}
	if _, err := repo.Index("test", true, nil); err != nil {
		t.Fatal(err)
	}
	if _, _, err := repo.Sync(nil); err != nil {
		t.Fatal(err)
	}
}

func TestSyncValidatesAndReleasesLockWithoutDeviceID(t *testing.T) {
	dir := t.TempDir()
	repo := newAssetTestRepo(t, dir, filepath.Join(dir, "cloud"), "device", false)
	repo.DeviceID = ""
	syncPublishClient(t, repo)
	if _, err := repo.cloud.DownloadObject(lockSyncKey); !errors.Is(err, cloud.ErrCloudObjectNotFound) {
		t.Fatalf("sync left a lock behind: %v", err)
	}
}

func TestSyncRejectsMissingIndexBehindExistingCloudRef(t *testing.T) {
	dir := t.TempDir()
	repo := newAssetTestRepo(t, dir, filepath.Join(dir, "cloud"), "device", false)
	head := []byte(strings.Repeat("a", 40))
	if _, err := repo.cloud.UploadBytes(cloudLatestRef, head, true); err != nil {
		t.Fatal(err)
	}
	if _, _, err := repo.Sync(map[string]interface{}{"skipCloudPreflight": true}); err == nil {
		t.Fatal("sync treated a missing cloud snapshot as an empty repository")
	}
	if _, err := repo.SyncUpload(nil); err == nil {
		t.Fatal("one-way upload treated a missing cloud snapshot as an empty repository")
	}
	if ref, err := repo.cloud.DownloadObject(cloudLatestRef); err != nil || !bytes.Equal(ref, head) {
		t.Fatalf("sync changed the cloud ref: %v", err)
	}
}

func TestSyncPublishS3ChecksVersionBeforeUpdatingAuxiliaryRefs(t *testing.T) {
	for _, tc := range []struct {
		name, code string
		advance    bool
	}{
		{"conditional conflict", "PreconditionFailed", true},
		{"unsupported with concurrent update", "NotImplemented", true},
		{"unsupported with unchanged head", "NotImplemented", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			const oldETag = `"old-head"`
			const newETag = `"new-head"`
			oldHead, newHead := strings.Repeat("a", 40), strings.Repeat("b", 40)
			head, etag := oldHead, oldETag
			var mu sync.Mutex
			backend := &syncUploadS3{objects: map[string][]byte{}, puts: map[string]int{}}
			var guardedWrites, directWrites, auxiliaries int

			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				mu.Lock()
				defer mu.Unlock()
				if r.URL.Query().Get("prefix") == "repo/refs/" {
					_, _ = io.WriteString(w, "<ListBucketResult><IsTruncated>false</IsTruncated></ListBucketResult>")
					return
				}
				key := strings.TrimPrefix(r.URL.Path, "/bucket/repo/")
				switch key {
				case cloudLatestRef:
					if r.Method == http.MethodGet {
						w.Header().Set("ETag", etag)
						_, _ = io.WriteString(w, head)
						return
					}
					if r.Header.Get("If-Match") != oldETag {
						directWrites++
						data, _ := io.ReadAll(r.Body)
						head, etag = string(data), newETag
						return
					}
					guardedWrites++
					if tc.advance {
						head, etag = newHead, newETag
					}
					status := http.StatusPreconditionFailed
					if tc.code == "NotImplemented" {
						status = http.StatusBadRequest
					}
					writeSyncS3Error(w, status, tc.code)
				default:
					if r.Method == http.MethodPut && (strings.HasPrefix(key, cloudLatestRef+"-") || key == cloudHistoryKey) {
						auxiliaries++
					}
					backend.ServeHTTP(w, r)
				}
			}))
			defer server.Close()

			dir := t.TempDir()
			repo := newAssetTestRepo(t, dir, filepath.Join(dir, "cloud"), "device", false)
			repo.cloud = cloud.NewS3(&cloud.BaseCloud{Conf: &cloud.Conf{RepoPath: repo.Path, S3: &cloud.ConfS3{
				Endpoint: server.URL, Region: "us-east-1", Bucket: "bucket", PathStyle: true,
				AccessKey: "test", SecretKey: "test", Timeout: 5,
			}}}, server.Client())
			if err := repo.tryLockCloud(repo.DeviceID, nil); err != nil {
				t.Fatal(err)
			}
			defer repo.unlockCloud(nil)
			ref, err := repo.readCloudSyncRef(nil, true)
			if err != nil {
				t.Fatal(err)
			}
			latest, err := repo.Latest()
			if err != nil {
				t.Fatal(err)
			}
			err = repo.updateCloudIndexes(latest, &TrafficStat{m: &sync.Mutex{}}, nil, buildSyncLinkView(nil, nil), cloudSyncBase{ref: ref})
			mu.Lock()
			defer mu.Unlock()
			if tc.advance {
				if !errors.Is(err, ErrCloudSyncChanged) || head != newHead || guardedWrites != 1 || directWrites != 0 || auxiliaries != 0 {
					t.Fatalf("stale S3 publication: head=%s guarded=%d direct=%d auxiliary=%d error=%v", head, guardedWrites, directWrites, auxiliaries, err)
				}
			} else if err != nil || head != latest.ID || guardedWrites != 1 || directWrites != 1 || auxiliaries != 2 {
				t.Fatalf("guarded S3 fallback failed: head=%s guarded=%d direct=%d auxiliary=%d error=%v", head, guardedWrites, directWrites, auxiliaries, err)
			}
		})
	}
}

func TestS3PublishConflictRecovery(t *testing.T) {
	const key = "repo/refs/latest"
	old, other := strings.Repeat("a", 40), strings.Repeat("b", 40)
	for _, tc := range []struct {
		name, code, effect string
		exists, success    bool
		writes             int
	}{
		{"create already committed", "PreconditionFailed", "committed", false, true, 1},
		{"update already committed", "PreconditionFailed", "committed", true, true, 1},
		{"transient create conflict", "ObjectAlreadyExists", "retry", false, true, 2},
		{"transient update conflict", "OperationAborted", "retry", true, true, 2},
		{"retry already committed", "ConditionalRequestConflict", "retry committed", true, true, 2},
		{"other device created", "PreconditionFailed", "concurrent", false, false, 1},
		{"other device updated", "OperationAborted", "concurrent", true, false, 1},
		{"new sequence", "OperationAborted", "sequence", false, false, 1},
		{"lost lock", "PreconditionFailed", "lost lock", false, false, 1},
		{"lost lock after write", "PreconditionFailed", "committed without lock", true, false, 1},
		{"missing GET with listed head", "ObjectAlreadyExists", "missing", false, false, 1},
		{"stale GET", "PreconditionFailed", "stale", true, false, 1},
		{"persistent create conflict", "PreconditionFailed", "", false, false, 2},
		{"unchanged precondition failure", "PreconditionFailed", "", true, false, 1},
		{"unsupported after conflict", "OperationAborted", "unsupported", true, false, 2},
	} {
		t.Run(tc.name, func(t *testing.T) {
			backend := &syncUploadS3{objects: map[string][]byte{}, puts: map[string]int{}}
			if tc.exists {
				backend.objects[key] = []byte(old)
			}
			var mu sync.Mutex
			var writes int
			var target, match string
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				mu.Lock()
				defer mu.Unlock()
				if r.URL.Path == "/bucket/"+key && r.Method == http.MethodGet && writes > 0 && tc.effect == "stale" {
					w.Header().Set("ETag", `"stale"`)
					_, _ = io.WriteString(w, target)
					return
				}
				if r.URL.Path == "/bucket/"+key && r.Method == http.MethodGet && writes > 0 && tc.effect == "missing" {
					writeSyncS3Error(w, http.StatusNotFound, "NoSuchKey")
					return
				}
				if r.URL.Path != "/bucket/"+key || r.Method != http.MethodPut {
					backend.ServeHTTP(w, r)
					return
				}
				writes++
				if r.Header.Get("If-Match") != match || (r.Header.Get("If-None-Match") == "*") == tc.exists {
					t.Errorf("lost original precondition on PUT %d", writes)
				}
				if writes == 2 && tc.effect == "retry" {
					backend.ServeHTTP(w, r)
					return
				}
				body, err := io.ReadAll(r.Body)
				if err != nil || string(body) != target {
					t.Errorf("unexpected conditional PUT: %q, %v", body, err)
				}
				switch tc.effect {
				case "committed":
					backend.objects[key] = body
				case "retry committed":
					if writes == 2 {
						backend.objects[key] = body
					}
				case "concurrent", "stale", "missing":
					backend.objects[key] = []byte(other)
				case "committed without lock":
					backend.objects[key] = body
					delete(backend.objects, "repo/"+lockSyncKey)
				case "lost lock":
					delete(backend.objects, "repo/"+lockSyncKey)
				case "sequence":
					backend.objects[key+"-1-"+other] = []byte(other)
				case "unsupported":
					if writes == 2 {
						writeSyncS3Error(w, http.StatusNotImplemented, "NotImplemented")
						return
					}
				}
				status := http.StatusConflict
				if tc.code == "PreconditionFailed" {
					status = http.StatusPreconditionFailed
				}
				writeSyncS3Error(w, status, tc.code)
			}))
			defer server.Close()
			repo := newSyncUploadS3Repo(t, t.TempDir(), "writer", server, false)
			if err := repo.tryLockCloud(repo.DeviceID, nil); err != nil {
				t.Fatal(err)
			}
			defer repo.unlockCloud(nil)
			ref, err := repo.readCloudSyncRef(nil, true)
			if err != nil {
				t.Fatal(err)
			}
			latest, err := repo.Latest()
			if err != nil {
				t.Fatal(err)
			}
			mu.Lock()
			target, match = latest.ID, ref.etag
			mu.Unlock()
			err = repo.updateCloudIndexes(latest, &TrafficStat{m: &sync.Mutex{}}, nil, buildSyncLinkView(nil, nil), cloudSyncBase{ref: ref})
			mu.Lock()
			defer mu.Unlock()
			if writes != tc.writes {
				t.Fatalf("got %d writes, want %d", writes, tc.writes)
			}
			if tc.success {
				if err != nil || string(backend.objects[key]) != target || backend.puts["repo/indexes-v2.json"] != 1 || backend.puts[key+"-1-"+target] != 1 {
					t.Fatalf("publication not confirmed: puts=%v error=%v", backend.puts, err)
				}
			} else {
				if !errors.Is(err, ErrCloudSyncChanged) || backend.puts["repo/indexes-v2.json"] != 0 || backend.puts[key+"-1-"+target] != 0 {
					t.Fatalf("unsafe publication: puts=%v error=%v", backend.puts, err)
				}
			}
		})
	}
}

func writeSyncS3Error(w http.ResponseWriter, status int, code string) {
	w.Header().Set("Content-Type", "application/xml")
	w.WriteHeader(status)
	_, _ = fmt.Fprintf(w, "<Error><Code>%s</Code><Message>test</Message></Error>", code)
}

func TestS3SyncPublicationConfirmsStoredMetadata(t *testing.T) {
	for _, drop := range []string{"index", "latest", "latest retry"} {
		t.Run(drop, func(t *testing.T) {
			backend := &syncUploadS3{objects: map[string][]byte{}, puts: map[string]int{}}
			var mu sync.Mutex
			var writes int
			var inject bool
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
				mu.Lock()
				defer mu.Unlock()
				key := strings.TrimPrefix(req.URL.Path, "/bucket/repo/")
				if inject && req.Method == http.MethodPut &&
					((drop == "index" && strings.HasPrefix(key, "indexes/")) || (drop != "index" && key == cloudLatestRef)) {
					writes++
					_, _ = io.Copy(io.Discard, req.Body)
					if drop == "latest retry" && writes == 1 {
						writeSyncS3Error(w, http.StatusConflict, "OperationAborted")
						return
					}
					w.WriteHeader(http.StatusOK)
					return
				}
				backend.ServeHTTP(w, req)
			}))
			defer server.Close()
			repo := newSyncUploadS3Repo(t, t.TempDir(), "writer", server, false)
			syncPublishClient(t, repo)
			previous := requireSyncBaseline(t, repo)
			writeAssetTestFile(t, repo, "/changed.txt", "not published", 91)
			if _, err := repo.Index("changed", true, nil); err != nil {
				t.Fatal(err)
			}
			mu.Lock()
			inject = true
			history := string(backend.objects["repo/indexes-v2.json"])
			mu.Unlock()
			_, _, err := repo.Sync(nil)
			mu.Lock()
			inject = false
			head := string(backend.objects["repo/"+cloudLatestRef])
			changed := history != string(backend.objects["repo/indexes-v2.json"])
			mu.Unlock()
			base := requireSyncBaseline(t, repo)
			if writes == 0 || err == nil || head != previous.ID || base.ID != previous.ID || changed {
				t.Fatalf("dropped %s: writes=%d err=%v headChanged=%t baseChanged=%t historyChanged=%t", drop, writes, err,
					head != previous.ID, base.ID != previous.ID, changed)
			}
			if _, _, err = repo.Sync(nil); err != nil {
				t.Fatal(err)
			}
			latest := requireSyncBaseline(t, repo)
			mu.Lock()
			defer mu.Unlock()
			if latest.ID == previous.ID || string(backend.objects["repo/"+cloudLatestRef]) != latest.ID || len(backend.objects["repo/indexes/"+latest.ID]) == 0 {
				t.Fatal("retry did not publish a readable index")
			}
		})
	}
}

type publishedMetadataCloud struct {
	cloud.Cloud
	version, current, body string
	length                 int64
	unchanged              bool
	conditional, downloads int
}

func (c *publishedMetadataCloud) UploadBytesWithVersion(string, []byte, bool) (int64, string, error) {
	return c.length, c.version, nil
}

func (c *publishedMetadataCloud) DownloadObjectIfChanged(_ string, tag string) ([]byte, string, bool, error) {
	c.conditional++
	if tag != c.version {
		return nil, "", false, cloud.ErrCloudCheckFailed
	}
	if c.unchanged {
		return nil, c.current, true, nil
	}
	return []byte(c.body), c.current, false, nil
}

func (c *publishedMetadataCloud) DownloadObject(string) ([]byte, error) {
	c.downloads++
	return []byte(c.body), nil
}

func TestUploadMetadataConfirmation(t *testing.T) {
	const v = "\"version\""
	for _, tc := range []struct {
		name                            string
		version, current, body          string
		length                          int64
		unchanged, conditional, success bool
	}{
		{"same version", v, v, "", 4, true, true, true},
		{"unconfirmed version", v, "", "", 4, true, true, false},
		{"changed response", v, "", "old!", 4, false, true, false},
		{"unchanged contents", v, "", "data", 4, false, true, true},
		{"no version", "", "", "data", 4, false, false, true},
		{"weak version", "W/" + v, "", "old!", 4, false, false, false},
		{"not created", v, v, "old!", 0, true, false, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			storage := &publishedMetadataCloud{
				version: tc.version, current: tc.current, body: tc.body, length: tc.length, unchanged: tc.unchanged,
			}
			repo := &Repo{cloud: storage}
			stat := &TrafficStat{}
			err := repo.uploadMetadata("check/indexes/example", []byte("data"), stat, nil)
			if (err == nil) != tc.success || (err != nil && !errors.Is(err, cloud.ErrCloudCheckFailed)) {
				t.Fatalf("metadata confirmation failed: %v", err)
			}
			if storage.conditional+storage.downloads != 1 || (storage.conditional == 1) != tc.conditional {
				t.Fatalf("unexpected confirmation requests: %+v", storage)
			}
			if stat.APIGet != 1 || stat.APIPut != 1 || stat.DownloadBytes != int64(len(tc.body)) {
				t.Fatalf("unexpected traffic: %+v", stat)
			}
		})
	}
}

func TestSyncRejectsStaleReadWithMatchingSequence(t *testing.T) {
	backend := &syncUploadS3{objects: map[string][]byte{}, puts: map[string]int{}}
	var mu sync.Mutex
	var previous cloudSyncRef
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		mu.Lock()
		defer mu.Unlock()
		if previous.exists && req.Method == http.MethodGet && req.URL.Path == "/bucket/repo/refs/latest" {
			w.Header().Set("ETag", previous.etag)
			_, _ = io.WriteString(w, previous.id)
			return
		}
		backend.ServeHTTP(w, req)
	}))
	defer server.Close()
	repo := newSyncUploadS3Repo(t, t.TempDir(), "writer", server, false)
	syncPublishClient(t, repo)
	if err := repo.tryLockCloud(repo.DeviceID, nil); err != nil {
		t.Fatal(err)
	}
	defer repo.unlockCloud(nil)
	base := cloudSyncBase{}
	if _, _, err := repo.downloadCloudLatest0(nil, cloudIndexVerified, &base); err != nil {
		t.Fatal(err)
	}
	if !base.ref.exists || base.ref.id != base.sequence.id || base.sequence.latestETag == "" {
		t.Fatal("missing initial sequence")
	}

	// 另一端已发布主引用，尚未来得及更新序号。缓存的 GET 仍与旧序号相符，只有列表里的版本更新了。
	mu.Lock()
	previous = base.ref
	backend.objects["repo/refs/latest"] = []byte(strings.Repeat("f", 40))
	mu.Unlock()
	if latest, err := repo.GetCloudLatest(nil); !errors.Is(err, ErrCloudSyncChanged) || latest != nil {
		t.Errorf("accepted stale reference during download: %v", err)
	}
	if err := repo.checkCloudSyncBase(base, nil, "before-publish"); !errors.Is(err, ErrCloudSyncChanged) {
		t.Errorf("accepted stale reference before publication: %v", err)
	}
}

func TestListedCloudVersions(t *testing.T) {
	s3 := &Repo{cloud: &cloud.S3{}}
	siyuan := &Repo{cloud: &cloud.SiYuan{}}
	for _, tt := range []struct {
		listed         string
		got            string
		s3Mismatch     bool
		siyuanMismatch bool
	}{
		{"hash", "\"hash\"", false, false},
		{"\"hash\"", "hash", false, false},
		{"hash", "\"hash.gz\"", true, false},
		{"new", "\"old\"", true, true},
		{"new", "\"old.gz\"", true, true},
		{"W/\"old\"", "\"new\"", false, false},
		{"", "\"new\"", false, false},
		{"hash", "", false, false},
	} {
		if s3.cloudVersionMismatch(tt.listed, tt.got) != tt.s3Mismatch || siyuan.cloudVersionMismatch(tt.listed, tt.got) != tt.siyuanMismatch {
			t.Errorf("unexpected version comparison: listed=%q got=%q", tt.listed, tt.got)
		}
	}
}

type movingMetadataSource struct {
	cloud.Cloud
	key     string
	changed bool
}

// 模拟上传前本机同一路径被另一写入者等长改写。改变磁盘文件，不改变调用方已验证的内存数据。
func (c *movingMetadataSource) changeSource(key string) error {
	if key != c.key {
		return nil
	}
	file := filepath.Join(c.GetConf().RepoPath, key)
	data, err := os.ReadFile(file)
	if err != nil {
		return err
	}
	c.changed = true
	return os.WriteFile(file, bytes.Repeat([]byte("0"), len(data)), 0644)
}

func (c *movingMetadataSource) UploadObject(key string, overwrite bool) (int64, error) {
	if err := c.changeSource(key); err != nil {
		return 0, err
	}
	return c.Cloud.UploadObject(key, overwrite)
}

func (c *movingMetadataSource) UploadBytes(key string, data []byte, overwrite bool) (int64, error) {
	if err := c.changeSource(key); err != nil {
		return 0, err
	}
	return c.Cloud.UploadBytes(key, data, overwrite)
}

func TestSyncPublishesOnlyValidatedMetadata(t *testing.T) {
	for _, mode := range []string{"backup", "index", "latest", "history"} {
		t.Run(mode, func(t *testing.T) {
			repo, prior, backend := newUploadTagIndexTestRepo(t)
			writeAssetTestFile(t, repo, "/added.txt", "next snapshot", 32)
			next, err := repo.Index("next", true, nil)
			if err != nil || next.ID == prior.ID {
				t.Fatalf("missing local change: %v", err)
			}
			key := "indexes/" + next.ID
			switch mode {
			case "latest":
				key = cloudLatestRef
			case "history":
				key = "indexes-v2.json"
			case "backup":
				if err = repo.AddTag(next.ID, "reserved"); err != nil {
					t.Fatal(err)
				}
			}
			c := &movingMetadataSource{Cloud: backend, key: key}
			repo.cloud = c
			ref := cloudLatestRef
			if mode == "backup" {
				ref = "refs/tags/reserved"
				_, _, _, err = repo.UploadTagIndex("reserved", next.ID, nil)
			} else {
				_, err = repo.SyncUpload(nil)
			}
			if err != nil {
				t.Errorf("upload: %v", err)
			}
			if !c.changed {
				t.Fatal("source did not change during publication")
			}
			got, readErr := backend.DownloadObject(ref)
			if readErr != nil || string(got) != next.ID {
				t.Errorf("wrong cloud reference: %q %v", got, readErr)
			}
			_, stored, readErr := repo.downloadCloudIndex(next.ID, nil)
			if readErr != nil || !sameSyncManifest(stored, next) {
				t.Errorf("invalid published snapshot: %v", readErr)
			}
			if mode == "history" {
				logs, _, _, readErr := repo.GetCloudRepoLogs(1)
				if readErr != nil || len(logs) != 2 {
					t.Errorf("invalid history: logs=%d err=%v", len(logs), readErr)
				}
			}
		})
	}
}

func TestSyncConfirmsUploadedObjects(t *testing.T) {
	for _, fault := range []string{"missing chunk", "missing file", "truncated", "changed version"} {
		t.Run(fault, func(t *testing.T) {
			backend := &syncUploadS3{objects: map[string][]byte{}, puts: map[string]int{}}
			var mu sync.Mutex
			var target string
			var hit bool
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				mu.Lock()
				defer mu.Unlock()
				backend.ServeHTTP(w, r)
				if target != "" && r.URL.Path == "/bucket/"+target && r.Method == http.MethodPut {
					hit = true
					backend.mu.Lock()
					defer backend.mu.Unlock()
					switch fault {
					case "truncated":
						data := backend.objects[target]
						backend.objects[target] = data[:len(data)-1]
					case "changed version":
						backend.objects[target][0] ^= 1
					default:
						delete(backend.objects, target)
					}
				}
			}))
			defer server.Close()
			repo := newSyncUploadS3Repo(t, t.TempDir(), "writer", server, false)
			syncPublishClient(t, repo)
			previous := requireSyncBaseline(t, repo)
			file := indexSyncUploadFile(t, repo, "/new.txt", "newly uploaded", 33)
			id := file.Chunks[0]
			if fault == "missing file" {
				id = file.ID
			}
			key, err := objectKey(id)
			if err != nil {
				t.Fatal(err)
			}
			mu.Lock()
			target = "repo/" + key
			oldHistory := string(backend.objects["repo/indexes-v2.json"])
			mu.Unlock()
			_, _, err = repo.Sync(nil)
			mu.Lock()
			target = ""
			historyChanged := oldHistory != string(backend.objects["repo/indexes-v2.json"])
			headChanged := string(backend.objects["repo/"+cloudLatestRef]) != previous.ID
			mu.Unlock()
			if !hit || !errors.Is(err, cloud.ErrCloudCheckFailed) || historyChanged || headChanged || requireSyncBaseline(t, repo).ID != previous.ID {
				t.Fatalf("incomplete or changed data: injected=%t err=%v historyChanged=%t headChanged=%t", hit, err, historyChanged, headChanged)
			}
			if _, _, err = repo.Sync(nil); err != nil {
				t.Fatal(err)
			}
			if requireSyncBaseline(t, repo).ID == previous.ID {
				t.Fatal("retry did not publish")
			}
			mu.Lock()
			defer mu.Unlock()
			if len(backend.objects["repo/"+key]) == 0 {
				t.Fatal("retry did not restore the object")
			}
		})
	}
}

type zosTestTransport struct {
	http.RoundTripper
	addr string
}

func (transport zosTestTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	local := req.Clone(req.Context())
	local.URL.Scheme, local.URL.Host = "http", transport.addr
	return transport.RoundTripper.RoundTrip(local)
}

func TestSyncZOSConditionalUpdates(t *testing.T) {
	const head, history = "repo/" + cloudLatestRef, "repo/" + cloudHistoryKey
	for _, tc := range []struct {
		name, key, fault      string
		headPuts, historyPuts int
	}{
		{"edit after first sync", "", "", 2, 2},
		{"concurrent snapshot", head, "changed", 1, 0},
		{"lost lock", head, "lost lock", 1, 0},
		{"persistent conflict", head, "conflict", 2, 0},
		{"unsupported snapshot retry", head, "unsupported", 2, 0},
		{"concurrent history", history, "changed", 2, 1},
		{"lost lock before history retry", history, "lost lock", 2, 1},
		{"unsupported history retry", history, "unsupported", 2, 2},
	} {
		t.Run(tc.name, func(t *testing.T) {
			backend := &syncUploadS3{objects: map[string][]byte{}, puts: map[string]int{}}
			var mu sync.Mutex
			writes := map[string]int{}
			handler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				mu.Lock()
				defer mu.Unlock()
				key := strings.TrimPrefix(r.URL.Path, "/bucket/")
				if r.Method != http.MethodPut || (key != head && key != history) {
					backend.ServeHTTP(w, r)
					return
				}
				data, exists := backend.objects[key]
				if !exists {
					if r.Header.Get("If-None-Match") != "*" {
						t.Errorf("missing create precondition for %s", key)
					}
					backend.ServeHTTP(w, r)
					return
				}
				writes[key]++
				tag := backend.tag(key, data)
				if writes[key] == 1 {
					if r.Header.Get("If-Match") != tag {
						t.Errorf("missing original ETag for %s", key)
					}
					if key == tc.key {
						switch tc.fault {
						case "changed":
							backend.objects[key] = []byte(strings.Repeat("b", 40))
						case "lost lock":
							delete(backend.objects, "repo/"+lockSyncKey)
						}
					}
					writeSyncS3Error(w, http.StatusPreconditionFailed, "PreconditionFailed")
					return
				}
				if r.Header.Get("If-Match") != strings.Trim(tag, "\"") || writes[key] != 2 {
					t.Errorf("unexpected retry for %s: %v", key, writes)
				}
				if key == tc.key {
					switch tc.fault {
					case "conflict":
						writeSyncS3Error(w, http.StatusPreconditionFailed, "PreconditionFailed")
						return
					case "unsupported":
						writeSyncS3Error(w, http.StatusNotImplemented, "NotImplemented")
						return
					}
				}
				// 模拟只接受无引号格式的服务端，交给通用后端校验版本和写入内容。
				r.Header.Set("If-Match", `"`+r.Header.Get("If-Match")+`"`)
				backend.ServeHTTP(w, r)
			})
			server := httptest.NewServer(handler)
			defer server.Close()
			repo := newSyncUploadS3Repo(t, t.TempDir(), "writer", server, false)
			s3 := repo.cloud.(*cloud.S3)
			s3.Conf.S3.Endpoint = "https://nanchang5.zos.ctyun.cn"
			s3.HTTPClient.Transport = zosTestTransport{server.Client().Transport, server.Listener.Addr().String()}
			syncPublishClient(t, repo)
			first := requireSyncBaseline(t, repo)
			indexSyncUploadFile(t, repo, "/edited.txt", "after first sync", 33)
			next, err := repo.Latest()
			if err != nil || next.ID == first.ID {
				t.Fatalf("missing new snapshot: %v", err)
			}
			_, _, err = repo.Sync(nil)
			mu.Lock()
			defer mu.Unlock()
			if writes[head] != tc.headPuts || writes[history] != tc.historyPuts {
				t.Fatalf("unexpected conditional writes: %v, error: %v", writes, err)
			}
			if tc.fault != "" {
				if !errors.Is(err, ErrCloudSyncChanged) || backend.puts[tc.key] != 1 {
					t.Fatalf("unsafe publication: puts=%v error=%v", backend.puts, err)
				}
				return
			}
			if err != nil || string(backend.objects[head]) != next.ID || backend.puts[history] != 2 {
				t.Fatalf("could not publish edit: puts=%v error=%v", backend.puts, err)
			}
		})
	}
}

func TestSyncPreservesCloudHistoryDuringPublication(t *testing.T) {
	for _, fault := range []string{"lease changed", "another version", "unsupported conflict", "false missing", "lost write", "unsupported", "success"} {
		t.Run(fault, func(t *testing.T) {
			const history = "repo/indexes-v2.json"
			backend := &syncUploadS3{objects: map[string][]byte{}, puts: map[string]int{}}
			var mu sync.Mutex
			var inject, hit bool
			var competing []byte
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				mu.Lock()
				defer mu.Unlock()
				if !inject || hit || r.URL.Path != "/bucket/"+history {
					backend.ServeHTTP(w, r)
					return
				}
				if r.Method == http.MethodGet && fault == "false missing" {
					hit = true
					writeSyncS3Error(w, http.StatusNotFound, "NoSuchKey")
					return
				}
				if r.Method == http.MethodPut {
					hit = true
					switch fault {
					case "another version":
						backend.objects[history] = competing
					case "unsupported", "unsupported conflict":
						if fault == "unsupported conflict" {
							backend.objects[history] = competing
						}
						writeSyncS3Error(w, http.StatusNotImplemented, "NotImplemented")
						return
					case "lost write":
						_, _ = io.Copy(io.Discard, r.Body)
						w.WriteHeader(http.StatusOK)
						return
					}
				}
				backend.ServeHTTP(w, r)
				if r.Method == http.MethodGet && fault == "lease changed" {
					hit = true
					backend.objects["repo/"+lockSyncKey] = []byte(fmt.Sprintf("{\"deviceID\":\"other\",\"time\":%d}", time.Now().UnixMilli()))
				}
			}))
			defer server.Close()
			repo := newSyncUploadS3Repo(t, t.TempDir(), "writer", server, false)
			syncPublishClient(t, repo)
			first := requireSyncBaseline(t, repo)
			indexSyncUploadFile(t, repo, "/new.txt", "new data", 33)
			next, err := repo.Latest()
			if err != nil || next.ID == first.ID {
				t.Fatalf("missing new snapshot: %v", err)
			}
			mu.Lock()
			original := bytes.Clone(backend.objects[history])
			competing = repo.store.compressEncoder.EncodeAll([]byte(fmt.Sprintf("{\"indexes\":[{\"id\":\"%s\",\"systemName\":\"other\"}]}", first.ID)), nil)
			inject = true
			mu.Unlock()
			_, _, err = repo.Sync(nil)
			mu.Lock()
			inject = false
			got := bytes.Clone(backend.objects[history])
			head := string(backend.objects["repo/"+cloudLatestRef])
			mu.Unlock()
			if !hit || head != next.ID || requireSyncBaseline(t, repo).ID != next.ID {
				t.Fatalf("expected the primary reference to remain committed: hit=%t err=%v", hit, err)
			}
			if fault == "success" || fault == "unsupported" {
				if err != nil || bytes.Equal(got, original) {
					t.Fatalf("could not publish history: %v", err)
				}
				return
			}
			want := original
			if fault == "another version" || fault == "unsupported conflict" {
				want = competing
			}
			if !errors.Is(err, ErrCloudSyncChanged) || !bytes.Equal(got, want) {
				t.Fatalf("history publication error=%v existing history changed=%t", err, !bytes.Equal(got, want))
			}
			if fault == "lease changed" {
				return
			}
			mu.Lock()
			headWrites := backend.puts["repo/"+cloudLatestRef]
			mu.Unlock()
			if _, err = repo.SyncUpload(nil); err != nil {
				t.Fatal(err)
			}
			snapshots, _, total, err := repo.cloud.GetIndexes(1)
			if err != nil || total != 2 || len(snapshots) != 2 || snapshots[0].ID != next.ID || snapshots[1].ID != first.ID {
				t.Fatalf("manual verification did not restore the history entry: count=%d err=%v", total, err)
			}
			mu.Lock()
			defer mu.Unlock()
			if backend.puts["repo/"+cloudLatestRef] != headWrites {
				t.Fatal("manual verification republished the primary reference")
			}
		})
	}
}
