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

func (backend *syncPublishCloud) UploadObject(key string, overwrite bool) (int64, error) {
	if strings.HasPrefix(key, "indexes/") {
		if err := backend.beforeIndex(); err != nil {
			return 0, err
		}
	}
	return backend.Cloud.UploadObject(key, overwrite)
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
			var lockData []byte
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
				case lockSyncKey:
					switch r.Method {
					case http.MethodGet:
						if lockData == nil {
							writeSyncS3Error(w, http.StatusNotFound, "NoSuchKey")
						} else {
							_, _ = w.Write(lockData)
						}
					case http.MethodPut:
						lockData, _ = io.ReadAll(r.Body)
					case http.MethodDelete:
						lockData = nil
						w.WriteHeader(http.StatusNoContent)
					}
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
					if r.Method == http.MethodGet {
						writeSyncS3Error(w, http.StatusNotFound, "NoSuchKey")
					} else if r.Method == http.MethodPut && (strings.HasPrefix(key, cloudLatestRef+"-") || key == "indexes-v2.json") {
						auxiliaries++
					}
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
