package dejavu

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/siyuan-note/dejavu/cloud"
)

func newZOSTestS3(server *httptest.Server) *cloud.S3 {
	client := server.Client()
	client.Transport = zosTestTransport{client.Transport, server.Listener.Addr().String()}
	return cloud.NewS3(&cloud.BaseCloud{Conf: &cloud.Conf{S3: &cloud.ConfS3{
		Endpoint: "https://nanchang5.zos.ctyun.cn", Region: "us-east-1", Bucket: "bucket", PathStyle: true,
		AccessKey: "test", SecretKey: "test", Timeout: 5,
	}}}, client)
}

func TestS3ZOSIfMatchProbe(t *testing.T) {
	for _, tc := range []struct {
		mode          string
		puts, deletes int
		allow         bool
	}{
		{"reject current", 5, 1, true},
		{"versioned", 5, 2, true},
		{"supported", 3, 1, false},
		{"unquoted only", 4, 1, false},
		{"ignores stale", 3, 1, false},
		{"collision", 1, 0, false},
		{"list disagrees", 1, 1, false},
		{"wrong body", 1, 1, false},
		{"unknown 412", 2, 1, false},
		{"access denied", 2, 1, false},
		{"plain overwrite denied", 4, 1, false},
		{"cleanup denied", 5, 1, false},
		{"canceled", 1, 1, false},
	} {
		t.Run(tc.mode, func(t *testing.T) {
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			backend := &syncUploadS3{objects: map[string][]byte{}, puts: map[string]int{}}
			var mu sync.Mutex
			var key, original string
			var puts, deletes int
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				mu.Lock()
				defer mu.Unlock()
				if r.URL.Query().Get("prefix") != "" {
					if r.URL.Query().Get("prefix") != key {
						t.Error("wrong probe list prefix")
					}
					if tc.mode == "list disagrees" {
						w.WriteHeader(http.StatusOK)
						_, _ = w.Write([]byte("<ListBucketResult><IsTruncated>false</IsTruncated></ListBucketResult>"))
						return
					}
				} else {
					name := strings.TrimPrefix(r.URL.Path, "/bucket/")
					if key == "" {
						key = name
					}
					if key != name || !cloudProbeObject.MatchString(strings.TrimPrefix(name, "repo/objects/")) {
						t.Error("unexpected probe path")
					}
				}
				switch r.Method {
				case http.MethodPut:
					puts++
					cond := r.Header.Get("If-Match")
					if puts == 1 {
						if cond != "" || r.Header.Get("If-None-Match") != "*" {
							t.Error("probe may replace existing data")
						}
						if tc.mode == "collision" {
							writeSyncS3Error(w, 412, "PreconditionFailed")
							return
						}
						if tc.mode == "versioned" {
							w.Header().Set("x-amz-version-id", "version-a")
						}
						backend.ServeHTTP(w, r)
						original = backend.tag(key, backend.objects[key])
						return
					}
					if cond == "" {
						if puts != 4 {
							t.Error("early ordinary overwrite")
						}
						if tc.mode == "plain overwrite denied" {
							writeSyncS3Error(w, 403, "AccessDenied")
							return
						}
						if tc.mode == "versioned" {
							w.Header().Set("x-amz-version-id", "version-b")
						}
						break
					}
					if strings.Trim(cond, "\"") != strings.Trim(original, "\"") {
						t.Error("probe did not use original version")
					}
					switch tc.mode {
					case "supported":
					case "unquoted only":
						if cond == original {
							writeSyncS3Error(w, 412, "PreconditionFailed")
							return
						}
						r.Header.Set("If-Match", "\""+cond+"\"")
					case "ignores stale":
						r.Header.Del("If-Match")
					case "access denied":
						writeSyncS3Error(w, 403, "AccessDenied")
						return
					case "unknown 412":
						writeSyncS3Error(w, 412, "Other")
						return
					default:
						writeSyncS3Error(w, 412, "PreconditionFailed")
						return
					}
				case http.MethodGet:
					if r.URL.Path == "/bucket/"+key {
						if tc.mode == "wrong body" {
							w.Header().Set("ETag", original)
							_, _ = w.Write([]byte("wrong"))
							return
						}
						if tc.mode == "canceled" {
							cancel()
						}
					}
				case http.MethodDelete:
					deletes++
					if tc.mode == "cleanup denied" {
						writeSyncS3Error(w, 403, "AccessDenied")
						return
					}
					if tc.mode == "versioned" {
						if r.URL.Query().Get("versionId") == "version-a" {
							w.WriteHeader(http.StatusNoContent)
							return
						}
						if r.URL.Query().Get("versionId") != "version-b" {
							t.Error("deleted unknown version")
						}
					}
				}
				backend.ServeHTTP(w, r)
			}))
			defer server.Close()
			s3 := newZOSTestS3(server)
			s3.SetContext(ctx)
			fallback := s3.ProbeZOSIfMatch()
			mu.Lock()
			defer mu.Unlock()
			if (fallback != nil) != tc.allow || puts != tc.puts || deletes != tc.deletes || (len(backend.objects) != 0 && tc.mode != "cleanup denied") {
				t.Fatalf("allow=%t puts=%d deletes=%d remaining=%d", fallback != nil, puts, deletes, len(backend.objects))
			}
		})
	}
}

func TestSyncZOSVerifiedFallback(t *testing.T) {
	const head, history = "repo/" + cloudLatestRef, "repo/" + cloudHistoryKey
	for _, tc := range []struct {
		fault                             string
		probes, headWrites, historyWrites int
	}{
		{"success", 1, 1, 1},
		{"history only", 1, 0, 1},
		{"different error", 0, 0, 0},
		{"lost lease on retry", 0, 0, 0},
		{"new sequence", 1, 0, 0},
		{"new head", 1, 0, 0},
		{"missing listing", 1, 0, 0},
		{"lost lease", 1, 0, 0},
		{"stale reads", 1, 0, 0},
		{"history changed", 1, 1, 0},
		{"history lost", 1, 1, 1},
		{"head lost", 1, 1, 0},
		{"write failed", 1, 1, 0},
	} {
		t.Run(tc.fault, func(t *testing.T) {
			backend := &syncUploadS3{objects: map[string][]byte{}, puts: map[string]int{}}
			var mu sync.Mutex
			attempts := map[string]int{}
			plain := map[string]int{}
			var probes int
			other := []byte(strings.Repeat("b", 40))
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				mu.Lock()
				defer mu.Unlock()
				key := strings.TrimPrefix(r.URL.Path, "/bucket/")
				cond := r.Header.Get("If-Match")
				if tc.fault == "missing listing" && probes > 0 && r.URL.Query().Get("prefix") == "repo/refs/" {
					_, _ = w.Write([]byte("<ListBucketResult><IsTruncated>false</IsTruncated></ListBucketResult>"))
					return
				}
				if strings.HasPrefix(key, "repo/objects/.s/") {
					if r.Method == http.MethodPut {
						if cond != "" {
							writeSyncS3Error(w, 412, "PreconditionFailed")
							return
						}
						if r.Header.Get("If-None-Match") == "*" {
							probes++
						}
					}
					if r.Method == http.MethodDelete {
						switch tc.fault {
						case "new sequence":
							backend.objects[head+"-2-"+string(other)] = other
						case "new head":
							backend.objects[head] = other
						case "lost lease":
							delete(backend.objects, "repo/"+lockSyncKey)
						}
					}
				}
				if r.Method == http.MethodHead && probes > 0 {
					if key == head && tc.fault == "stale reads" {
						w.Header().Set("ETag", `"new"`)
						return
					}
					if key == history && tc.fault == "history changed" {
						backend.ServeHTTP(w, r)
						backend.objects[history] = other
						return
					}
				}
				if r.Method == http.MethodPut && (key == head || key == history) && backend.objects[key] != nil && !(tc.fault == "history only" && key == head) {
					if cond != "" {
						attempts[key]++
						if attempts[key] == 2 {
							switch tc.fault {
							case "different error":
								writeSyncS3Error(w, 412, "Other")
								return
							case "lost lease on retry":
								delete(backend.objects, "repo/"+lockSyncKey)
							}
						}
						writeSyncS3Error(w, 412, "PreconditionFailed")
						return
					}
					plain[key]++
					if attempts[key] != 2 || probes != 1 {
						t.Error("unverified overwrite")
					}
					if tc.fault == "write failed" {
						writeSyncS3Error(w, 503, "SlowDown")
						return
					}
					if (key == head && tc.fault == "head lost") || (key == history && tc.fault == "history lost") {
						w.WriteHeader(http.StatusOK)
						return
					}
				}
				backend.ServeHTTP(w, r)
			}))
			defer server.Close()
			s3 := newZOSTestS3(server)
			// 主引用的失败分支直接从已持锁的同步基点开始，完整同步另行验证首传、重试及清单更新。
			if tc.fault != "success" && !strings.HasPrefix(tc.fault, "history") {
				old := strings.Repeat("a", 40)
				lease := cloudLockRecord{DeviceID: "writer", LeaseID: "test", Time: time.Now().UnixMilli()}
				lock, err := json.Marshal(lease)
				if err != nil {
					t.Fatal(err)
				}
				backend.objects["repo/"+lockSyncKey] = lock
				backend.objects[head] = []byte(old)
				repo := &Repo{cloud: s3, cloudLease: &cloudSyncLease{record: lease}}
				base := cloudSyncBase{ref: cloudSyncRef{id: old, etag: backend.tag(head, []byte(old)), exists: true}}
				_, err = repo.publishCloudSyncRef(base, strings.Repeat("c", 40), nil)
				mu.Lock()
				defer mu.Unlock()
				if err == nil || (tc.fault != "write failed" && !errors.Is(err, ErrCloudSyncChanged)) ||
					probes != tc.probes || plain[head] != tc.headWrites || backend.puts[head] != 0 {
					t.Fatalf("unexpected publication: probes=%d attempts=%v overwrites=%v err=%v", probes, attempts, plain, err)
				}
				return
			}
			repo := newSyncUploadS3Repo(t, t.TempDir(), "writer", server, false)
			s3.Conf.RepoPath = repo.Path
			s3.Conf.AvailableSize = 1 << 30
			repo.cloud = s3
			syncPublishClient(t, repo)
			first := requireSyncBaseline(t, repo)
			indexSyncUploadFile(t, repo, "/edited.txt", "after first sync", 33)
			latest, err := repo.Latest()
			if err != nil || latest.ID == first.ID {
				t.Fatalf("missing edit: %v", err)
			}
			_, _, err = repo.Sync(nil)
			mu.Lock()
			defer mu.Unlock()
			if probes != tc.probes || plain[head] != tc.headWrites || plain[history] != tc.historyWrites {
				t.Fatalf("probes=%d attempts=%v overwrites=%v err=%v", probes, attempts, plain, err)
			}
			if tc.fault == "success" || tc.fault == "history only" {
				if err != nil || string(backend.objects[head]) != latest.ID || backend.puts[history] != 2 ||
					requireSyncBaseline(t, repo).ID != latest.ID {
					t.Fatalf("unconfirmed edit: %v", err)
				}
			} else {
				if !errors.Is(err, ErrCloudSyncChanged) {
					t.Fatalf("unexpected result: %v", err)
				}
				if tc.fault == "history changed" && !bytes.Equal(backend.objects[history], other) {
					t.Error("other device overwritten")
				}
				if requireSyncBaseline(t, repo).ID != latest.ID {
					t.Error("lost the already confirmed snapshot")
				}
			}
		})
	}
}
