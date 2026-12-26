package dejavu

import (
	"bytes"
	"context"
	"crypto/md5"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/klauspost/compress/zstd"
	"github.com/siyuan-note/dejavu/cloud"
	"github.com/studio-b12/gowebdav"
	webdavserver "golang.org/x/net/webdav"
)

func TestSyncRepairsEqualLengthObjects(t *testing.T) {
	for _, provider := range []string{"S3", "WebDAV"} {
		for _, operation := range []string{"sync", "backup", "manual", "manual-with-edit"} {
			t.Run(provider+"/"+operation, func(t *testing.T) {
				root := t.TempDir()
				var writer, reader *Repo
				if provider == "S3" {
					_, writer, reader = newSyncUploadS3Repos(t)
				} else {
					server := httptest.NewServer(&webdavserver.Handler{FileSystem: webdavserver.Dir(filepath.Join(root, "webdav")), LockSystem: webdavserver.NewMemLS()})
					t.Cleanup(server.Close)
					if err := os.MkdirAll(filepath.Join(root, "webdav"), 0755); err != nil {
						t.Fatal(err)
					}
					writer = newAssetTestRepo(t, root, filepath.Join(root, "unused"), "writer", false)
					reader = newAssetTestRepo(t, root, filepath.Join(root, "unused"), "reader", false)
					for _, r := range []*Repo{writer, reader} {
						r.cloud = cloud.NewWebDAV(&cloud.BaseCloud{Conf: &cloud.Conf{Dir: "main", RepoPath: r.Path, AvailableSize: 1 << 30, WebDAV: &cloud.ConfWebDAV{ConcurrentReqs: 4}}}, gowebdav.NewClient(server.URL, "", ""))
					}
				}
				syncAssetTestRepo(t, writer)
				const name, content = "/snapshot.txt", "verify actual object bytes"
				file := indexSyncUploadFile(t, writer, name, content, 2)
				if operation != "sync" {
					syncAssetTestRepo(t, writer)
				}
				head, err := writer.Latest()
				if err != nil {
					t.Fatal(err)
				}
				expected := map[string][]byte{}
				for _, id := range []string{file.ID, file.Chunks[0]} {
					key, _ := objectKey(id)
					data, err := os.ReadFile(filepath.Join(writer.Path, key))
					if err != nil {
						t.Fatal(err)
					}
					expected[key] = data
					wrong := bytes.Clone(data)
					wrong[len(wrong)/2] ^= 1
					if _, err = writer.cloud.UploadBytes(key, wrong, true); err != nil {
						t.Fatal(err)
					}
				}
				switch operation {
				case "sync":
					syncAssetTestRepo(t, writer)
				case "backup":
					if err = writer.AddTag(head.ID, "verified"); err == nil {
						_, _, _, err = writer.UploadTagIndex("verified", head.ID, nil)
					}
				default:
					if operation == "manual-with-edit" {
						indexSyncUploadFile(t, writer, "/other.txt", "another edit", 3)
					}
					_, err = writer.SyncUpload(nil)
				}
				if err != nil {
					t.Fatal(err)
				}
				for key, want := range expected {
					if got, err := writer.cloud.DownloadObject(key); err != nil || !bytes.Equal(got, want) {
						t.Errorf("%s kept same-size damaged object: %v", operation, err)
					}
				}
				if t.Failed() {
					return
				}
				if operation == "backup" {
					if _, _, _, err = reader.DownloadTagIndex("verified", head.ID, nil); err != nil {
						t.Fatal(err)
					}
				}
				if _, _, err = reader.SyncDownload(nil); err != nil {
					t.Fatal(err)
				}
				requireSyncText(t, reader, name, content)
			})
		}
	}
}

func TestSyncRetainsDownloadedEncoding(t *testing.T) {
	_, writer, reader := newSyncUploadS3Repos(t)
	file := indexSyncUploadFile(t, writer, "/transfer.txt", "check encoded bytes on another device", 2)
	syncAssetTestRepo(t, writer)
	if _, _, err := reader.SyncDownload(nil); err != nil {
		t.Fatal(err)
	}
	requireSyncText(t, reader, file.Path, "check encoded bytes on another device")
	ids := []string{file.Chunks[0], file.ID}
	stats := make(map[string]cloud.SyncObjectStat)
	for _, id := range ids {
		key, _ := objectKey(id)
		raw, err := writer.cloud.DownloadObject(key)
		if err != nil {
			t.Fatal(err)
		}
		stats[id] = cloud.SyncObjectStat{Size: int64(len(raw)), ETag: fmt.Sprintf("\"%x\"", md5.Sum(raw))}
	}
	traffic := &TrafficStat{}
	missing, err := reader.checkStoredSyncObjects(ids, 1, stats, nil, traffic, nil)
	if err != nil || len(missing) != 0 || traffic.APIGet != 0 {
		t.Fatalf("re-downloaded verified objects: GET=%d missing=%d err=%v", traffic.APIGet, len(missing), err)
	}
}

func TestSyncDownloadRejectsDamagedRecordBeforeStore(t *testing.T) {
	_, writer, reader := newSyncUploadS3Repos(t)
	file := indexSyncUploadFile(t, writer, "/download.txt", "valid content", 2)
	syncAssetTestRepo(t, writer)
	key, _ := objectKey(file.ID)
	original, err := writer.cloud.DownloadObject(key)
	if err != nil {
		t.Fatal(err)
	}
	damaged := *file
	damaged.Size++
	raw, err := json.Marshal(damaged)
	if err != nil {
		t.Fatal(err)
	}
	encoded, err := writer.store.encodeData(raw)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := writer.cloud.UploadBytes(key, encoded, true); err != nil {
		t.Fatal(err)
	}
	if _, _, err := reader.downloadCloudFilesPut([]string{file.ID}, nil, nil); !errors.Is(err, ErrCloudFileMismatch) {
		t.Errorf("download accepted record with mismatched content ID: %v", err)
	}
	if _, err := reader.store.Stat(file.ID); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("cached invalid record: %v", err)
	}
	if _, err := writer.cloud.UploadBytes(key, original, true); err != nil {
		t.Fatal(err)
	}
	if _, _, err := reader.SyncDownload(nil); err != nil {
		t.Fatal(err)
	}
	requireSyncText(t, reader, file.Path, "valid content")
}

func TestSyncUnknownObjectStatusDoesNotOverwrite(t *testing.T) {
	backend := &syncUploadS3{objects: map[string][]byte{}, puts: map[string]int{}}
	var block atomic.Bool
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if block.Load() && strings.Contains(r.URL.Path, "/objects/") && (r.Method == http.MethodHead || r.Method == http.MethodGet) {
			writeSyncS3Error(w, http.StatusForbidden, "AccessDenied")
			return
		}
		backend.ServeHTTP(w, r)
	}))
	defer server.Close()
	writer := newSyncUploadS3Repo(t, t.TempDir(), "writer", server, false)
	syncAssetTestRepo(t, writer)
	base := requireSyncBaseline(t, writer)
	file := indexSyncUploadFile(t, writer, "/new.txt", "new data", 2)
	backend.mu.Lock()
	clear(backend.puts)
	backend.mu.Unlock()
	block.Store(true)
	if _, _, err := writer.Sync(nil); err == nil {
		t.Error("published after object check failed")
	}
	backend.requireUploads(t, file, 0, 0)
	if head, err := writer.GetCloudLatest(nil); err != nil || head.ID != base.ID || requireSyncBaseline(t, writer).ID != base.ID {
		t.Fatalf("advanced sync reference: %v", err)
	}
}

func TestSyncRepairPreservesObjectsFromDifferentRepository(t *testing.T) {
	for _, tc := range []struct{ initial, next string }{
		{"sync", "backup"}, {"backup", "sync"}, {"backup", "manual"}, {"backup", "backup"},
	} {
		t.Run(tc.initial+"-then-"+tc.next, func(t *testing.T) {
			backend, owner, other := newSyncUploadS3Repos(t)
			backup := func(r *Repo, tag string) error {
				index, err := r.Latest()
				if err != nil {
					return err
				}
				if err = r.AddTag(index.ID, tag); err != nil {
					return err
				}
				_, _, _, err = r.UploadTagIndex(tag, index.ID, nil)
				return err
			}
			if tc.initial == "sync" {
				syncAssetTestRepo(t, owner)
			} else if err := backup(owner, "original"); err != nil {
				t.Fatal(err)
			}
			file := assetTestFile(t, owner, "/seed.txt")
			root := t.TempDir()
			other.cloud.GetConf().RepoPath = filepath.Join(root, "repo")
			writer, err := NewRepoWithOptions(Options{
				DataPath: filepath.Join(root, "data"), RepoPath: other.cloud.GetConf().RepoPath,
				HistoryPath: filepath.Join(root, "history"), TempPath: filepath.Join(root, "temp"),
				AESKey: bytes.Repeat([]byte{1}, 32), Cloud: other.cloud, DeviceID: "another",
			})
			if err != nil {
				t.Fatal(err)
			}
			indexSyncUploadFile(t, writer, "/seed.txt", "seed", 1)
			backend.mu.Lock()
			clear(backend.puts)
			backend.mu.Unlock()
			switch tc.next {
			case "sync":
				_, _, err = writer.Sync(nil)
			case "manual":
				_, err = writer.SyncUpload(nil)
			case "backup":
				err = backup(writer, "another")
			}
			if !errors.Is(err, cloud.ErrDecryptFailed) {
				t.Errorf("incompatible repository accepted: %v", err)
			}
			backend.requireUploads(t, file, 0, 0)
			for _, id := range append([]string{file.ID}, file.Chunks...) {
				key, _ := objectKey(id)
				want, err := os.ReadFile(filepath.Join(owner.Path, key))
				if err != nil {
					t.Fatal(err)
				}
				if got, err := owner.cloud.DownloadObject(key); err != nil || !bytes.Equal(want, got) {
					t.Fatalf("original object replaced: %v", err)
				}
			}
		})
	}
}

func TestSyncManualRejectsDamagedLocalDestination(t *testing.T) {
	root := t.TempDir()
	writer := newAssetTestRepo(t, root, filepath.Join(root, "cloud"), "writer", false)
	syncAssetTestRepo(t, writer)
	file := assetTestFile(t, writer, "/seed.txt")
	key, _ := objectKey(file.Chunks[0])
	data, err := writer.cloud.DownloadObject(key)
	if err != nil {
		t.Fatal(err)
	}
	data[0] ^= 1
	if _, err = writer.cloud.UploadBytes(key, data, true); err != nil {
		t.Fatal(err)
	}
	if _, err = writer.SyncUpload(nil); !errors.Is(err, cloud.ErrCloudCheckFailed) {
		t.Fatalf("damaged immutable object accepted: %v", err)
	}
}

func TestSyncVerificationRequiresConsistentMetadata(t *testing.T) {
	_, r, _ := newSyncUploadS3Repos(t)
	file := assetTestFile(t, r, "/seed.txt")
	ids := []string{file.Chunks[0], file.ID}
	for i, id := range ids {
		chunk := i == 0
		key, _ := objectKey(id)
		name := filepath.Join(r.Path, key)
		data, err := os.ReadFile(name)
		if err != nil {
			t.Fatal(err)
		}
		size := int64(len(data))
		md5Tag := fmt.Sprintf("\"%x\"", md5.Sum(data))
		shaTag := fmt.Sprintf("\"%x\"", sha256.Sum256(data))
		for _, tag := range []string{md5Tag, shaTag, strings.ToUpper(shaTag)} {
			traffic := &TrafficStat{}
			needed, err := r.checkStoredSyncObjects([]string{id}, 1-i, map[string]cloud.SyncObjectStat{id: {Size: size, ETag: tag}}, nil, traffic, nil)
			if err != nil || traffic.APIGet != 0 || len(needed) != 0 {
				t.Fatalf("failed to reuse valid object: %v, reads=%d", err, traffic.APIGet)
			}
		}
		for _, tag := range []string{"", "W/" + md5Tag, strings.Trim(md5Tag, "\""), strings.TrimSuffix(md5Tag, "\"") + "-2\"", "\"opaque\""} {
			traffic := &TrafficStat{}
			needed, err := r.checkStoredSyncObjects([]string{id}, 1-i, map[string]cloud.SyncObjectStat{id: {Size: size, ETag: tag}}, nil, traffic, nil)
			if !errors.Is(err, ErrCloudSyncChanged) || traffic.APIGet != 1 || len(needed) != 0 {
				t.Errorf("treated a listed but unreadable object as absent: err=%v reads=%d uploads=%d", err, traffic.APIGet, len(needed))
			}
		}
		if _, err := r.cloud.UploadBytes(key, data[:len(data)-1], true); err != nil {
			t.Fatal(err)
		}
		traffic := &TrafficStat{}
		needed, err := r.checkStoredSyncObjects([]string{id}, 1-i, map[string]cloud.SyncObjectStat{id: {Size: size}}, nil, traffic, nil)
		if !errors.Is(err, ErrCloudSyncChanged) || traffic.APIGet != 1 || len(needed) != 0 {
			t.Fatalf("attempted repair using inconsistent size: err=%v reads=%d uploads=%d", err, traffic.APIGet, len(needed))
		}
		damaged := bytes.Clone(data)
		damaged[len(damaged)/2] ^= 1
		if err := os.WriteFile(name, damaged, 0644); err != nil {
			t.Fatal(err)
		}
		if r.verifyStoredSyncObject(id, chunk, cloud.SyncObjectStat{Size: size, ETag: fmt.Sprintf("\"%x\"", md5.Sum(damaged))}).valid {
			t.Error("reused matching damaged bytes")
		}
		if err := os.WriteFile(name, data, 0644); err != nil {
			t.Fatal(err)
		}
	}
}

func TestSiYuanLargeSnapshotStats(t *testing.T) {
	root := t.TempDir()
	r := newAssetTestRepo(t, root, filepath.Join(root, "unused"), "writer", false)
	file := assetTestFile(t, r, "/seed.txt")
	ids := make([]string, 28178)
	for i := range ids {
		ids[i] = fmt.Sprintf("%040x", i)
	}
	ids[0], ids[len(ids)-1] = file.Chunks[0], file.ID
	known := map[string]any{}
	for _, id := range []string{file.Chunks[0], file.ID} {
		key, _ := objectKey(id)
		data, err := os.ReadFile(filepath.Join(r.Path, key))
		if err != nil {
			t.Fatal(err)
		}
		known[id] = map[string]any{"size": len(data), "md5": fmt.Sprintf("%x", md5.Sum(data))}
	}
	for _, mode := range []string{"complete", "incomplete last batch"} {
		t.Run(mode, func(t *testing.T) {
			var calls atomic.Int32
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
				calls.Add(1)
				var body struct {
					Chunks       []string
					IncludeStats bool
				}
				if req.Method != http.MethodPost || json.NewDecoder(http.MaxBytesReader(w, req.Body, 1<<20)).Decode(&body) != nil || !body.IncludeStats {
					w.WriteHeader(http.StatusRequestEntityTooLarge)
					return
				}
				stats := map[string]any{}
				missing := []string{}
				for _, id := range body.Chunks {
					if info := known[id]; info != nil {
						if mode == "complete" || id != file.ID {
							stats[id] = info
						}
						continue
					}
					missing = append(missing, id)
				}
				w.Header().Set("Content-Type", "application/json")
				_ = json.NewEncoder(w).Encode(map[string]any{"code": 0, "data": map[string]any{"chunks": missing, "stats": stats}})
			}))
			defer server.Close()
			r.cloud = cloud.NewSiYuan(&cloud.BaseCloud{Conf: &cloud.Conf{Server: server.URL, Endpoint: server.URL + "/", UserID: "test", Dir: "main"}})
			traffic := &TrafficStat{}
			options := syncUploadOptions{checkAll: true, verifiedChunks: map[string]int64{}}
			missing, err := r.missingSyncObjects(ids, ids[:14170], traffic, options, nil)
			if calls.Load() != 2 || traffic.APIGet != 2 {
				t.Fatalf("unexpected batch count: calls=%d counted=%d err=%v", calls.Load(), traffic.APIGet, err)
			}
			if mode != "complete" {
				if err == nil || len(missing) != 0 {
					t.Fatal("used a partial set of missing objects")
				}
				return
			}
			if err != nil || len(missing) != len(ids)-2 || missing[file.ID] || missing[file.Chunks[0]] || options.verifiedChunks[file.Chunks[0]] != file.Size {
				t.Fatalf("unexpected verification: missing=%d err=%v", len(missing), err)
			}
		})
	}
}

func TestSiYuanVerifiedObjectReuse(t *testing.T) {
	root := t.TempDir()
	r := newAssetTestRepo(t, root, filepath.Join(root, "unused"), "writer", false)
	file := assetTestFile(t, r, "/seed.txt")
	ids := []string{file.Chunks[0], file.ID}
	objects := map[string][]byte{}
	for _, id := range ids {
		key, _ := objectKey(id)
		data, err := os.ReadFile(filepath.Join(r.Path, key))
		if err != nil {
			t.Fatal(err)
		}
		objects[id] = data
	}
	for _, mode := range []string{"matching", "no digest", "damaged file", "damaged chunk", "missing", "listed but gone", "batch failed"} {
		t.Run(mode, func(t *testing.T) {
			var gets, batches atomic.Int32
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
				if strings.HasSuffix(req.URL.Path, "/getRepoUploadChunks") {
					batches.Add(1)
					if mode == "batch failed" {
						w.WriteHeader(http.StatusBadRequest)
						return
					}
					stats := map[string]any{}
					missing := []string{}
					for _, id := range ids {
						if mode == "missing" && id == ids[0] {
							missing = append(missing, id)
							continue
						}
						digest := fmt.Sprintf("%x", md5.Sum(objects[id]))
						if mode == "no digest" || mode == "listed but gone" || mode == "damaged file" && id == file.ID || mode == "damaged chunk" && id == ids[0] {
							digest = ""
						}
						stats[id] = map[string]any{"size": len(objects[id]), "md5": digest}
					}
					w.Header().Set("Content-Type", "application/json")
					_ = json.NewEncoder(w).Encode(map[string]any{"code": 0, "data": map[string]any{"stats": stats, "chunks": missing}})
					return
				}
				if req.Method != http.MethodGet || !strings.Contains(req.URL.Path, "/objects/") {
					t.Error("unexpected write")
					w.WriteHeader(400)
					return
				}
				gets.Add(1)
				if mode == "listed but gone" {
					w.WriteHeader(404)
					return
				}
				for _, id := range ids {
					key, _ := objectKey(id)
					if strings.HasSuffix(req.URL.Path, key) {
						data := bytes.Clone(objects[id])
						if mode == "damaged file" && id == file.ID || mode == "damaged chunk" && id == ids[0] {
							data[0] ^= 1
						}
						_, _ = w.Write(data)
						return
					}
				}
				t.Error("unexpected object")
			}))
			defer srv.Close()
			r.cloud = cloud.NewSiYuan(&cloud.BaseCloud{Conf: &cloud.Conf{Server: srv.URL, Endpoint: srv.URL + "/", UserID: "test", Dir: "main"}})
			stat := &TrafficStat{m: &sync.Mutex{}}
			missing, err := r.missingSyncObjects(ids, ids[:1], stat, syncUploadOptions{checkAll: true}, nil)
			if batches.Load() != 1 {
				t.Error("expected a single batch check")
			}
			switch mode {
			case "matching", "no digest", "missing":
				wantGets := int32(0)
				if mode == "no digest" {
					wantGets = 2
				}
				if err != nil || gets.Load() != wantGets || missing[ids[0]] != (mode == "missing") || missing[file.ID] {
					t.Fatalf("unexpected reuse: gets=%d missing=%d err=%v", gets.Load(), len(missing), err)
				}
			default:
				if err == nil || len(missing) > 0 {
					t.Error("accepted unverifiable immutable objects")
				}
			}
			if mode == "matching" || strings.HasPrefix(mode, "damaged") {
				if _, err := r.verifyExistingSyncObject(ids[0], nil); (err != nil) != (mode == "damaged chunk") {
					t.Errorf("chunk verification: %v", err)
				}
				if _, err := r.verifyExistingSyncObject(file.ID, file); (err != nil) != (mode == "damaged file") {
					t.Errorf("file verification: %v", err)
				}
			}
		})
	}
}

func TestSyncLocalObjectCreatedAfterProbe(t *testing.T) {
	base := t.TempDir()
	repo := newAssetTestRepo(t, base, filepath.Join(base, "cloud"), "writer", false)
	file := assetTestFile(t, repo, "/seed.txt")
	ids := []string{file.Chunks[0], file.ID}
	missing, err := repo.missingSyncObjects(ids, ids[:1], &TrafficStat{}, syncUploadOptions{}, nil)
	if err != nil || !missing[ids[0]] || !missing[ids[1]] {
		t.Fatalf("initial object check: %v %v", missing, err)
	}
	for _, id := range ids {
		expected := file
		if id != file.ID {
			expected = nil
		}
		key, err := objectKey(id)
		if err != nil {
			t.Fatal(err)
		}
		_, p, err := repo.store.objectAbsPath(id)
		if err != nil {
			t.Fatal(err)
		}
		encoded, err := os.ReadFile(p)
		if err != nil {
			t.Fatal(err)
		}
		damaged := bytes.Clone(encoded)
		damaged[0] ^= 1
		if _, err = repo.cloud.UploadBytes(key, damaged, false); err != nil {
			t.Fatal(err)
		}
		if _, err = repo.uploadEncodedObject(id, encoded, expected, &syncUploadReceipt{}); err == nil {
			t.Errorf("accepted a concurrent damaged object, file=%t", expected != nil)
		}
		if data, err := repo.cloud.DownloadObject(key); err != nil || !bytes.Equal(data, damaged) {
			t.Fatalf("concurrent object was overwritten: %v", err)
		}
		if _, err = repo.cloud.UploadBytes(key, encoded, true); err != nil {
			t.Fatal(err)
		}
		if n, err := repo.uploadEncodedObject(id, encoded, expected, &syncUploadReceipt{}); err != nil || n != 0 {
			t.Fatalf("could not reuse concurrent valid object: n=%d err=%v", n, err)
		}
	}
}

func TestSiYuanConfirmUploadBatches(t *testing.T) {
	for _, mode := range []string{"legacy", "new", "missing", "different size", "different digest", "incomplete", "cancel"} {
		t.Run(mode, func(t *testing.T) {
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			const digest = "abcdef0123456789abcdef0123456789"
			var calls atomic.Int32
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				var req struct {
					Chunks       []string
					IncludeStats bool
				}
				if !strings.HasSuffix(r.URL.Path, "/getRepoUploadChunks") || json.NewDecoder(r.Body).Decode(&req) != nil || !req.IncludeStats {
					t.Error("unexpected confirmation request")
					w.WriteHeader(400)
					return
				}
				n := calls.Add(1)
				if n == 1 && len(req.Chunks) != syncObjectBatchSize || n == 2 && len(req.Chunks) != 1 {
					t.Error("incorrect batch size")
					w.WriteHeader(400)
					return
				}
				w.Header().Set("Content-Type", "application/json")
				data := map[string]any{"chunks": []string{}}
				if n == 1 && mode == "cancel" {
					cancel()
				}
				if n == 2 && mode != "legacy" {
					id := req.Chunks[0]
					stat := map[string]any{"size": 8192, "md5": strings.ToUpper(digest)}
					switch mode {
					case "different size":
						stat["size"] = 8191
					case "different digest":
						stat["md5"] = strings.Repeat("b", 32)
					}
					switch mode {
					case "missing":
						data["chunks"] = []string{id}
					case "incomplete":
						data["stats"] = map[string]any{}
					default:
						data["stats"] = map[string]any{id: stat}
					}
				}
				_ = json.NewEncoder(w).Encode(map[string]any{"code": 0, "data": data})
			}))
			defer srv.Close()
			repo := &Repo{cloud: cloud.NewSiYuan(&cloud.BaseCloud{Conf: &cloud.Conf{Server: srv.URL, Endpoint: srv.URL + "/", Dir: "main", UserID: "test"}})}
			repo.checkoutHooks.Context = ctx
			traffic := &TrafficStat{}
			receipts := make([]syncUploadReceipt, syncObjectBatchSize+1)
			for i := range receipts {
				receipts[i] = syncUploadReceipt{id: fmt.Sprintf("%040x", i+1), size: 8192, tag: digest}
			}
			err := repo.confirmSyncUploads(receipts, traffic)
			if mode == "cancel" {
				if !errors.Is(err, context.Canceled) || calls.Load() != 1 || traffic.APIGet != 1 {
					t.Fatalf("ignored cancellation: %v requests=%d", err, calls.Load())
				}
				return
			}
			success := mode == "legacy" || mode == "new"
			if calls.Load() != 2 || traffic.APIGet != 2 || (err == nil) != success || !success && !errors.Is(err, cloud.ErrCloudCheckFailed) {
				t.Fatalf("confirmation: %v calls=%d APIGet=%d", err, calls.Load(), traffic.APIGet)
			}
		})
	}
}

func TestSyncUploadReceiptWithoutSize(t *testing.T) {
	root := t.TempDir()
	repo := newAssetTestRepo(t, root, filepath.Join(root, "cloud"), "publisher", false)
	file := assetTestFile(t, repo, "/seed.txt")
	var sent int64
	receipts := []syncUploadReceipt{{id: file.Chunks[0]}, {id: file.ID, file: file}}
	stats := map[string]cloud.SyncObjectStat{}
	for i := range receipts {
		key, err := objectKey(receipts[i].id)
		if err != nil {
			t.Fatal(err)
		}
		n, err := repo.cloud.UploadObject(key, false)
		if err != nil || n <= 0 {
			t.Fatalf("setup: %v", err)
		}
		receipts[i].size = n
		sent += n
		stats[receipts[i].id] = cloud.SyncObjectStat{}
	}
	traffic := &TrafficStat{}
	if err := repo.checkUploadReceipts(receipts, stats, traffic); err != nil || traffic.APIGet != 2 || traffic.DownloadBytes != sent {
		t.Fatalf("unconfirmed uploads: %v calls=%d read=%d", err, traffic.APIGet, traffic.DownloadBytes)
	}
	key, _ := objectKey(file.Chunks[0])
	if _, err := repo.cloud.UploadBytes(key, []byte("incomplete"), true); err != nil {
		t.Fatal(err)
	}
	if err := repo.checkUploadReceipts(receipts, stats, traffic); !errors.Is(err, cloud.ErrCloudCheckFailed) {
		t.Fatalf("bad object accepted: %v", err)
	}
}

func TestSyncUploadPreservesHiddenBackupAndLegacyObjects(t *testing.T) {
	for _, provider := range []string{"S3", "WebDAV"} {
		for _, fault := range []string{"legacy record", "backup chunk", "legacy race", "legacy fallback"} {
			if provider == "WebDAV" && strings.HasPrefix(fault, "legacy ") && fault != "legacy record" {
				continue
			}
			t.Run(provider+"/"+fault, func(t *testing.T) {
				var base http.Handler
				probe := http.MethodHead
				if provider == "S3" {
					base = &syncUploadS3{objects: map[string][]byte{}, puts: map[string]int{}}
				} else {
					base = &webdavserver.Handler{FileSystem: webdavserver.NewMemFS(), LockSystem: webdavserver.NewMemLS()}
					probe = "PROPFIND"
				}
				late := fault == "legacy race" || fault == "legacy fallback"
				if fault != "backup chunk" {
					probe = http.MethodGet
				}
				var hide atomic.Pointer[string]
				server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					target := hide.Load()
					if target != nil && strings.HasSuffix(strings.TrimSuffix(r.URL.Path, "/"), "/"+*target) {
						if late {
							if r.Method != http.MethodPut {
								writeSyncS3Error(w, http.StatusNotFound, "NoSuchKey")
								return
							}
							hide.Store(nil)
							if r.Header.Get("If-None-Match") != "*" {
								t.Error("missing create-only condition")
							}
							if fault == "legacy fallback" {
								writeSyncS3Error(w, http.StatusNotImplemented, "NotImplemented")
								return
							}
						} else if r.Method == probe && hide.CompareAndSwap(target, nil) {
							if provider == "S3" {
								writeSyncS3Error(w, http.StatusNotFound, "NoSuchKey")
							} else {
								http.NotFound(w, r)
							}
							return
						}
					}
					base.ServeHTTP(w, r)
				}))
				defer server.Close()
				root := t.TempDir()
				owner := newSyncUploadS3Repo(t, root, "a", server, false)
				writer := newSyncUploadS3Repo(t, root, "b", server, false)
				if provider == "WebDAV" {
					for _, repo := range []*Repo{owner, writer} {
						repo.cloud = cloud.NewWebDAV(&cloud.BaseCloud{Conf: &cloud.Conf{
							Dir: "main", RepoPath: repo.Path, AvailableSize: 1 << 30, WebDAV: &cloud.ConfWebDAV{ConcurrentReqs: 2},
						}}, gowebdav.NewClient(server.URL, "", ""))
					}
				}
				var key, head string
				if fault != "backup chunk" {
					const name = "/legacy.txt"
					old := useLegacySyncUploadFile(t, owner, indexSyncUploadFile(t, owner, name, "old content", 2))
					syncAssetTestRepo(t, owner)
					if err := os.Remove(owner.absPath(name)); err != nil {
						t.Fatal(err)
					}
					syncAssetTestRepo(t, owner)
					head = requireSyncBaseline(t, owner).ID
					current := useLegacySyncUploadFile(t, writer, indexSyncUploadFile(t, writer, name, "new content", 2))
					if current.ID != old.ID || equalFileContent(old, current) {
						t.Fatal("expected a conflicting legacy ID")
					}
					key, _ = objectKey(old.ID)
				} else {
					index, err := owner.Latest()
					if err != nil {
						t.Fatal(err)
					}
					if err = owner.AddTag(index.ID, "original"); err != nil {
						t.Fatal(err)
					}
					if _, _, _, err = owner.UploadTagIndex("original", index.ID, nil); err != nil {
						t.Fatal(err)
					}
					file := assetTestFile(t, owner, "/seed.txt")
					dir := t.TempDir()
					writer.cloud.GetConf().RepoPath = filepath.Join(dir, "repo")
					writer, err = NewRepoWithOptions(Options{
						DataPath: filepath.Join(dir, "data"), RepoPath: writer.cloud.GetConf().RepoPath,
						HistoryPath: filepath.Join(dir, "history"), TempPath: filepath.Join(dir, "temp"),
						AESKey: bytes.Repeat([]byte{1}, 32), Cloud: writer.cloud, DeviceID: "new",
					})
					if err != nil {
						t.Fatal(err)
					}
					current := indexSyncUploadFile(t, writer, "/other.txt", "seed", 3)
					if len(current.Chunks) != 1 || current.Chunks[0] != file.Chunks[0] || current.ID == file.ID {
						t.Fatal("expected a shared chunk only")
					}
					key, _ = objectKey(file.Chunks[0])
				}
				original, err := owner.cloud.DownloadObject(key)
				if err != nil {
					t.Fatal(err)
				}
				operations := []string{"manual"}
				if fault == "backup chunk" {
					operations = append(operations, "sync", "backup")
				}
				for _, operation := range operations {
					hide.Store(&key)
					switch operation {
					case "manual":
						_, err = writer.SyncUpload(nil)
					case "sync":
						_, _, err = writer.Sync(nil)
					case "backup":
						latest, e := writer.Latest()
						if e != nil {
							t.Fatal(e)
						}
						if e = writer.AddTag(latest.ID, "copy"); e != nil {
							t.Fatal(e)
						}
						_, _, _, err = writer.UploadTagIndex("copy", latest.ID, nil)
					}
					want := ErrCloudSyncChanged
					if fault == "backup chunk" {
						want = cloud.ErrDecryptFailed
					}
					after, readErr := owner.cloud.DownloadObject(key)
					current, headErr := owner.cloud.DownloadObject(cloudLatestRef)
					if hide.Load() != nil || !errors.Is(err, want) || readErr != nil || !bytes.Equal(original, after) || string(current) != head ||
						(head != "" && headErr != nil) || (head == "" && !errors.Is(headErr, cloud.ErrCloudObjectNotFound)) {
						t.Fatalf("%s: probed=%t error=%v changed=%t headChanged=%t", operation, hide.Load() == nil, err, !bytes.Equal(original, after), string(current) != head)
					}
				}
			})
		}
	}
}

type taggedSyncSourceCloud struct {
	cloud.Cloud
	tags    []*cloud.Ref
	items   map[string][]byte
	limit   int
	missing string
}

func (c *taggedSyncSourceCloud) GetTags() ([]*cloud.Ref, error) { return c.tags, nil }
func (c *taggedSyncSourceCloud) GetConcurrentReqs() int         { return c.limit }

func (c *taggedSyncSourceCloud) DownloadObject(key string) ([]byte, error) {
	if key != lockSyncKey {
		time.Sleep(time.Second)
	}
	if key == c.missing || c.items[key] == nil {
		return nil, cloud.ErrCloudObjectNotFound
	}
	return c.items[key], nil
}

func TestTaggedSyncSourcesReadInBatches(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := &taggedSyncSourceCloud{items: map[string][]byte{}}
		lease := cloudLockRecord{Time: time.Now().UnixMilli(), DeviceID: "tester", LeaseID: "local"}
		c.items[lockSyncKey], _ = json.Marshal(lease)
		repo := &Repo{cloud: c, store: &Store{}, cloudLease: &cloudSyncLease{record: lease}}
		enc, err := zstd.NewWriter(nil)
		if err != nil {
			t.Fatal(err)
		}
		defer enc.Close()

		// 12 个标签共用 8 个旧快照。每次读取索引消耗 1 秒虚拟时间，锁和标签本身不计时。
		var total int64
		for i := range 12 {
			id := fmt.Sprintf("%040x", 1+i%8)
			c.tags = append(c.tags, &cloud.Ref{ID: id})
			key := "indexes/" + id
			if c.items[key] != nil {
				continue
			}
			data, _ := json.Marshal(map[string]any{"id": id, "files": []string{strings.Repeat("a", 40)}, "count": 1})
			c.items[key] = enc.EncodeAll(data, nil)
			total += int64(len(c.items[key]))
		}
		for _, limit := range []int{8, 2, 1} {
			c.limit = limit
			stats := &TrafficStat{}
			start := time.Now()
			if err = repo.checkTaggedSyncSources("", false, stats, nil); err != nil {
				t.Fatal(err)
			}
			if elapsed := time.Since(start); elapsed != time.Second*time.Duration(8/min(4, limit)) || stats.APIGet != 9 || stats.DownloadBytes != total {
				t.Fatalf("limit %d: elapsed=%v gets=%d bytes=%d want %d", limit, elapsed, stats.APIGet, stats.DownloadBytes, total)
			}
		}
		c.limit = 8
		c.missing = "indexes/" + c.tags[1].ID
		if err = repo.checkTaggedSyncSources("", false, &TrafficStat{}, nil); !errors.Is(err, cloud.ErrCloudObjectNotFound) {
			t.Fatalf("missing index: %v", err)
		}
		c.missing = ""
		if err = repo.checkTaggedSyncSources("", true, &TrafficStat{}, nil); !errors.Is(err, cloud.ErrCloudCheckFailed) {
			t.Fatalf("unverified legacy key: %v", err)
		}
	})
}
