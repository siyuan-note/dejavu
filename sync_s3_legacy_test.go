package dejavu

import (
	"bytes"
	"crypto/md5"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/siyuan-note/dejavu/cloud"
	"github.com/siyuan-note/dejavu/entity"
	"github.com/siyuan-note/dejavu/util"
)

func seedS3LegacyFiles(t *testing.T, r *Repo, count int) []*entity.File {
	t.Helper()
	for i := range count {
		writeAssetTestFile(t, r, fmt.Sprintf("/doc%03d.txt", i), fmt.Sprintf("old%03d", i), 2)
	}
	index, err := r.Index("legacy", true, nil)
	if err != nil {
		t.Fatal(err)
	}
	snapshot := *index
	snapshot.ID = util.RandHash()
	snapshot.Files = append([]string(nil), index.Files...)
	var files []*entity.File
	for i, id := range index.Files {
		file, err := r.store.GetFile(id)
		if err != nil {
			t.Fatal(err)
		}
		if file.Path == "/seed.txt" {
			continue
		}
		old := *file
		old.ID = entity.NewFile(old.Path, old.Size, old.Updated).ID
		if err := r.store.PutFile(&old); err != nil {
			t.Fatal(err)
		}
		snapshot.Files[i] = old.ID
		files = append(files, &old)
	}
	if err := r.UpdateLatest(&snapshot); err != nil {
		t.Fatal(err)
	}
	return files
}

func TestUploadTagS3LegacyVerification(t *testing.T) {
	backend, a, _ := newSyncUploadS3Repos(t)
	files := seedS3LegacyFiles(t, a, 20)
	if _, err := a.SyncUpload(nil); err != nil {
		t.Fatal(err)
	}
	head := requireSyncBaseline(t, a)
	tag := func(name string) error {
		t.Helper()
		if err := a.AddTag(head.ID, name); err != nil {
			t.Fatal(err)
		}
		_, _, _, err := a.UploadTagIndex(name, head.ID, nil)
		return err
	}
	counts := func() (int, int) {
		backend.mu.Lock()
		defer backend.mu.Unlock()
		return backend.objectChecks, backend.objectReads
	}
	before, reads := counts()
	if err := tag("fast"); err != nil {
		t.Fatal(err)
	}
	if checks, got := counts(); checks-before != 1 || got != reads {
		t.Fatalf("checks=%d GET=%d", checks-before, got-reads)
	}
	key, _ := objectKey(files[0].ID)
	backend.mu.Lock()
	delete(backend.objects, "repo/"+key)
	backend.mu.Unlock()
	if err := tag("repair"); err != nil {
		t.Fatal(err)
	}
	if _, got := counts(); got-reads != 1 {
		t.Fatalf("missing file GET=%d", got-reads)
	}
	changed := *files[0]
	changed.Chunks = files[1].Chunks
	data := encodeS3LegacyFile(t, a, &changed)
	backend.mu.Lock()
	backend.objects["repo/"+key] = data
	backend.mu.Unlock()
	if err := tag("conflict"); !errors.Is(err, ErrCloudHistoryMismatch) {
		t.Fatalf("accepted changed file: %v", err)
	}
	backend.mu.Lock()
	defer backend.mu.Unlock()
	if len(backend.objects["repo/refs/tags/conflict"]) != 0 {
		t.Fatal("published conflicting tag")
	}
}

func TestSyncLegacyS3ManualRoundTrip(t *testing.T) {
	backend, a, b := newSyncUploadS3Repos(t)
	const count = 20
	files := seedS3LegacyFiles(t, a, count)
	seedS3LegacyFiles(t, b, count)
	reads := func() int {
		backend.mu.Lock()
		defer backend.mu.Unlock()
		return backend.objectReads
	}
	upload := func() *entity.Index {
		t.Helper()
		if _, err := a.SyncUpload(nil); err != nil {
			t.Fatal(err)
		}
		head, err := a.cloud.GetIndex(requireSyncBaseline(t, a).ID)
		if err != nil || len(head.LegacyObjectsMAC) != sha256.Size {
			t.Fatalf("missing proof on S3 snapshot %v: %v", head, err)
		}
		return head
	}
	upload()
	if err := a.ConfigureSyncSource("s3"); err != nil {
		t.Fatal(err)
	}
	indexSyncUploadFile(t, a, "/change.txt", "one new file", 4)
	before := reads()
	head := upload()
	backend.mu.Lock()
	checks := backend.objectChecks
	backend.mu.Unlock()
	upload()
	backend.mu.Lock()
	queries := backend.objectChecks - checks
	backend.mu.Unlock()
	if queries != 1 {
		t.Fatalf("expected one fresh listing for legacy files and their objects, got %d checks", queries)
	}
	if n := reads() - before; n != 0 {
		t.Fatalf("manual upload reread %d objects", n)
	}
	if err := b.ConfigureSyncSource("s3"); err != nil {
		t.Fatal(err)
	}
	if _, _, err := b.SyncDownload(nil); err != nil {
		t.Fatal(err)
	}
	// 只下载新文件记录和新分块。已有文件的内容相同，但两台设备的本地密文不同。
	if n := reads() - before; n != 2 {
		t.Fatalf("download read %d objects", n)
	}
	requireSyncText(t, b, "/change.txt", "one new file")
	requireSyncText(t, b, "/doc000.txt", "old000")

	// 自动同步复用本来源已核验的旧版本时，仍应为新快照生成可由其他设备独立核对的摘要。
	indexSyncUploadFile(t, a, "/change.txt", "next edit", 5)
	before = reads()
	if _, _, err := a.Sync(nil); err != nil {
		t.Fatal(err)
	}
	next, err := a.cloud.GetIndex(requireSyncBaseline(t, a).ID)
	if err != nil || next.ID == head.ID || len(next.LegacyObjectsMAC) != sha256.Size || reads() != before {
		t.Fatalf("lost proof or reread old records after automatic sync: %v %v", next, err)
	}
	head = next

	// 同一轮补写不能重复 GET 已经确认缺失的记录。
	record, _ := objectKey(files[0].ID)
	backend.mu.Lock()
	delete(backend.objects, "repo/"+record)
	backend.mu.Unlock()
	upload()
	if n := reads() - before; n != 1 {
		t.Fatalf("missing legacy file read %d times", n)
	}

	// 摘要和续传记录不能替代分块验证，也不能容许同一旧 ID 被其他内容替换。
	chunk, _ := objectKey(files[0].Chunks[0])
	backend.mu.Lock()
	delete(backend.objects, "repo/"+chunk)
	backend.mu.Unlock()
	upload()
	backend.mu.Lock()
	repaired := len(backend.objects["repo/"+chunk]) > 0
	backend.mu.Unlock()
	if !repaired {
		t.Fatal("missing chunk not repaired")
	}
	// 预取版本变化后仍要核验正文。补写后的回执不能复用补写前的版本。
	backend.mu.Lock()
	original := bytes.Clone(backend.objects["repo/"+chunk])
	backend.objects["repo/"+chunk][0] ^= 1
	backend.mu.Unlock()
	upload()
	backend.mu.Lock()
	repaired = bytes.Equal(backend.objects["repo/"+chunk], original)
	backend.mu.Unlock()
	if !repaired {
		t.Fatal("changed chunk not repaired")
	}
	changed := *files[0]
	changed.Chunks = files[1].Chunks
	key, _ := objectKey(changed.ID)
	data := encodeS3LegacyFile(t, a, &changed)
	backend.mu.Lock()
	backend.objects["repo/"+key] = data
	backend.mu.Unlock()
	if _, err := a.SyncUpload(nil); !errors.Is(err, ErrCloudHistoryMismatch) {
		t.Fatalf("accepted divergent record: %v", err)
	}
	if requireSyncBaseline(t, a).ID != head.ID {
		t.Fatal("advanced baseline after failed verification")
	}
}

func encodeS3LegacyFile(t *testing.T, r *Repo, file *entity.File) []byte {
	t.Helper()
	raw, err := json.Marshal(file)
	if err != nil {
		t.Fatal(err)
	}
	data, err := r.store.encodeData(raw)
	if err != nil {
		t.Fatal(err)
	}
	return data
}

func TestSyncLegacyS3MillisecondPrecision(t *testing.T) {
	for _, tc := range []struct{ manual, proof bool }{{true, false}, {false, false}, {true, true}, {false, true}} {
		t.Run(fmt.Sprintf("manual=%t/proof=%t", tc.manual, tc.proof), func(t *testing.T) {
			backend, writer, reader := newSyncUploadS3Repos(t)
			old := useLegacySyncUploadFile(t, writer, indexSyncUploadFile(t, writer, "/doc.txt", "same content", 2))
			if _, err := writer.SyncUpload(nil); err != nil {
				t.Fatal(err)
			}
			// 云端文件和本机内容完全相同，同一个旧 ID 的时间只差 123 毫秒。分别覆盖有无版本摘要的快照。
			cloudFile := *old
			cloudFile.Updated += 123
			head := *requireSyncBaseline(t, writer)
			head.FileVersionsMAC, head.LegacyObjectsMAC = nil, nil
			if tc.proof {
				all, err := writer.syncIndexFiles(&head)
				if err != nil {
					t.Fatal(err)
				}
				for i, file := range all {
					if file.ID == old.ID {
						all[i] = &cloudFile
					}
				}
				head.FileVersionsMAC = writer.fileVersionsMAC(head.ID, all)
			}
			raw, err := json.Marshal(&head)
			if err != nil {
				t.Fatal(err)
			}
			key, _ := objectKey(old.ID)
			encoded := encodeS3LegacyFile(t, writer, &cloudFile)
			backend.mu.Lock()
			backend.objects["repo/indexes/"+head.ID] = writer.store.compressEncoder.EncodeAll(raw, nil)
			backend.objects["repo/"+key] = encoded
			backend.mu.Unlock()
			indexSyncUploadFile(t, writer, "/added.txt", "new", 5)
			if tc.manual {
				_, err = writer.SyncUpload(nil)
			} else {
				_, _, err = writer.Sync(nil)
			}
			if err != nil {
				t.Fatal(err)
			}
			stored, err := writer.readLegacySyncFile(old.ID)
			if err != nil || stored == nil || stored.ContentID() != cloudFile.ContentID() {
				t.Fatalf("overwrote historical record: %v %v", stored, err)
			}
			if _, _, err = reader.SyncDownload(nil); err != nil {
				t.Fatal(err)
			}
			requireSyncText(t, reader, "/doc.txt", "same content")
			requireSyncText(t, reader, "/added.txt", "new")
		})
	}
}

func TestSyncLegacyS3DeferredManual(t *testing.T) {
	backend := &syncUploadS3{objects: map[string][]byte{}, puts: map[string]int{}}
	server := httptest.NewServer(backend)
	defer server.Close()
	root := t.TempDir()
	writer := newSyncUploadS3Repo(t, root, "writer", server, false)
	reader := newSyncUploadS3Repo(t, root, "reader", server, true)
	const p = "/assets/legacy.txt"
	old := useLegacySyncUploadFile(t, writer, indexSyncUploadFile(t, writer, p, "same", 10))
	if _, err := writer.SyncUpload(nil); err != nil {
		t.Fatal(err)
	}
	syncAssetTestRepo(t, reader)
	indexSyncUploadFile(t, reader, "/new.txt", "new", 12)
	// 旧客户端写回内容相同、毫秒不同的记录。单向上传保留本地时间，只更换 ID。
	remote := *old
	remote.Updated += 123
	head := *requireSyncBaseline(t, writer)
	head.FileVersionsMAC, head.LegacyObjectsMAC = nil, nil
	raw, err := json.Marshal(&head)
	if err != nil {
		t.Fatal(err)
	}
	key, _ := objectKey(old.ID)
	encoded := encodeS3LegacyFile(t, writer, &remote)
	backend.mu.Lock()
	backend.objects["repo/indexes/"+head.ID] = writer.store.compressEncoder.EncodeAll(raw, nil)
	backend.objects["repo/"+key] = encoded
	backend.mu.Unlock()
	if _, err = reader.SyncUpload(nil); err != nil {
		t.Fatal(err)
	}
	published := assetTestFile(t, reader, p)
	deferred, err := reader.DeferredAssets()
	if err != nil || published.ID != old.ContentID() || len(deferred) != 1 || !sameAssetVersion(deferred[0], published) {
		t.Fatalf("deferred asset did not follow promoted ID: %v %v %v", err, deferred, published)
	}
	if _, err = reader.Index("check", true, nil); err != nil {
		t.Fatal(err)
	}
	if _, err = reader.EnsureAsset(p, nil); err != nil {
		t.Fatal(err)
	}
	requireSyncText(t, reader, p, "same")
}

func TestSyncLegacyS3RestoreMilliseconds(t *testing.T) {
	b := &syncUploadS3{objects: map[string][]byte{}, puts: map[string]int{}}
	server := httptest.NewServer(b)
	defer server.Close()
	root := t.TempDir()
	writer := newSyncUploadS3Repo(t, root, "writer", server, false)
	writeAssetTestFile(t, writer, "/doc.txt", "same", 2)
	stamp := time.UnixMilli(1700000002123)
	if err := os.Chtimes(writer.absPath("/doc.txt"), stamp, stamp); err != nil {
		t.Fatal(err)
	}
	if _, err := writer.Index("original", true, nil); err != nil {
		t.Fatal(err)
	}
	original := useLegacySyncUploadFile(t, writer, assetTestFile(t, writer, "/doc.txt"))
	if _, err := writer.SyncUpload(nil); err != nil {
		t.Fatal(err)
	}
	head := requireSyncBaseline(t, writer)
	for _, mode := range []string{"download", "backup"} {
		t.Run(mode, func(t *testing.T) {
			reader := newSyncUploadS3Repo(t, root, mode, server, false)
			local := useLegacySyncUploadFile(t, reader, indexSyncUploadFile(t, reader, "/doc.txt", "same", 2))
			if original.ID != local.ID || original.Updated-local.Updated != 123 {
				t.Fatal("expected millisecond collision")
			}
			if mode == "download" {
				if _, err := reader.PreviewSyncSource(head, nil); err != nil {
					t.Fatal(err)
				}
				if _, _, err := reader.SyncDownload(nil); err != nil {
					t.Fatal(err)
				}
			} else {
				if _, _, _, err := reader.DownloadTagIndex("copy", head.ID, nil); err != nil {
					t.Fatal(err)
				}
				stored, err := reader.store.getIndex(head.ID, false)
				if err != nil {
					t.Fatal(err)
				}
				files, err := reader.syncIndexFiles(stored)
				if err != nil || len(stored.FileVersionsMAC) == 0 || reader.checkFileVersions(stored, files, nil) != nil {
					t.Fatalf("invalid local snapshot: %v", err)
				}
				if _, _, err = reader.Checkout(head.ID, nil); err != nil {
					t.Fatal(err)
				}
				if _, _, _, err = reader.UploadTagIndex("copy", head.ID, nil); err != nil {
					t.Fatal(err)
				}
			}
			requireSyncText(t, reader, "/doc.txt", "same")
			record, err := reader.store.readFile(local.ID)
			if err != nil || record.Updated != local.Updated {
				t.Fatalf("modified local history: %v %v", record, err)
			}
		})
	}
}

func TestSyncLegacyS3ConflictingListings(t *testing.T) {
	for _, mode := range []string{"missing", "two-lists", "opaque-page"} {
		t.Run(mode, func(t *testing.T) {
			b := &syncUploadS3{objects: map[string][]byte{}, puts: map[string]int{}}
			var active atomic.Bool
			var reads, lists atomic.Int32
			var object string
			var stale, current []byte
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
				if active.Load() {
					if req.URL.Query().Get("prefix") == "repo/objects/" && lists.Add(1) == 1 {
						switch mode {
						case "two-lists":
							// 第一份列表命中本机旧版本，随后核对分块时同一个键返回了不同版本。
							b.mu.Lock()
							b.objects[object] = stale
							b.mu.Unlock()
							b.ServeHTTP(w, req)
							b.mu.Lock()
							b.objects[object] = current
							b.mu.Unlock()
							return
						case "opaque-page":
							w.Header().Set("Content-Type", "application/xml")
							fmt.Fprintf(w, `<ListBucketResult><IsTruncated>true</IsTruncated><Contents><Key>%s</Key><Size>%d</Size><ETag>"current"</ETag></Contents></ListBucketResult>`, object, len(current))
							return
						}
					}
					if req.URL.Path == "/bucket/"+object {
						switch mode {
						case "missing":
							// 兼容服务短暂误报缺失，同时静默忽略创建条件。
							if req.Method == http.MethodHead || req.Method == http.MethodGet && reads.Add(1) == 1 {
								writeSyncS3Error(w, http.StatusNotFound, "NoSuchKey")
								return
							}
							req.Header.Del("If-None-Match")
						case "opaque-page":
							if req.Method == http.MethodGet {
								w.Header().Set("ETag", `"old"`)
								_, _ = w.Write(stale)
								return
							}
						}
					}
				}
				b.ServeHTTP(w, req)
			}))
			defer server.Close()
			writer := newSyncUploadS3Repo(t, t.TempDir(), "writer", server, false)
			n := 20
			if mode == "missing" {
				n = 2
			}
			files := seedS3LegacyFiles(t, writer, n)
			if _, err := writer.SyncUpload(nil); err != nil {
				t.Fatal(err)
			}
			old := *requireSyncBaseline(t, writer)
			old.LegacyObjectsMAC, old.FileVersionsMAC = nil, nil
			raw, err := json.Marshal(old)
			if err != nil {
				t.Fatal(err)
			}
			key, _ := objectKey(files[0].ID)
			object = "repo/" + key
			changed := *files[0]
			changed.Chunks = files[1].Chunks
			current = encodeS3LegacyFile(t, writer, &changed)
			b.mu.Lock()
			stale = b.objects[object]
			b.objects[object] = current
			b.objects["repo/indexes/"+old.ID] = writer.store.compressEncoder.EncodeAll(raw, nil)
			b.mu.Unlock()
			if mode != "missing" {
				indexSyncUploadFile(t, writer, "/added.txt", "one", 5)
			}
			active.Store(true)
			_, err = writer.SyncUpload(nil)
			active.Store(false)
			if !errors.Is(err, ErrCloudSyncChanged) && !errors.Is(err, ErrCloudHistoryMismatch) {
				t.Fatalf("unexpected upload: %v", err)
			}
			b.mu.Lock()
			defer b.mu.Unlock()
			if !bytes.Equal(current, b.objects[object]) || string(b.objects["repo/refs/latest"]) != old.ID {
				t.Fatal("changed old record or published conflicting snapshot")
			}
		})
	}
}

func TestSyncLegacyS3Providers(t *testing.T) {
	const count = 16
	_, r, _ := newSyncUploadS3Repos(t)
	files := seedS3LegacyFiles(t, r, count)
	head := &entity.Index{ID: util.RandHash()}
	head.FileVersionsMAC = r.fileVersionsMAC(head.ID, files)
	objects := map[string][]byte{}
	verified := map[string]syncObjectVersion{}
	for _, file := range files {
		key, _ := objectKey(file.ID)
		data := encodeS3LegacyFile(t, r, file)
		objects["repo/"+key] = data
		tag := fmt.Sprintf("\"%x\"", md5.Sum(data))
		verified[file.ID] = r.syncVersion(file.ContentID(), downloadedObject{encoded: data, etag: tag})
	}
	proof := r.legacyObjectsMAC(head, files, verified, nil)
	if len(proof) != sha256.Size {
		t.Fatal("no proof for verified MD5 objects")
	}
	for _, mode := range []string{"md5", "hex-case", "weak", "multipart", "opaque", "opaque-distinct", "opaque-short", "unquoted", "absent", "constant", "partial", "gap", "denied", "old", "mismatch", "changed"} {
		t.Run(mode, func(t *testing.T) {
			if err := r.ConfigureSyncSource(mode); err != nil {
				t.Fatal(err)
			}
			var fixed atomic.Bool
			tag := func(data []byte) string {
				if fixed.Load() {
					return "\"revision-" + verified[files[0].ID].ETag[1:]
				}
				sum := fmt.Sprintf("%x", md5.Sum(data))
				switch mode {
				case "weak":
					return "W/\"" + sum + "\""
				case "multipart":
					return "\"" + sum + "-2\""
				case "opaque":
					return "\"revision\""
				case "opaque-distinct", "opaque-short":
					return "\"revision-" + sum + "\""
				case "unquoted":
					return sum
				case "absent":
					return ""
				case "constant":
					return "\"" + strings.Repeat("0", 32) + "\""
				default:
					return "\"" + sum + "\""
				}
			}
			var gets, heads atomic.Int32
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
				if prefix := req.URL.Query().Get("prefix"); prefix != "" {
					if mode == "denied" {
						writeSyncS3Error(w, http.StatusForbidden, "AccessDenied")
						return
					}
					w.Header().Set("Content-Type", "application/xml")
					fmt.Fprint(w, "<ListBucketResult><IsTruncated>false</IsTruncated>")
					listed := 0
					for key, data := range objects {
						etag := tag(data)
						if mode == "hex-case" {
							etag = strings.ToUpper(etag)
						}
						if fixed.Load() && mode == "opaque-short" {
							first, _ := objectKey(files[0].ID)
							if key != "repo/"+first {
								continue
							}
						}
						if mode == "changed" {
							etag = "\"" + strings.Repeat("e", 32) + "\""
						}
						fmt.Fprintf(w, "<Contents><Key>%s</Key><Size>%d</Size><ETag>%s</ETag></Contents>", key, len(data), etag)
						listed++
						if mode == "gap" && listed == count-1 {
							break
						}
						if mode == "partial" {
							break
						}
					}
					fmt.Fprint(w, "</ListBucketResult>")
					return
				}
				if req.Method == http.MethodHead {
					heads.Add(1)
				} else {
					gets.Add(1)
				}
				data := objects[strings.TrimPrefix(req.URL.Path, "/bucket/")]
				w.Header().Set("ETag", tag(data))
				w.Header().Set("Content-Length", fmt.Sprint(len(data)))
				_, _ = w.Write(data)
			}))
			defer server.Close()
			r.cloud = cloud.NewS3(&cloud.BaseCloud{Conf: &cloud.Conf{S3: &cloud.ConfS3{Endpoint: server.URL, Region: "us-east-1", Bucket: "bucket", PathStyle: true, AccessKey: "test", SecretKey: "test", Timeout: 5}}}, server.Client())
			index := *head
			index.LegacyObjectsMAC = proof
			if mode == "old" {
				index.LegacyObjectsMAC = nil
			} else if mode == "mismatch" {
				index.LegacyObjectsMAC = make([]byte, sha256.Size)
			}
			stat := &TrafficStat{s3Legacy: &s3LegacyVerification{manual: true}}
			err := r.verifyLegacySyncFiles(files, nil, stat, nil, nil, &index, nil)
			if mode == "changed" {
				if !errors.Is(err, ErrCloudSyncChanged) {
					t.Fatalf("accepted changed GET tag: %v", err)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			want := int32(count)
			var wantHeads int32
			if mode == "md5" || mode == "gap" {
				want = 0
			}
			if mode == "gap" {
				wantHeads = 1
			}
			if gets.Load() != want || heads.Load() != wantHeads || stat.APIGet != int(want+wantHeads)+1 || (want > 0 && stat.DownloadBytes == 0) {
				t.Fatalf("GET=%d HEAD=%d traffic=%+v", gets.Load(), heads.Load(), stat)
			}
			switch mode {
			case "weak", "multipart", "opaque", "opaque-distinct", "opaque-short", "unquoted", "absent", "constant":
				if len(r.legacyObjectsMAC(&index, files, stat.s3Legacy.versions, nil)) != 0 {
					t.Fatal("published an unverified version")
				}
				gets.Store(0)
				again := &TrafficStat{s3Legacy: &s3LegacyVerification{manual: true}}
				if err = r.verifyLegacySyncFiles(files, nil, again, nil, nil, &index, nil); err != nil {
					t.Fatal(err)
				}
				reusable := mode == "multipart" || mode == "opaque-distinct" || mode == "opaque-short"
				if reusable && gets.Load() != 0 || !reusable && gets.Load() != count {
					t.Fatalf("repeated manual verification: GET=%d", gets.Load())
				}
				// 旧客户端发布新快照。分段和不透明强版本可以按来源复验，弱标记、固定值不能复用。
				gets.Store(0)
				next := &entity.Index{ID: util.RandHash()}
				stats := &TrafficStat{}
				if err = r.verifyLegacySyncFiles(files, nil, stats, nil, nil, next, nil); err != nil {
					t.Fatal(err)
				}
				if reusable {
					if gets.Load() != 0 || stats.APIGet != 1 {
						t.Fatalf("reread unchanged versions: GET=%d requests=%d", gets.Load(), stats.APIGet)
					}
					if mode == "opaque-distinct" || mode == "opaque-short" {
						fixed.Store(true)
						next.ID = util.RandHash()
						if err = r.verifyLegacySyncFiles(files, nil, stats, nil, nil, next, nil); err != nil || gets.Load() != count {
							t.Fatalf("reused a newly constant tag: GET=%d err=%v", gets.Load(), err)
						}
					}
				} else if gets.Load() != count {
					t.Fatalf("reused unreliable versions: GET=%d", gets.Load())
				}
			}
		})
	}
}
