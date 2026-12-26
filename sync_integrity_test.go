package dejavu

import (
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/siyuan-note/dejavu/cloud"
	"github.com/siyuan-note/dejavu/entity"
	"github.com/siyuan-note/dejavu/util"
	"github.com/vmihailenco/msgpack/v5"
)

func TestConfirmCloudSyncRefRequiresConsistentRead(t *testing.T) {
	ref := cloudSyncRef{id: util.Hash([]byte("head")), exists: true, etag: `"head"`}
	other := util.Hash([]byte("other"))
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("If-None-Match") != ref.etag || r.Header.Get("Cache-Control") != "no-cache" {
			t.Error("reference was not revalidated")
		}
		_, _ = fmt.Fprint(w, other)
	}))
	defer srv.Close()
	repo := &Repo{cloud: cloud.NewSiYuan(&cloud.BaseCloud{Conf: &cloud.Conf{Endpoint: srv.URL + "/"}})}
	for _, etag := range []string{`"other"`, ""} {
		sequence := cloudSyncSequence{id: other, listedLatest: true, latestETag: etag}
		if err := repo.confirmCloudSyncRef(ref, sequence); !errors.Is(err, ErrCloudSyncChanged) {
			t.Fatalf("accepted inconsistent reference with listed ETag %q: %v", etag, err)
		}
	}
}

func TestSiYuanSyncChecksOnlySharedChunks(t *testing.T) {
	present, lost, added, file := util.Hash([]byte("present")), util.Hash([]byte("lost")), util.Hash([]byte("added")), util.Hash([]byte("file"))
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var request struct {
			Chunks []string `json:"chunks"`
		}
		if err := json.NewDecoder(r.Body).Decode(&request); err != nil || len(request.Chunks) != 2 || request.Chunks[0] != present || request.Chunks[1] != lost {
			t.Errorf("unexpected object check: %+v, %v", request, err)
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = fmt.Fprintf(w, `{"code":0,"data":{"chunks":[%q]}}`, lost)
	}))
	defer srv.Close()
	repo := &Repo{cloud: cloud.NewSiYuan(&cloud.BaseCloud{Conf: &cloud.Conf{Server: srv.URL}})}
	options := syncUploadOptions{cloudFiles: []*entity.File{{Chunks: []string{present, present, lost}}}}
	traffic := &TrafficStat{}
	missing, err := repo.missingSyncObjects([]string{present, lost, added, file}, []string{present, lost, added}, traffic, options, nil)
	if err != nil || len(missing) != 3 || !missing[lost] || !missing[added] || !missing[file] || traffic.APIGet != 1 {
		t.Fatalf("missing=%v, requests=%d, err=%v", missing, traffic.APIGet, err)
	}
	if _, err := repo.missingSyncObjects([]string{added, file}, []string{added}, traffic, options, nil); err != nil || traffic.APIGet != 1 {
		t.Fatalf("ordinary upload queried the server: %v", err)
	}
}

func TestSyncCheckoutRejectsMisplacedChunk(t *testing.T) {
	root := t.TempDir()
	r := newAssetTestRepo(t, root, filepath.Join(root, "cloud"), "receiver", false)
	file := assetTestFile(t, r, "/seed.txt")
	chunk := &entity.Chunk{ID: util.Hash([]byte("next")), Data: []byte("oops")}
	if err := r.store.PutChunk(chunk); err != nil {
		t.Fatal(err)
	}
	next := *file
	next.Chunks = []string{chunk.ID}
	next.ID = next.ContentID()
	if err := r.checkoutFile(&next, r.DataPath, 1, 1, nil, file); err == nil {
		t.Error("checkout accepted a different cached chunk")
	}
	requireSyncText(t, r, file.Path, "seed")
	next = *file
	next.Size++
	next.ID = next.ContentID()
	if err := r.checkoutFile(&next, r.DataPath, 1, 1, nil, file); err == nil {
		t.Error("checkout accepted an inconsistent size")
	}
	requireSyncText(t, r, file.Path, "seed")
}

func TestFullLatestRejectsInconsistentFileList(t *testing.T) {
	root := t.TempDir()
	r := newAssetTestRepo(t, root, filepath.Join(root, "cloud"), "writer", false)
	original := assetTestFile(t, r, "/seed.txt")
	index, err := r.Latest()
	if err != nil {
		t.Fatal(err)
	}
	other := *original
	other.Updated += 1000
	other.ID = other.ContentID()
	mismatched := *original
	mismatched.Chunks = []string{util.Hash([]byte("other chunk"))}
	for _, files := range [][]*entity.File{nil, {&other}, {original, original}, {nil}, {&mismatched}} {
		data, err := msgpack.Marshal(&FullIndex{ID: index.ID, Files: files})
		if err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(r.Path, "full-latest.json"), data, 0644); err != nil {
			t.Fatal(err)
		}
		if full := r.getFullLatest(index); full != nil {
			t.Fatal("accepted a different cached file list")
		}
	}
	if next, err := r.Index("unchanged", true, nil); err != nil || next.ID != index.ID {
		t.Fatalf("cache fallback changed the snapshot: %+v, %v", next, err)
	}
}

func BenchmarkSyncCollectChunks(b *testing.B) {
	repo := &Repo{}
	files := make([]*entity.File, 50000)
	for i := range files {
		files[i] = &entity.File{Chunks: []string{util.Hash([]byte(strconv.Itoa(i))), "shared"}}
	}
	b.ReportAllocs()
	for b.Loop() {
		if len(repo.getChunks(files)) != len(files)+1 {
			b.Fatal("lost distinct chunks")
		}
	}
}

func TestSyncRechecksSharedChunksBeforePublishing(t *testing.T) {
	for _, onDemand := range []bool{false, true} {
		name := "full"
		if onDemand {
			name = "on demand"
		}
		t.Run(name, func(t *testing.T) {
			backend, writer, reader := newSyncUploadS3Repos(t)
			if onDemand {
				if err := writer.ConfigureAssetDownloads(true, filepath.Join(filepath.Dir(writer.Path), "conf", "assets"), "test-scope"); err != nil {
					t.Fatal(err)
				}
			}
			const data = "shared bytes"
			original := indexSyncUploadFile(t, writer, "/assets/original.bin", data, 2)
			syncAssetTestRepo(t, writer)
			key, err := objectKey(original.Chunks[0])
			if err != nil {
				t.Fatal(err)
			}
			backend.mu.Lock()
			delete(backend.objects, "repo/"+key)
			clear(backend.puts)
			backend.mu.Unlock()
			copyFile := indexSyncUploadFile(t, writer, "/copy.txt", data, 3)
			syncAssetTestRepo(t, writer)
			backend.requireUploads(t, copyFile, 1, 1)
			syncAssetTestRepo(t, reader)
			requireSyncText(t, reader, original.Path, data)
			requireSyncText(t, reader, copyFile.Path, data)
		})
	}
}

func TestSyncRejectsInconsistentReusedChunkSize(t *testing.T) {
	backend, writer, _ := newSyncUploadS3Repos(t)
	syncAssetTestRepo(t, writer)
	base := requireSyncBaseline(t, writer)
	// 文件记录和快照都声明相同的错误大小，但分块已由另一份文件完整上传。
	copy := *assetTestFile(t, writer, "/seed.txt")
	copy.Path = "/copy.txt"
	copy.Size++
	copy.ID = copy.ContentID()
	if err := writer.store.PutFile(&copy); err != nil {
		t.Fatal(err)
	}
	index := *base
	index.ID = util.RandHash()
	index.Files = append(slices.Clone(base.Files), copy.ID)
	index.Count++
	index.Size += copy.Size
	if err := writer.UpdateLatest(&index); err != nil {
		t.Fatal(err)
	}
	_, err := writer.SyncUpload(nil)
	if err == nil {
		t.Error("published a file whose chunks cannot restore its declared size")
	}
	backend.mu.Lock()
	defer backend.mu.Unlock()
	key, _ := objectKey(copy.ID)
	if _, ok := backend.objects["repo/"+key]; ok || string(backend.objects["repo/refs/latest"]) != base.ID {
		t.Error("wrote a broken file or advanced the cloud reference")
	}
}

func TestSyncRejectsReplacedUploadObjects(t *testing.T) {
	for _, kind := range []string{"chunk", "file"} {
		t.Run(kind, func(t *testing.T) {
			backend, writer, _ := newSyncUploadS3Repos(t)
			writer.assetDownloads = nil
			syncAssetTestRepo(t, writer)
			base := requireSyncBaseline(t, writer)
			file := indexSyncUploadFile(t, writer, "/edit.txt", "edit", 2)
			id, data := file.Chunks[0], []byte("oops")
			if kind == "file" {
				id = file.ID
				other := *file
				other.Path = "/wrong.txt"
				data, _ = json.Marshal(other)
			}
			raw, err := writer.store.encodeData(data)
			if err != nil {
				t.Fatal(err)
			}
			_, p := writer.store.AbsPath(id)
			if err = os.WriteFile(p, raw, 0644); err != nil {
				t.Fatal(err)
			}
			if _, err = writer.SyncUpload(nil); err == nil {
				t.Error("published a replaced object")
			}
			key, _ := objectKey(id)
			backend.mu.Lock()
			defer backend.mu.Unlock()
			if _, ok := backend.objects["repo/"+key]; ok || string(backend.objects["repo/refs/latest"]) != base.ID {
				t.Error("uploaded invalid bytes or advanced the cloud reference")
			}
		})
	}
}

func TestRepairCloudObjectsKeepsAmbiguousLegacyFilesPending(t *testing.T) {
	root := t.TempDir()
	a := newAssetTestRepo(t, root, filepath.Join(root, "cloud"), "checked", false)
	b := newAssetTestRepo(t, root, filepath.Join(root, "cloud"), "repairing", false)
	remote := useLegacySyncUploadFile(t, a, indexSyncUploadFile(t, a, "/missing.txt", "remote", 2))
	local := useLegacySyncUploadFile(t, b, indexSyncUploadFile(t, b, "/missing.txt", "edited", 2))
	if remote.ID != local.ID || equalFileContent(remote, local) {
		t.Fatal("expected different contents with identical legacy IDs")
	}
	key, _ := objectKey(remote.ID)
	name := strings.TrimPrefix(key, "objects/")
	pending := map[string]bool{name: true}
	traffic := &TrafficStat{m: &sync.Mutex{}}
	chunkKey, _ := objectKey(local.Chunks[0])
	chunkName := strings.TrimPrefix(chunkKey, "objects/")
	pending[chunkName] = true
	// 旧报告缺少分块信息时，仅跳过不能按内容 ID 核对的文件。其他分块可以正常修复。
	err := b.repairCloudObjects([]string{name, chunkName}, pending, nil, traffic, nil)
	if err != nil || pending[chunkName] || traffic.APIPut != 1 {
		t.Fatalf("independent chunk not restored: %v", err)
	}
	for _, chunks := range [][]string{nil, remote.Chunks, {local.Chunks[0], local.Chunks[0]}} {
		if chunks != nil {
			if err = b.repairCloudObjects([]string{name}, pending, map[string][]string{remote.ID: chunks}, traffic, nil); err != nil {
				t.Fatal(err)
			}
		}
		_, readErr := b.cloud.DownloadObject(key)
		if !pending[name] || !errors.Is(readErr, cloud.ErrCloudObjectNotFound) || traffic.APIPut != 1 {
			t.Fatalf("unverified version uploaded: pending=%t written=%t puts=%d", pending[name], readErr == nil, traffic.APIPut)
		}
	}
	err = a.repairCloudObjects([]string{name}, pending, map[string][]string{remote.ID: remote.Chunks}, traffic, nil)
	if err != nil || pending[name] || traffic.APIPut != 2 {
		t.Fatalf("correct version not repaired: %v", err)
	}
	saved, err := a.downloadCloudObject(key)
	if err != nil {
		t.Fatal(err)
	}
	file, err := decodeCloudFile(remote.ID, saved.decoded)
	if err != nil || !equalFileContent(remote, file) {
		t.Fatalf("wrong version repaired: %v", err)
	}
}

func TestRepairCloudObjectsKeepsInvalidChunkPending(t *testing.T) {
	root := t.TempDir()
	repo := newAssetTestRepo(t, root, filepath.Join(root, "cloud"), "repair", false)
	id := util.Hash([]byte("correct"))
	if err := repo.store.PutChunk(&entity.Chunk{ID: id, Data: []byte("damaged")}); err != nil {
		t.Fatal(err)
	}
	key, _ := objectKey(id)
	name := strings.TrimPrefix(key, "objects/")
	pending := map[string]bool{name: true}
	err := repo.repairCloudObjects([]string{name}, pending, nil, &TrafficStat{m: &sync.Mutex{}}, nil)
	if !errors.Is(err, ErrInconsistentIndexedFile) || !pending[name] {
		t.Fatalf("lost pending repair: %v, %v", pending, err)
	}
	if _, err = repo.cloud.DownloadObject(key); !errors.Is(err, cloud.ErrCloudObjectNotFound) {
		t.Fatalf("published damaged repair: %v", err)
	}
}

func TestSyncRejectsUnreadableUploadRecord(t *testing.T) {
	root := t.TempDir()
	repo := newAssetTestRepo(t, root, filepath.Join(root, "cloud"), "writer", false)
	syncAssetTestRepo(t, repo)
	base := requireSyncBaseline(t, repo)
	file := indexSyncUploadFile(t, repo, "/missing.txt", "new data", 2)
	latest, err := repo.Latest()
	if err != nil {
		t.Fatal(err)
	}
	_, p := repo.store.AbsPath(file.ID)
	if err = os.Remove(p); err != nil {
		t.Fatal(err)
	}
	fileCache.Del(repo.store.cachePrefix + file.ID)
	fileCache.Wait()
	if _, err = repo.localUpsertFiles(latest, base); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("lost file read error: %v", err)
	}
}

func TestSyncDocumentConflictPreservesNonFoldEdits(t *testing.T) {
	const (
		name   = "/20261225000000-abcdefg/20261225000001-abcdefg.sy"
		first  = `{"ID":"20261225000002-abcdefg","Type":"NodeParagraph","Properties":{"id":"20261225000002-abcdefg","updated":"20261225000002"},"Children":[{"Type":"NodeText","Data":"A"}]}`
		second = `{"ID":"20261225000003-abcdefg","Type":"NodeParagraph","Properties":{"id":"20261225000003-abcdefg"},"Children":[{"Type":"NodeText","Data":"B"}]}`
		base   = `{"ID":"20261225000001-abcdefg","Spec":"2","Type":"NodeDocument","Properties":{"id":"20261225000001-abcdefg","title":"base","updated":"20261225000003"},"Children":[` + first + "," + second + "]}"
		remote = `{"ID":"20261225000001-abcdefg","Spec":"2","Type":"NodeDocument","Properties":{"id":"20261225000001-abcdefg","title":"remote"},"Children":[` + second + "]}"
	)
	for _, tc := range []struct {
		name, local string
		foldOnly    bool
	}{
		{"title", strings.Replace(base, `"base"`, `"local"`, 1), false},
		{"block order", strings.Replace(base, first+","+second, second+","+first, 1), false},
		{"trailing data", base + "{}", false},
		{"inline formatting", strings.Replace(base, `"Type":"NodeText","Data":"A"`, `"Type":"NodeTextMark","TextMarkType":"strong","TextMarkTextContent":"A"`, 1), false},
		{"fold", strings.Replace(strings.Replace(base, `"updated":"20261225000002"`, `"updated":"20261225000005","fold":"1"`, 1), `"updated":"20261225000003"`, `"updated":"20261225000005"`, 1), true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			root := t.TempDir()
			dir := filepath.Join(root, "cloud")
			a, b := newAssetTestRepo(t, root, dir, "a", false), newAssetTestRepo(t, root, dir, "b", false)
			writeAssetTestFile(t, a, name, base, 2)
			syncAssetTestRepo(t, a)
			syncAssetTestRepo(t, b)
			writeAssetTestFile(t, a, name, remote, 3)
			syncAssetTestRepo(t, a)
			indexSyncUploadFile(t, b, name, tc.local, 4)
			merge, _, err := b.Sync(nil)
			if err != nil {
				t.Fatal(err)
			}
			if tc.foldOnly {
				if merge.ConflictCount() != 0 {
					t.Fatalf("fold produced a conflict: %+v", merge)
				}
				requireSyncText(t, b, name, remote)
			} else {
				if merge.ConflictCount() != 1 || merge.ConflictDetails[0].Winner != ConflictSideLocal {
					t.Fatalf("silently discarded edit: %+v", merge)
				}
				requireSyncText(t, b, name, tc.local)
				syncAssetTestRepo(t, a)
				requireSyncText(t, a, name, tc.local)
			}
			if !merge.HasHistory() {
				t.Fatal("discarded version not archived")
			}
		})
	}
}

func TestSyncConflictingSequenceDoesNotRollBack(t *testing.T) {
	backend, writer, reader := newSyncUploadS3Repos(t)
	syncAssetTestRepo(t, writer)
	old := requireSyncBaseline(t, writer)
	writeAssetTestFile(t, writer, "/important.txt", "keep this", 2)
	head, err := writer.Index("clock behind", true, nil)
	if err != nil {
		t.Fatal(err)
	}
	head.Created = old.Created - 60000
	if err = writer.UpdateLatest(head); err != nil {
		t.Fatal(err)
	}
	syncAssetTestRepo(t, writer)
	// 主引用已经提交，旧的序号引用尚未更新。
	backend.mu.Lock()
	for key := range backend.objects {
		if strings.HasPrefix(key, "repo/refs/latest-") {
			delete(backend.objects, key)
		}
	}
	backend.objects["repo/refs/latest-1-"+old.ID] = []byte(old.ID)
	backend.mu.Unlock()
	for _, r := range []*Repo{writer, reader} {
		latest, err := r.GetCloudLatest(nil)
		if err != nil {
			t.Fatal(err)
		}
		if latest.ID != head.ID {
			t.Fatalf("clock skew selected stale snapshot %s, want %s", latest.ID, head.ID)
		}
		if _, _, err = r.Sync(nil); err != nil {
			t.Fatal(err)
		}
		requireSyncText(t, r, "/important.txt", "keep this")
	}
}

func TestSyncReusedLocalChunkMustBeReadable(t *testing.T) {
	root := t.TempDir()
	r := newAssetTestRepo(t, root, filepath.Join(root, "cloud"), "a", false)
	file := indexSyncUploadFile(t, r, "/original.txt", "content", 2)
	syncAssetTestRepo(t, r)
	base := requireSyncBaseline(t, r)
	key, err := objectKey(file.Chunks[0])
	if err != nil {
		t.Fatal(err)
	}
	if _, err = r.cloud.UploadBytes(key, []byte("incomplete"), true); err != nil {
		t.Fatal(err)
	}
	indexSyncUploadFile(t, r, "/copy.txt", "content", 3)
	if _, _, err = r.Sync(nil); !errors.Is(err, cloud.ErrCloudCheckFailed) {
		t.Fatalf("invalid shared chunk was accepted: %v", err)
	}
	if got, err := r.cloud.DownloadObject(cloudLatestRef); err != nil || string(got) != base.ID || requireSyncBaseline(t, r).ID != base.ID {
		t.Fatalf("broken snapshot published: %s, %v", got, err)
	}
}

func TestRemoveCloudRepoLocksRequestedDirectory(t *testing.T) {
	root := t.TempDir()
	remote := filepath.Join(root, "cloud")
	r := newAssetTestRepo(t, root, remote, "writer", false)
	for _, name := range []string{"main", "other", "other2"} {
		if err := r.cloud.CreateRepo(name); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(remote, name, "keep"), []byte(name), 0644); err != nil {
			t.Fatal(err)
		}
	}
	busy := filepath.Join(remote, "other", lockSyncKey)
	if err := os.WriteFile(busy, []byte("unreadable"), 0644); err != nil {
		t.Fatal(err)
	}
	if err := r.RemoveCloudRepo("other"); err == nil {
		t.Fatal("removed a repository without reading its lock")
	}
	if b, err := os.ReadFile(busy); err != nil || string(b) != "unreadable" {
		t.Fatal("overwrote the requested repository lock")
	}
	if err := os.Remove(busy); err != nil {
		t.Fatal(err)
	}
	current := filepath.Join(remote, "main", lockSyncKey)
	if err := os.WriteFile(current, []byte("unchanged"), 0644); err != nil {
		t.Fatal(err)
	}
	if err := r.RemoveCloudRepo("other"); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(filepath.Join(remote, "other")); !os.IsNotExist(err) {
		t.Fatalf("target directory: %v", err)
	}
	for _, name := range []string{"main", "other2"} {
		if b, err := os.ReadFile(filepath.Join(remote, name, "keep")); err != nil || string(b) != name {
			t.Fatalf("removed %s", name)
		}
	}
	if b, err := os.ReadFile(current); err != nil || string(b) != "unchanged" || r.cloud.GetConf().Dir != "main" {
		t.Fatal("affected current repository")
	}
}

type repairReportCloud struct {
	cloud.Cloud
	lock            cloudLockRecord
	report, version string
	discard         bool
	writes          int
}

func (c *repairReportCloud) DownloadObject(key string) ([]byte, error) {
	if key == lockSyncKey {
		return json.Marshal(c.lock)
	}
	if key != checkReportKey || c.report == "" {
		return nil, cloud.ErrCloudObjectNotFound
	}
	return []byte(c.report), nil
}

func (c *repairReportCloud) DownloadObjectIfChanged(key, tag string) ([]byte, string, bool, error) {
	data, err := c.DownloadObject(key)
	if err != nil {
		return nil, "", false, err
	}
	if tag == c.version {
		return nil, c.version, true, nil
	}
	return data, c.version, false, nil
}

func (c *repairReportCloud) UploadBytesWithVersion(key string, data []byte, overwrite bool) (int64, string, error) {
	if key != checkReportKey || !overwrite {
		return 0, "", cloud.ErrCloudCheckFailed
	}
	c.writes++
	if !c.discard {
		c.report, c.version = string(data), `"written"`
	}
	return int64(len(data)), `"written"`, nil
}

func TestRepairCloudObjectsConfirmsReport(t *testing.T) {
	for _, mode := range []string{"current", "no version", "changed", "deleted", "lost lock", "not stored"} {
		t.Run(mode, func(t *testing.T) {
			lease := cloudLockRecord{DeviceID: "test", LeaseID: "repair", Time: time.Now().UnixMilli()}
			version := `"old"`
			backend := &repairReportCloud{lock: lease, report: "prior", version: version}
			repo := &Repo{cloud: backend, cloudLease: &cloudSyncLease{record: lease}}
			switch mode {
			case "no version":
				version = ""
			case "changed":
				backend.report, backend.version = "newer", `"new"`
			case "deleted":
				backend.report = ""
			case "lost lock":
				backend.lock.LeaseID = "other"
			case "not stored":
				backend.discard = true
			}
			original := backend.report
			traffic := &TrafficStat{}
			err := repo.writeCloudCheckReport(backend, []byte("prior"), version, []byte("fixed"), traffic)
			success := mode == "current" || mode == "no version"
			writes := 0
			if success || backend.discard {
				writes = 1
			}
			if success {
				original = "fixed"
			}
			if (err == nil) != success || backend.report != original || backend.writes != writes || traffic.APIPut != writes || traffic.APIGet != 1+writes {
				t.Fatalf("report=%q writes=%d gets=%d puts=%d err=%v", backend.report, backend.writes, traffic.APIGet, traffic.APIPut, err)
			}
		})
	}
}

func TestSiYuanCheckReportRetriesPerRepository(t *testing.T) {
	var calls atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if !strings.HasSuffix(r.URL.Path, "/check/indexes-report") {
			t.Error("unexpected object request")
		}
		if calls.Add(1) == 1 {
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		w.WriteHeader(http.StatusNotFound)
	}))
	defer srv.Close()
	r := &Repo{Path: t.TempDir(), cloud: cloud.NewSiYuan(&cloud.BaseCloud{Conf: &cloud.Conf{Server: srv.URL, Endpoint: srv.URL + "/", Dir: "main", UserID: "synthetic"}})}
	for _, tc := range []struct {
		dir  string
		want int32
	}{{"main", 1}, {"main", 2}, {"main", 2}, {"other", 3}, {"other", 3}} {
		r.cloud.GetConf().Dir = tc.dir
		r.uploadCloudMissingObjects(&TrafficStat{m: &sync.Mutex{}}, nil)
		if calls.Load() != tc.want {
			t.Fatalf("requests for %s=%d, want %d", tc.dir, calls.Load(), tc.want)
		}
	}
}

func TestSiYuanManualChecksEntireSnapshot(t *testing.T) {
	root := t.TempDir()
	r := newAssetTestRepo(t, root, filepath.Join(root, "unused"), "writer", false)
	file := assetTestFile(t, r, "/seed.txt")
	index, err := r.Latest()
	if err != nil {
		t.Fatal(err)
	}
	var calls atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		if !strings.HasSuffix(req.URL.Path, "/getRepoUploadChunks") {
			t.Error("unexpected request")
			w.WriteHeader(400)
			return
		}
		var body struct{ Chunks []string }
		if err := json.NewDecoder(req.Body).Decode(&body); err != nil || !slices.Equal(body.Chunks, []string{file.Chunks[0], file.ID}) {
			t.Errorf("incomplete batch: %v", err)
		}
		calls.Add(1)
		w.Header().Set("Content-Type", "application/json")
		_, _ = fmt.Fprint(w, `{"code":0,"data":{"chunks":[]}}`)
	}))
	defer srv.Close()
	r.cloud = cloud.NewSiYuan(&cloud.BaseCloud{Conf: &cloud.Conf{Server: srv.URL, Endpoint: srv.URL + "/", Dir: "main", UserID: "synthetic"}})
	files, err := r.syncIndexFiles(index)
	if err != nil {
		t.Fatal(err)
	}
	if err := r.uploadSyncObjects(files, &TrafficStat{m: &sync.Mutex{}}, nil, syncUploadOptions{checkAll: true}); err != nil {
		t.Fatal(err)
	}
	if calls.Load() != 1 {
		t.Fatalf("check requests=%d", calls.Load())
	}
}
