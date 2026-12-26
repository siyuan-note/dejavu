package dejavu

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/siyuan-note/dejavu/cloud"
	"github.com/studio-b12/gowebdav"
	"golang.org/x/net/webdav"

	"github.com/siyuan-note/dejavu/entity"
	"github.com/siyuan-note/dejavu/util"
)

func requireSyncBaseline(t *testing.T, repo *Repo) *entity.Index {
	t.Helper()
	base, err := repo.latestSync(nil)
	if err != nil {
		t.Fatal(err)
	}
	return base
}

type failedSyncListCloud struct {
	cloud.Cloud
	failure error
}

func (c failedSyncListCloud) UploadBytes(key string, data []byte, overwrite bool) (int64, error) {
	if key == "indexes-v2.json" {
		return 0, c.failure
	}
	return c.Cloud.UploadBytes(key, data, overwrite)
}

func TestSyncRestoresFileAfterPublishedDeletionAndListFailure(t *testing.T) {
	for _, mode := range []string{"sync", "on-demand", "upload"} {
		t.Run(mode, func(t *testing.T) {
			root := t.TempDir()
			remote := filepath.Join(root, "cloud")
			a := newAssetTestRepo(t, root, remote, "a", mode == "on-demand")
			if err := a.ConfigureSyncSource("source"); err != nil {
				t.Fatal(err)
			}
			const name = "/restored.txt"
			writeAssetTestFile(t, a, name, "original", 2)
			syncAssetTestRepo(t, a)
			if err := os.Remove(a.absPath(name)); err != nil {
				t.Fatal(err)
			}
			deletion, err := a.Index("remove", true, nil)
			if err != nil {
				t.Fatal(err)
			}
			backend := a.cloud
			failure := errors.New("injected list failure")
			a.cloud = failedSyncListCloud{backend, failure}
			if mode == "upload" {
				_, err = a.SyncUpload(nil)
			} else {
				_, _, err = a.Sync(nil)
			}
			a.cloud = backend
			if !errors.Is(err, failure) {
				t.Fatalf("expected list failure, got %v", err)
			}
			if head, err := a.GetCloudLatest(nil); err != nil || head.ID != deletion.ID {
				t.Fatalf("deletion was not published: %v, %v", head, err)
			}
			writeAssetTestFile(t, a, name, "original", 3)
			syncAssetTestRepo(t, a)
			requireSyncText(t, a, name, "original")
			b := newAssetTestRepo(t, root, remote, "b", false)
			syncAssetTestRepo(t, b)
			requireSyncText(t, b, name, "original")
		})
	}
}

func TestSyncRejectsIncompleteCloudFileList(t *testing.T) {
	for _, mode := range []string{"empty", "count", "duplicate", "size", "duplicate path", "same ID"} {
		t.Run(mode, func(t *testing.T) {
			root := t.TempDir()
			r := newAssetTestRepo(t, root, filepath.Join(root, "cloud"), "a", false)
			writeAssetTestFile(t, r, "/keep.txt", "keep", 2)
			syncAssetTestRepo(t, r)
			base := requireSyncBaseline(t, r)
			seed := assetTestFile(t, r, "/seed.txt")
			broken := *base
			broken.ID = util.RandHash()
			broken.Files = []string{seed.ID}
			switch mode {
			case "empty":
				broken.Files, broken.Count, broken.Size = nil, 0, 0
			case "count":
				broken.Size = seed.Size
			case "duplicate":
				broken.Files = append(broken.Files, seed.ID)
			case "size":
				broken.Count = 1
			case "same ID":
				broken.ID, broken.Count, broken.Size = base.ID, 1, seed.Size
			case "duplicate path":
				other := *seed
				other.Updated += 1000
				other.ID = other.ContentID()
				if err := r.store.PutFile(&other); err != nil {
					t.Fatal(err)
				}
				broken.Files = append(broken.Files, other.ID)
			}
			data, err := json.Marshal(&broken)
			if err != nil {
				t.Fatal(err)
			}
			if _, err := r.cloud.UploadBytes("indexes/"+broken.ID, r.store.compressEncoder.EncodeAll(data, nil), true); err != nil {
				t.Fatal(err)
			}
			if _, err := r.cloud.UploadBytes(cloudLatestRef, []byte(broken.ID), true); err != nil {
				t.Fatal(err)
			}
			for _, action := range []string{"sync", "download", "upload"} {
				var err error
				switch action {
				case "sync":
					_, _, err = r.Sync(nil)
				case "download":
					_, _, err = r.SyncDownload(nil)
				case "upload":
					_, err = r.SyncUpload(nil)
				}
				requireSyncText(t, r, "/keep.txt", "keep")
				if !errors.Is(err, cloud.ErrCloudCheckFailed) || requireSyncBaseline(t, r).ID != base.ID {
					t.Fatalf("%s accepted an incomplete snapshot: %v", action, err)
				}
				if head, err := r.cloud.DownloadObject(cloudLatestRef); err != nil || string(head) != broken.ID {
					t.Fatalf("%s changed the cloud head: %s, %v", action, head, err)
				}
			}
		})
	}
}

func requireSyncText(t *testing.T, repo *Repo, path, want string) {
	t.Helper()
	data, err := os.ReadFile(repo.absPath(path))
	if err != nil || string(data) != want {
		t.Fatalf("%s: %s = %q, want %q, err=%v", repo.DeviceID, path, data, want, err)
	}
}

func TestSyncReadsLegacyIndexWithoutTotals(t *testing.T) {
	root := t.TempDir()
	remote := filepath.Join(root, "cloud")
	a := newAssetTestRepo(t, root, remote, "a", false)
	writeAssetTestFile(t, a, "/legacy.txt", "legacy", 2)
	syncAssetTestRepo(t, a)
	head := *requireSyncBaseline(t, a)
	head.AesKeyVerifyVal, head.Count, head.Size = "", 0, 0
	data, err := json.Marshal(&head)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = a.cloud.UploadBytes("indexes/"+head.ID, a.store.compressEncoder.EncodeAll(data, nil), true); err != nil {
		t.Fatal(err)
	}
	b := newAssetTestRepo(t, root, remote, "b", false)
	syncAssetTestRepo(t, b)
	requireSyncText(t, b, "/legacy.txt", "legacy")
	syncAssetTestRepo(t, b)
}

func TestSyncSameSecondConflictPreservesBothBodies(t *testing.T) {
	root := t.TempDir()
	remote := filepath.Join(root, "cloud")
	a := newAssetTestRepo(t, root, remote, "a", false)
	b := newAssetTestRepo(t, root, remote, "b", false)
	writeAssetTestFile(t, a, "/doc.txt", "base", 2)
	syncAssetTestRepo(t, a)
	syncAssetTestRepo(t, b)
	writeAssetTestFile(t, a, "/doc.txt", "aaaa", 3)
	writeAssetTestFile(t, b, "/doc.txt", "bbbb", 3)
	syncAssetTestRepo(t, a)
	if _, err := b.Index("edit", true, nil); err != nil {
		t.Fatal(err)
	}
	af, bf := assetTestFile(t, a, "/doc.txt"), assetTestFile(t, b, "/doc.txt")
	if af.ID == bf.ID || af.Updated != bf.Updated {
		t.Fatalf("versions: %v, %v", af, bf)
	}
	result, _, err := b.Sync(nil)
	if err != nil || result.ConflictCount() != 1 {
		t.Fatalf("merge: %+v, %v", result, err)
	}
	copies := result.ConflictCopyFiles()
	if len(copies) != 1 {
		t.Fatalf("missing conflict copy: %+v", result)
	}
	kept, saved := "bbbb", "aaaa"
	if copies[0].ID == bf.ID {
		kept, saved = saved, kept
	} else if copies[0].ID != af.ID {
		t.Fatal("unexpected conflict version")
	}
	requireSyncText(t, b, "/doc.txt", kept)
	history, err := filepath.Glob(filepath.Join(b.HistoryPath, "*", "doc.txt"))
	if err != nil || len(history) != 1 {
		t.Fatalf("history %v: %v", history, err)
	}
	raw, err := os.ReadFile(history[0])
	if err != nil || string(raw) != saved {
		t.Fatalf("history = %q, %v", raw, err)
	}
	c := newAssetTestRepo(t, root, remote, "c", false)
	syncAssetTestRepo(t, c)
	requireSyncText(t, c, "/doc.txt", kept)

	// 单向下载也要区分时间、长度相同的版本。
	writeAssetTestFile(t, c, "/doc.txt", "cccc", 3)
	MarkFileChanged(c.absPath("/doc.txt"))
	if _, err = c.Index("local before download", true, nil); err != nil {
		t.Fatal(err)
	}
	if _, _, err = c.SyncDownload(nil); err != nil {
		t.Fatal(err)
	}
	requireSyncText(t, c, "/doc.txt", kept)
}

func TestSyncRechecksRenameBeforePublishingDeletion(t *testing.T) {
	root := t.TempDir()
	remote := filepath.Join(root, "cloud")
	a := newAssetTestRepo(t, root, remote, "a", false)
	b := newAssetTestRepo(t, root, remote, "b", false)
	writeAssetTestFile(t, a, "/old.txt", "saved", 2)
	syncAssetTestRepo(t, a)
	syncAssetTestRepo(t, b)
	if err := os.Remove(a.absPath("/old.txt")); err != nil {
		t.Fatal(err)
	}
	syncAssetTestRepo(t, a)
	b.SetCheckoutHooks(CheckoutHooks{Apply: func() error { return os.Rename(b.absPath("/old.txt"), b.absPath("/new.txt")) }})
	if _, _, err := b.Sync(nil); err != nil {
		t.Fatal(err)
	}
	requireSyncText(t, b, "/new.txt", "saved")
	c := newAssetTestRepo(t, root, remote, "c", false)
	syncAssetTestRepo(t, c)
	requireSyncText(t, c, "/new.txt", "saved")
	if _, err := os.Stat(c.absPath("/old.txt")); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("old path: %v", err)
	}
}

func TestSyncMissingCommonSnapshotPreservesDeletions(t *testing.T) {
	for _, recoverable := range []bool{true, false} {
		t.Run(fmt.Sprintf("recoverable=%t", recoverable), func(t *testing.T) {
			root := t.TempDir()
			remote := filepath.Join(root, "cloud")
			a := newAssetTestRepo(t, root, remote, "a", false)
			b := newAssetTestRepo(t, root, remote, "b", false)
			writeAssetTestFile(t, a, "/gone.txt", "original", 2)
			syncAssetTestRepo(t, a)
			syncAssetTestRepo(t, b)
			common := requireSyncBaseline(t, b)
			writeAssetTestFile(t, b, "/local.txt", "other edit", 3)
			if _, err := b.Index("local branch", true, nil); err != nil {
				t.Fatal(err)
			}
			if err := os.Remove(a.absPath("/gone.txt")); err != nil {
				t.Fatal(err)
			}
			syncAssetTestRepo(t, a)
			before, err := a.cloud.DownloadObject(cloudLatestRef)
			if err != nil {
				t.Fatal(err)
			}
			_, bin := b.store.IndexAbsPath(common.ID)
			if err = os.Remove(bin); err != nil {
				t.Fatal(err)
			}
			if !recoverable {
				if err = a.cloud.RemoveObject("indexes/" + common.ID); err != nil {
					t.Fatal(err)
				}
			}
			_, _, err = b.Sync(nil)
			if recoverable {
				if err != nil {
					t.Fatal(err)
				}
				if _, err = os.Stat(b.absPath("/gone.txt")); !errors.Is(err, os.ErrNotExist) {
					t.Fatalf("deletion lost: %v", err)
				}
				if _, err = os.Stat(bin); err != nil {
					t.Fatalf("common snapshot not restored: %v", err)
				}
			} else {
				if !errors.Is(err, ErrRepoFatal) || !errors.Is(err, ErrMissingSyncIndex) {
					t.Fatalf("lost baseline: %v", err)
				}
				requireSyncText(t, b, "/gone.txt", "original")
				after, err := a.cloud.DownloadObject(cloudLatestRef)
				if err != nil || string(before) != string(after) {
					t.Fatalf("changed head %s: %s, %v", before, after, err)
				}
			}
			requireSyncText(t, b, "/local.txt", "other edit")
		})
	}
}

func TestIndexTouchKeepsSnapshotAndRemoteObjects(t *testing.T) {
	root := t.TempDir()
	a := newAssetTestRepo(t, root, filepath.Join(root, "cloud"), "a", false)
	syncAssetTestRepo(t, a)
	before := requireSyncBaseline(t, a)
	stamp := time.Unix(1800000000, 0)
	if err := os.Chtimes(a.absPath("/seed.txt"), stamp, stamp); err != nil {
		t.Fatal(err)
	}
	index, err := a.Index("touched", true, nil)
	if err != nil || index.ID != before.ID {
		t.Fatalf("touch created snapshot %v, %v", index, err)
	}
	_, traffic, err := a.Sync(nil)
	if err != nil || traffic.UploadFileCount != 0 || traffic.UploadChunkCount != 0 {
		t.Fatalf("touch uploaded %+v, %v", traffic, err)
	}
	writeAssetTestFile(t, a, "/seed.txt", "edit", 100000000)
	MarkFileChanged(a.absPath("/seed.txt"))
	if _, err = a.Index("real edit at touched time", true, nil); err != nil {
		t.Fatal(err)
	}
	if assetTestFile(t, a, "/seed.txt").ID == before.Files[0] {
		t.Fatal("missed same-size edit after touch")
	}
}

func TestWebDAVPurgeRetainsTaggedSnapshotAndColdRecovery(t *testing.T) {
	root := t.TempDir()
	davDir := t.TempDir()
	var reads atomic.Int32
	handler := &webdav.Handler{FileSystem: webdav.Dir(davDir), LockSystem: webdav.NewMemLS()}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodGet && strings.Contains(r.URL.Path, "/objects/") {
			reads.Add(1)
		}
		handler.ServeHTTP(w, r)
	}))
	defer server.Close()
	open := func(device string) *Repo {
		r := newAssetTestRepo(t, root, filepath.Join(root, "local"), device, false)
		client := gowebdav.NewClient(server.URL, "", "")
		client.SetTransport(webDAVTestTransport{})
		r.cloud = cloud.NewWebDAV(&cloud.BaseCloud{Conf: &cloud.Conf{Dir: "main", RepoPath: r.Path, AvailableSize: 1 << 30, WebDAV: &cloud.ConfWebDAV{ConcurrentReqs: 3}}}, client)
		return r
	}
	a := open("a")
	if err := a.ConfigureSyncSource("webdav-a"); err != nil {
		t.Fatal(err)
	}
	writeAssetTestFile(t, a, "/doc.txt", "tagged", 2)
	syncAssetTestRepo(t, a)
	tag := requireSyncBaseline(t, a)
	if _, err := a.cloud.UploadBytes("refs/tags/keep", []byte(tag.ID), true); err != nil {
		t.Fatal(err)
	}
	writeAssetTestFile(t, a, "/doc.txt", "latest", 3)
	syncAssetTestRepo(t, a)
	orphan := "objects/ff/" + strings.Repeat("a", 38)
	if _, err := a.cloud.UploadBytes(orphan, []byte("unused"), true); err != nil {
		t.Fatal(err)
	}
	check := "check/indexes/" + tag.CheckIndexID
	if _, err := a.cloud.UploadBytes(check, []byte("retained check"), true); err != nil {
		t.Fatal(err)
	}
	stat, err := a.PurgeCloud()
	if err != nil || stat.Objects < 1 {
		t.Fatalf("purge %+v: %v", stat, err)
	}
	if _, err = a.cloud.DownloadObject(orphan); !errors.Is(err, cloud.ErrCloudObjectNotFound) {
		t.Fatalf("orphan after purge: %v", err)
	}
	if _, err = a.cloud.DownloadObject(check); err != nil {
		t.Fatalf("lost tagged check index: %v", err)
	}
	reads.Store(0)
	if stat, err = a.PurgeCloud(); err != nil || stat.Objects != 0 || reads.Load() != 0 {
		t.Fatalf("unchanged WebDAV purge: %+v GET=%d %v", stat, reads.Load(), err)
	}
	if _, err = a.cloud.UploadBytes(orphan, []byte("unused"), true); err != nil {
		t.Fatal(err)
	}
	if stat, err = a.PurgeCloud(); err != nil || stat.Objects != 1 || reads.Load() == 0 {
		t.Fatalf("changed WebDAV purge must read files: %+v GET=%d %v", stat, reads.Load(), err)
	}
	c := open("cold")
	syncAssetTestRepo(t, c)
	requireSyncText(t, c, "/doc.txt", "latest")
	_, files, err := c.downloadCloudIndex(tag.ID, nil)
	if err != nil {
		t.Fatal(err)
	}
	for _, id := range files.Files {
		_, file, err := c.downloadCloudFile(id, 0, 1, nil)
		if err != nil {
			t.Fatal(err)
		}
		if file.Path != "/doc.txt" {
			continue
		}
		var contents []byte
		for _, chunkID := range file.Chunks {
			_, chunk, err := c.downloadCloudChunk(chunkID, 0, 1, nil)
			if err != nil {
				t.Fatal(err)
			}
			contents = append(contents, chunk.Data...)
		}
		if string(contents) != "tagged" {
			t.Fatalf("tagged data = %q", contents)
		}
		return
	}
	t.Fatal("missing tagged document")
}

func TestSyncRejectsChangedOrMissingHeadIndex(t *testing.T) {
	for _, fault := range []string{"missing", "corrupt", "wrong key"} {
		t.Run(fault, func(t *testing.T) {
			root := t.TempDir()
			r := newAssetTestRepo(t, root, filepath.Join(root, "cloud"), "a", false)
			syncAssetTestRepo(t, r)
			head := requireSyncBaseline(t, r)
			key := "indexes/" + head.ID
			var err error
			switch fault {
			case "missing":
				err = r.cloud.RemoveObject(key)
			case "corrupt":
				_, err = r.cloud.UploadBytes(key, []byte("corrupt index"), true)
			case "wrong key":
				other := *head
				other.InitAESKeyVerifyVal([]byte("0123456789abcdef"))
				data, e := json.Marshal(other)
				if e != nil {
					t.Fatal(e)
				}
				_, err = r.cloud.UploadBytes(key, r.store.compressEncoder.EncodeAll(data, nil), true)
			}
			if err != nil {
				t.Fatal(err)
			}
			if _, _, err = r.Sync(nil); err == nil {
				t.Fatal("invalid remote index reported as synchronized")
			}
			requireSyncText(t, r, "/seed.txt", "seed")
		})
	}
}

func TestPurgeRejectsMissingRootsAndIncompleteCloudGraph(t *testing.T) {
	for _, fault := range []string{"missing head", "missing head with tag", "truncated head", "missing chunk", "damaged list", "invalid leaf"} {
		t.Run(fault, func(t *testing.T) {
			root := t.TempDir()
			r := newAssetTestRepo(t, root, filepath.Join(root, "cloud"), "a", false)
			syncAssetTestRepo(t, r)
			orphan := "objects/ff/" + strings.Repeat("a", 38)
			if _, err := r.cloud.UploadBytes(orphan, []byte("orphan"), true); err != nil {
				t.Fatal(err)
			}
			var err error
			switch fault {
			case "missing head":
				err = r.cloud.RemoveObject(cloudLatestRef)
			case "missing head with tag":
				head := requireSyncBaseline(t, r)
				if _, err = r.cloud.UploadBytes("refs/tags/keep", []byte(head.ID), true); err == nil {
					err = r.cloud.RemoveObject(cloudLatestRef)
				}
			case "truncated head":
				_, err = r.cloud.UploadBytes(cloudLatestRef, []byte("bad"), true)
			case "missing chunk":
				key, e := objectKey(assetTestFile(t, r, "/seed.txt").Chunks[0])
				if e != nil {
					t.Fatal(e)
				}
				err = r.cloud.RemoveObject(key)
			case "damaged list":
				_, err = r.cloud.UploadBytes("indexes-v2.json", []byte("incomplete"), true)
			case "invalid leaf":
				_, err = r.cloud.UploadBytes("objects/ff/short", []byte("bad"), true)
			}
			if err != nil {
				t.Fatal(err)
			}
			if _, err = r.PurgeCloud(); err == nil {
				t.Fatal("purged incomplete graph")
			}
			if _, err = r.cloud.DownloadObject(orphan); err != nil {
				t.Fatalf("removed before validation: %v", err)
			}
		})
	}
}

type purgeRefBatch struct {
	*cloud.BaseCloud
	limit   int
	entered atomic.Int32
	release chan struct{}
}

func (c *purgeRefBatch) GetConcurrentReqs() int { return c.limit }

func (c *purgeRefBatch) ListObjects(string) (map[string]*entity.ObjectInfo, error) {
	refs := map[string]*entity.ObjectInfo{"latest": {}}
	for i := range 8 {
		refs[fmt.Sprintf("tags/%d", i)] = &entity.ObjectInfo{}
	}
	return refs, nil
}

func (c *purgeRefBatch) DownloadObject(key string) ([]byte, error) {
	c.entered.Add(1)
	<-c.release
	return []byte(util.Hash([]byte(key))), nil
}

func TestPurgeRefReadLimit(t *testing.T) {
	for _, limit := range []int{1, 2, 16} {
		synctest.Test(t, func(t *testing.T) {
			backend := &purgeRefBatch{limit: limit, release: make(chan struct{})}
			r := &Repo{cloud: backend}
			var refs map[string]string
			var err error
			go func() { refs, err = r.cloudPurgeRefs(false) }()
			synctest.Wait()
			active := backend.entered.Load()
			close(backend.release)
			synctest.Wait()
			if int(active) != min(limit, 4) || err != nil || len(refs) != 9 {
				t.Fatalf("limit=%d active=%d refs=%d err=%v", limit, active, len(refs), err)
			}
			for name, id := range refs {
				if id != util.Hash([]byte("refs/"+name)) {
					t.Fatal("mismatched reference")
				}
			}
		})
	}
}

type purgeListHook struct {
	cloud.Cloud
	onList        func(string)
	ignoreHistory bool
	omit          string
	omitFromTags  bool
}

func (c *purgeListHook) UploadBytes(key string, data []byte, overwrite bool) (int64, error) {
	if c.ignoreHistory && key == "indexes-v2.json" {
		return 1, nil
	}
	return c.Cloud.UploadBytes(key, data, overwrite)
}

func (c *purgeListHook) ListObjects(prefix string) (map[string]*entity.ObjectInfo, error) {
	c.onList(prefix)
	entries, err := c.Cloud.ListObjects(prefix)
	// 目录漏项，直接读取仍返回当前结果。
	if name, under := strings.CutPrefix(c.omit, prefix); under && (c.omitFromTags || prefix != "refs/tags/") {
		delete(entries, name)
	}
	return entries, err
}

func TestPurgeRechecksReferencesAndCancellationBeforeDeleting(t *testing.T) {
	for _, fault := range []string{"cancel", "tag published", "tag omitted", "cached tag omitted", "index omitted", "same index ID", "object replaced", "index replaced", "history changed", "history not stored"} {
		t.Run(fault, func(t *testing.T) {
			root := t.TempDir()
			r := newAssetTestRepo(t, root, filepath.Join(root, "cloud"), "a", false)
			syncAssetTestRepo(t, r)
			first := requireSyncBaseline(t, r)
			oldFile := assetTestFile(t, r, "/seed.txt")
			writeAssetTestFile(t, r, "/seed.txt", "next", 6)
			syncAssetTestRepo(t, r)
			last := requireSyncBaseline(t, r)
			backend := r.cloud
			before, err := backend.ListObjects("objects/")
			if err != nil {
				t.Fatal(err)
			}
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			r.SetCheckoutHooks(CheckoutHooks{Context: ctx})
			var omit string
			switch fault {
			case "tag omitted", "cached tag omitted":
				omit = "refs/tags/reserved"
				if _, err := backend.UploadBytes(omit, []byte(first.ID), true); err != nil {
					t.Fatal(err)
				}
				if fault == "cached tag omitted" {
					if err := r.ConfigureSyncSource("source"); err != nil {
						t.Fatal(err)
					}
					if _, err := r.PurgeCloud(); err != nil {
						t.Fatal(err)
					}
				}
			case "index omitted":
				omit = "indexes/" + first.ID
			}
			changed := omit != ""
			lists := map[string]int{}
			r.cloud = &purgeListHook{
				Cloud: backend, omit: omit, omitFromTags: fault == "cached tag omitted", ignoreHistory: fault == "history not stored",
				onList: func(prefix string) {
					if changed {
						return
					}
					lists[prefix]++
					var key string
					body := []byte("replacement")
					switch {
					case fault == "cancel" && prefix == "refs/":
						changed = true
						cancel()
						return
					case fault == "tag published" && prefix == "check/indexes/":
						key, body = "refs/tags/reserved", []byte(first.ID)
					case fault == "same index ID" && lists["refs/"] == 2:
						// 在保留集合计算完成后，模拟旧客户端让同一快照重新指向仍在云端的旧文件。
						key = "indexes/" + last.ID
						next := *first
						next.ID = last.ID
						data, err := json.Marshal(next)
						if err != nil {
							t.Fatal(err)
						}
						body = r.store.compressEncoder.EncodeAll(data, nil)
					case fault == "object replaced" && prefix == "check/indexes/":
						key, _ = objectKey(oldFile.Chunks[0])
					case fault == "index replaced" && prefix == "check/indexes/":
						key = "indexes/" + first.ID
					case fault == "history changed" && lists["refs/"] == 2:
						key = "indexes-v2.json"
					default:
						return
					}
					if _, err := backend.UploadBytes(key, body, true); err != nil {
						t.Fatal(err)
					}
					changed = true
				}}
			stat, err := r.PurgeCloud()
			want := ErrCloudSyncChanged
			if fault == "cancel" {
				want = context.Canceled
			}
			if !errors.Is(err, want) {
				t.Fatalf("expected %v: %v, purge=%+v", want, err, stat)
			}
			if fault != "history not stored" && !changed {
				t.Fatal("did not exercise concurrent change")
			}
			if _, err := backend.DownloadObject("indexes/" + first.ID); err != nil {
				t.Fatalf("removed index after aborted purge: %v", err)
			}
			after, err := backend.ListObjects("objects/")
			if err != nil || len(after) != len(before) {
				t.Fatalf("objects after aborted purge: %d/%d, %v", len(after), len(before), err)
			}
			for k := range before {
				if after[k] == nil {
					t.Fatalf("lost %s", k)
				}
			}
			if fault == "index omitted" || fault == "cached tag omitted" {
				// 确认旧索引或标签已被删除后可以正常清理。
				if err := backend.RemoveObject(omit); err != nil {
					t.Fatal(err)
				}
				if stat, err := r.PurgeCloud(); err != nil || stat == nil || stat.Objects == 0 {
					t.Fatalf("purge stale history entry: %v, stat=%+v", err, stat)
				}
			}
		})
	}
}

type stalePurgeListing struct {
	cloud.Cloud
	objects     map[string]*entity.ObjectInfo
	key         string
	replacement []byte
	changed     atomic.Bool
}

func (c *stalePurgeListing) ListObjects(prefix string) (map[string]*entity.ObjectInfo, error) {
	if prefix == "objects/" {
		return c.objects, nil
	}
	return c.Cloud.ListObjects(prefix)
}

func (c *stalePurgeListing) DownloadObject(key string) ([]byte, error) {
	data, err := c.Cloud.DownloadObject(key)
	if err == nil && key == c.key && c.changed.CompareAndSwap(false, true) {
		_, err = c.Cloud.UploadBytes(key, c.replacement, true)
	}
	return data, err
}

func TestPurgeRechecksLegacyRecordWithoutETag(t *testing.T) {
	root := t.TempDir()
	r := newAssetTestRepo(t, root, filepath.Join(root, "cloud"), "a", false)
	legacy := useLegacySyncUploadFile(t, r, indexSyncUploadFile(t, r, "/doc.txt", "before", 2))
	if _, err := r.SyncUpload(nil); err != nil {
		t.Fatal(err)
	}
	// 模拟只返回秒级修改时间、不提供 ETag 的旧存储。文件被同大小版本替换，目录仍返回旧状态。
	body := []byte("second")
	next := *legacy
	next.Chunks = []string{util.Hash(body)}
	key, _ := objectKey(next.Chunks[0])
	encoded, err := r.store.encodeData(body)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = r.cloud.UploadBytes(key, encoded, true); err != nil {
		t.Fatal(err)
	}
	stale := &stalePurgeListing{Cloud: r.cloud}
	stale.objects, err = r.cloud.ListObjects("objects/")
	if err != nil {
		t.Fatal(err)
	}
	for _, info := range stale.objects {
		info.ETag = ""
		info.LastModified = info.LastModified.Truncate(time.Second)
	}
	stale.key, _ = objectKey(next.ID)
	record, _ := json.Marshal(next)
	stale.replacement, err = r.store.encodeData(record)
	if err != nil {
		t.Fatal(err)
	}
	r.cloud = stale
	if _, err = r.PurgeCloud(); !errors.Is(err, ErrCloudSyncChanged) || !stale.changed.Load() {
		t.Errorf("did not detect changed legacy record: %v", err)
	}
	r.cloud = stale.Cloud
	for _, id := range []string{legacy.Chunks[0], next.Chunks[0]} {
		if _, _, err = r.downloadCloudChunk(id, 0, 1, nil); err != nil {
			t.Errorf("lost referenced data: %v", err)
		}
	}
}

func TestPurgeUsesCloudChunksForLegacyFileID(t *testing.T) {
	root := t.TempDir()
	r := newAssetTestRepo(t, root, filepath.Join(root, "cloud"), "a", false)
	writeAssetTestFile(t, r, "/legacy.txt", "old bytes", 2)
	syncAssetTestRepo(t, r)
	original := assetTestFile(t, r, "/legacy.txt")
	legacy := *original
	legacy.ID = entity.NewFile(legacy.Path, legacy.Size, legacy.Updated).ID
	if err := r.store.PutFile(&legacy); err != nil {
		t.Fatal(err)
	}
	key, err := objectKey(legacy.ID)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = r.cloud.UploadObject(key, true); err != nil {
		t.Fatal(err)
	}
	index := *requireSyncBaseline(t, r)
	index.ID = strings.Repeat("b", 40)
	widget := legacy
	widget.Path = "/widgets/old/file"
	widget.ID = util.Hash([]byte("widget-download-path\x00" + legacy.ID + "\x00" + widget.Path))
	if err = r.store.PutFile(&widget); err != nil {
		t.Fatal(err)
	}
	widgetKey, err := objectKey(widget.ID)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = r.cloud.UploadObject(widgetKey, true); err != nil {
		t.Fatal(err)
	}
	index.Files = []string{legacy.ID, widget.ID}
	index.Count, index.Size = 2, legacy.Size+widget.Size
	if err = r.store.PutIndex(&index); err != nil {
		t.Fatal(err)
	}
	if _, err = r.cloud.UploadObject("indexes/"+index.ID, true); err != nil {
		t.Fatal(err)
	}
	if _, err = r.cloud.UploadBytes("refs/tags/legacy", []byte(index.ID), true); err != nil {
		t.Fatal(err)
	}
	writeAssetTestFile(t, r, "/legacy.txt", "new bytes", 7)
	syncAssetTestRepo(t, r)
	different := legacy
	different.Chunks = assetTestFile(t, r, "/legacy.txt").Chunks
	_, local := r.store.AbsPath(legacy.ID)
	if err = os.Remove(local); err != nil {
		t.Fatal(err)
	}
	if err = r.store.PutFile(&different); err != nil {
		t.Fatal(err)
	}
	if _, err = r.PurgeCloud(); err != nil {
		t.Fatal(err)
	}
	_, chunk, err := r.downloadCloudChunk(legacy.Chunks[0], 0, 1, nil)
	if err != nil || string(chunk.Data) != "old bytes" {
		t.Fatalf("tagged remote content lost: %v, %v", chunk, err)
	}
}

type verifiedIndexCloud struct {
	cloud.Cloud
	etag              string
	bodies, unchanged int
}

func (c *verifiedIndexCloud) DownloadObjectIfChanged(key, tag string) ([]byte, string, bool, error) {
	if tag != "" && tag == c.etag {
		c.unchanged++
		return nil, tag, true, nil
	}
	data, err := c.Cloud.DownloadObject(key)
	c.bodies++
	return data, c.etag, false, err
}

func TestSyncValidatesRemoteIndexBeforeReusingETag(t *testing.T) {
	root := t.TempDir()
	r := newAssetTestRepo(t, root, filepath.Join(root, "cloud"), "a", false)
	syncAssetTestRepo(t, r)
	c := &verifiedIndexCloud{Cloud: r.cloud, etag: "\"version-1\""}
	r.cloud = c
	for i := 0; i < 2; i++ {
		if _, _, err := r.Sync(nil); err != nil {
			t.Fatal(err)
		}
	}
	if c.bodies != 1 || c.unchanged != 1 {
		t.Fatalf("full=%d unchanged=%d", c.bodies, c.unchanged)
	}
	c.etag = "\"version-2\""
	id := requireSyncBaseline(t, r).ID
	if _, err := c.UploadBytes("indexes/"+id, []byte("damaged"), true); err != nil {
		t.Fatal(err)
	}
	if _, _, err := r.Sync(nil); err == nil {
		t.Fatal("changed object bypassed validation")
	}
}

func TestPublishedSameSecondEditsReachLegacyDownloaders(t *testing.T) {
	for _, mode := range []string{"sync", "upload"} {
		t.Run(mode, func(t *testing.T) {
			root := t.TempDir()
			r := newAssetTestRepo(t, root, filepath.Join(root, "cloud"), "a", false)
			writeAssetTestFile(t, r, "/doc.txt", "before", 2)
			syncAssetTestRepo(t, r)
			old := assetTestFile(t, r, "/doc.txt")
			writeAssetTestFile(t, r, "/doc.txt", "after!", 2)
			MarkFileChanged(r.absPath("/doc.txt"))
			if _, err := r.Index("edit", true, nil); err != nil {
				t.Fatal(err)
			}
			var err error
			if mode == "sync" {
				_, _, err = r.Sync(nil)
			} else {
				_, err = r.SyncUpload(nil)
			}
			if err != nil {
				t.Fatal(err)
			}
			published := assetTestFile(t, r, "/doc.txt")
			if equalFile(old, published) || published.ID == old.ID {
				t.Fatal("legacy downloader would skip the edit")
			}
			info, err := os.Stat(r.absPath("/doc.txt"))
			if err != nil || info.ModTime().UnixMilli() != old.Updated {
				t.Fatalf("publishing modified the source time: %v", err)
			}
			head, err := r.GetCloudLatest(nil)
			if err != nil {
				t.Fatal(err)
			}
			if !slices.Contains(head.Files, published.ID) {
				t.Fatal("adjusted file missing from published snapshot")
			}
			_, file, err := r.downloadCloudFile(published.ID, 0, 1, nil)
			if err != nil || file.ContentID() != published.ID {
				t.Fatalf("missing adjusted metadata: %v", err)
			}
			previous := published
			for _, body := range []string{"sixsix", "longer content", "final!"} {
				writeAssetTestFile(t, r, "/doc.txt", body, 2)
				MarkFileChanged(r.absPath("/doc.txt"))
				if _, err = r.Index("next", true, nil); err != nil {
					t.Fatal(err)
				}
				if mode == "sync" {
					_, _, err = r.Sync(nil)
				} else {
					_, err = r.SyncUpload(nil)
				}
				if err != nil {
					t.Fatal(err)
				}
				next := assetTestFile(t, r, "/doc.txt")
				if next.SecUpdated() <= previous.SecUpdated() || equalFile(old, next) {
					t.Fatal("offline legacy downloader could miss a published change")
				}
				previous = next
			}
			head, err = r.GetCloudLatest(nil)
			if err != nil {
				t.Fatal(err)
			}
			index, err := r.Index("unchanged", true, nil)
			if err != nil || index.ID != head.ID {
				t.Fatalf("unchanged snapshot did not converge: %v, %v", index, err)
			}
		})
	}
}

type stalePurgeMetadata struct {
	cloud.Cloud
	key        string
	stale      []byte
	missingTag bool
}

func (c *stalePurgeMetadata) ListObjects(prefix string) (map[string]*entity.ObjectInfo, error) {
	items, err := c.Cloud.ListObjects(prefix)
	if item := items[strings.TrimPrefix(c.key, prefix)]; item != nil {
		item.ETag = "\"current\""
	}
	return items, err
}

func (c *stalePurgeMetadata) DownloadObject(key string) ([]byte, error) {
	if key == c.key {
		return c.stale, nil
	}
	return c.Cloud.DownloadObject(key)
}

func (c *stalePurgeMetadata) DownloadObjectIfChanged(key, _ string) ([]byte, string, bool, error) {
	data, err := c.DownloadObject(key)
	if c.missingTag {
		return data, "", false, err
	}
	return data, "\"previous\"", false, err
}

func TestPurgeRejectsStaleMetadataBehindNewerListing(t *testing.T) {
	for _, key := range []string{"tag", "index", "untagged"} {
		t.Run(key, func(t *testing.T) {
			root := t.TempDir()
			repo := newAssetTestRepo(t, root, filepath.Join(root, "remote"), "writer", false)
			syncAssetTestRepo(t, repo)
			first := requireSyncBaseline(t, repo)
			file := assetTestFile(t, repo, "/seed.txt")
			writeAssetTestFile(t, repo, "/seed.txt", "current version", 21)
			syncAssetTestRepo(t, repo)
			current := requireSyncBaseline(t, repo)
			const tag = "refs/tags/reserved"
			if _, err := repo.cloud.UploadBytes(tag, []byte(first.ID), true); err != nil {
				t.Fatal(err)
			}
			backend := &stalePurgeMetadata{Cloud: repo.cloud, key: tag, stale: []byte(current.ID)}
			backend.missingTag = key == "untagged"
			if key == "index" {
				previous := *current
				previous.ID = first.ID
				raw, err := json.Marshal(&previous)
				if err != nil {
					t.Fatal(err)
				}
				backend.key = "indexes/" + first.ID
				backend.stale = repo.store.compressEncoder.EncodeAll(raw, nil)
			}
			repo.cloud = backend
			if stat, err := repo.PurgeCloud(); !errors.Is(err, ErrCloudSyncChanged) {
				t.Fatalf("cleanup accepted stale %s: %+v, %v", key, stat, err)
			}
			if _, err := backend.Cloud.DownloadObject("indexes/" + first.ID); err != nil {
				t.Fatal(err)
			}
			k, err := objectKey(file.Chunks[0])
			if err != nil {
				t.Fatal(err)
			}
			if _, err = backend.Cloud.DownloadObject(k); err != nil {
				t.Fatal(err)
			}
		})
	}
}
