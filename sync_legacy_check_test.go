package dejavu

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/siyuan-note/dejavu/cloud"
	"github.com/siyuan-note/dejavu/entity"
	"github.com/siyuan-note/dejavu/util"
)

func TestSiYuanLegacyCheckIndex(t *testing.T) {
	a, b := util.RandHash(), util.RandHash()
	index := &entity.Index{ID: util.RandHash(), CheckIndexID: util.RandHash(), Files: []string{a, b}}
	first := &entity.CheckIndexFile{ID: a, Chunks: []string{util.RandHash(), util.RandHash()}}
	second := &entity.CheckIndexFile{ID: b, Chunks: []string{util.RandHash()}}
	check := entity.CheckIndex{ID: index.CheckIndexID, IndexID: index.ID, Files: []*entity.CheckIndexFile{second, first}}
	chunks, err := checkedFileChunks(index, &check)
	if err != nil || !slices.Equal(chunks[a], first.Chunks) || !slices.Equal(chunks[b], second.Chunks) {
		t.Fatalf("reordered files: %v", err)
	}
	for _, files := range [][]*entity.CheckIndexFile{
		{first}, {nil, second}, {first, first}, {first, {ID: b}}, {first, {ID: b, Chunks: []string{"invalid"}}},
		{first, {ID: util.RandHash(), Chunks: second.Chunks}},
	} {
		invalid := check
		invalid.Files = files
		if _, err = checkedFileChunks(index, &invalid); !errors.Is(err, cloud.ErrCloudCheckFailed) {
			t.Errorf("accepted invalid files: %+v", files)
		}
	}
	for _, id := range []*string{&check.ID, &check.IndexID} {
		before := *id
		*id = util.RandHash()
		if _, err = checkedFileChunks(index, &check); !errors.Is(err, cloud.ErrCloudCheckFailed) {
			t.Error("accepted check index from a different snapshot")
		}
		*id = before
	}
}

func TestSiYuanLegacyCheckCompatibility(t *testing.T) {
	file := &entity.File{ID: util.RandHash(), Chunks: []string{util.RandHash(), util.RandHash()}}
	index := &entity.Index{ID: util.RandHash(), CheckIndexID: util.RandHash(), Files: []string{file.ID}}
	var requests atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		requests.Add(1)
		http.NotFound(w, r)
	}))
	defer srv.Close()
	repo := &Repo{cloud: cloud.NewSiYuan(&cloud.BaseCloud{Conf: &cloud.Conf{Endpoint: srv.URL + "/"}})}
	regular := repo.newLegacyFileCheck(index, false)
	if err := regular.verify(file, false); !errors.Is(err, cloud.ErrCloudCheckFailed) {
		t.Errorf("sync without declared check index: %v", err)
	}
	if err := regular.verify(file, true); !errors.Is(err, cloud.ErrCloudCheckFailed) {
		t.Errorf("repair without declared check index: %v", err)
	}
	if err := repo.newLegacyFileCheck(index, true).verify(file, false); err != nil {
		t.Errorf("backup no longer recoverable: %v", err)
	}
	index.CheckIndexID = ""
	old := repo.newLegacyFileCheck(index, false)
	if err := old.verify(file, false); err != nil {
		t.Errorf("old snapshot is unreadable: %v", err)
	}
	if err := old.verify(file, true); !errors.Is(err, ErrCloudHistoryMismatch) {
		t.Errorf("created an ambiguous file: %v", err)
	}
	if requests.Load() != 2 {
		t.Errorf("got %d requests, want one per declared check index", requests.Load())
	}
}

func TestSiYuanLegacyCheckBeforeStore(t *testing.T) {
	root := t.TempDir()
	repo := newAssetTestRepo(t, root, filepath.Join(root, "unused"), "reader", false)
	file := entity.NewFile("/original.txt", 6, 1700000000000)
	file.Chunks = []string{util.Hash([]byte("one")), util.Hash([]byte("two"))}
	other := *file
	other.Chunks = []string{file.Chunks[1], file.Chunks[0]}
	index := &entity.Index{ID: util.RandHash(), Files: []string{file.ID}, Size: file.Size, Count: 1}
	manifest := newCloudCheckIndex(index.ID, []*entity.File{file})
	index.CheckIndexID = manifest.ID
	raw, err := json.Marshal(manifest)
	if err != nil {
		t.Fatal(err)
	}
	packed := repo.store.compressEncoder.EncodeAll(raw, nil)
	encode := func(record *entity.File) []byte {
		data, err := json.Marshal(record)
		if err != nil {
			t.Fatal(err)
		}
		encoded, err := repo.store.encodeData(data)
		if err != nil {
			t.Fatal(err)
		}
		return encoded
	}
	correct, wrong := encode(file), encode(&other)
	key, _ := objectKey(file.ID)
	var checks, reads atomic.Int32
	var fixed, missing atomic.Bool
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case strings.HasSuffix(r.URL.Path, "/check/indexes/"+manifest.ID):
			checks.Add(1)
			_, _ = w.Write(packed)
		case strings.HasSuffix(r.URL.Path, "/"+key):
			reads.Add(1)
			if missing.Load() {
				http.NotFound(w, r)
			} else if fixed.Load() {
				_, _ = w.Write(correct)
			} else {
				_, _ = w.Write(wrong)
			}
		default:
			t.Error("unexpected cloud request")
			w.WriteHeader(http.StatusBadRequest)
		}
	}))
	defer srv.Close()
	repo.cloud = cloud.NewSiYuan(&cloud.BaseCloud{Conf: &cloud.Conf{Endpoint: srv.URL + "/", Dir: "main", UserID: "synthetic"}})
	for _, restore := range []bool{false, true} {
		check := repo.newLegacyFileCheck(index, restore)
		if _, _, err = repo.downloadCloudFilesPut(index.Files, check, nil); !errors.Is(err, ErrCloudHistoryMismatch) {
			t.Fatalf("accepted wrong version, restore=%t: %v", restore, err)
		}
		if _, err = repo.store.Stat(file.ID); !os.IsNotExist(err) {
			t.Fatalf("stored wrong record: %v", err)
		}
	}
	missing.Store(true)
	for _, options := range []syncUploadOptions{{checkAll: true, existing: index}, {backup: true, existing: index}} {
		if err = repo.uploadSyncObjects([]*entity.File{&other}, &TrafficStat{}, nil, options); !errors.Is(err, ErrCloudHistoryMismatch) {
			t.Fatalf("accepted wrong repair: %v", err)
		}
	}
	missing.Store(false)
	fixed.Store(true)
	traffic := &TrafficStat{}
	files, err := repo.fetchSyncFiles(index, traffic, nil, nil)
	if err != nil || len(files) != 1 || !equalSyncFileVersion(files[0], file) {
		t.Fatalf("retry with the correct version failed: %v", err)
	}
	if traffic.APIGet != 2 || checks.Load() != 5 || reads.Load() != 5 {
		t.Errorf("unexpected requests: retry=%d checks=%d reads=%d", traffic.APIGet, checks.Load(), reads.Load())
	}
}

// 同一缺失文件可能被当前快照和多个备份共用。校验所有引用，只下载相关清单。
func TestSiYuanLegacyWritesCheckOtherSnapshots(t *testing.T) {
	root := t.TempDir()
	repo := newAssetTestRepo(t, root, filepath.Join(root, "unused"), "writer", false)
	file := useLegacySyncUploadFile(t, repo, assetTestFile(t, repo, "/seed.txt"))
	alternate := *file
	alternate.Chunks = []string{util.Hash([]byte("else"))}
	key, _ := objectKey(file.ID)
	name := strings.TrimPrefix(key, "objects/")
	head := &entity.Index{ID: util.RandHash(), Files: []string{file.ID}, Count: 1, Size: file.Size}
	tag := *head
	tag.ID = util.RandHash()
	unrelated := &entity.Index{ID: util.RandHash(), Files: []string{util.RandHash()}, Count: 1, Size: file.Size, CheckIndexID: util.RandHash()}
	headCheck := newCloudCheckIndex(head.ID, []*entity.File{&alternate})
	tagCheck := newCloudCheckIndex(tag.ID, []*entity.File{file})
	head.CheckIndexID, tag.CheckIndexID = headCheck.ID, tagCheck.ID
	encode := func(v interface{}) []byte {
		b, err := json.Marshal(v)
		if err != nil {
			t.Fatal(err)
		}
		return repo.store.compressEncoder.EncodeAll(b, nil)
	}
	data := map[string][]byte{
		"indexes/" + head.ID:            encode(head),
		"indexes/" + tag.ID:             encode(&tag),
		"indexes/" + unrelated.ID:       encode(unrelated),
		"check/indexes/" + headCheck.ID: encode(headCheck),
		"check/indexes/" + tagCheck.ID:  encode(tagCheck),
	}
	lease := cloudLockRecord{DeviceID: "device", LeaseID: "verified", Time: time.Now().UnixMilli()}
	repo.cloudLease = &cloudSyncLease{record: lease}
	var mu sync.Mutex
	reads := map[string]int{}
	var noTags, lostLock, failTags, omitHistory atomic.Bool
	history := encode(&cloud.Indexes{Indexes: []*cloud.Index{{ID: head.ID}, {ID: tag.ID}}})
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		path := strings.TrimPrefix(r.URL.Path, "/siyuan/test/repo/main/")
		w.Header().Set("Content-Type", "application/json")
		switch {
		case strings.HasSuffix(path, "/getRepoTags"):
			if failTags.Load() {
				w.WriteHeader(http.StatusBadRequest)
				return
			}
			if noTags.Load() {
				_, _ = fmt.Fprint(w, `{"code":0,"data":{"tags":[]}}`)
				return
			}
			_, _ = fmt.Fprintf(w, `{"code":0,"data":{"tags":[{"id":%q,"name":"one"},{"id":%q,"name":"two"},{"id":%q,"name":"other"}]}}`, tag.ID, tag.ID, unrelated.ID)
		case strings.HasSuffix(path, "/listRepoObjects"):
			var request struct{ PathPrefix string }
			if err := json.NewDecoder(r.Body).Decode(&request); err != nil || request.PathPrefix != "indexes/" && request.PathPrefix != "check/indexes/" {
				t.Error("unexpected listing")
				w.WriteHeader(http.StatusBadRequest)
				return
			}
			entries := []*entity.ObjectInfo{}
			for k, raw := range data {
				if id, ok := strings.CutPrefix(k, request.PathPrefix); ok && (!omitHistory.Load() || id != tag.ID) {
					entries = append(entries, &entity.ObjectInfo{Path: id, Size: int64(len(raw))})
				}
			}
			_ = json.NewEncoder(w).Encode(map[string]interface{}{"code": 0, "data": map[string]interface{}{"objects": entries}})
		case path == cloudHistoryKey:
			_, _ = w.Write(history)
		case path == lockSyncKey:
			current := lease
			if lostLock.Load() {
				current.LeaseID = "moved"
			}
			_ = json.NewEncoder(w).Encode(current)
		case path == cloudLatestRef:
			_, _ = fmt.Fprint(w, head.ID)
		case path == key:
			http.NotFound(w, r)
		case data[path] != nil:
			mu.Lock()
			reads[path]++
			mu.Unlock()
			_, _ = w.Write(data[path])
		default:
			t.Errorf("unexpected request: %s", path)
			w.WriteHeader(http.StatusBadRequest)
		}
	}))
	defer srv.Close()
	repo.cloud = cloud.NewSiYuan(&cloud.BaseCloud{Conf: &cloud.Conf{Server: srv.URL, Endpoint: srv.URL + "/", UserID: "test", Dir: "main"}})
	// 主引用与本机不同，即使备份一致也不能填入本机版本。两个标签共用的快照只需核对一次。
	if err := repo.uploadSyncObjects([]*entity.File{file}, &TrafficStat{}, nil, syncUploadOptions{backup: true}); !errors.Is(err, ErrCloudHistoryMismatch) {
		t.Fatalf("backup reused a missing record from the active snapshot: %v", err)
	}
	// 排除已核对的主快照后，只读取其余的快照。清空上一次统计，避免依赖并发读取的完成顺序。
	mu.Lock()
	clear(reads)
	mu.Unlock()
	if conflicts, err := repo.conflictingLegacyWrites(map[string][]string{file.ID: file.Chunks}, head, true, &TrafficStat{}, nil); err != nil || len(conflicts) > 0 {
		t.Fatalf("unexpected conflict with backups: %v %v", conflicts, err)
	}
	mu.Lock()
	for k := range data {
		want := 1
		if strings.HasSuffix(k, head.ID) || strings.HasSuffix(k, headCheck.ID) {
			want = 0
		}
		if reads[k] != want {
			t.Errorf("expected %d reads for %s, got %d", want, k, reads[k])
		}
	}
	mu.Unlock()
	// 没有主引用的首次上传仍须保护云端标签。
	if err := repo.uploadSyncObjects([]*entity.File{&alternate}, &TrafficStat{}, nil, syncUploadOptions{initial: true}); !errors.Is(err, ErrCloudHistoryMismatch) {
		t.Fatalf("initial upload disagreed with the tagged snapshot: %v", err)
	}
	// 较早的报告与本机一致，但最新快照需要另一版本，应保留待修复项。
	pending := map[string]bool{name: true}
	stats := &TrafficStat{m: &sync.Mutex{}}
	candidates := map[string][]string{file.ID: file.Chunks}
	if err := repo.repairCloudObjects([]string{name}, pending, candidates, stats, nil); err != nil || !pending[name] || stats.APIPut != 0 {
		t.Fatalf("stale report wrote a file: %v %v %+v", err, pending, stats)
	}
	noTags.Store(true)
	// 主引用与待补写的内容一致，冲突只来自没有标签的旧快照。
	if err := repo.uploadSyncObjects([]*entity.File{&alternate}, stats, nil, syncUploadOptions{backup: true}); !errors.Is(err, ErrCloudHistoryMismatch) {
		t.Fatalf("ignored the untagged history: %v", err)
	}
	omitHistory.Store(true)
	if err := repo.uploadSyncObjects([]*entity.File{&alternate}, stats, nil, syncUploadOptions{backup: true}); !errors.Is(err, cloud.ErrCloudCheckFailed) {
		t.Fatalf("accepted an incomplete listing: %v", err)
	}
	omitHistory.Store(false)
	lostLock.Store(true)
	if err := repo.uploadSyncObjects([]*entity.File{file}, stats, nil, syncUploadOptions{initial: true}); !errors.Is(err, ErrCloudSyncChanged) {
		t.Fatalf("forgot the lease after checking tags: %v", err)
	}
	lostLock.Store(false)
	failTags.Store(true)
	if err := repo.uploadSyncObjects([]*entity.File{file}, stats, nil, syncUploadOptions{initial: true}); err == nil {
		t.Fatal("treated tag listing failure as an empty repo")
	}
}

func TestSiYuanLegacyPreviewChecksCachedFile(t *testing.T) {
	root := t.TempDir()
	repo := newAssetTestRepo(t, root, filepath.Join(root, "unused"), "preview", false)
	file := useLegacySyncUploadFile(t, repo, assetTestFile(t, repo, "/seed.txt"))
	local, err := repo.Latest()
	if err != nil {
		t.Fatal(err)
	}
	remote := *local
	remote.ID = util.RandHash()
	other := *file
	other.Chunks = []string{util.Hash([]byte("else"))}
	wrong := newCloudCheckIndex(remote.ID, []*entity.File{&other})
	correct := newCloudCheckIndex(remote.ID, []*entity.File{file})
	var checks atomic.Int32
	records := map[string][]byte{}
	for _, manifest := range []*entity.CheckIndex{wrong, correct} {
		raw, err := json.Marshal(manifest)
		if err != nil {
			t.Fatal(err)
		}
		records[manifest.ID] = repo.store.compressEncoder.EncodeAll(raw, nil)
	}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if strings.HasSuffix(r.URL.Path, "/addTraffic") {
			w.Header().Set("Content-Type", "application/json")
			_, _ = fmt.Fprint(w, `{"code":0}`)
			return
		}
		checks.Add(1)
		if record := records[filepath.Base(r.URL.Path)]; record != nil {
			_, _ = w.Write(record)
			return
		}
		http.NotFound(w, r)
	}))
	defer srv.Close()
	repo.cloud = cloud.NewSiYuan(&cloud.BaseCloud{Conf: &cloud.Conf{Server: srv.URL, Endpoint: srv.URL + "/", Dir: "main", AvailableSize: 1 << 20}})
	remote.CheckIndexID = wrong.ID
	if preview, err := repo.PreviewSyncSource(&remote, nil); !errors.Is(err, ErrCloudHistoryMismatch) {
		t.Errorf("accepted conflicting cached entry: %+v %v", preview, err)
	}
	remote.CheckIndexID = util.RandHash()
	if _, err := repo.PreviewSyncSource(&remote, nil); !errors.Is(err, cloud.ErrCloudCheckFailed) {
		t.Errorf("accepted missing declared check index: %v", err)
	}
	remote.CheckIndexID = correct.ID
	if preview, err := repo.PreviewSyncSource(&remote, nil); err != nil || preview.LocalID != local.ID || preview.UploadFiles+preview.RemoveFiles+preview.OverwriteFiles != 0 {
		t.Errorf("failed to preview matching cached entry: %+v %v", preview, err)
	}
	if n := checks.Load(); n != 3 {
		t.Errorf("got %d reads, want one check per preview", n)
	}
	requireSyncText(t, repo, file.Path, "seed")
}

func TestSiYuanLegacyRetainedMetadata(t *testing.T) {
	// 固定值由思源 kernel/util.GetEtagByHandle 生成，涵盖单块与多块的边界。
	for _, tc := range []struct {
		size int
		tag  string
	}{
		{4 << 20, "Fq-ZaqtuZXvdEmwzoBLIJcBQxSlA"},
		{4<<20 + 1, "lqpHr8kJLAEWQo0D-EI_2IvCGGsJ"},
	} {
		if !matchesSiYuanMetadata(bytes.Repeat([]byte("q"), tc.size), tc.tag) {
			t.Fatalf("wrong tag at %d bytes", tc.size)
		}
	}
	repo := &Repo{Path: t.TempDir()}
	key := "indexes/" + util.RandHash()
	name := filepath.Join(repo.Path, key)
	if err := os.MkdirAll(filepath.Dir(name), 0755); err != nil {
		t.Fatal(err)
	}
	const original = "qqqqqqqq"
	info := &entity.ObjectInfo{ETag: "FmOriWgtmgJ7H1yR9rDtNH733JrH", Size: int64(len(original))}
	var changed atomic.Bool
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		tag := info.ETag
		if changed.Load() {
			tag = "another-version"
		}
		w.Header().Set("ETag", `"`+tag+`"`)
		_, _ = fmt.Fprint(w, original)
	}))
	defer srv.Close()
	backend := cloud.NewSiYuan(&cloud.BaseCloud{Conf: &cloud.Conf{Endpoint: srv.URL + "/"}})
	repo.cloud = backend
	stats := &TrafficStat{}
	for i, content := range []string{original, "modified"} {
		if err := os.WriteFile(name, []byte(content), 0644); err != nil {
			t.Fatal(err)
		}
		data, err := repo.retainedMetadata(backend, key, info, stats)
		if err != nil || string(data) != original || stats.APIGet != i || stats.DownloadBytes != int64(i)*info.Size {
			t.Fatalf("unexpected metadata read: %v %+v", err, stats)
		}
	}
	changed.Store(true)
	if _, err := repo.retainedMetadata(backend, key, info, stats); !errors.Is(err, cloud.ErrCloudCheckFailed) {
		t.Fatalf("accepted version different from listing: %v", err)
	}
}
