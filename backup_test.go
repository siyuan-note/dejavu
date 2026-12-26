// DejaVu - Data snapshot and sync.
// Copyright (c) 2022-present, b3log.org
//
// This program is free software: you can redistribute it and/or modify
// it under the terms of the GNU Affero General Public License as published by
// the Free Software Foundation, either version 3 of the License, or
// (at your option) any later version.
//
// This program is distributed in the hope that it will be useful,
// but WITHOUT ANY WARRANTY; without even the implied warranty of
// MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE. See the
// GNU Affero General Public License for more details.
//
// You should have received a copy of the GNU Affero General Public License
// along with this program. If not, see <https://www.gnu.org/licenses/>.

package dejavu

import (
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/siyuan-note/dejavu/cloud"
	"github.com/siyuan-note/dejavu/entity"
)

var errTestIndexUpload = errors.New("index upload failed")

type trackingLocalCloud struct {
	*cloud.Local
	getRefsFilesCalls atomic.Int32
	indexUploads      atomic.Int32
	tagUploads        atomic.Int32
	failIndexUpload   atomic.Bool
}

func (tracking *trackingLocalCloud) GetRefsFiles() (fileIDs []string, refs []*cloud.Ref, err error) {
	tracking.getRefsFilesCalls.Add(1)
	return tracking.Local.GetRefsFiles()
}

func (tracking *trackingLocalCloud) UploadBytes(filePath string, data []byte, overwrite bool) (int64, error) {
	if strings.HasPrefix(filePath, "indexes/") {
		tracking.indexUploads.Add(1)
		if tracking.failIndexUpload.Load() {
			return 0, errTestIndexUpload
		}
	}
	if strings.HasPrefix(filePath, "refs/tags/") {
		tracking.tagUploads.Add(1)
	}
	return tracking.Local.UploadBytes(filePath, data, overwrite)
}

func TestUploadTagIndexUsesCloudLatestFastPath(t *testing.T) {
	repo, index, tracking := newUploadTagIndexTestRepo(t)
	if err := repo.AddTag(index.ID, "tag-fast"); nil != err {
		t.Fatal(err)
	}

	uploadFileCount, uploadChunkCount, uploadBytes, err := repo.UploadTagIndex("tag-fast", index.ID, map[string]interface{}{})
	if nil != err {
		t.Fatal(err)
	}
	if 1 != uploadFileCount || 0 != uploadChunkCount || 1 > uploadBytes {
		t.Fatalf("unexpected upload result [files=%d, chunks=%d, bytes=%d]", uploadFileCount, uploadChunkCount, uploadBytes)
	}
	if 0 != tracking.getRefsFilesCalls.Load() {
		t.Fatalf("cloud latest fast path called GetRefsFiles [%d] times", tracking.getRefsFilesCalls.Load())
	}
	if 0 != tracking.indexUploads.Load() || 1 != tracking.tagUploads.Load() {
		t.Fatalf("unexpected uploads [indexes=%d, tags=%d]", tracking.indexUploads.Load(), tracking.tagUploads.Load())
	}
}

func TestDownloadTagIndexRetainsCompletedSnapshot(t *testing.T) {
	repo, index, _ := newUploadTagIndexTestRepo(t)
	root := t.TempDir()
	reader := newAssetTestRepo(t, root, repo.cloud.GetConf().Local.Endpoint, "receiver", false)
	if _, _, _, err := reader.DownloadTagIndex("retained", index.ID, nil); err != nil {
		t.Fatal(err)
	}
	if id, err := reader.GetTag("retained"); err != nil || id != index.ID {
		t.Fatalf("downloaded tag = %q, %v", id, err)
	}
	if _, err := reader.Purge(t.Context()); err != nil {
		t.Fatal(err)
	}
	if got := snapshotFileStateContent(t, reader, index, "/doc.txt"); got != "data" {
		t.Fatalf("downloaded snapshot content = %q", got)
	}
}

func TestUploadTagIndexRejectsMovedTag(t *testing.T) {
	repo, index, tracking := newUploadTagIndexTestRepo(t)
	indexSyncUploadFile(t, repo, "/second.txt", "later", 3)
	next, err := repo.Latest()
	if err != nil {
		t.Fatal(err)
	}
	if err := repo.AddTag(next.ID, "moved"); err != nil {
		t.Fatal(err)
	}
	if _, _, _, err := repo.UploadTagIndex("moved", index.ID, nil); err == nil || tracking.tagUploads.Load() != 0 {
		t.Fatalf("uploaded a tag for a different local snapshot: %v", err)
	}
}

func TestUploadTagIndexRepairsSharedObjects(t *testing.T) {
	for _, kind := range []string{"file", "chunk"} {
		t.Run(kind, func(t *testing.T) {
			repo, index, tracking := newUploadTagIndexTestRepo(t)
			if err := repo.AddTag(index.ID, "backup"); err != nil {
				t.Fatal(err)
			}
			file := assetTestFile(t, repo, "/doc.txt")
			id := file.ID
			if kind == "chunk" {
				id = file.Chunks[0]
			}
			key, err := objectKey(id)
			if err != nil {
				t.Fatal(err)
			}
			if err = tracking.RemoveObject(key); err != nil {
				t.Fatal(err)
			}
			if _, _, _, err = repo.UploadTagIndex("backup", index.ID, nil); err != nil {
				t.Fatal(err)
			}
			if _, err = tracking.DownloadObject(key); err != nil {
				t.Fatalf("published tag is missing %s: %v", kind, err)
			}
		})
	}
}

func TestTagRejectsDivergentLegacyRecord(t *testing.T) {
	root := t.TempDir()
	remote := filepath.Join(root, "cloud")
	a := newAssetTestRepo(t, root, remote, "a", false)
	b := newAssetTestRepo(t, root, remote, "b", false)
	const name = "/same-second.txt"
	left := useLegacySyncUploadFile(t, a, indexSyncUploadFile(t, a, name, "first", 2))
	right := useLegacySyncUploadFile(t, b, indexSyncUploadFile(t, b, name, "other", 2))
	if left.ID != right.ID {
		t.Fatal("expected the same legacy ID")
	}
	if _, _, err := a.Sync(nil); err != nil {
		t.Fatal(err)
	}
	published := requireSyncBaseline(t, a)
	local, err := b.Latest()
	if err != nil {
		t.Fatal(err)
	}
	if err = b.AddTag(local.ID, "other"); err != nil {
		t.Fatal(err)
	}
	if _, _, _, err = b.UploadTagIndex("other", local.ID, nil); !errors.Is(err, ErrCloudHistoryMismatch) {
		t.Fatalf("uploaded a different legacy version: %v", err)
	}
	if _, _, _, err = b.DownloadTagIndex("first", published.ID, nil); !errors.Is(err, ErrCloudHistoryMismatch) {
		t.Fatalf("download reused a different legacy version: %v", err)
	}
	if _, err := b.GetTag("first"); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("download created a tag: %v", err)
	}
	if _, err := a.cloud.DownloadObject("refs/tags/other"); !errors.Is(err, cloud.ErrCloudObjectNotFound) {
		t.Fatalf("upload created a tag: %v", err)
	}
	requireSyncText(t, b, name, "other")
}

func TestUploadTagIndexDoesNotUpdateRefAfterIndexUploadFailure(t *testing.T) {
	repo, index, tracking := newUploadTagIndexTestRepo(t)
	writeAssetTestFile(t, repo, "/new.txt", "not synced", 35)
	index, err := repo.Index("new", true, nil)
	if err != nil {
		t.Fatal(err)
	}
	if err := repo.AddTag(index.ID, "tag-fail"); nil != err {
		t.Fatal(err)
	}
	tracking.failIndexUpload.Store(true)

	_, _, _, err = repo.UploadTagIndex("tag-fail", index.ID, map[string]interface{}{})
	if !errors.Is(err, errTestIndexUpload) {
		t.Fatalf("unexpected upload error [%v]", err)
	}
	if 1 != tracking.indexUploads.Load() || 0 != tracking.tagUploads.Load() {
		t.Fatalf("unexpected uploads [indexes=%d, tags=%d]", tracking.indexUploads.Load(), tracking.tagUploads.Load())
	}
}

func newUploadTagIndexTestRepo(t *testing.T) (repo *Repo, index *entity.Index, tracking *trackingLocalCloud) {
	t.Helper()
	tempDir := t.TempDir()
	dataPath := filepath.Join(tempDir, "data")
	repoPath := filepath.Join(tempDir, "repo")
	if err := os.MkdirAll(dataPath, 0755); nil != err {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dataPath, "doc.txt"), []byte("data"), 0644); nil != err {
		t.Fatal(err)
	}

	tracking = &trackingLocalCloud{Local: cloud.NewLocal(&cloud.BaseCloud{Conf: &cloud.Conf{
		Dir:           "main",
		RepoPath:      repoPath,
		AvailableSize: 1024 * 1024 * 1024,
		Local:         &cloud.ConfLocal{Endpoint: filepath.Join(tempDir, "cloud")},
	}})}
	var err error
	repo, err = NewRepo(dataPath, repoPath, filepath.Join(tempDir, "history"), filepath.Join(tempDir, "temp"),
		"device", "Device", "windows", []byte("0123456789abcdef0123456789abcdef"), nil, tracking)
	if nil != err {
		t.Fatal(err)
	}
	index, err = repo.Index("Initial index", false, map[string]interface{}{})
	if nil != err {
		t.Fatal(err)
	}
	if _, _, err = repo.Sync(map[string]interface{}{}); nil != err {
		t.Fatal(err)
	}
	tracking.getRefsFilesCalls.Store(0)
	tracking.indexUploads.Store(0)
	tracking.tagUploads.Store(0)
	return
}

type droppedBackupWrite struct {
	*trackingLocalCloud
	key string
}

func (c droppedBackupWrite) UploadBytes(key string, data []byte, overwrite bool) (int64, error) {
	if key == c.key || (c.key == "check/indexes/" && strings.HasPrefix(key, c.key)) {
		return int64(len(data)), nil
	}
	return c.trackingLocalCloud.UploadBytes(key, data, overwrite)
}

func TestUploadTagIndexConfirmsPublication(t *testing.T) {
	for _, mode := range []string{"index", "tag", "old tag"} {
		t.Run(mode, func(t *testing.T) {
			repo, prior, tracking := newUploadTagIndexTestRepo(t)
			writeAssetTestFile(t, repo, "/added.txt", "not synced", 32)
			next, err := repo.Index("next", true, nil)
			if err != nil {
				t.Fatal(err)
			}
			if next.ID == prior.ID {
				t.Fatal("missing local change")
			}
			const key = "refs/tags/reserved"
			if err = repo.AddTag(next.ID, "reserved"); err != nil {
				t.Fatal(err)
			}
			drop := key
			if mode == "index" {
				drop = "indexes/" + next.ID
			} else if mode == "old tag" {
				if _, err = tracking.UploadBytes(key, []byte(prior.ID), true); err != nil {
					t.Fatal(err)
				}
			}
			repo.cloud = droppedBackupWrite{tracking, drop}
			if _, _, _, err = repo.UploadTagIndex("reserved", next.ID, nil); err == nil {
				t.Error("reported success without a recoverable backup")
			}
			tag, err := tracking.DownloadObject(key)
			if mode == "old tag" {
				if err != nil || string(tag) != prior.ID {
					t.Fatalf("previous backup changed: %q, %v", tag, err)
				}
			} else if !errors.Is(err, cloud.ErrCloudObjectNotFound) {
				t.Fatalf("published incomplete backup: %q, %v", tag, err)
			}
			repo.cloud = tracking
			if _, _, _, err = repo.UploadTagIndex("reserved", next.ID, nil); err != nil {
				t.Fatal(err)
			}
			if tag, err = tracking.DownloadObject(key); err != nil || string(tag) != next.ID {
				t.Fatalf("backup unavailable after retry: %q, %v", tag, err)
			}
		})
	}
}

func TestPurgeChecksLocallyUploadedBackupBeforeFirstCleanup(t *testing.T) {
	for _, idle := range []bool{false, true} {
		name := "immediate"
		if idle {
			name = "after idle cleanup"
		}
		t.Run(name, func(t *testing.T) {
			repo, first, backend := newUploadTagIndexTestRepo(t)
			if err := repo.ConfigureSyncSource("backup origin"); err != nil {
				t.Fatal(err)
			}
			if err := repo.AddTag(first.ID, "offline"); err != nil {
				t.Fatal(err)
			}
			if _, _, _, err := repo.UploadTagIndex("offline", first.ID, nil); err != nil {
				t.Fatal(err)
			}
			hook := &purgeListHook{Cloud: backend, omit: "refs/tags/offline", omitFromTags: true, onList: func(string) {}}
			if idle {
				repo.cloud = hook
				if _, err := repo.PurgeCloud(); err != nil && !errors.Is(err, ErrCloudSyncChanged) {
					t.Fatal(err)
				}
				repo.cloud = backend
			}
			writeAssetTestFile(t, repo, "/doc.txt", "next revision", 33)
			if _, err := repo.Index("next", true, nil); err != nil {
				t.Fatal(err)
			}
			if _, err := repo.SyncUpload(nil); err != nil {
				t.Fatal(err)
			}
			repo.cloud = hook
			if stat, err := repo.PurgeCloud(); !errors.Is(err, ErrCloudSyncChanged) {
				t.Fatalf("cleanup ignored a missing backup: %+v, %v", stat, err)
			}
			if _, err := backend.DownloadObject("indexes/" + first.ID); err != nil {
				t.Fatal(err)
			}
			if err := backend.RemoveObject("refs/tags/offline"); err != nil {
				t.Fatal(err)
			}
			if stat, err := repo.PurgeCloud(); err != nil || stat.Indexes != 1 {
				t.Fatalf("cleanup after backup removal: %+v, %v", stat, err)
			}
		})
	}
}

func TestNewBackupPreservesLegacyVersion(t *testing.T) {
	for _, mode := range []string{"local", "existing", "s3", "webdav"} {
		t.Run(mode, func(t *testing.T) { checkLegacyBackup(t, mode) })
	}
}

func checkLegacyBackup(t *testing.T, mode string) {
	root := t.TempDir()
	dir := filepath.Join(root, "cloud")
	var a, b, c *Repo
	switch mode {
	case "s3":
		server := httptest.NewServer(&syncUploadS3{objects: map[string][]byte{}, puts: map[string]int{}})
		t.Cleanup(server.Close)
		a, b, c = newSyncUploadS3Repo(t, root, "a", server, false), newSyncUploadS3Repo(t, root, "b", server, false), newSyncUploadS3Repo(t, root, "c", server, false)
	case "webdav":
		a, _ = newInterceptedWebDAVRepo(t, func(http.ResponseWriter, *http.Request) bool { return false })
	default:
		a, b, c = newAssetTestRepo(t, root, dir, "a", false), newAssetTestRepo(t, root, dir, "b", false), newAssetTestRepo(t, root, dir, "c", false)
	}
	first := useLegacySyncUploadFile(t, a, indexSyncUploadFile(t, a, "/doc.txt", "before", 2))
	h, err := a.Latest()
	if err != nil {
		t.Fatal(err)
	}
	if mode == "existing" {
		syncAssetTestRepo(t, a)
		h = uploadIndexWithoutVersionsProof(t, a, requireSyncBaseline(t, a))
		if err = a.UpdateLatest(h); err != nil {
			t.Fatal(err)
		}
	}
	if err = a.AddTag(h.ID, "keep"); err != nil {
		t.Fatal(err)
	}
	if mode == "existing" {
		original := a.cloud
		a.cloud = droppedBackupWrite{&trackingLocalCloud{Local: original.(*cloud.Local)}, "indexes/" + h.ID}
		if _, _, _, err = a.UploadTagIndex("keep", h.ID, nil); !errors.Is(err, cloud.ErrCloudCheckFailed) {
			t.Fatalf("unconfirmed upgrade: %v", err)
		}
		if _, err = original.DownloadObject("refs/tags/keep"); !errors.Is(err, cloud.ErrCloudObjectNotFound) {
			t.Fatalf("published before upgrade: %v", err)
		}
		a.cloud = original
	}
	for range 2 {
		if _, _, _, err = a.UploadTagIndex("keep", h.ID, nil); err != nil {
			t.Fatal(err)
		}
	}
	_, saved, err := a.downloadCloudIndex(h.ID, nil)
	if err != nil {
		t.Fatal(err)
	}
	if len(saved.FileVersionsMAC) == 0 {
		t.Error("missing backup proof")
	}
	if local, err := a.Latest(); err != nil || len(local.FileVersionsMAC) != 0 {
		t.Fatalf("changed local snapshot: %v %v", local, err)
	}
	if mode == "webdav" {
		return
	}
	other := useLegacySyncUploadFile(t, b, indexSyncUploadFile(t, b, "/doc.txt", "second", 2))
	if first.ID != other.ID || first.Chunks[0] == other.Chunks[0] {
		t.Fatal("unexpected legacy fixture")
	}
	for _, id := range []string{other.Chunks[0], other.ID} {
		key, _ := objectKey(id)
		if _, err = b.cloud.UploadObject(key, true); err != nil {
			t.Fatal(err)
		}
	}
	if _, _, _, err = c.DownloadIndex(h.ID, nil); !errors.Is(err, ErrCloudHistoryMismatch) {
		t.Errorf("unexpected restore result: %v", err)
	}
	if _, err = c.PurgeCloud(); !errors.Is(err, ErrCloudHistoryMismatch) {
		t.Errorf("unexpected purge result: %v", err)
	}
	key, _ := objectKey(first.Chunks[0])
	if _, err = c.cloud.DownloadObject(key); err != nil {
		t.Fatalf("original chunk lost: %v", err)
	}
}

func TestNewSiYuanBackupIncludesCheckIndex(t *testing.T) {
	repo, _, backend := newUploadTagIndexTestRepo(t)
	writeAssetTestFile(t, repo, "/added.txt", "unsynced", 32)
	index, err := repo.Index("local only", true, nil)
	if err != nil {
		t.Fatal(err)
	}
	files, err := repo.syncIndexFiles(index)
	if err != nil {
		t.Fatal(err)
	}

	// 云端未保存校验清单时，不应上传无法在后台核对的索引。
	repo.cloud = droppedBackupWrite{backend, "check/indexes/"}
	if err = repo.uploadNewSiYuanBackup(index, files, &TrafficStat{}, nil); err == nil {
		t.Fatal("accepted an unconfirmed check index")
	}
	if _, err = backend.DownloadObject("indexes/" + index.ID); !errors.Is(err, cloud.ErrCloudObjectNotFound) {
		t.Fatalf("uploaded backup without check index: %v", err)
	}

	repo.cloud = backend
	traffic := &TrafficStat{}
	if err = repo.uploadNewSiYuanBackup(index, files, traffic, nil); err != nil {
		t.Fatal(err)
	}
	_, stored, err := repo.downloadCloudIndex(index.ID, nil)
	if err != nil || !sameSyncManifest(stored, index) || stored.CheckIndexID == "" {
		t.Fatalf("incomplete backup: %v", err)
	}
	local, err := repo.store.getIndex(index.ID, false)
	if err != nil || index.CheckIndexID != "" || local.CheckIndexID != "" {
		t.Fatalf("local snapshot modified: %v", err)
	}
	data, err := backend.DownloadObject("check/indexes/" + stored.CheckIndexID)
	if err != nil {
		t.Fatal(err)
	}
	raw, err := repo.store.compressDecoder.DecodeAll(data, nil)
	if err != nil {
		t.Fatal(err)
	}
	var check entity.CheckIndex
	if err = json.Unmarshal(raw, &check); err != nil || check.ID != stored.CheckIndexID || check.IndexID != index.ID || len(check.Files) != len(files) {
		t.Fatalf("incorrect check index: %+v, %v", check, err)
	}
	for i, f := range files {
		if check.Files[i].ID != f.ID || !slices.Equal(check.Files[i].Chunks, f.Chunks) {
			t.Fatalf("incomplete file %d", i)
		}
	}
	if traffic.APIGet != 2 || traffic.APIPut != 2 || traffic.UploadFileCount != 2 || traffic.UploadBytes == 0 || traffic.DownloadBytes != traffic.UploadBytes {
		t.Fatalf("unexpected backup requests: %+v", traffic)
	}
}
