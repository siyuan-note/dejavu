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
	"errors"
	"os"
	"path/filepath"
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

func (tracking *trackingLocalCloud) UploadObject(filePath string, overwrite bool) (length int64, err error) {
	if strings.HasPrefix(filePath, "indexes/") {
		tracking.indexUploads.Add(1)
		if tracking.failIndexUpload.Load() {
			return 0, errTestIndexUpload
		}
	}
	return tracking.Local.UploadObject(filePath, overwrite)
}

func (tracking *trackingLocalCloud) UploadBytes(filePath string, data []byte, overwrite bool) (int64, error) {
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
	if 2 != uploadFileCount || 0 != uploadChunkCount || 1 > uploadBytes {
		t.Fatalf("unexpected upload result [files=%d, chunks=%d, bytes=%d]", uploadFileCount, uploadChunkCount, uploadBytes)
	}
	if 0 != tracking.getRefsFilesCalls.Load() {
		t.Fatalf("cloud latest fast path called GetRefsFiles [%d] times", tracking.getRefsFilesCalls.Load())
	}
	if 1 != tracking.indexUploads.Load() || 1 != tracking.tagUploads.Load() {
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
	if err := repo.AddTag(index.ID, "tag-fail"); nil != err {
		t.Fatal(err)
	}
	tracking.failIndexUpload.Store(true)

	_, _, _, err := repo.UploadTagIndex("tag-fail", index.ID, map[string]interface{}{})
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
