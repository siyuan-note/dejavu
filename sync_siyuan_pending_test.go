package dejavu

import (
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"testing"
	"time"

	"github.com/siyuan-note/dejavu/cloud"
)

func TestSiYuanPendingPublicationRepairsTheNextMergeBase(t *testing.T) {
	root := t.TempDir()
	repo := newAssetTestRepo(t, root, filepath.Join(root, "cloud"), "pending-siyuan", false)
	previous, err := repo.Latest()
	if err != nil {
		t.Fatal(err)
	}
	if err = repo.UpdateLatestSync(previous); err != nil {
		t.Fatal(err)
	}
	writeAssetTestFile(t, repo, "/seed.txt", "first edit already published", 2)
	published, err := repo.Index("published", true, nil)
	if err != nil {
		t.Fatal(err)
	}
	writeAssetTestFile(t, repo, "/seed.txt", "second edit made while cloud was stale", 3)
	local, err := repo.Index("local", true, nil)
	if err != nil {
		t.Fatal(err)
	}
	lease := cloudLockRecord{DeviceID: repo.DeviceID, LeaseID: "test-lease", Time: time.Now().UnixMilli()}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch filepath.Base(r.URL.Path) {
		case "latest":
			_, _ = io.WriteString(w, published.ID)
		case "listRepoObjects":
			w.Header().Set("Content-Type", "application/json")
			_, _ = io.WriteString(w, `{"code":0,"data":{"objects":[]}}`)
		case lockSyncKey:
			_ = json.NewEncoder(w).Encode(lease)
		default:
			http.NotFound(w, r)
		}
	}))
	defer server.Close()
	repo.cloud = cloud.NewSiYuan(&cloud.BaseCloud{Conf: &cloud.Conf{
		Server: server.URL, Endpoint: server.URL + "/", Dir: "test", UserID: "test",
	}})
	repo.cloudLease = &cloudSyncLease{record: lease}
	base := cloudSyncBase{ref: cloudSyncRef{id: previous.ID, exists: true}}
	if err = repo.savePendingSiYuanPublication(base, published.ID, published.ID); err != nil {
		t.Fatal(err)
	}
	if err = repo.reconcilePendingSiYuanPublication(base, previous.ID, nil); !errors.Is(err, ErrSiYuanSyncPublishPending) {
		t.Fatalf("stale read should pause the merge: %v", err)
	}
	if stat, purgeErr := repo.Purge(t.Context()); purgeErr != nil || stat == nil {
		t.Fatalf("purge failed with a pending publication: %+v, %v", stat, purgeErr)
	}
	base.ref.id = published.ID
	if err = repo.reconcilePendingSiYuanPublication(base, published.ID, nil); err != nil {
		t.Fatal(err)
	}
	baseline, err := repo.latestSync(nil)
	if err != nil || baseline.ID != published.ID {
		t.Fatalf("merge base did not advance to the confirmed local snapshot: %+v, %v", baseline, err)
	}
	baselineFiles, err := repo.getFiles(baseline.Files)
	if err != nil {
		t.Fatal(err)
	}
	localFiles, err := repo.getFiles(local.Files)
	if err != nil {
		t.Fatal(err)
	}
	versions := classifySyncFileVersions(baselineFiles, localFiles, baselineFiles)
	if len(versions) != 1 || versions[0].LocalDelta != syncFileUpsert || versions[0].CloudDelta != syncFileUnchanged {
		t.Fatalf("the second local edit became a conflict: %+v", versions)
	}
	if decision := decideSyncFile(versions[0]); decision.Winner != syncFileWinnerLocal || decision.HistoryFile != nil {
		t.Fatalf("the merge did not retain the local edit without a conflict copy: %+v", decision)
	}
	if pending, err := repo.readPendingSiYuanPublication(); err != nil || pending != nil {
		t.Fatalf("confirmed publication was not cleared: %+v, %v", pending, err)
	}
}
