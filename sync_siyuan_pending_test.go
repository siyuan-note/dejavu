package dejavu

import (
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	"github.com/siyuan-note/dejavu/cloud"
)

func TestSiYuanPendingPublicationRecoversHistoryAndNotification(t *testing.T) {
	root := t.TempDir()
	repo := newAssetTestRepo(t, root, filepath.Join(root, "cloud"), "pending", false)
	previous, err := repo.Latest()
	if err != nil {
		t.Fatal(err)
	}
	if err = repo.UpdateLatestSync(previous); err != nil {
		t.Fatal(err)
	}
	writeAssetTestFile(t, repo, "/seed.txt", "published", 3)
	published, err := repo.Index("published", true, nil)
	if err != nil {
		t.Fatal(err)
	}
	_, encoded, err := repo.store.readIndex(published.ID, false)
	if err != nil {
		t.Fatal(err)
	}
	base := cloudSyncBase{ref: cloudSyncRef{id: previous.ID, exists: true}}
	sequence := base.sequence
	if err = repo.publishSyncSequence(&sequence, published.ID); err != nil {
		t.Fatal(err)
	}
	if current := repo.getSeqNumLatest(); current.number != 1 || current.id != published.ID {
		t.Fatalf("recovered sequence: %+v", current)
	}
	lease := cloudLockRecord{DeviceID: repo.DeviceID, LeaseID: "test-lease", Time: time.Now().UnixMilli()}
	var reads atomic.Int32
	history := repo.store.compressEncoder.EncodeAll([]byte(`{"indexes":[{"id":"`+published.ID+`"}]}`), nil)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch filepath.Base(r.URL.Path) {
		case "latest":
			_, _ = io.WriteString(w, published.ID)
		case published.ID:
			_, _ = w.Write(encoded)
		case "listRepoObjects":
			w.Header().Set("Content-Type", "application/json")
			_, _ = io.WriteString(w, `{"code":0,"data":{"objects":[{"Path":"latest","Size":40},{"Path":"latest-1-`+published.ID+`","Size":40}]}}`)
		case lockSyncKey:
			_ = json.NewEncoder(w).Encode(lease)
		case cloudHistoryKey:
			reads.Add(1)
			_, _ = w.Write(history)
		default:
			http.NotFound(w, r)
		}
	}))
	defer server.Close()
	repo.cloud = cloud.NewSiYuan(&cloud.BaseCloud{Conf: &cloud.Conf{
		Server: server.URL, Endpoint: server.URL + "/", Dir: "test", UserID: "test",
	}})
	repo.cloudLease = &cloudSyncLease{record: lease}
	if err = repo.savePendingSiYuanPublication(base, published.ID, published.ID); err != nil {
		t.Fatal(err)
	}
	for _, want := range []bool{true, false} {
		result, _, err := repo.sync(nil, "")
		if err != nil || result.RecoveredPublication != want || reads.Load() != 1 {
			t.Fatalf("notification=%v history reads=%d want=%v err=%v", result.RecoveredPublication, reads.Load(), want, err)
		}
		if pending, err := repo.pendingHistory(); pending != "" || err != nil {
			t.Fatalf("pending history %s: %v", pending, err)
		}
	}
}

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
			_, _ = io.WriteString(w, `{"code":0,"data":{"objects":[{"Path":"latest-1-`+published.ID+`","Size":40}]}}`)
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
	if _, err = repo.reconcilePendingSiYuanPublication(&base, previous.ID, nil); !errors.Is(err, ErrSiYuanSyncPublishPending) {
		t.Fatalf("stale read should pause the merge: %v", err)
	}
	if stat, purgeErr := repo.Purge(t.Context()); purgeErr != nil || stat == nil {
		t.Fatalf("purge failed with a pending publication: %+v, %v", stat, purgeErr)
	}
	base.ref.id = published.ID
	base.sequence = repo.getSeqNumLatest()
	if base.sequence.id != published.ID {
		t.Fatalf("missing sequence: %+v", base.sequence)
	}
	if _, err = repo.reconcilePendingSiYuanPublication(&base, published.ID, nil); err != nil {
		t.Fatal(err)
	}
	if history, err := repo.pendingHistory(); history != published.ID || err != nil {
		t.Fatalf("missing history retry: %q %v", history, err)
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
