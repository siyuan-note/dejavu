package dejavu

import (
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"path"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/siyuan-note/dejavu/cloud"
)

func TestSiYuanPublishedSyncRefReadback(t *testing.T) {
	previous, published, third := strings.Repeat("a", 40), strings.Repeat("b", 40), strings.Repeat("c", 40)
	for _, test := range []struct {
		name       string
		refs       []string
		blockRead  int
		loseLock   int
		wantReads  int
		wantChecks int
		wantErr    error
		minElapsed time.Duration
	}{
		{name: "current on first read", refs: []string{published}, wantReads: 1, wantChecks: 1},
		{name: "recovers", refs: []string{previous, previous, published}, wantReads: 3, wantChecks: 3, minElapsed: 3900 * time.Millisecond},
		{name: "recovers on later final retry", refs: []string{previous, previous, previous, published}, wantReads: 4, wantChecks: 4, minElapsed: 5500 * time.Millisecond},
		{name: "third version on retry", refs: []string{previous, third}, wantReads: 2, wantChecks: 1, wantErr: ErrCloudSyncChanged, minElapsed: 1400 * time.Millisecond},
		{name: "third version on first read", refs: []string{third}, wantReads: 1, wantErr: ErrCloudSyncChanged},
		{name: "readback deadline", refs: []string{previous}, blockRead: 2, wantReads: 2, wantChecks: 1, wantErr: ErrSiYuanSyncPublishPending},
		{name: "old version persists", refs: []string{previous, previous, previous, previous}, wantReads: 4, wantChecks: 3, wantErr: ErrSiYuanSyncPublishPending},
		{name: "lock lost before retry", refs: []string{previous}, loseLock: 1, wantReads: 1, wantChecks: 1, wantErr: ErrCloudSyncChanged},
		{name: "lock lost during retry", refs: []string{previous, published}, loseLock: 2, wantReads: 2, wantChecks: 2, wantErr: ErrCloudSyncChanged},
	} {
		t.Run(test.name, func(t *testing.T) {
			var reads, checks atomic.Int32
			record := cloudLockRecord{DeviceID: "device", LeaseID: "lease", Time: time.Now().UnixMilli()}
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				switch path.Base(r.URL.Path) {
				case "latest":
					index := int(reads.Add(1))
					if index == test.blockRead {
						<-r.Context().Done()
						return
					}
					if index > len(test.refs) {
						t.Errorf("unexpected reference GET %d", index)
						w.WriteHeader(http.StatusBadRequest)
						return
					}
					_, _ = io.WriteString(w, test.refs[index-1])
				case lockSyncKey:
					observed := record
					if int(checks.Add(1)) == test.loseLock {
						observed.LeaseID = "other"
					}
					_ = json.NewEncoder(w).Encode(observed)
				default:
					http.NotFound(w, r)
				}
			}))
			defer server.Close()
			backend := cloud.NewSiYuan(&cloud.BaseCloud{Conf: &cloud.Conf{Endpoint: server.URL + "/", Dir: "test", UserID: "test"}})
			repo := &Repo{cloud: backend, cloudLease: &cloudSyncLease{record: record}}
			started := time.Now()
			err := repo.verifyPublishedCloudSyncRef(cloudSyncRef{id: previous, exists: true}, published)
			elapsed := time.Since(started)
			if test.blockRead != 0 && elapsed > siYuanReadbackRetryTimeout+time.Second {
				t.Fatalf("stalled request exceeded the readback deadline: %s", elapsed)
			}
			if elapsed < test.minElapsed {
				t.Fatalf("readback completed too early: %s, want at least %s", elapsed, test.minElapsed)
			}
			if !errors.Is(err, test.wantErr) {
				t.Fatalf("error = %v, want %v", err, test.wantErr)
			}
			if errors.Is(err, ErrSiYuanSyncPublishPending) != (test.wantErr == ErrSiYuanSyncPublishPending) {
				t.Fatalf("readback result was misclassified: %v", err)
			}
			if int(reads.Load()) != test.wantReads || int(checks.Load()) != test.wantChecks {
				t.Fatalf("readbacks = %d, lock checks = %d, want %d and %d", reads.Load(), checks.Load(), test.wantReads, test.wantChecks)
			}
		})
	}
}
