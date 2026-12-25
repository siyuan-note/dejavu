package dejavu

import (
	"bytes"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"testing"
	"time"

	"github.com/88250/gulu"
	"github.com/siyuan-note/dejavu/cloud"
	"github.com/siyuan-note/dejavu/entity"
)

type indexDownloadReply struct {
	data []byte
	err  error
}

const (
	expectedIndexID = "0123456789abcdef0123456789abcdef01234567"
	otherIndexID    = "fedcba9876543210fedcba9876543210fedcba98"
)

type indexDownloadCloud struct {
	cloud.Cloud
	replies       []indexDownloadReply
	downloads     int
	uploads       int
	removes       int
	lease, stored []byte
}

func (c *indexDownloadCloud) DownloadObject(key string) ([]byte, error) {
	if key == lockSyncKey && c.lease != nil {
		return c.lease, nil
	}
	i := c.downloads
	c.downloads++
	if key == cloudHistoryKey && c.stored != nil {
		return c.stored, nil
	}
	if i >= len(c.replies) {
		i = len(c.replies) - 1
	}
	return c.replies[i].data, c.replies[i].err
}

func (c *indexDownloadCloud) UploadBytes(key string, data []byte, _ bool) (int64, error) {
	c.uploads++
	if key == cloudHistoryKey {
		c.stored = data
		return int64(len(data)), nil
	}
	return 0, nil
}

func (c *indexDownloadCloud) RemoveObject(string) error {
	c.removes++
	return nil
}

func newIndexDownloadRepo(t *testing.T, c *indexDownloadCloud) *Repo {
	t.Helper()
	dir := t.TempDir()
	store, err := NewStore(dir, []byte("0123456789abcdef"))
	if nil != err {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		store.compressEncoder.Close()
		store.compressDecoder.Close()
	})
	return &Repo{Path: dir, store: store, cloud: c}
}

func TestCloudChunkHashMismatch(t *testing.T) {
	c := &indexDownloadCloud{}
	repo := newIndexDownloadRepo(t, c)
	data, err := repo.store.encodeData([]byte("wrong chunk"))
	if err != nil {
		t.Fatal(err)
	}
	c.replies = []indexDownloadReply{{data: data}}
	if _, chunk, err := repo.downloadCloudChunk(expectedIndexID, 1, 1, nil); chunk != nil || !errors.Is(err, ErrCloudChunkMismatch) || !errors.Is(err, ErrRepoFatal) {
		t.Fatalf("unexpected chunk=%v, err=%v", chunk, err)
	}
}

func TestCloudObjectDownloadValidatesID(t *testing.T) {
	backend := &indexDownloadCloud{}
	repo := &Repo{cloud: backend}
	for _, id := range []string{"", "a"} {
		if _, file, err := repo.downloadCloudFile(id, 1, 1, nil); file != nil || !errors.Is(err, errInvalidObjectID) {
			t.Fatalf("invalid file ID %q returned file %v and error %v", id, file, err)
		}
		if _, chunk, err := repo.downloadCloudChunk(id, 1, 1, nil); chunk != nil || !errors.Is(err, errInvalidObjectID) {
			t.Fatalf("invalid chunk ID %q returned chunk %v and error %v", id, chunk, err)
		}
	}
	if backend.downloads != 0 {
		t.Fatalf("invalid IDs reached the backend %d times", backend.downloads)
	}
}

func TestCloudFileMetadataID(t *testing.T) {
	const otherFileID = "fedcba9876543210fedcba9876543210fedcba98"
	want := &entity.File{Path: "/example.sy", Size: 27, Chunks: []string{otherFileID, expectedIndexID}}
	fileID := want.ContentID()
	want.ID = fileID
	data, err := gulu.JSON.MarshalJSON(want)
	if err != nil {
		t.Fatal(err)
	}

	got, err := decodeCloudFile(fileID, data)
	if err != nil || got == nil || got.ID != want.ID || got.Size != want.Size || !slices.Equal(got.Chunks, want.Chunks) {
		t.Fatalf("matching ID returned file %+v and error %v", got, err)
	}
	if got, err := decodeCloudFile(otherFileID, data); got != nil || !errors.Is(err, ErrCloudFileMismatch) {
		t.Fatalf("different ID returned file %+v and error %v", got, err)
	}
	if got, err := decodeCloudFile(fileID, []byte(`{}`)); got != nil || !errors.Is(err, ErrCloudFileMismatch) {
		t.Fatalf("missing ID returned file %+v and error %v", got, err)
	}
}

func TestCloudLatestRejectsMissingHistoryField(t *testing.T) {
	_, r, _ := newSyncUploadS3Repos(t)
	for _, body := range []string{`{}`, `{"indexes":null}`, `{"indexes":[]}`} {
		encoded := r.store.compressEncoder.EncodeAll([]byte(body), nil)
		if _, err := r.cloud.UploadBytes("indexes-v2.json", encoded, true); err != nil {
			t.Fatal(err)
		}
		_, _, err := r.downloadCloudLatest0(nil, cloudIndexFresh, &cloudSyncBase{})
		if (err != nil) != (body == "{}") {
			t.Fatalf("unexpected empty history classification: %s %v", body, err)
		}
	}
}

func TestCloudIndexDownloadRetry(t *testing.T) {
	for _, bad := range []string{"zstd", "json", "id", "partial", "empty", "size", "invalid-file"} {
		t.Run(bad, func(t *testing.T) {
			c := &indexDownloadCloud{}
			repo := newIndexDownloadRepo(t, c)
			encode := func(s string) []byte { return repo.store.compressEncoder.EncodeAll([]byte(s), nil) }
			good := encode(fmt.Sprintf(`{"id":"%s","files":["%s"]}`, expectedIndexID, otherIndexID))
			invalid := []byte("not zstd")
			switch bad {
			case "json":
				invalid = encode("{\"id\":\"\x04\"}")
			case "id":
				invalid = encode(fmt.Sprintf(`{"id":"%s"}`, otherIndexID))
			case "partial":
				invalid = encode(fmt.Sprintf(`{"id":"%s","systemName":"stale",`, expectedIndexID))
			case "empty":
				invalid = encode(fmt.Sprintf(`{"id":"%s","files":[]}`, expectedIndexID))
			case "size":
				invalid = encode(fmt.Sprintf(`{"id":"%s","files":["%s"],"size":-1}`, expectedIndexID, otherIndexID))
			case "invalid-file":
				invalid = encode(fmt.Sprintf(`{"id":"%s","files":["invalid"]}`, expectedIndexID))
			}
			c.replies = []indexDownloadReply{{data: invalid}, {data: good}}
			n, index, err := repo.downloadCloudIndex(expectedIndexID, nil)
			if nil != err || expectedIndexID != index.ID || "" != index.SystemName || 2 != c.downloads {
				t.Fatalf("unexpected retry result: index=%+v, downloads=%d, err=%v", index, c.downloads, err)
			}
			if n != int64(len(invalid)+len(good)) || 0 != c.uploads || 0 != c.removes {
				t.Fatalf("unexpected traffic or mutation: bytes=%d, cloud=%+v", n, c)
			}
		})
	}
}

func TestCloudIndexDownloadDoesNotRetryAuthentication(t *testing.T) {
	for _, transport := range []bool{true, false} {
		t.Run(fmt.Sprint(transport), func(t *testing.T) {
			c := &indexDownloadCloud{}
			repo := newIndexDownloadRepo(t, c)
			want := cloud.ErrCloudAuthFailed
			c.replies = []indexDownloadReply{{err: want}}
			if !transport {
				want = cloud.ErrDecryptFailed
				index := &entity.Index{ID: expectedIndexID, Count: 1, Files: []string{otherIndexID}}
				index.InitAESKeyVerifyVal([]byte("fedcba9876543210"))
				data, err := gulu.JSON.MarshalJSON(index)
				if nil != err {
					t.Fatal(err)
				}
				c.replies = []indexDownloadReply{{data: repo.store.compressEncoder.EncodeAll(data, nil)}}
			}
			_, _, err := repo.downloadCloudIndex(expectedIndexID, nil)
			if !errors.Is(err, want) || 1 != c.downloads || 0 != c.uploads || 0 != c.removes {
				t.Fatalf("unexpected authentication result: cloud=%+v, err=%v", c, err)
			}
		})
	}
}

func TestCloudTraversalIndexIDIsRejected(t *testing.T) {
	traversalID := "..//../././././data/notebook/document.sy"
	if 40 != len(traversalID) {
		t.Fatalf("test ID is not 40 bytes: %d", len(traversalID))
	}

	latestCloud := &indexDownloadCloud{replies: []indexDownloadReply{{data: []byte(traversalID)}}}
	latestRepo := newIndexDownloadRepo(t, latestCloud)
	if _, _, err := latestRepo.downloadCloudLatest(nil); !errors.Is(err, errInvalidIndexID) {
		t.Fatalf("download accepted traversal latest ID: %v", err)
	}
	if 1 != latestCloud.downloads {
		t.Fatalf("invalid latest ID still requested the index: %d", latestCloud.downloads)
	}

	indexCloud := &indexDownloadCloud{}
	indexRepo := newIndexDownloadRepo(t, indexCloud)
	if _, _, err := indexRepo.downloadCloudIndex(traversalID, nil); !errors.Is(err, errInvalidIndexID) {
		t.Fatalf("download accepted traversal index ID: %v", err)
	}
	if 0 != indexCloud.downloads {
		t.Fatalf("invalid index ID still reached the cloud: %d", indexCloud.downloads)
	}
}

func TestCloudIndexesRetryPreservesData(t *testing.T) {
	for _, mode := range []string{"decode", "json", "empty", "null", "null entry", "missing field", "invalid entry", "disappeared", "recovered", "missing"} {
		t.Run(mode, func(t *testing.T) {
			c := &indexDownloadCloud{}
			repo := newIndexDownloadRepo(t, c)
			encode := func(s string) []byte { return repo.store.compressEncoder.EncodeAll([]byte(s), nil) }
			invalid := []byte("invalid zstd")
			switch mode {
			case "json":
				invalid = encode("{\"indexes\":\"\x04\"}")
			case "empty":
				invalid = nil
			case "null":
				invalid = encode("null")
			case "missing field":
				invalid = encode("{}")
			case "invalid entry":
				invalid = encode("{\"indexes\":[{\"id\":\"bad\"}]}")
			case "null entry":
				invalid = encode(`{"indexes":[null]}`)
			}
			c.replies = []indexDownloadReply{{data: invalid}}
			wantAttempts, wantUploads := 3, 0
			switch mode {
			case "disappeared":
				c.replies = append(c.replies, indexDownloadReply{err: cloud.ErrCloudObjectNotFound})
				wantAttempts = 2
			case "recovered":
				c.replies = append(c.replies, indexDownloadReply{data: encode(`{"indexes":[{"id":"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"}]}`)})
				wantAttempts, wantUploads = 2, 1
			case "missing":
				c.replies = []indexDownloadReply{{err: cloud.ErrCloudObjectNotFound}}
				wantAttempts, wantUploads = 1, 1
			}
			file := filepath.Join(repo.Path, "indexes-v2.json")
			original := []byte("preserve local original")
			if err := os.WriteFile(file, original, 0644); nil != err {
				t.Fatal(err)
			}
			record := cloudLockRecord{DeviceID: "test", Time: time.Now().UnixMilli()}
			repo.cloudLease = &cloudSyncLease{record: record}
			c.lease, _ = gulu.JSON.MarshalJSON(record)
			err := repo.updateCloudIndexesV2(&entity.Index{ID: "latest"}, &TrafficStat{}, nil)
			if (nil == err) != (1 == wantUploads) || c.downloads != wantAttempts+2*wantUploads || c.uploads != wantUploads || 0 != c.removes {
				t.Fatalf("unexpected update result: cloud=%+v, err=%v", c, err)
			}
			if "disappeared" == mode && errors.Is(err, cloud.ErrCloudObjectNotFound) {
				t.Fatal("corrupt object became a missing object")
			}
			data, readErr := os.ReadFile(file)
			if nil != readErr {
				t.Fatal(readErr)
			}
			if 0 == wantUploads {
				if !bytes.Equal(data, original) {
					t.Fatal("local original was overwritten")
				}
			} else {
				data, err = repo.store.compressDecoder.DecodeAll(data, nil)
				if nil != err {
					t.Fatal(err)
				}
				var indexes cloud.Indexes
				if err = gulu.JSON.UnmarshalJSON(data, &indexes); nil != err {
					t.Fatal(err)
				}
				if 0 == len(indexes.Indexes) || "latest" != indexes.Indexes[0].ID {
					t.Fatalf("missing latest: %s", data)
				}
				if "recovered" == mode && (2 != len(indexes.Indexes) || "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa" != indexes.Indexes[1].ID) {
					t.Fatalf("lost history: %s", data)
				}
			}
		})
	}
}

func TestCloudLockReadPreservesLock(t *testing.T) {
	downloadErr := errors.New("download failed")
	for _, tc := range []struct {
		name string
		data string
		err  error
		want error
	}{
		{name: "download", data: "<error>", err: downloadErr, want: downloadErr},
		{name: "download with valid body", data: `{"deviceID":"self","time":1}`, err: downloadErr, want: downloadErr},
		{name: "xml", data: "<error>"},
		{name: "null", data: "null"},
		{name: "missing fields", data: "{}"},
		{name: "wrong type", data: `{"deviceID":123,"time":"bad"}`},
		{name: "missing time", data: `{"deviceID":"self"}`},
		{name: "held", data: fmt.Sprintf(`{"deviceID":"other","time":%d}`, time.Now().UnixMilli()), want: ErrCloudLocked},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := &indexDownloadCloud{replies: []indexDownloadReply{{data: []byte(tc.data), err: tc.err}}}
			repo := newIndexDownloadRepo(t, c)
			err := repo.lockCloud("self", nil)
			if nil == err || (nil != tc.want && !errors.Is(err, tc.want)) || 0 != c.uploads || 0 != c.removes {
				t.Fatalf("unexpected lock result: cloud=%+v, err=%v", c, err)
			}
			entries, err := os.ReadDir(repo.Path)
			if nil != err || 0 != len(entries) {
				t.Fatalf("unexpected local lock write: entries=%v, err=%v", entries, err)
			}
		})
	}
}

func TestCloudLockValidAcquisition(t *testing.T) {
	for _, tc := range []indexDownloadReply{
		{err: cloud.ErrCloudObjectNotFound},
		{data: []byte(`{"deviceID":"other","time":1}`)},
		{data: []byte(fmt.Sprintf(`{"deviceID":"self","time":%d}`, time.Now().UnixMilli()))},
	} {
		c := &indexDownloadCloud{replies: []indexDownloadReply{tc}}
		repo := newIndexDownloadRepo(t, c)
		if err := repo.lockCloud("self", nil); nil != err || 1 != c.uploads || 0 != c.removes {
			t.Fatalf("unexpected acquisition result: cloud=%+v, err=%v", c, err)
		}
	}
}
