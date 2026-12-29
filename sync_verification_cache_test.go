package dejavu

import (
	"bytes"
	"crypto/md5"
	"errors"
	"fmt"
	"os"
	"testing"

	"github.com/siyuan-note/dejavu/cloud"
)

func TestS3ManualVerificationCache(t *testing.T) {
	backend, a, b := newSyncUploadS3Repos(t)
	// 两台设备分别入库相同的内容，模拟旧客户端下载后重新加密。
	file := indexSyncUploadFile(t, a, "/note.txt", "content", 2)
	indexSyncUploadFile(t, b, "/note.txt", "content", 2)
	if _, err := a.SyncUpload(nil); err != nil {
		t.Fatal(err)
	}
	upload := func(source string, wantReads int) {
		t.Helper()
		if err := b.ConfigureSyncSource(source); err != nil {
			t.Fatal(err)
		}
		backend.mu.Lock()
		reads, checks := backend.objectReads, backend.objectChecks
		backend.mu.Unlock()
		if _, err := b.SyncUpload(nil); err != nil {
			t.Fatal(err)
		}
		backend.mu.Lock()
		defer backend.mu.Unlock()
		if got := backend.objectReads - reads; got != wantReads || backend.objectChecks == checks {
			t.Fatalf("source %s: GET=%d, want %d, lookups=%d", source, got, wantReads, backend.objectChecks-checks)
		}
	}
	upload("one", 4)
	upload("one", 0)
	cache := b.syncCachePath(s3ObjectCache)
	data, err := os.ReadFile(cache)
	if err != nil {
		t.Fatal(err)
	}
	if err = b.ConfigureSyncSource("two"); err != nil {
		t.Fatal(err)
	}
	if err = os.WriteFile(b.syncCachePath(s3ObjectCache), data, 0600); err != nil {
		t.Fatal(err)
	}
	upload("two", 4)
	upload("one", 0)
	// 缓存中的分块长度也必须通过认证。
	damaged := bytes.Replace(data, []byte("\"chunkSize\":7"), []byte("\"chunkSize\":8"), 1)
	if bytes.Equal(data, damaged) {
		t.Fatal("missing decoded chunk length")
	}
	if err = os.WriteFile(cache, damaged, 0600); err != nil {
		t.Fatal(err)
	}
	upload("one", 4)
	upload("one", 0)
	// 同长度改写和缺失必须分别走读回核验及补写，不受缓存影响。
	chunk, _ := objectKey(file.Chunks[0])
	record, _ := objectKey(file.ID)
	backend.mu.Lock()
	backend.objects["repo/"+chunk][0] ^= 1
	delete(backend.objects, "repo/"+record)
	backend.mu.Unlock()
	upload("one", 1)
	upload("one", 0)
	for _, object := range []struct {
		id    string
		chunk bool
	}{{file.ID, false}, {file.Chunks[0], true}} {
		key, _ := objectKey(object.id)
		encoded, err := b.cloud.DownloadObject(key)
		if err != nil || !b.inspectSyncObject(object.id, object.chunk, encoded).valid {
			t.Fatalf("object %s was not repaired: %v", object.id, err)
		}
	}
}

func TestS3ObjectVersionRevalidation(t *testing.T) {
	backend, a, b := newSyncUploadS3Repos(t)
	file := indexSyncUploadFile(t, a, "/note.txt", "content", 2)
	if _, err := a.SyncUpload(nil); err != nil {
		t.Fatal(err)
	}
	ids := []string{file.Chunks[0], file.ID}
	s3 := b.cloud.(*cloud.S3)
	verify := func(want int) {
		t.Helper()
		stats, _ := s3.GetSyncObjects(ids)
		traffic := &TrafficStat{s3Legacy: &s3LegacyVerification{manual: true}}
		sizes := map[string]int64{}
		missing, err := b.checkStoredSyncObjects(ids, 1, stats, sizes, traffic, nil)
		if err != nil || len(missing) != 0 || sizes[ids[0]] != 7 || traffic.APIGet != want {
			t.Fatalf("GET=%d want=%d sizes=%v missing=%v err=%v", traffic.APIGet, want, sizes, missing, err)
		}
	}
	for _, mode := range []string{"distinct", "fixed", "weak", "empty"} {
		if err := b.ConfigureSyncSource(mode); err != nil {
			t.Fatal(err)
		}
		backend.mu.Lock()
		backend.objectTag = func(data []byte) string {
			switch mode {
			case "fixed":
				return "\"same\""
			case "weak":
				return fmt.Sprintf("W/\"%x\"", md5.Sum(data))
			case "empty":
				return ""
			default:
				return fmt.Sprintf("\"revision-%x\"", md5.Sum(data))
			}
		}
		backend.mu.Unlock()
		verify(2)
		if mode == "distinct" {
			verify(0)
		} else {
			verify(2)
		}
	}
	stats, _ := s3.GetSyncObjects(ids)
	backend.mu.Lock()
	backend.objectTag = nil
	backend.mu.Unlock()
	stats[ids[0]] = cloud.SyncObjectStat{Size: stats[ids[0]].Size, ETag: "\"other\""}
	traffic := &TrafficStat{s3Legacy: &s3LegacyVerification{manual: true}}
	if _, err := b.checkStoredSyncObjects(ids, 1, stats, nil, traffic, nil); !errors.Is(err, ErrCloudSyncChanged) {
		t.Fatalf("accepted conflicting LIST and GET: %v", err)
	}
}
