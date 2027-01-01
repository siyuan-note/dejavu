package dejavu

import (
	"bytes"
	"crypto/md5"
	"crypto/sha256"
	"encoding/base64"
	"encoding/xml"
	"errors"
	"fmt"
	"io"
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

type purgeS3 struct {
	*syncUploadS3
	gets, versions, batches, singles atomic.Int32
	versioned                        bool
	fault                            string
}

func newPurgeS3(t *testing.T, versioned bool) (*purgeS3, *Repo, *Repo) {
	t.Helper()
	s := &purgeS3{syncUploadS3: &syncUploadS3{objects: map[string][]byte{}, puts: map[string]int{}}, versioned: versioned}
	server := httptest.NewServer(s)
	t.Cleanup(server.Close)
	root := t.TempDir()
	a, b := newSyncUploadS3Repo(t, root, "a", server, false), newSyncUploadS3Repo(t, root, "b", server, false)
	if err := a.ConfigureSyncSource("bucket-a"); err != nil {
		t.Fatal(err)
	}
	return s, a, b
}

func (s *purgeS3) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	q := r.URL.Query()
	key := strings.TrimPrefix(r.URL.Path, "/bucket/")
	if r.Method == "POST" && q.Has("delete") {
		s.mu.Lock()
		defer s.mu.Unlock()
		s.batches.Add(1)
		if s.fault == "unsupported" {
			writeSyncS3Error(w, 405, "MethodNotAllowed")
			return
		}
		var body struct {
			Object []struct {
				Key       string
				VersionId string
			}
		}
		payload, err := io.ReadAll(r.Body)
		sum := md5.Sum(payload)
		if err != nil || r.Header.Get("Content-MD5") != base64.StdEncoding.EncodeToString(sum[:]) {
			http.Error(w, "bad digest", 400)
			return
		}
		if err := xml.Unmarshal(payload, &body); err != nil || len(body.Object) == 0 || len(body.Object) > 1000 {
			http.Error(w, "bad batch", 400)
			return
		}
		fmt.Fprint(w, "<DeleteResult>")
		for i, obj := range body.Object {
			if obj.VersionId != "" || !strings.HasPrefix(obj.Key, "repo/") {
				panic("unexpected purge key")
			}
			if i == 0 && s.fault == "partial" {
				fmt.Fprintf(w, "<Error><Key>%s</Key><Code>AccessDenied</Code></Error>", obj.Key)
				continue
			}
			if i == 0 && s.fault == "incomplete" {
				continue
			}
			delete(s.objects, obj.Key)
			fmt.Fprintf(w, "<Deleted><Key>%s</Key></Deleted>", obj.Key)
		}
		if s.fault == "lost lease" {
			delete(s.objects, "repo/"+lockSyncKey)
		}
		fmt.Fprint(w, "</DeleteResult>")
		return
	}
	if r.Method == "GET" && q.Get("prefix") == "repo/objects/" {
		s.mu.Lock()
		defer s.mu.Unlock()
		versioned := q.Has("versions")
		root, entry, marker := "ListBucketResult", "Contents", q.Get("marker")
		var round int32
		if versioned {
			root, entry, marker = "ListVersionsResult", "Version", q.Get("key-marker")
			round = s.versions.Add(1)
			if s.fault == "late tag" && round == 2 {
				s.objects["repo/refs/tags/late"] = s.objects["repo/refs/latest"]
			}
			if s.fault == "stale version page" && round == 2 {
				fmt.Fprint(w, "<ListVersionsResult><IsTruncated>true</IsTruncated></ListVersionsResult>")
				return
			}
			if s.fault == "denied" {
				writeSyncS3Error(w, 403, "AccessDenied")
				return
			}
		}
		var keys []string
		for k := range s.objects {
			if strings.HasPrefix(k, "repo/objects/") && k > marker {
				keys = append(keys, k)
			}
		}
		slices.Sort(keys)
		fmt.Fprintf(w, "<%s><IsTruncated>%t</IsTruncated>", root, len(keys) > 1000)
		if len(keys) > 1000 {
			keys = keys[:1000]
			fmt.Fprintf(w, "<NextKeyMarker>%s</NextKeyMarker><NextVersionIdMarker>next</NextVersionIdMarker>", keys[999])
		}
		for _, k := range keys {
			data := s.objects[k]
			fmt.Fprintf(w, "<%s><Key>%s</Key><ETag>%s</ETag><LastModified>2026-01-01T00:00:00Z</LastModified><Size>%d</Size>", entry, k, s.tag(k, data), len(data))
			if versioned {
				version := fmt.Sprintf("v%x", sha256.Sum256(data))
				if s.fault == "changed" && round == 2 {
					version += "changed"
				}
				if s.fault == "null" {
					version = "null"
				}
				fmt.Fprintf(w, "<IsLatest>true</IsLatest><VersionId>%s</VersionId>", version)
			}
			fmt.Fprintf(w, "</%s>", entry)
		}
		fmt.Fprintf(w, "</%s>", root)
		return
	}
	if strings.HasPrefix(key, "repo/objects/") {
		if r.Method == "GET" {
			s.gets.Add(1)
			if s.versioned {
				s.mu.Lock()
				w.Header().Set("X-Amz-Version-Id", fmt.Sprintf("v%x", sha256.Sum256(s.objects[key])))
				s.mu.Unlock()
			}
		}
		if r.Method == "DELETE" {
			s.singles.Add(1)
		}
	}
	s.syncUploadS3.ServeHTTP(w, r)
}

func (s *purgeS3) garbage(count int, fault string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.fault = fault
	for i := 0; i < count; i++ {
		s.objects[fmt.Sprintf("repo/objects/ff/%038x", i)] = []byte("garbage")
	}
	s.gets.Store(0)
	s.versions.Store(0)
	s.batches.Store(0)
	s.singles.Store(0)
}

func TestPurgeS3VersionAndLegacyColdRecovery(t *testing.T) {
	for _, versioned := range []bool{false, true} {
		t.Run(fmt.Sprint(versioned), func(t *testing.T) {
			s, a, b := newPurgeS3(t, versioned)
			old := useLegacySyncUploadFile(t, a, indexSyncUploadFile(t, a, "/doc.txt", "before", 2))
			syncAssetTestRepo(t, a)
			tag := requireSyncBaseline(t, a)
			if _, err := a.cloud.UploadBytes("refs/tags/keep", []byte(tag.ID), true); err != nil {
				t.Fatal(err)
			}
			writeAssetTestFile(t, a, "/doc.txt", "latest", 3)
			syncAssetTestRepo(t, a)
			s.garbage(3, "")
			if stat, err := a.PurgeCloud(); err != nil || stat.Objects < 3 || s.gets.Load() < 3 {
				t.Fatalf("cold: %+v %v GET=%d", stat, err, s.gets.Load())
			}
			s.garbage(0, "")
			if stat, err := a.PurgeCloud(); err != nil || *stat != (entity.PurgeStat{}) || s.gets.Load() != 0 || s.batches.Load() != 0 || s.singles.Load() != 0 {
				t.Fatalf("repeat: %+v %v GET=%d", stat, err, s.gets.Load())
			}

			// 模拟旧客户端替换同路径同秒的旧文件。此处保留本地原版本，只有标记快照引用新分块。
			remote := useLegacySyncUploadFile(t, b, indexSyncUploadFile(t, b, "/doc.txt", "tagged", 2))
			if old.ID != remote.ID || old.Chunks[0] == remote.Chunks[0] {
				t.Fatal("expected different chunks for same ID")
			}
			for _, id := range []string{remote.Chunks[0], remote.ID} {
				key, _ := objectKey(id)
				if _, err := b.cloud.UploadObject(key, true); err != nil {
					t.Fatal(err)
				}
			}
			s.garbage(2, "")
			if stat, err := a.PurgeCloud(); !errors.Is(err, ErrCloudHistoryMismatch) || stat != nil || s.batches.Load() != 0 || s.singles.Load() != 0 {
				t.Fatalf("conflicting snapshot: %+v %v", stat, err)
			}
			// 3.9.0 的快照没有摘要，仍按核实后的云端文件保留分块。
			uploadIndexWithoutVersionsProof(t, a, tag)
			s.garbage(2, "")
			stat, err := a.PurgeCloud()
			if err != nil || stat.Objects != 3 || s.batches.Load() != 1 {
				t.Fatalf("changed: %+v %v batches=%d", stat, err, s.batches.Load())
			}
			if gets := s.gets.Load(); gets != 1 {
				t.Fatalf("changed GET=%d", gets)
			}
			cold := newAssetTestRepo(t, t.TempDir(), t.TempDir(), "cold", false)
			cold.cloud = cloud.NewS3(&cloud.BaseCloud{Conf: &cloud.Conf{RepoPath: cold.Path, AvailableSize: 1 << 30, S3: a.cloud.GetConf().S3}}, http.DefaultClient)
			syncAssetTestRepo(t, cold)
			requireSyncText(t, cold, "/doc.txt", "latest")
			_, index, err := cold.downloadCloudIndex(tag.ID, nil)
			if err != nil || !slices.Contains(index.Files, old.ID) {
				t.Fatalf("lost tag: %v", err)
			}
			_, file, err := cold.downloadCloudFile(old.ID, 0, 1, nil)
			if err != nil {
				t.Fatal(err)
			}
			_, chunk, err := cold.downloadCloudChunk(file.Chunks[0], 0, 1, nil)
			if err != nil || string(chunk.Data) != "tagged" {
				t.Fatalf("lost tagged data: %v %v", chunk, err)
			}
		})
	}
}

func TestPurgeS3UnversionedCache(t *testing.T) {
	for _, mode := range []string{"checksum", "opaque", "multipart", "weak", "wrong checksum"} {
		t.Run(mode, func(t *testing.T) {
			s, a, _ := newPurgeS3(t, false)
			seedS3LegacyFiles(t, a, 20)
			syncAssetTestRepo(t, a)
			s.mu.Lock()
			s.objectTag = func(data []byte) string {
				switch mode {
				case "opaque":
					return `"fixed"`
				case "multipart":
					return fmt.Sprintf(`"%x-2"`, md5.Sum(data))
				case "weak":
					return fmt.Sprintf(`W/"%x"`, md5.Sum(data))
				case "wrong checksum":
					return fmt.Sprintf(`"%x"`, md5.Sum(nil))
				default:
					return fmt.Sprintf(`"%x"`, md5.Sum(data))
				}
			}
			s.mu.Unlock()
			if _, err := a.PurgeCloud(); err != nil {
				t.Fatal(err)
			}
			s.garbage(1, "")
			stat, err := a.PurgeCloud()
			if err != nil || stat.Objects != 1 || s.versions.Load() != 0 {
				t.Fatalf("warm purge: %+v %v versions=%d", stat, err, s.versions.Load())
			}
			if gets := s.gets.Load(); mode == "checksum" && gets != 0 || mode != "checksum" && gets < 20 {
				t.Fatalf("warm GET=%d", gets)
			}
			if mode == "checksum" {
				indexSyncUploadFile(t, a, "/added.txt", "next", 4)
				syncAssetTestRepo(t, a)
				s.garbage(1, "")
				if _, err := a.PurgeCloud(); err != nil || s.gets.Load() != 1 {
					t.Fatalf("advanced head: %v GET=%d", err, s.gets.Load())
				}
			}
		})
	}
}

func TestPurgeS3CacheFallback(t *testing.T) {
	for _, fault := range []string{"denied", "null", "tamper", "source", "changed", "missing chunk", "late tag", "stale version page", "damaged index list"} {
		t.Run(fault, func(t *testing.T) {
			s, a, _ := newPurgeS3(t, true)
			syncAssetTestRepo(t, a)
			if _, err := a.PurgeCloud(); err != nil {
				t.Fatal(err)
			}
			if fault == "damaged index list" {
				s.garbage(0, fault)
			} else {
				s.garbage(2, fault)
			}
			switch fault {
			case "tamper":
				key := filepath.Join(a.Path, purgeCacheName)
				saved, err := os.ReadFile(key)
				if err != nil || len(saved) < minimumEncryptedObjectSize || bytes.Contains(saved, []byte("Chunks")) {
					t.Fatal("missing encrypted purge cache")
				}
				saved[len(saved)-1] ^= 1
				if err := os.WriteFile(key, saved, 0600); err != nil {
					t.Fatal(err)
				}
			case "source":
				if err := a.ConfigureSyncSource("bucket-b"); err != nil {
					t.Fatal(err)
				}
			case "damaged index list":
				if _, err := a.cloud.UploadBytes("indexes-v2.json", []byte("corrupt"), true); err != nil {
					t.Fatal(err)
				}
			case "missing chunk":
				key, _ := objectKey(assetTestFile(t, a, "/seed.txt").Chunks[0])
				if err := a.cloud.RemoveObject(key); err != nil {
					t.Fatal(err)
				}
			}
			_, err := a.PurgeCloud()
			switch fault {
			case "changed", "missing chunk", "late tag", "stale version page", "damaged index list":
				if err == nil || s.batches.Load() != 0 {
					t.Fatalf("unsafe purge: %v", err)
				}
				return
			}
			if err != nil || s.gets.Load() == 0 {
				t.Fatalf("missing fallback: %v GET=%d", err, s.gets.Load())
			}
		})
	}
}

func TestPurgeS3Batch(t *testing.T) {
	for _, fault := range []string{"", "unsupported", "partial", "incomplete", "lost lease"} {
		t.Run(fault, func(t *testing.T) {
			s, a, _ := newPurgeS3(t, true)
			syncAssetTestRepo(t, a)
			if _, err := a.PurgeCloud(); err != nil {
				t.Fatal(err)
			}
			count := 12
			if fault == "" || fault == "lost lease" {
				count = 1100
			}
			s.garbage(count, fault)
			stat, err := a.PurgeCloud()
			if fault == "lost lease" {
				if err == nil || s.batches.Load() != 1 || s.singles.Load() != 0 {
					t.Fatalf("continued deletion without lease: %v", err)
				}
				return
			}
			if fault == "partial" || fault == "incomplete" {
				if !errors.Is(err, cloud.ErrCloudCheckFailed) || s.singles.Load() != 0 {
					t.Fatalf("batch result ignored: %v", err)
				}
				return
			}
			if err != nil || stat.Objects != count || s.gets.Load() != 0 {
				t.Fatalf("%+v err=%v GET=%d", stat, err, s.gets.Load())
			}
			if fault == "unsupported" {
				if s.singles.Load() != int32(count) || s.batches.Load() != 1 {
					t.Fatal("missing single delete fallback")
				}
			} else if s.singles.Load() != 0 || s.batches.Load() != 2 {
				t.Fatalf("batches=%d singles=%d", s.batches.Load(), s.singles.Load())
			}
		})
	}
}
