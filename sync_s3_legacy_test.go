package dejavu

import (
	"crypto/md5"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/siyuan-note/dejavu/cloud"
	"github.com/siyuan-note/dejavu/entity"
	"github.com/siyuan-note/dejavu/util"
)

func seedS3LegacyFiles(t *testing.T, r *Repo, count int) []*entity.File {
	t.Helper()
	for i := range count {
		writeAssetTestFile(t, r, fmt.Sprintf("/doc%03d.txt", i), fmt.Sprintf("old%03d", i), 2)
	}
	index, err := r.Index("legacy", true, nil)
	if err != nil {
		t.Fatal(err)
	}
	snapshot := *index
	snapshot.ID = util.RandHash()
	snapshot.Files = append([]string(nil), index.Files...)
	var files []*entity.File
	for i, id := range index.Files {
		file, err := r.store.GetFile(id)
		if err != nil {
			t.Fatal(err)
		}
		if file.Path == "/seed.txt" {
			continue
		}
		old := *file
		old.ID = entity.NewFile(old.Path, old.Size, old.Updated).ID
		if err := r.store.PutFile(&old); err != nil {
			t.Fatal(err)
		}
		snapshot.Files[i] = old.ID
		files = append(files, &old)
	}
	if err := r.UpdateLatest(&snapshot); err != nil {
		t.Fatal(err)
	}
	return files
}

func TestSyncLegacyS3ManualRoundTrip(t *testing.T) {
	backend, a, b := newSyncUploadS3Repos(t)
	const count = 20
	files := seedS3LegacyFiles(t, a, count)
	seedS3LegacyFiles(t, b, count)
	reads := func() int {
		backend.mu.Lock()
		defer backend.mu.Unlock()
		return backend.objectReads
	}
	upload := func() *entity.Index {
		t.Helper()
		if _, err := a.SyncUpload(nil); err != nil {
			t.Fatal(err)
		}
		head, err := a.cloud.GetIndex(requireSyncBaseline(t, a).ID)
		if err != nil || len(head.LegacyObjectsMAC) != sha256.Size {
			t.Fatalf("missing proof on S3 snapshot %v: %v", head, err)
		}
		return head
	}
	upload()
	if err := a.ConfigureSyncSource("s3"); err != nil {
		t.Fatal(err)
	}
	indexSyncUploadFile(t, a, "/change.txt", "one new file", 4)
	before := reads()
	head := upload()
	upload()
	if n := reads() - before; n != 0 {
		t.Fatalf("manual upload reread %d objects", n)
	}
	if err := b.ConfigureSyncSource("s3"); err != nil {
		t.Fatal(err)
	}
	if _, _, err := b.SyncDownload(nil); err != nil {
		t.Fatal(err)
	}
	// 只下载新文件记录和新分块。已有文件的内容相同，但两台设备的本地密文不同。
	if n := reads() - before; n != 2 {
		t.Fatalf("download read %d objects", n)
	}
	requireSyncText(t, b, "/change.txt", "one new file")
	requireSyncText(t, b, "/doc000.txt", "old000")

	// 摘要和续传记录不能替代分块验证，也不能容许同一旧 ID 被其他内容替换。
	chunk, _ := objectKey(files[0].Chunks[0])
	backend.mu.Lock()
	delete(backend.objects, "repo/"+chunk)
	backend.mu.Unlock()
	upload()
	backend.mu.Lock()
	repaired := len(backend.objects["repo/"+chunk]) > 0
	backend.mu.Unlock()
	if !repaired {
		t.Fatal("missing chunk not repaired")
	}
	changed := *files[0]
	changed.Chunks = files[1].Chunks
	key, _ := objectKey(changed.ID)
	data := encodeS3LegacyFile(t, a, &changed)
	backend.mu.Lock()
	backend.objects["repo/"+key] = data
	backend.mu.Unlock()
	if _, err := a.SyncUpload(nil); !errors.Is(err, ErrCloudHistoryMismatch) {
		t.Fatalf("accepted divergent record: %v", err)
	}
	if requireSyncBaseline(t, a).ID != head.ID {
		t.Fatal("advanced baseline after failed verification")
	}
}

func encodeS3LegacyFile(t *testing.T, r *Repo, file *entity.File) []byte {
	t.Helper()
	raw, err := json.Marshal(file)
	if err != nil {
		t.Fatal(err)
	}
	data, err := r.store.encodeData(raw)
	if err != nil {
		t.Fatal(err)
	}
	return data
}

func TestSyncLegacyS3Providers(t *testing.T) {
	const count = 16
	_, r, _ := newSyncUploadS3Repos(t)
	files := seedS3LegacyFiles(t, r, count)
	head := &entity.Index{ID: util.RandHash()}
	head.FileVersionsMAC = r.fileVersionsMAC(head.ID, files)
	objects := map[string][]byte{}
	verified := map[string]legacyFileVersion{}
	for _, file := range files {
		key, _ := objectKey(file.ID)
		data := encodeS3LegacyFile(t, r, file)
		objects["repo/"+key] = data
		tag := fmt.Sprintf("\"%x\"", md5.Sum(data))
		verified[file.ID] = r.legacyVersion(file.ContentID(), downloadedObject{encoded: data, etag: tag})
	}
	proof := r.legacyObjectsMAC(head, files, verified, nil)
	if len(proof) != sha256.Size {
		t.Fatal("no proof for verified MD5 objects")
	}
	for _, mode := range []string{"md5", "weak", "multipart", "opaque", "unquoted", "absent", "constant", "partial", "denied", "old", "mismatch"} {
		t.Run(mode, func(t *testing.T) {
			if err := r.ConfigureSyncSource(mode); err != nil {
				t.Fatal(err)
			}
			tag := func(data []byte) string {
				sum := fmt.Sprintf("%x", md5.Sum(data))
				switch mode {
				case "weak":
					return "W/\"" + sum + "\""
				case "multipart":
					return "\"" + sum + "-2\""
				case "opaque":
					return "\"revision\""
				case "unquoted":
					return sum
				case "absent":
					return ""
				case "constant":
					return "\"" + strings.Repeat("0", 32) + "\""
				default:
					return "\"" + sum + "\""
				}
			}
			var gets, heads atomic.Int32
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
				if prefix := req.URL.Query().Get("prefix"); prefix != "" {
					if mode == "denied" {
						writeSyncS3Error(w, http.StatusForbidden, "AccessDenied")
						return
					}
					w.Header().Set("Content-Type", "application/xml")
					fmt.Fprint(w, "<ListBucketResult><IsTruncated>false</IsTruncated>")
					for key, data := range objects {
						fmt.Fprintf(w, "<Contents><Key>%s</Key><Size>%d</Size><ETag>%s</ETag></Contents>", key, len(data), tag(data))
						if mode == "partial" {
							break
						}
					}
					fmt.Fprint(w, "</ListBucketResult>")
					return
				}
				if req.Method == http.MethodHead {
					heads.Add(1)
				} else {
					gets.Add(1)
				}
				data := objects[strings.TrimPrefix(req.URL.Path, "/bucket/")]
				w.Header().Set("ETag", tag(data))
				_, _ = w.Write(data)
			}))
			defer server.Close()
			r.cloud = cloud.NewS3(&cloud.BaseCloud{Conf: &cloud.Conf{S3: &cloud.ConfS3{Endpoint: server.URL, Region: "us-east-1", Bucket: "bucket", PathStyle: true, AccessKey: "test", SecretKey: "test", Timeout: 5}}}, server.Client())
			index := *head
			index.LegacyObjectsMAC = proof
			if mode == "old" {
				index.LegacyObjectsMAC = nil
			} else if mode == "mismatch" {
				index.LegacyObjectsMAC = make([]byte, sha256.Size)
			}
			stat := &TrafficStat{s3Legacy: &s3LegacyVerification{manual: true}}
			if err := r.verifyLegacySyncFiles(files, nil, stat, nil, nil, &index, nil); err != nil {
				t.Fatal(err)
			}
			want := int32(count)
			if mode == "md5" {
				want = 0
			}
			if gets.Load() != want || heads.Load() != 0 || stat.APIGet != int(want)+1 || (want > 0 && stat.DownloadBytes == 0) {
				t.Fatalf("GET=%d HEAD=%d traffic=%+v", gets.Load(), heads.Load(), stat)
			}
			switch mode {
			case "weak", "multipart", "opaque", "unquoted", "absent", "constant":
				if len(r.legacyObjectsMAC(&index, files, stat.s3Legacy.versions, nil)) != 0 {
					t.Fatal("published an unverified version")
				}
			}
		})
	}
}
