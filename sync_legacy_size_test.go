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
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/siyuan-note/dejavu/cloud"
	"github.com/siyuan-note/dejavu/entity"
	"github.com/siyuan-note/dejavu/util"
)

// 模拟 3.8.8 按磁盘文件汇总大小，但快照和校验清单仍引用同秒内的旧文件记录。
func legacySizeFixture(t *testing.T, repo *Repo, mode string) (*entity.Index, []*entity.File) {
	t.Helper()
	seed := *assetTestFile(t, repo, "/seed.txt")
	if mode == "bad file size" {
		seed.Size++
	}
	file := useLegacySyncUploadFile(t, repo, &seed)
	head := repo.newSyncMergeIndex(map[string]*entity.File{file.Path: file})
	if mode == "mixed" {
		other := indexSyncUploadFile(t, repo, "/other.txt", "other", 2)
		head.Files = append(head.Files, other.ID)
		head.Count++
		head.Size += other.Size
	}
	files, err := repo.syncIndexFiles(head)
	if err != nil {
		t.Fatal(err)
	}
	if mode != "healthy" {
		head.Size += 42
	}
	manifest := newCloudCheckIndex(head.ID, files)
	head.CheckIndexID = manifest.ID
	chunkKey, _ := objectKey(file.Chunks[0])
	var encoded []byte
	switch mode {
	case "no manifest":
		head.CheckIndexID = ""
	case "wrong manifest", "wrong baseline":
		manifest.Files[0].Chunks = []string{util.RandHash()}
	case "proof":
		head.FileVersionsMAC = repo.fileVersionsMAC(head.ID, files)
	case "bad chunk":
		if err = os.WriteFile(filepath.Join(repo.Path, chunkKey), []byte("bad"), 0600); err != nil {
			t.Fatal(err)
		}
	case "cloud chunk", "peer chunk":
		name := filepath.Join(repo.Path, chunkKey)
		if encoded, err = os.ReadFile(name); err != nil {
			t.Fatal(err)
		}
		if err = os.Remove(name); err != nil {
			t.Fatal(err)
		}
		if mode == "peer chunk" {
			repo.SetChunkSource(&testChunkSource{chunks: map[string][]byte{file.Chunks[0]: encoded}})
		}
	}
	if err = repo.UpdateLatest(head); err != nil {
		t.Fatal(err)
	}
	if err = repo.updateLatestSyncSource(head); err != nil {
		t.Fatal(err)
	}
	raw, err := json.Marshal(manifest)
	if err != nil {
		t.Fatal(err)
	}
	packed := repo.store.compressEncoder.EncodeAll(raw, nil)
	var manifests, batches, downloads atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		key := strings.TrimPrefix(r.URL.Path, "/siyuan/test/repo/main/")
		switch key {
		case cloudLatestRef:
			_, _ = w.Write([]byte(head.ID))
		case "indexes/" + head.ID:
			http.ServeFile(w, r, filepath.Join(repo.Path, key))
		case chunkKey:
			downloads.Add(1)
			_, _ = w.Write(encoded)
		case "check/indexes/" + manifest.ID:
			manifests.Add(1)
			_, _ = w.Write(packed)
		case "/apis/siyuan/dejavu/listRepoObjects":
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{"code":0,"data":{"objects":[{"Path":"latest","Size":40}]}}`))
		case "/apis/siyuan/dejavu/getRepoUploadChunks":
			batches.Add(1)
			var request struct{ Chunks []string }
			if json.NewDecoder(r.Body).Decode(&request) != nil || !slices.Equal(request.Chunks, file.Chunks) {
				t.Error("unexpected chunk query")
			}
			missing := []string{}
			if mode == "missing chunk" {
				missing = request.Chunks
			}
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(map[string]any{"code": 0, "data": map[string]any{"chunks": missing}})
		default:
			for _, id := range head.Files {
				if path, _ := objectKey(id); path == key {
					http.ServeFile(w, r, filepath.Join(repo.Path, path))
					return
				}
			}
			http.NotFound(w, r)
		}
	}))
	t.Cleanup(func() {
		var wantBatches, wantDownloads int32
		switch mode {
		case "healthy", "wrong baseline":
		case "advanced", "peer chunk":
			wantBatches = 1
		case "cloud chunk":
			wantDownloads = 1
		default:
			return
		}
		if manifests.Load() != 1 || batches.Load() != wantBatches || downloads.Load() != wantDownloads {
			t.Errorf("manifest reads, chunk batches, chunk downloads = %d, %d, %d, want 1, %d, %d",
				manifests.Load(), batches.Load(), downloads.Load(), wantBatches, wantDownloads)
		}
	})
	t.Cleanup(server.Close)
	repo.cloud = cloud.NewSiYuan(&cloud.BaseCloud{Conf: &cloud.Conf{
		Server: server.URL, Endpoint: server.URL + "/", UserID: "test", Dir: "main", RepoPath: repo.Path,
	}})
	return head, files
}

func TestLegacySyncSizeRecovery(t *testing.T) {
	for _, mode := range []string{"healthy", "same head", "on demand", "edited", "advanced", "wrong baseline", "cloud chunk", "peer chunk",
		"no manifest", "wrong manifest", "proof", "mixed", "manual", "bad chunk", "missing chunk", "bad file size"} {
		t.Run(mode, func(t *testing.T) {
			root := t.TempDir()
			dir := filepath.Join(root, "remote")
			repo := newAssetTestRepo(t, root, dir, "a", mode == "on demand")
			backend := repo.cloud
			head, records := legacySizeFixture(t, repo, mode)
			traffic := &TrafficStat{m: &sync.Mutex{}}
			switch mode {
			case "healthy":
				// 总大小正确的旧快照只在第一次核实清单，不进入分块恢复流程。
				for range 2 {
					if _, _, err := repo.sync(nil, ""); err != nil {
						t.Fatal(err)
					}
				}
				return
			case "bad chunk", "missing chunk", "bad file size":
				// 本地与云端 ID 相同也须核实分块，不能走快速路径确认同步点。
				_, _, err := repo.sync(nil, "")
				if !errors.Is(err, ErrSyncIndexSizeMismatch) || requireSyncBaseline(t, repo).ID != head.ID {
					t.Fatalf("unsafe chunk recovery: %v", err)
				}
				if mode == "missing chunk" && !errors.Is(err, cloud.ErrCloudObjectNotFound) {
					t.Fatalf("lost missing chunk error: %v", err)
				}
				requireSyncText(t, repo, "/seed.txt", "seed")
				return
			case "advanced", "wrong baseline", "cloud chunk", "peer chunk":
				// 另一端已修复总大小，本机仍保留旧快照和同步点。无内容修改时直接采用修复版。
				fixed := repo.newSyncMergeIndex(filesByPath(records))
				recovery := &legacySyncRecovery{versions: legacySyncConflicts{}}
				err := repo.sync0(nil, cloudSyncBase{}, fixed, head, records, recovery, &MergeResult{Time: time.Now()}, traffic, nil)
				if mode == "wrong baseline" {
					if !errors.Is(err, ErrCloudHistoryMismatch) || requireSyncBaseline(t, repo).ID != head.ID {
						t.Fatalf("accepted an inconsistent baseline: %v", err)
					}
					return
				}
				if err != nil {
					t.Fatal(err)
				}
				if requireSyncBaseline(t, repo).ID != fixed.ID {
					t.Fatal("did not adopt the repaired snapshot")
				}
				return
			}
			recovery := &legacySyncRecovery{}
			if mode == "manual" {
				recovery = nil
			}
			want := "seed"
			if mode == "edited" {
				want = "new local edit"
				indexSyncUploadFile(t, repo, "/seed.txt", want, 4)
			}
			files, err := repo.fetchSyncFiles(head, traffic, nil, recovery)
			switch mode {
			case "same head", "on demand", "edited":
				if err != nil {
					t.Fatal(err)
				}
			default:
				if err == nil || files != nil || requireSyncBaseline(t, repo).ID != head.ID {
					t.Fatalf("unsafe size recovery: %v", err)
				}
				requireSyncText(t, repo, "/seed.txt", want)
				return
			}
			// 使用本地后端完成发布，再让新设备读取，保留旧快照和文件对象。
			repo.cloud = backend
			for _, id := range []string{records[0].ID, records[0].Chunks[0]} {
				key, _ := objectKey(id)
				if _, err = backend.UploadObject(key, true); err != nil {
					t.Fatal(err)
				}
			}
			if _, err = backend.UploadObject("indexes/"+head.ID, true); err != nil {
				t.Fatal(err)
			}
			if _, err = backend.UploadBytes(cloudLatestRef, []byte(head.ID), true); err != nil {
				t.Fatal(err)
			}
			latest, err := repo.Latest()
			if err != nil {
				t.Fatal(err)
			}
			if err = repo.tryLockCloud(repo.DeviceID, nil); err != nil {
				t.Fatal(err)
			}
			func() {
				defer repo.unlockCloud(nil)
				var base cloudSyncBase
				if _, _, err = repo.downloadSyncHead(latest, nil, cloudIndexFresh, &base); err != nil {
					t.Fatal(err)
				}
				if err = repo.sync0(nil, base, head, latest, files, recovery, &MergeResult{Time: time.Now()}, traffic, nil); err != nil {
					t.Fatal(err)
				}
			}()
			fixed := requireSyncBaseline(t, repo)
			if fixed.ID == head.ID || fixed.Size != int64(len(want)) {
				t.Fatalf("did not rebuild %+v", fixed)
			}
			original, err := repo.store.getIndex(head.ID, false)
			if err != nil || original.Size != 46 || !slices.Equal(original.Files, head.Files) {
				t.Fatalf("changed original snapshot %v: %v", original, err)
			}
			if _, err = repo.syncIndexFiles(original); !errors.Is(err, cloud.ErrCloudCheckFailed) {
				t.Fatalf("relaxed strict validation: %v", err)
			}
			reader := newAssetTestRepo(t, root, dir, "b", false)
			// 两台设备之前已同步过相同的正文，接收端没有独立编辑。
			previous, err := reader.Latest()
			if err != nil {
				t.Fatal(err)
			}
			if err = reader.updateLatestSyncSource(previous); err != nil {
				t.Fatal(err)
			}
			for _, device := range []*Repo{repo, reader} {
				syncAssetTestRepo(t, device)
				requireSyncText(t, device, "/seed.txt", want)
				if requireSyncBaseline(t, device).ID != fixed.ID {
					t.Fatal("did not converge on the repaired snapshot")
				}
			}
		})
	}
}

func TestLegacySyncSizeSharedChunks(t *testing.T) {
	root := t.TempDir()
	repo := newAssetTestRepo(t, root, filepath.Join(root, "remote"), "a", false)
	_, files := legacySizeFixture(t, repo, "shared")
	traffic := &TrafficStat{m: &sync.Mutex{}}
	recovery := &legacySyncRecovery{}
	if err := repo.verifyLegacySnapshotSize(files, recovery, traffic, nil); err != nil {
		t.Fatal(err)
	}
	// 另一份快照复用相同分块，仍须按每个文件自己的记录核对大小。
	other := *files[0]
	other.Path = "/copy.txt"
	other.Size++
	other.ID = entity.NewFile(other.Path, other.Size, other.Updated).ID
	if err := repo.store.PutFile(&other); err != nil {
		t.Fatal(err)
	}
	if err := repo.verifyLegacySnapshotSize([]*entity.File{&other}, recovery, traffic, nil); err == nil || !strings.Contains(err.Error(), "resource size mismatch") {
		t.Fatalf("shared chunks bypassed file size validation: %v", err)
	}
	if traffic.APIGet != 1 {
		t.Fatalf("queried a shared chunk %d times", traffic.APIGet)
	}
	if err := repo.verifyLegacySnapshotSize(files, &legacySyncRecovery{}, traffic, nil); err != nil || traffic.APIGet != 2 {
		t.Fatalf("new sync must recheck chunk presence: %d, %v", traffic.APIGet, err)
	}
}
