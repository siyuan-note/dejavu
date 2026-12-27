package dejavu

import (
	"errors"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/siyuan-note/dejavu/cloud"
	"github.com/siyuan-note/dejavu/entity"
)

func newAssetTestRepo(t *testing.T, base, remote, device string, onDemand bool) *Repo {
	t.Helper()
	dir := filepath.Join(base, device)
	repoPath := filepath.Join(dir, "repo")
	backend := cloud.NewLocal(&cloud.BaseCloud{Conf: &cloud.Conf{Dir: "main", RepoPath: repoPath,
		AvailableSize: 1024 * 1024 * 1024, Local: &cloud.ConfLocal{Endpoint: remote}}})
	repo, err := NewRepoWithOptions(Options{
		DataPath: filepath.Join(dir, "data"), RepoPath: repoPath, HistoryPath: filepath.Join(dir, "history"), TempPath: filepath.Join(dir, "temp"),
		DeviceID: device, DeviceName: device, DeviceOS: "windows", AESKey: []byte("0123456789abcdef0123456789abcdef"), Cloud: backend,
		IgnoreRulePath: ".siyuan/syncignore",
	})
	if err != nil {
		t.Fatal(err)
	}
	writeAssetTestFile(t, repo, "/seed.txt", "seed", 1)
	if err = repo.ConfigureAssetDownloads(onDemand, filepath.Join(dir, "conf", "assets"), "test-scope"); err != nil {
		t.Fatal(err)
	}
	if _, err = repo.Index("seed", false, nil); err != nil {
		t.Fatal(err)
	}
	return repo
}

func writeAssetTestFile(t *testing.T, repo *Repo, p, data string, tick int64) {
	t.Helper()
	abs := repo.absPath(p)
	if err := os.MkdirAll(filepath.Dir(abs), 0755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(abs, []byte(data), 0644); err != nil {
		t.Fatal(err)
	}
	stamp := time.Unix(1700000000+tick, 0)
	if err := os.Chtimes(abs, stamp, stamp); err != nil {
		t.Fatal(err)
	}
}

func syncAssetTestRepo(t *testing.T, repo *Repo) {
	t.Helper()
	if _, err := repo.Index("test", true, nil); err != nil {
		t.Fatal(err)
	}
	if _, _, err := repo.Sync(nil); err != nil {
		t.Fatal(err)
	}
	id, _, err := repo.AssetDownloadChanges()
	if err != nil {
		t.Fatal(err)
	}
	if err = repo.AcknowledgeAssetDownloadChanges(id); err != nil {
		t.Fatal(err)
	}
}

func assetTestFile(t *testing.T, repo *Repo, p string) *entity.File {
	t.Helper()
	index, err := repo.Latest()
	if err != nil {
		t.Fatal(err)
	}
	files, err := repo.GetFiles(index)
	if err != nil {
		t.Fatal(err)
	}
	for _, f := range files {
		if f.Path == p {
			return f
		}
	}
	t.Fatalf("file absent from logical index: %s", p)
	return nil
}

func TestAssetDownloadsSyncAndHydrate(t *testing.T) {
	base := t.TempDir()
	remote := filepath.Join(base, "cloud")
	full := newAssetTestRepo(t, base, remote, "full", false)
	writeAssetTestFile(t, full, "/assets/test.bin", "version one", 2)
	writeAssetTestFile(t, full, "/20260918000000-abcdefg/20260918000001-hijklmn/assets/nested.bin", "nested data", 2)
	writeAssetTestFile(t, full, "/assets/ocr-texts.json", "{}", 2)
	writeAssetTestFile(t, full, "/assets/test.sya", "annotations", 2)
	syncAssetTestRepo(t, full)
	partial := newAssetTestRepo(t, base, remote, "partial", true)
	syncAssetTestRepo(t, partial)
	deferred, err := partial.DeferredAssets()
	if err != nil || len(deferred) != 2 {
		t.Fatalf("deferred=%v err=%v", deferred, err)
	}
	for _, p := range []string{"/assets/test.bin", "/20260918000000-abcdefg/20260918000001-hijklmn/assets/nested.bin"} {
		if _, err = os.Stat(partial.absPath(p)); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("unexpected local asset: %s, %v", p, err)
		}
		for _, chunk := range assetTestFile(t, partial, p).Chunks {
			if _, err = partial.store.Stat(chunk); !errors.Is(err, os.ErrNotExist) {
				t.Fatalf("unexpected local chunk: %s, %v", chunk, err)
			}
		}
	}
	for _, p := range []string{"/assets/ocr-texts.json", "/assets/test.sya"} {
		if _, err = os.Stat(partial.absPath(p)); err != nil {
			t.Fatal(err)
		}
	}
	if err = os.Remove(filepath.Join(partial.Path, "full-latest.json")); err != nil {
		t.Fatal(err)
	}
	writeAssetTestFile(t, partial, "/local.txt", "local document change", 3)
	syncAssetTestRepo(t, partial)
	if err = partial.ConfigureAssetDownloads(true, partial.assetDownloads.path, "test-scope"); err != nil {
		t.Fatal(err)
	}
	syncAssetTestRepo(t, full)
	writeAssetTestFile(t, full, "/assets/test.bin", "version two", 4)
	syncAssetTestRepo(t, full)
	syncAssetTestRepo(t, partial)
	if got := assetTestFile(t, partial, "/assets/test.bin"); got.Updated != time.Unix(1700000004, 0).UnixMilli() {
		t.Fatalf("old logical version: %+v", got)
	}
	if downloaded, ensureErr := partial.EnsureAsset("assets/test.bin", nil); ensureErr != nil || !downloaded {
		t.Fatalf("hydrate=%v err=%v", downloaded, ensureErr)
	}
	if data, readErr := os.ReadFile(partial.absPath("/assets/test.bin")); readErr != nil || string(data) != "version two" {
		t.Fatalf("data=%q err=%v", data, readErr)
	}
	writeAssetTestFile(t, full, "/assets/test.bin", "version three", 5)
	syncAssetTestRepo(t, full)
	syncAssetTestRepo(t, partial)
	if data, readErr := os.ReadFile(partial.absPath("/assets/test.bin")); readErr != nil || string(data) != "version three" {
		t.Fatalf("downloaded resource was not updated: %q %v", data, readErr)
	}
	if err = partial.ConfigureAssetDownloads(false, partial.assetDownloads.path, "test-scope"); err != nil {
		t.Fatal(err)
	}
	syncAssetTestRepo(t, partial)
	deferred, err = partial.DeferredAssets()
	if err != nil || len(deferred) != 0 {
		t.Fatalf("full mode incomplete: %v %v", deferred, err)
	}
}

func TestAssetDownloadsDeletionAndManualSync(t *testing.T) {
	base := t.TempDir()
	remote := filepath.Join(base, "cloud")
	full := newAssetTestRepo(t, base, remote, "full", false)
	writeAssetTestFile(t, full, "/assets/test.bin", "remote resource", 10)
	syncAssetTestRepo(t, full)
	partial := newAssetTestRepo(t, base, remote, "partial", true)
	if _, _, err := partial.SyncDownload(nil); err != nil {
		t.Fatal(err)
	}
	if deferred, err := partial.DeferredAssets(); err != nil || len(deferred) != 1 {
		t.Fatalf("manual download did not defer: %v %v", deferred, err)
	}
	if err := os.Remove(full.absPath("/assets/test.bin")); err != nil {
		t.Fatal(err)
	}
	syncAssetTestRepo(t, full)
	syncAssetTestRepo(t, partial)
	if deferred, err := partial.DeferredAssets(); err != nil || len(deferred) != 0 {
		t.Fatalf("deleted resource retained: %v %v", deferred, err)
	}
	writeAssetTestFile(t, full, "/assets/second.bin", "another remote resource", 11)
	syncAssetTestRepo(t, full)
	syncAssetTestRepo(t, partial)
	writeAssetTestFile(t, partial, "/local.txt", "manual upload", 12)
	if _, err := partial.Index("upload", true, nil); err != nil {
		t.Fatal(err)
	}
	if _, err := partial.SyncUpload(nil); err != nil {
		t.Fatal(err)
	}
	if deferred, err := partial.DeferredAssets(); err != nil || len(deferred) != 1 {
		t.Fatalf("manual upload eagerly materialized a resource: %v %v", deferred, err)
	}
	if _, err := os.Stat(partial.absPath("/assets/second.bin")); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("manual upload checked out an asset: %v", err)
	}
}

func TestAssetDownloadsFullSnapshotAndStateIntegrity(t *testing.T) {
	base := t.TempDir()
	remote := filepath.Join(base, "cloud")
	full := newAssetTestRepo(t, base, remote, "full", false)
	writeAssetTestFile(t, full, "/assets/test.bin", "snapshot resource", 20)
	syncAssetTestRepo(t, full)
	partial := newAssetTestRepo(t, base, remote, "partial", true)
	syncAssetTestRepo(t, partial)
	index, err := partial.Latest()
	if err != nil {
		t.Fatal(err)
	}
	if _, chunks, _, downloadErr := partial.DownloadIndex(index.ID, nil); downloadErr != nil || chunks == 0 {
		t.Fatalf("existing metadata prevented full snapshot: chunks=%d err=%v", chunks, downloadErr)
	}
	f := assetTestFile(t, partial, "/assets/test.bin")
	if _, err = partial.OpenFile(f); err != nil {
		t.Fatal(err)
	}
	statePath := partial.assetDownloads.path
	if read, readErr := ReadDeferredAssets(statePath, partial.store.AesKey); readErr != nil || len(read) != 1 {
		t.Fatalf("readonly state=%v err=%v", read, readErr)
	}
	if err = partial.ConfigureAssetDownloads(true, statePath, "different-scope"); !errors.Is(err, ErrAssetDownloadState) {
		t.Fatalf("scope change accepted: %v", err)
	}
	state, err := os.ReadFile(statePath)
	if err != nil {
		t.Fatal(err)
	}
	state[len(state)-1] ^= 1
	if err = os.WriteFile(statePath, state, 0600); err != nil {
		t.Fatal(err)
	}
	if _, err = ReadDeferredAssets(statePath, partial.store.AesKey); !errors.Is(err, ErrAssetDownloadState) {
		t.Fatalf("corrupt state accepted: %v", err)
	}
	if err = os.Remove(statePath); err != nil {
		t.Fatal(err)
	}
	if err = partial.ConfigureAssetDownloads(true, statePath, "test-scope"); !errors.Is(err, ErrAssetDownloadState) {
		t.Fatalf("missing state accepted: %v", err)
	}
}

func TestAssetDownloadsReopenKeepsUnchangedState(t *testing.T) {
	root := t.TempDir()
	repo := newAssetTestRepo(t, root, filepath.Join(root, "remote"), "reader", true)
	state, marker := repo.assetDownloads.path, repo.assetStateMarker()
	stamp := time.Unix(1700000000, 0)
	for _, path := range []string{state, marker} {
		if err := os.Chtimes(path, stamp, stamp); err != nil {
			t.Fatal(err)
		}
	}
	if err := repo.ConfigureAssetDownloads(true, state, "test-scope"); err != nil {
		t.Fatal(err)
	}
	for _, path := range []string{state, marker} {
		if info, err := os.Stat(path); err != nil || !info.ModTime().Equal(stamp) {
			t.Errorf("reopening unchanged repository rewrote %s: %v", path, err)
		}
	}
	if err := os.Remove(marker); err != nil {
		t.Fatal(err)
	}
	if err := repo.ConfigureAssetDownloads(false, state, "other-scope"); err != nil {
		t.Fatal(err)
	}
	if scope, err := ReadAssetDownloadScope(state, repo.store.AesKey); err != nil || scope != "other-scope" {
		t.Fatalf("source change not saved: %q %v", scope, err)
	}
	if _, err := os.Stat(marker); err != nil {
		t.Fatal(err)
	}
}

func TestAssetDownloadsBatchPreservesProgress(t *testing.T) {
	root := t.TempDir()
	remote := filepath.Join(root, "remote")
	writer := newAssetTestRepo(t, root, remote, "writer", false)
	reader := newAssetTestRepo(t, root, remote, "reader", true)
	for _, name := range []string{"one", "two", "three"} {
		writeAssetTestFile(t, writer, "/assets/"+name, name, 2)
	}
	syncAssetTestRepo(t, writer)
	syncAssetTestRepo(t, reader)
	writeAssetTestFile(t, reader, "/assets/two", "local", 3)
	completed, err := reader.EnsureAssets([]string{"assets/one", "/assets/one", "/assets/two", "/assets/three"}, nil)
	if !errors.Is(err, ErrIndexFileChanged) || len(completed) != 1 || completed[0] != "/assets/one" {
		t.Fatalf("unexpected batch result: %v %v", completed, err)
	}
	requireSyncText(t, reader, "/assets/one", "one")
	requireSyncText(t, reader, "/assets/two", "local")
	pending, err := reader.DeferredAssets()
	if err != nil || len(pending) != 2 || filesByPath(pending)["/assets/one"] != nil {
		t.Fatalf("unexpected pending files after interruption: %v %v", pending, err)
	}
	if err = os.Remove(reader.absPath("/assets/two")); err != nil {
		t.Fatal(err)
	}
	if err = reader.EnsureAllAssets(nil); err != nil {
		t.Fatal(err)
	}
	requireSyncText(t, reader, "/assets/two", "two")
	requireSyncText(t, reader, "/assets/three", "three")
	if pending, err = reader.DeferredAssets(); err != nil || len(pending) != 0 {
		t.Fatalf("unexpected pending files after retry: %v %v", pending, err)
	}
}

func TestAssetDownloadsBatchSaveFailureCanRetry(t *testing.T) {
	root := t.TempDir()
	remote := filepath.Join(root, "remote")
	writer := newAssetTestRepo(t, root, remote, "writer", false)
	reader := newAssetTestRepo(t, root, remote, "reader", true)
	paths := []string{"/assets/one", "/assets/two"}
	for _, p := range paths {
		writeAssetTestFile(t, writer, p, p, 2)
	}
	syncAssetTestRepo(t, writer)
	syncAssetTestRepo(t, reader)
	state := reader.assetDownloads.path
	reader.SetCheckoutHooks(CheckoutHooks{Committed: func(file *entity.File) {
		// 用刚写入的普通文件作为父目录，使批次末尾的清单保存必然失败。
		reader.assetDownloads.path = filepath.Join(reader.absPath(file.Path), "state")
	}})
	completed, err := reader.EnsureAssets(paths, nil)
	if err == nil || len(completed) != 0 || len(reader.assetDownloads.state.Deferred) != len(paths) {
		t.Fatalf("failed save: %v %v pending=%d", completed, err, len(reader.assetDownloads.state.Deferred))
	}
	reader.SetCheckoutHooks(CheckoutHooks{})
	reader.assetDownloads.path = state
	for _, p := range paths {
		requireSyncText(t, reader, p, p)
	}
	if completed, err = reader.EnsureAssets(paths, nil); err != nil || len(completed) != len(paths) {
		t.Fatalf("retry: %v %v", completed, err)
	}
}

func TestAssetDownloadsChangesDuringUpload(t *testing.T) {
	for _, scenario := range []string{"remove", "appear"} {
		t.Run(scenario, func(t *testing.T) {
			root := t.TempDir()
			remote := filepath.Join(root, "cloud")
			writer := newAssetTestRepo(t, root, remote, "writer", false)
			reader := newAssetTestRepo(t, root, remote, "reader", true)
			const p = "/assets/late.txt"
			writeAssetTestFile(t, writer, p, "cloud", 10)
			syncAssetTestRepo(t, writer)
			syncAssetTestRepo(t, reader)
			if scenario == "remove" {
				if _, err := reader.EnsureAsset(p, nil); err != nil {
					t.Fatal(err)
				}
			}
			indexSyncUploadFile(t, reader, "/other.txt", "publish this", 12)
			// 纯上传不阻塞编辑，索引后发生的本地变更应在下次索引中识别。
			if scenario == "remove" {
				if err := os.Remove(reader.absPath(p)); err != nil {
					t.Fatal(err)
				}
			} else {
				writeAssetTestFile(t, reader, p, "local", 14)
			}
			if _, _, err := reader.Sync(nil); err != nil {
				t.Fatal(err)
			}
			pending, err := reader.DeferredAssets()
			if err != nil || (len(pending) == 0) != (scenario == "remove") {
				t.Fatalf("late local change misclassified: %v %v", pending, err)
			}
			syncAssetTestRepo(t, reader)
			syncAssetTestRepo(t, writer)
			requireSyncText(t, writer, "/other.txt", "publish this")
			if scenario == "remove" {
				if _, err = os.Stat(writer.absPath(p)); !errors.Is(err, os.ErrNotExist) {
					t.Fatalf("deleted file was resurrected: %v", err)
				}
			} else {
				requireSyncText(t, writer, p, "local")
			}
		})
	}
}

func TestAssetDownloadsImportedCopies(t *testing.T) {
	for _, scenario := range []string{"same", "different-time", "late", "previous-import", "different-content"} {
		t.Run(scenario, func(t *testing.T) {
			root := t.TempDir()
			remote := filepath.Join(root, "cloud")
			writer := newAssetTestRepo(t, root, remote, "writer", false)
			reader := newAssetTestRepo(t, root, remote, "reader", true)
			const p = "/assets/physical.txt"
			writeAssetTestFile(t, writer, p, "same original", 10)
			syncAssetTestRepo(t, writer)
			syncAssetTestRepo(t, reader)
			expected := assetTestFile(t, reader, p)
			if _, err := reader.store.Stat(expected.Chunks[0]); !errors.Is(err, os.ErrNotExist) {
				t.Fatalf("expected undownloaded chunk: %v", err)
			}
			reader.cloud = nil
			filter := reader.pathFilter
			want := "same original"
			switch scenario {
			case "late":
				// 目录已经枚举完，不能根据索引结束时的文件状态追认新文件。
				want = "other version"
				reader.pathFilter = func(info os.FileInfo, abs string) (bool, error) {
					if info.Name() == "seed.txt" {
						writeAssetTestFile(t, reader, p, want, 10)
					}
					return filter(info, abs)
				}
			case "previous-import", "different-content":
				// 旧版已经移除了延期记录，必须验证完整内容才能从本地恢复分块。
				delete(reader.assetDownloads.state.Deferred, p)
				if err := reader.saveAssetState(); err != nil {
					t.Fatal(err)
				}
				if scenario == "different-content" {
					writeAssetTestFile(t, reader, p, "other version", 10)
					if _, err := reader.Index("check", true, nil); !errors.Is(err, ErrMissingSnapshotChunk) {
						t.Fatalf("different content accepted: %v", err)
					}
					requireSyncText(t, reader, p, "other version")
					return
				}
				writeAssetTestFile(t, reader, p, want, 10)
			case "different-time":
				writeAssetTestFile(t, reader, p, want, 20)
			default:
				writeAssetTestFile(t, reader, p, want, 10)
			}
			for attempt := range 2 {
				if _, err := reader.Index("import", true, map[string]interface{}{CtxAssetDownloadsAllowed: false}); err != nil {
					t.Fatalf("index %d: %v", attempt, err)
				}
				reader.pathFilter = filter
				pending, err := reader.DeferredAssets()
				if err != nil {
					t.Fatal(err)
				}
				if scenario == "late" && attempt == 0 {
					if len(pending) != 1 {
						t.Fatal("dropped an asset before scanning its physical copy")
					}
					continue
				}
				if len(pending) != 0 {
					t.Fatal("imported asset still marked as deferred")
				}
				file := assetTestFile(t, reader, p)
				data, err := reader.OpenFile(file)
				if err != nil || string(data) != want || scenario != "late" && file.ID != expected.ID {
					t.Fatalf("wrong local version after import: %v content=%q err=%v", file, data, err)
				}
			}
		})
	}
}

func TestAssetDownloadsConcurrentHydrationAndLocalWrite(t *testing.T) {
	base := t.TempDir()
	remote := filepath.Join(base, "cloud")
	full := newAssetTestRepo(t, base, remote, "full", false)
	writeAssetTestFile(t, full, "/assets/test.bin", strings.Repeat("asset", 1000), 30)
	syncAssetTestRepo(t, full)
	partial := newAssetTestRepo(t, base, remote, "partial", true)
	syncAssetTestRepo(t, partial)
	var wg sync.WaitGroup
	errs := make(chan error, 8)
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			_, err := partial.EnsureAsset("assets/test.bin", nil)
			errs <- err
		}()
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		if err != nil {
			t.Fatal(err)
		}
	}
	writeAssetTestFile(t, full, "/assets/new.bin", "remote", 31)
	syncAssetTestRepo(t, full)
	syncAssetTestRepo(t, partial)
	writeAssetTestFile(t, partial, "/assets/new.bin", "local replacement", 32)
	if _, err := partial.EnsureAsset("assets/new.bin", nil); !errors.Is(err, ErrIndexFileChanged) {
		t.Fatalf("local replacement overwritten: %v", err)
	}
	if err := os.Remove(filepath.Join(partial.Path, "full-latest.json")); err != nil {
		t.Fatal(err)
	}
	syncAssetTestRepo(t, partial)
	if data, err := os.ReadFile(partial.absPath("/assets/new.bin")); err != nil || string(data) != "local replacement" {
		t.Fatalf("local data lost: %q %v", data, err)
	}
}

func TestAssetDownloadPath(t *testing.T) {
	for _, p := range []string{"assets/a.png", "/assets/sub/a.pdf", "/20260918000000-abcdefg/assets/a.bin",
		"/20260918000000-abcdefg/20260918000001-hijklmn/assets/a.bin",
		"/20260918000000-abcdefg/20260918000001-hijklmn/20260918000002-opqrstu/assets/sub/a.bin"} {
		if !IsAssetDownloadPath(p) {
			t.Fatal(p)
		}
	}
	for _, p := range []string{"/assets/ocr-texts.json", "/assets/a.sya", "/assets/.metadata", "/assets/../note.sy", "/book/a.sy",
		"/themes/example/assets/font.woff2", "/icons/example/assets/icon.png", "/plugins/example/assets/a.png",
		"/widgets/example/assets/a.png", "/templates/example/assets/a.png", "/storage/assets/a.png",
		"/book/doc/assets/a.bin", "/20260918000000-abcdefg/plugin/assets/a.bin", "/20260918000000-ABCDEFG/assets/a.png"} {
		if IsAssetDownloadPath(p) {
			t.Fatal(p)
		}
	}
}

func TestAssetDownloadsRecoverApply(t *testing.T) {
	for _, stage := range []string{"prepared", "files-written", "refs-written", "source-written", "source-changed", "legacy", "local-edited"} {
		t.Run(stage, func(t *testing.T) {
			base := t.TempDir()
			remote := filepath.Join(base, "cloud")
			full := newAssetTestRepo(t, base, remote, "full", false)
			writeAssetTestFile(t, full, "/assets/test.bin", "asset before", 40)
			writeAssetTestFile(t, full, "/document.txt", "document before", 40)
			syncAssetTestRepo(t, full)
			partial := newAssetTestRepo(t, base, remote, "partial", true)
			if err := partial.ConfigureSyncSource("test-source"); err != nil {
				t.Fatal(err)
			}
			syncAssetTestRepo(t, partial)
			beforeDoc := assetTestFile(t, partial, "/document.txt")
			writeAssetTestFile(t, full, "/assets/test.bin", "asset after", 41)
			writeAssetTestFile(t, full, "/document.txt", "document after", 41)
			syncAssetTestRepo(t, full)
			target, err := full.Latest()
			if err != nil {
				t.Fatal(err)
			}
			if _, _, _, err = partial.DownloadIndex(target.ID, nil); err != nil {
				t.Fatal(err)
			}
			afterDoc := assetTestFile(t, full, "/document.txt")
			afterAsset := assetTestFile(t, full, "/assets/test.bin")
			partial.assetDownloads.state.Pending = &assetApply{Source: "test-source", Index: target, Base: target,
				Deferred: map[string]*entity.File{afterAsset.Path: afterAsset}, Upserts: []*entity.File{afterDoc},
				Before: map[string]*entity.File{beforeDoc.Path: beforeDoc}}
			if stage == "legacy" {
				partial.assetDownloads.state.Pending.Source = ""
			}
			if err = partial.saveAssetState(); err != nil {
				t.Fatal(err)
			}
			if stage == "files-written" || stage == "refs-written" || stage == "source-written" {
				if err = partial.checkoutFile(afterDoc, partial.DataPath, 1, 1, nil); err != nil {
					t.Fatal(err)
				}
			}
			if stage == "refs-written" || stage == "source-written" {
				if err = partial.UpdateLatest(target); err != nil {
					t.Fatal(err)
				}
				if err = partial.UpdateLatestSync(target); err != nil {
					t.Fatal(err)
				}
			}
			if stage == "source-written" {
				if err = partial.writeSyncSource(); err != nil {
					t.Fatal(err)
				}
			}
			if stage == "local-edited" {
				writeAssetTestFile(t, partial, "/document.txt", "additional local edit", 42)
			}
			if err = partial.ConfigureAssetDownloads(true, partial.assetDownloads.path, "test-scope"); err != nil {
				t.Fatal(err)
			}
			if stage == "source-changed" {
				if err = partial.ConfigureSyncSource("other-source"); err != nil {
					t.Fatal(err)
				}
				if _, _, err = partial.RecoverAssetDownloads(nil); !errors.Is(err, ErrSyncSourceChanged) {
					t.Fatalf("recovery accepted a different sync source: %v", err)
				}
				if data, readErr := os.ReadFile(partial.absPath("/document.txt")); readErr != nil || string(data) != "document before" {
					t.Fatalf("rejected recovery changed document source: %q %v", data, readErr)
				}
				binding, readErr := partial.readSyncSource()
				if readErr != nil || binding.Source != "test-source" || partial.assetDownloads.state.Pending == nil {
					t.Fatalf("rejected recovery changed its source binding or pending journal: %+v %v", binding, readErr)
				}
				if err = partial.ConfigureSyncSource("test-source"); err != nil {
					t.Fatal(err)
				}
			}
			_, _, err = partial.RecoverAssetDownloads(nil)
			if changed, sourceErr := partial.SyncSourceChanged(); sourceErr != nil || changed {
				t.Fatalf("recovery left a mismatched sync source: %t %v", changed, sourceErr)
			}
			if stage == "local-edited" {
				if !errors.Is(err, ErrIndexFileChanged) {
					t.Fatalf("local edit lost during recovery: %v", err)
				}
				if data, readErr := os.ReadFile(partial.absPath("/document.txt")); readErr != nil || string(data) != "additional local edit" {
					t.Fatalf("recovery overwrote edit: %q %v", data, readErr)
				}
				if err = partial.ConfigureAssetDownloads(true, partial.assetDownloads.path, "test-scope"); err != nil {
					t.Fatalf("recovery could not be retried: %v", err)
				}
				syncAssetTestRepo(t, partial)
				syncAssetTestRepo(t, full)
				if data, readErr := os.ReadFile(full.absPath("/document.txt")); readErr != nil || string(data) != "additional local edit" {
					t.Fatalf("retained edit did not sync: %q %v", data, readErr)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			if data, readErr := os.ReadFile(partial.absPath("/document.txt")); readErr != nil || string(data) != "document after" {
				t.Fatalf("recovery failed: %q %v", data, readErr)
			}
			if f := assetTestFile(t, partial, afterAsset.Path); !sameAssetVersion(f, afterAsset) {
				t.Fatalf("logical version was not recovered: %+v", f)
			}
			if deferred, stateErr := partial.DeferredAssets(); stateErr != nil || len(deferred) != 1 || !sameAssetVersion(deferred[0], afterAsset) {
				t.Fatalf("deferred state was not recovered: %+v %v", deferred, stateErr)
			}
			syncAssetTestRepo(t, partial)
		})
	}
}

func TestAssetDownloadsOldInstanceAndMissingChunks(t *testing.T) {
	base := t.TempDir()
	remote := filepath.Join(base, "cloud")
	full := newAssetTestRepo(t, base, remote, "full", false)
	writeAssetTestFile(t, full, "/assets/test.bin", "old resource", 50)
	syncAssetTestRepo(t, full)
	partial := newAssetTestRepo(t, base, remote, "partial", true)
	syncAssetTestRepo(t, partial)
	stale, err := NewRepo(partial.DataPath, partial.Path, partial.HistoryPath, partial.TempPath, partial.DeviceID,
		partial.DeviceName, partial.DeviceOS, partial.store.AesKey, nil, partial.cloud)
	if err != nil {
		t.Fatal(err)
	}
	if err = stale.ConfigureAssetDownloads(true, partial.assetDownloads.path, "test-scope"); err != nil {
		t.Fatal(err)
	}
	writeAssetTestFile(t, full, "/assets/test.bin", "new resource", 51)
	syncAssetTestRepo(t, full)
	syncAssetTestRepo(t, partial)
	if _, err = stale.EnsureAsset("assets/test.bin", nil); err != nil {
		t.Fatal(err)
	}
	if data, readErr := os.ReadFile(partial.absPath("/assets/test.bin")); readErr != nil || string(data) != "new resource" {
		t.Fatalf("stale instance wrote old version: %q %v", data, readErr)
	}
	if incomplete, checkErr := partial.HasIncompleteSnapshots(); checkErr != nil || !incomplete {
		t.Fatalf("old sparse snapshot was not detected: %v %v", incomplete, checkErr)
	}
	if err = partial.EnsureAllSnapshotChunks(nil); err != nil {
		t.Fatal(err)
	}
	if incomplete, checkErr := partial.HasIncompleteSnapshots(); checkErr != nil || incomplete {
		t.Fatalf("old sparse snapshot was not hydrated: %v %v", incomplete, checkErr)
	}
	writeAssetTestFile(t, full, "/assets/missing.bin", "missing resource", 52)
	syncAssetTestRepo(t, full)
	syncAssetTestRepo(t, partial)
	missing := assetTestFile(t, partial, "/assets/missing.bin")
	_, remoteChunk := full.store.AbsPath(missing.Chunks[0])
	rel, err := filepath.Rel(full.Path, remoteChunk)
	if err != nil {
		t.Fatal(err)
	}
	if err = full.cloud.RemoveObject(filepath.ToSlash(rel)); err != nil {
		t.Fatal(err)
	}
	if _, err = partial.EnsureAsset("assets/missing.bin", nil); err == nil {
		t.Fatal("missing chunk was accepted")
	}
	latest, err := full.Latest()
	if err != nil {
		t.Fatal(err)
	}
	if _, _, _, err = partial.DownloadTagIndex("incomplete", latest.ID, nil); err == nil {
		t.Fatal("incomplete snapshot was accepted")
	}
	if _, err = partial.GetTag("incomplete"); err == nil {
		t.Fatal("failed snapshot download created a tag")
	}
	if _, statErr := os.Stat(partial.absPath("/assets/missing.bin")); !errors.Is(statErr, os.ErrNotExist) {
		t.Fatalf("failed download left a resource: %v", statErr)
	}
	deferred, err := partial.DeferredAssets()
	if err != nil || len(deferred) != 1 {
		t.Fatalf("failed download lost logical resource: %v %v", deferred, err)
	}
}

func TestAssetDownloadsClearState(t *testing.T) {
	base := t.TempDir()
	remote := filepath.Join(base, "cloud")
	full := newAssetTestRepo(t, base, remote, "full", false)
	writeAssetTestFile(t, full, "/assets/test.bin", "resource", 60)
	syncAssetTestRepo(t, full)
	partial := newAssetTestRepo(t, base, remote, "partial", true)
	syncAssetTestRepo(t, partial)
	statePath := partial.assetDownloads.path
	if err := partial.ClearAssetDownloadState(); !errors.Is(err, ErrAssetNotDownloaded) {
		t.Fatalf("incomplete state was cleared: %v", err)
	}
	if err := partial.EnsureAllAssets(nil); err != nil {
		t.Fatal(err)
	}
	if err := partial.EnsureAllSnapshotChunks(nil); err != nil {
		t.Fatal(err)
	}
	if err := partial.ClearAssetDownloadState(); err != nil {
		t.Fatal(err)
	}
	for _, p := range []string{statePath, partial.assetStateMarker()} {
		if _, err := os.Stat(p); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("state remained: %s %v", p, err)
		}
	}
	if err := partial.ConfigureAssetDownloads(false, statePath, "test-scope"); err != nil {
		t.Fatal(err)
	}
	if partial.assetDownloads != nil {
		t.Fatal("full repository recreated state")
	}
}

func TestAssetDownloadsEmptyFile(t *testing.T) {
	base := t.TempDir()
	remote := filepath.Join(base, "cloud")
	full := newAssetTestRepo(t, base, remote, "full", false)
	writeAssetTestFile(t, full, "/assets/empty.bin", "", 70)
	syncAssetTestRepo(t, full)
	partial := newAssetTestRepo(t, base, remote, "partial", true)
	syncAssetTestRepo(t, partial)
	file := assetTestFile(t, partial, "/assets/empty.bin")
	if len(file.Chunks) != 1 || file.Size != 0 {
		t.Fatalf("invalid zero-byte resource metadata: %+v", file)
	}
	if downloaded, err := partial.EnsureAsset(file.Path, nil); err != nil || !downloaded {
		t.Fatalf("zero-byte resource could not be downloaded: %v %v", downloaded, err)
	}
	if data, err := os.ReadFile(partial.absPath(file.Path)); err != nil || len(data) != 0 {
		t.Fatalf("zero-byte resource changed: %q %v", data, err)
	}
}

func TestSyncPublishesFilesAllowedByWinningLocalIgnore(t *testing.T) {
	for _, scenario := range []string{"reinclude", "reinclude-full", "conflict", "conflict-full"} {
		t.Run(scenario, func(t *testing.T) {
			base := t.TempDir()
			remote := filepath.Join(base, "cloud")
			local := newAssetTestRepo(t, base, remote, "local", !strings.HasSuffix(scenario, "-full"))
			const rule = "/.siyuan/syncignore"
			const resource = "/assets/keep.txt"
			writeAssetTestFile(t, local, resource, "local resource", 2)
			if strings.HasPrefix(scenario, "conflict") {
				syncAssetTestRepo(t, local)
				other := newAssetTestRepo(t, base, remote, "other", false)
				syncAssetTestRepo(t, other)
				writeAssetTestFile(t, other, rule, resource, 3)
				other.IgnoreLines = []string{resource}
				syncAssetTestRepo(t, other)
			} else {
				writeAssetTestFile(t, local, rule, resource, 3)
				local.IgnoreLines = []string{resource}
				syncAssetTestRepo(t, local)
			}
			writeAssetTestFile(t, local, rule, "/other.txt", 4)
			local.IgnoreLines = []string{"/other.txt"}
			syncAssetTestRepo(t, local)
			requireSyncText(t, local, rule, "/other.txt")
			requireSyncText(t, local, resource, "local resource")
			reader := newAssetTestRepo(t, base, remote, "reader", false)
			syncAssetTestRepo(t, reader)
			requireSyncText(t, reader, rule, "/other.txt")
			requireSyncText(t, reader, resource, "local resource")
		})
	}
}

func TestAssetDownloadsSyncIgnore(t *testing.T) {
	for _, scenario := range []string{"local", "cloud", "manual", "cloud-full", "manual-full", "already-materialized", "missing-content"} {
		t.Run(scenario, func(t *testing.T) {
			base := t.TempDir()
			remote := filepath.Join(base, "cloud")
			full := newAssetTestRepo(t, base, remote, "full", false)
			writeAssetTestFile(t, full, "/assets/ignored.bin", "ignored resource content", 80)
			syncAssetTestRepo(t, full)
			partial := newAssetTestRepo(t, base, remote, "partial", !strings.HasSuffix(scenario, "-full"))
			syncAssetTestRepo(t, partial)
			file := assetTestFile(t, partial, "/assets/ignored.bin")
			before, err := partial.Latest()
			if err != nil {
				t.Fatal(err)
			}
			if scenario == "missing-content" {
				id := file.Chunks[0]
				if err = full.cloud.RemoveObject("objects/" + id[:2] + "/" + id[2:]); err != nil {
					t.Fatal(err)
				}
			}
			if scenario == "local" || scenario == "missing-content" {
				writeAssetTestFile(t, partial, "/.siyuan/syncignore", "/assets/ignored.bin", 81)
				partial.IgnoreLines = []string{"/assets/ignored.bin"}
				_, err = partial.Index("ignore", true, nil)
				if scenario == "missing-content" {
					if err == nil {
						t.Fatal("ignore change discarded an unavailable resource")
					}
					current, latestErr := partial.Latest()
					if latestErr != nil || current.ID != before.ID {
						t.Fatalf("failed ignore change advanced snapshot: %v %v", current, latestErr)
					}
					if deferred, stateErr := partial.DeferredAssets(); stateErr != nil || len(deferred) != 1 {
						t.Fatalf("failed ignore change lost state: %v %v", deferred, stateErr)
					}
					return
				}
				if err != nil {
					t.Fatal(err)
				}
				syncAssetTestRepo(t, partial)
			} else {
				writeAssetTestFile(t, full, "/.siyuan/syncignore", "/assets/ignored.bin", 81)
				full.IgnoreLines = []string{"/assets/ignored.bin"}
				syncAssetTestRepo(t, full)
				writeAssetTestFile(t, partial, "/local.txt", "concurrent local document", 82)
				if _, err = partial.Index("local edit", true, nil); err != nil {
					t.Fatal(err)
				}
				if scenario == "already-materialized" {
					if _, err = partial.EnsureAsset(file.Path, nil); err != nil {
						t.Fatal(err)
					}
				}
				if strings.HasPrefix(scenario, "manual") {
					head, readErr := partial.GetCloudLatest(nil)
					if readErr != nil {
						t.Fatal(readErr)
					}
					if preview, previewErr := partial.PreviewSyncSource(head, nil); previewErr != nil || preview.RemoveFiles != 1 {
						t.Errorf("only the local document should be removed: %+v %v", preview, previewErr)
					}
					_, _, err = partial.SyncDownload(nil)
					if _, statErr := os.Stat(partial.absPath("/local.txt")); !os.IsNotExist(statErr) {
						t.Fatalf("manual download kept an unignored local document: %v", statErr)
					}
				} else {
					_, _, err = partial.Sync(nil)
				}
				if err != nil {
					t.Fatal(err)
				}
				applied, readErr := partial.Latest()
				if readErr != nil {
					t.Fatal(readErr)
				}
				for _, id := range applied.Files {
					if id == file.ID {
						t.Error("ignored resource included in the applied snapshot")
					}
				}
				partial.IgnoreLines = []string{"/assets/ignored.bin"}
			}
			if data, readErr := os.ReadFile(partial.absPath(file.Path)); readErr != nil || string(data) != "ignored resource content" {
				t.Fatalf("ignored resource was not preserved locally: %q %v", data, readErr)
			}
			if deferred, stateErr := partial.DeferredAssets(); stateErr != nil || len(deferred) != 0 {
				t.Fatalf("ignored resource remains deferred: %v %v", deferred, stateErr)
			}
			syncAssetTestRepo(t, partial)
			index, latestErr := partial.Latest()
			if latestErr != nil {
				t.Fatal(latestErr)
			}
			files, filesErr := partial.GetFiles(index)
			if filesErr != nil {
				t.Fatal(filesErr)
			}
			for _, f := range files {
				if f.Path == file.Path {
					t.Fatal("ignored resource was reintroduced into logical index")
				}
			}
			cloudIndex, cloudErr := partial.GetCloudLatest(nil)
			if cloudErr != nil {
				t.Fatal(cloudErr)
			}
			for _, id := range cloudIndex.Files {
				if id == file.ID {
					t.Fatal("ignored resource was reuploaded")
				}
			}
		})
	}
}
