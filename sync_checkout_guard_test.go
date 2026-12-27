package dejavu

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/siyuan-note/dejavu/cloud"
	"github.com/siyuan-note/dejavu/entity"
)

type checkoutGuardCloud struct {
	cloud.Cloud
	upload   func()
	download func(string) ([]byte, error)
}

func (backend *checkoutGuardCloud) UploadObject(path string, overwrite bool) (int64, error) {
	backend.upload()
	return backend.Cloud.UploadObject(path, overwrite)
}

func (backend *checkoutGuardCloud) UploadBytes(path string, data []byte, overwrite bool) (int64, error) {
	backend.upload()
	return backend.Cloud.UploadBytes(path, data, overwrite)
}

func (backend *checkoutGuardCloud) DownloadObject(path string) ([]byte, error) {
	if backend.download != nil {
		return backend.download(path)
	}
	return backend.Cloud.DownloadObject(path)
}

func TestSyncCheckoutGuardLeavesUploadAndNoChangeEditable(t *testing.T) {
	base := t.TempDir()
	repo := newAssetTestRepo(t, base, filepath.Join(base, "cloud"), "device", false)
	applies, preflights := 0, 0
	repo.SetCheckoutHooks(CheckoutHooks{
		Apply:     func() error { applies++; return nil },
		Preflight: func(*CheckoutPlan) error { preflights++; return nil },
	})
	syncAssetTestRepo(t, repo)
	if _, _, err := repo.Sync(nil); err != nil {
		t.Fatal(err)
	}
	if applies != 0 || preflights != 0 {
		t.Fatalf("upload/no-change started editing protection: apply=%d preflight=%d", applies, preflights)
	}
}

func TestSyncCheckoutGuardRechecksEditsSavedDuringPreparation(t *testing.T) {
	base := t.TempDir()
	remote := filepath.Join(base, "cloud")
	source := newAssetTestRepo(t, base, remote, "source", false)
	writeAssetTestFile(t, source, "/remote.txt", "first", 2)
	syncAssetTestRepo(t, source)
	target := newAssetTestRepo(t, base, remote, "target", false)
	syncAssetTestRepo(t, target)
	writeAssetTestFile(t, source, "/remote.txt", "remote update", 3)
	syncAssetTestRepo(t, source)
	if err := target.savePendingHistory(requireSyncBaseline(t, source).ID); err != nil {
		t.Fatal(err)
	}
	prepared, completed := false, 0
	target.SetCheckoutHooks(CheckoutHooks{Apply: func() error {
		if !prepared {
			prepared = true
			writeAssetTestFile(t, target, "/local.txt", "saved while transferring", 4)
		}
		return nil
	}, Applied: func() { completed++ }})
	result, _, err := target.Sync(nil)
	if err != nil {
		t.Fatal(err)
	}
	if !result.RecoveredPublication {
		t.Fatal("rechecking saved edits lost the recovered publication notification")
	}
	if !prepared || completed == 0 {
		t.Fatal("missing guarded application")
	}
	for p, want := range map[string]string{"/local.txt": "saved while transferring", "/remote.txt": "remote update"} {
		if data, err := os.ReadFile(target.absPath(p)); err != nil || string(data) != want {
			t.Fatalf("lost %s: %s, %v", p, data, err)
		}
	}
	if file := assetTestFile(t, target, "/local.txt"); file == nil {
		t.Fatal("saved edit was not included in merge")
	}
}

func TestSyncCheckoutGuardPreservesChangedDeletionSource(t *testing.T) {
	base := t.TempDir()
	remote := filepath.Join(base, "cloud")
	source := newAssetTestRepo(t, base, remote, "source", false)
	writeAssetTestFile(t, source, "/remove.txt", "first", 2)
	syncAssetTestRepo(t, source)
	target := newAssetTestRepo(t, base, remote, "target", false)
	syncAssetTestRepo(t, target)
	if err := os.Remove(source.absPath("/remove.txt")); err != nil {
		t.Fatal(err)
	}
	syncAssetTestRepo(t, source)
	prepared := false
	target.SetCheckoutHooks(CheckoutHooks{Apply: func() error {
		if !prepared {
			prepared = true
			writeAssetTestFile(t, target, "/remove.txt", "unsynced local edit", 5)
		}
		return nil
	}})
	_, _, err := target.SyncDownload(nil)
	if !errors.Is(err, ErrIndexFileChanged) {
		t.Fatalf("changed deletion source accepted: %v", err)
	}
	if data, _ := os.ReadFile(target.absPath("/remove.txt")); string(data) != "unsynced local edit" {
		t.Fatalf("lost local deletion source: %s", data)
	}
}

func TestSyncCheckoutInterruptedAfterWriting(t *testing.T) {
	for _, scenario := range []string{"automatic", "manual", "remove", "edit-after-cancel"} {
		t.Run(scenario, func(t *testing.T) {
			root := t.TempDir()
			remote := filepath.Join(root, "cloud")
			writer := newAssetTestRepo(t, root, remote, "writer", false)
			reopen := func() *Repo {
				repo := newAssetTestRepo(t, root, remote, "reader", false)
				if err := repo.ConfigureSyncSource("same-repository"); err != nil {
					t.Fatal(err)
				}
				return repo
			}
			reader := reopen()
			paths := []string{"/a.txt", "/b.txt"}
			for _, p := range paths {
				writeAssetTestFile(t, writer, p, "base", 2)
			}
			syncAssetTestRepo(t, writer)
			syncAssetTestRepo(t, reader)
			base := requireSyncBaseline(t, reader)
			for _, p := range paths {
				if scenario == "remove" {
					if err := os.Remove(writer.absPath(p)); err != nil {
						t.Fatal(err)
					}
				} else {
					writeAssetTestFile(t, writer, p, "downloaded", 3)
				}
			}
			syncAssetTestRepo(t, writer)
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			var applied string
			var first *entity.File
			stop := func(file *entity.File) {
				applied, first = file.Path, file
				cancel()
			}
			reader.SetCheckoutHooks(CheckoutHooks{Context: ctx, Committed: stop, Removed: stop})
			syncOp := reader.Sync
			if scenario == "manual" {
				syncOp = reader.SyncDownload
			}
			if _, _, err := syncOp(nil); !errors.Is(err, context.Canceled) || applied == "" {
				t.Fatalf("expected cancellation after first change, path=%q err=%v", applied, err)
			}
			if after := requireSyncBaseline(t, reader); after.ID != base.ID {
				t.Fatalf("interruption advanced baseline: %s", after.ID)
			}
			want := "newer"
			if scenario == "edit-after-cancel" {
				// 中断后、下次索引前的本地清理仍需保留已应用的版本。
				if _, err := reader.Purge(context.Background()); err != nil {
					t.Fatal(err)
				}
				if _, err := reader.store.Stat(first.ID); err != nil {
					t.Errorf("purge removed the applied version: %v", err)
				}
				if _, err := reader.store.Stat(first.Chunks[0]); err != nil {
					t.Errorf("purge removed an applied chunk: %v", err)
				}
				// 用户将刚下载的新版改回原文，这仍是需要上传的本地变更。
				want = "base"
				writeAssetTestFile(t, reader, applied, want, 4)
			} else {
				writeAssetTestFile(t, writer, applied, want, 4)
				syncAssetTestRepo(t, writer)
			}
			reader = reopen()
			if other, _, err := reader.interruptedCheckout("unrelated"); err != nil || len(other) != 0 {
				t.Fatalf("unrelated baseline used partial changes: %v %v", other, err)
			}
			merged, traffic, err := reader.Sync(nil)
			if err != nil {
				t.Fatal(err)
			}
			if merged.ConflictCount() != 0 || scenario != "edit-after-cancel" && traffic.APIPut != 0 {
				t.Fatalf("unexpected conflict or republish: conflicts=%d puts=%d", merged.ConflictCount(), traffic.APIPut)
			}
			if _, err = os.Stat(reader.checkoutLogPath()); !errors.Is(err, os.ErrNotExist) {
				t.Fatalf("interruption log survived successful retry: %v", err)
			}
			requireSyncText(t, reader, applied, want)
			syncAssetTestRepo(t, writer)
			requireSyncText(t, writer, applied, want)
		})
	}
}

func TestSyncDirectoryRecoveryAfterEdit(t *testing.T) {
	for _, scenario := range []string{"remove", "remove-on-demand", "restore"} {
		t.Run(scenario, func(t *testing.T) {
			root := t.TempDir()
			remote := filepath.Join(root, "cloud")
			writer := newAssetTestRepo(t, root, remote, "writer", false)
			reader := newAssetTestRepo(t, root, remote, "reader", scenario == "remove-on-demand")
			const config = "/book/0-config"
			reader.syncDirectoryFromConfig = func(path string) string {
				if path == config {
					return "book"
				}
				return ""
			}
			must := func(err error) {
				t.Helper()
				if err != nil {
					t.Fatal(err)
				}
			}
			files := map[string]string{config: "config", "/book/a.sy": "before", "/book/b.sy": "unchanged"}
			writeAssetTestFile(t, writer, "/.siyuan/syncignore", "", 2)
			for p, body := range files {
				writeAssetTestFile(t, writer, p, body, 2)
			}
			syncAssetTestRepo(t, writer)
			syncAssetTestRepo(t, reader)
			deleted, edited := writer, reader
			if scenario == "restore" {
				deleted, edited = reader, writer
			}
			for p := range files {
				must(os.Remove(deleted.absPath(p)))
			}
			files["/book/a.sy"] = "offline"
			writeAssetTestFile(t, edited, "/book/a.sy", "offline", 3)
			syncAssetTestRepo(t, writer)
			_, err := reader.Index("before", true, nil)
			must(err)
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			stop := func(*entity.File) { cancel() }
			reader.SetCheckoutHooks(CheckoutHooks{Context: ctx, Committed: stop, Removed: stop})
			if _, _, err = reader.Sync(nil); !errors.Is(err, context.Canceled) {
				t.Fatalf("expected cancellation: %v", err)
			}
			reader.SetCheckoutHooks(CheckoutHooks{})
			requireSyncText(t, reader, config, "config")
			files["/book/new.sy"] = "after cancellation"
			writeAssetTestFile(t, reader, "/book/new.sy", files["/book/new.sy"], 4)
			_, _, err = reader.RecoverAssetDownloads(nil)
			must(err)
			_, err = reader.Index("after cancellation", true, nil)
			must(err)
			merge, _, err := reader.Sync(nil)
			must(err)
			if scenario == "restore" {
				syncAssetTestRepo(t, writer)
				for p, body := range files {
					requireSyncText(t, reader, p, body)
					requireSyncText(t, writer, p, body)
				}
				return
			}
			history := filepath.Join(reader.HistoryPath, merge.Time.Format(syncHistoryTimeFormat)+"-sync")
			dirs, err := os.ReadFile(filepath.Join(history, SyncRemovedDirsFile))
			must(err)
			if string(dirs) != `["book"]` {
				t.Fatalf("incomplete history: %s", dirs)
			}
			for p, body := range files {
				if _, err = os.Stat(reader.absPath(p)); !os.IsNotExist(err) {
					t.Errorf("not removed: %s %v", p, err)
				}
				data, err := os.ReadFile(filepath.Join(history, p))
				must(err)
				if string(data) != body {
					t.Errorf("history %s = %q, want %q", p, data, body)
				}
			}
		})
	}
}

func TestSyncCheckoutRecoveryUsesCurrentIgnoreRules(t *testing.T) {
	for _, scenario := range []string{"replace", "delete", "reinclude"} {
		t.Run(scenario, func(t *testing.T) {
			root := t.TempDir()
			remote := filepath.Join(root, "cloud")
			writer := newAssetTestRepo(t, root, remote, "writer", false)
			reader := newAssetTestRepo(t, root, remote, "reader", true)
			const keep = "/z.txt"
			const rule = "/.siyuan/syncignore"
			writeAssetTestFile(t, writer, rule, "/unused.txt", 2)
			writeAssetTestFile(t, writer, keep, "base", 2)
			syncAssetTestRepo(t, writer)
			syncAssetTestRepo(t, reader)
			if scenario == "reinclude" {
				writeAssetTestFile(t, reader, rule, keep, 3)
				reader.IgnoreLines = []string{keep}
				if _, err := reader.Index("ignore", true, nil); err != nil {
					t.Fatal(err)
				}
			}
			writeAssetTestFile(t, writer, "/a.txt", "first", 4)
			if scenario == "delete" {
				if err := os.Remove(writer.absPath(keep)); err != nil {
					t.Fatal(err)
				}
			} else {
				writeAssetTestFile(t, writer, keep, "sync", 4)
			}
			syncAssetTestRepo(t, writer)
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			reader.SetCheckoutHooks(CheckoutHooks{Context: ctx, Preflight: func(*CheckoutPlan) error {
				cancel()
				return ctx.Err()
			}})
			download := reader.Sync
			if scenario != "replace" {
				download = reader.SyncDownload
			}
			if _, _, err := download(nil); !errors.Is(err, context.Canceled) || reader.assetDownloads.state.Pending == nil {
				t.Fatalf("expected interrupted download with pending writes: %v", err)
			}
			if scenario != "reinclude" {
				writeAssetTestFile(t, reader, rule, keep, 5)
			}
			reader.SetCheckoutHooks(CheckoutHooks{ReloadIgnoreLines: func() ([]string, error) {
				data, err := os.ReadFile(reader.absPath(rule))
				return []string{string(data)}, err
			}})
			id, _, err := reader.RecoverAssetDownloads(nil)
			if err != nil {
				t.Fatal(err)
			}
			if err = reader.AcknowledgeAssetDownloadChanges(id); err != nil {
				t.Fatal(err)
			}
			requireSyncText(t, reader, "/a.txt", "first")
			if scenario == "reinclude" {
				requireSyncText(t, reader, rule, "/unused.txt")
				requireSyncText(t, reader, keep, "sync")
				return
			}
			requireSyncText(t, reader, keep, "base")
			if scenario == "replace" {
				history, err := filepath.Glob(filepath.Join(reader.HistoryPath, "*-sync", "z.txt"))
				if err != nil || len(history) != 1 {
					t.Fatalf("missing alternate version: %v %v", history, err)
				}
				if data, err := os.ReadFile(history[0]); err != nil || string(data) != "sync" {
					t.Fatalf("unexpected alternate version: %q %v", data, err)
				}
			}
			syncAssetTestRepo(t, reader)
			requireSyncText(t, reader, keep, "base")
		})
	}
}

func TestSyncCheckoutResumesOnlyUnfinishedAssetChanges(t *testing.T) {
	for _, scenario := range []string{"created", "updated", "removed"} {
		t.Run(scenario, func(t *testing.T) {
			root := t.TempDir()
			remote := filepath.Join(root, "cloud")
			writer := newAssetTestRepo(t, root, remote, "writer", false)
			reader := newAssetTestRepo(t, root, remote, "reader", true)
			paths := []string{"/a.txt", "/b.txt"}
			if scenario != "created" {
				for _, p := range paths {
					writeAssetTestFile(t, writer, p, "base", 2)
				}
				syncAssetTestRepo(t, writer)
				syncAssetTestRepo(t, reader)
			}
			for _, p := range paths {
				if scenario == "removed" {
					if err := os.Remove(writer.absPath(p)); err != nil {
						t.Fatal(err)
					}
				} else {
					writeAssetTestFile(t, writer, p, "sync", 3)
				}
			}
			syncAssetTestRepo(t, writer)
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			var applied string
			stop := func(file *entity.File) {
				applied = file.Path
				cancel()
			}
			reader.SetCheckoutHooks(CheckoutHooks{Context: ctx, Committed: stop, Removed: stop})
			download := reader.Sync
			if scenario == "created" {
				download = reader.SyncDownload
			}
			if _, _, err := download(nil); !errors.Is(err, context.Canceled) || applied == "" {
				t.Fatalf("expected cancellation after first change: %s %v", applied, err)
			}
			reader.SetCheckoutHooks(CheckoutHooks{})
			// 用户在取消后恢复原文，或删除刚收到的文档。即使看起来与落盘前相同，也不能重做已完成的操作。
			if scenario == "created" {
				if err := os.Remove(reader.absPath(applied)); err != nil {
					t.Fatal(err)
				}
			} else {
				writeAssetTestFile(t, reader, applied, "base", 3)
			}
			id, _, err := reader.RecoverAssetDownloads(nil)
			if err != nil {
				t.Fatal(err)
			}
			if err = reader.AcknowledgeAssetDownloadChanges(id); err != nil {
				t.Fatal(err)
			}
			if _, err = os.Stat(reader.checkoutLogPath()); !errors.Is(err, os.ErrNotExist) {
				t.Fatalf("unexpected checkout log after recovery: %v", err)
			}
			syncAssetTestRepo(t, reader)
			syncAssetTestRepo(t, writer)
			for _, repo := range []*Repo{reader, writer} {
				for _, p := range paths {
					switch {
					case p == applied && scenario == "created", p != applied && scenario == "removed":
						if _, err = os.Stat(repo.absPath(p)); !errors.Is(err, os.ErrNotExist) {
							t.Fatalf("%s restored deleted file %s: %v", repo.DeviceID, p, err)
						}
					case p == applied:
						requireSyncText(t, repo, p, "base")
					default:
						requireSyncText(t, repo, p, "sync")
					}
				}
			}
		})
	}
}

func TestSyncSkipsWorkspaceCleanupOnUpload(t *testing.T) {
	for _, onDemand := range []bool{false, true} {
		t.Run(fmt.Sprintf("on-demand=%t", onDemand), func(t *testing.T) {
			root := t.TempDir()
			remote := filepath.Join(root, "cloud")
			writer := newAssetTestRepo(t, root, remote, "writer", onDemand)
			reader := newAssetTestRepo(t, root, remote, "reader", onDemand)
			const doc = "/notebook/folder/note.sy"
			writeAssetTestFile(t, writer, doc, "content", 2)
			syncAssetTestRepo(t, writer)
			syncAssetTestRepo(t, reader)
			empty := writer.absPath("/empty")
			if err := os.MkdirAll(empty, 0755); err != nil {
				t.Fatal(err)
			}
			tmp := writer.absPath("/.siyuan-checkout-0000000000000000000000000000000000000000-1.tmp")
			if err := os.WriteFile(tmp, []byte("temp"), 0600); err != nil {
				t.Fatal(err)
			}
			writeAssetTestFile(t, writer, doc, "edited", 3)
			syncAssetTestRepo(t, writer)
			for _, name := range []string{empty, tmp} {
				if _, err := os.Stat(name); err != nil {
					t.Fatalf("unexpected workspace cleanup during upload: %v", err)
				}
			}
			syncAssetTestRepo(t, reader)
			if err := os.Remove(reader.absPath(doc)); err != nil {
				t.Fatal(err)
			}
			writeAssetTestFile(t, reader, "/new.txt", "new", 4)
			syncAssetTestRepo(t, reader)
			if _, _, err := writer.SyncDownload(nil); err != nil {
				t.Fatal(err)
			}
			for _, name := range []string{tmp, writer.absPath("/notebook/folder"), reader.absPath("/notebook/folder")} {
				if _, err := os.Stat(name); !errors.Is(err, os.ErrNotExist) {
					t.Fatalf("missing cleanup for %s: %v", name, err)
				}
			}
		})
	}
}

func TestSyncCheckoutSameStamp(t *testing.T) {
	for _, scenario := range []string{"merge", "manual", "interrupted"} {
		t.Run(scenario, func(t *testing.T) {
			root := t.TempDir()
			remote := filepath.Join(root, "cloud")
			writer := newAssetTestRepo(t, root, remote, "writer", false)
			reader := newAssetTestRepo(t, root, remote, "reader", false)
			const p = "/same.txt"
			if scenario != "manual" {
				writeAssetTestFile(t, writer, p, "aaaa", 10)
			}
			syncAssetTestRepo(t, writer)
			syncAssetTestRepo(t, reader)
			writeAssetTestFile(t, writer, p, "bbbb", 11)
			syncAssetTestRepo(t, writer)
			// 本地旧正文的实测大小和时间与即将下载的文件一致，落盘后不能复用原内容缓存。
			writeAssetTestFile(t, reader, p, "aaaa", 11)
			if scenario == "merge" {
				writeAssetTestFile(t, reader, "/local.txt", "local", 12)
			}
			if _, err := reader.Index("before checkout", true, nil); err != nil {
				t.Fatal(err)
			}
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			hooks := CheckoutHooks{Context: ctx, Apply: func() error { return nil }}
			if scenario == "interrupted" {
				hooks.Committed = func(*entity.File) { cancel() }
			}
			reader.SetCheckoutHooks(hooks)
			syncOp := reader.Sync
			if scenario == "manual" {
				syncOp = reader.SyncDownload
			}
			_, _, err := syncOp(nil)
			if scenario == "interrupted" {
				if !errors.Is(err, context.Canceled) {
					t.Fatalf("expected interruption, got %v", err)
				}
				reader = newAssetTestRepo(t, root, remote, "reader", false)
			} else if err != nil {
				t.Fatal(err)
			}
			requireSyncText(t, reader, p, "bbbb")
			data, err := reader.OpenFile(assetTestFile(t, reader, p))
			if err != nil || string(data) != "bbbb" {
				t.Fatalf("stale snapshot after checkout: %q %v", data, err)
			}
			syncAssetTestRepo(t, reader)
			syncAssetTestRepo(t, writer)
			requireSyncText(t, writer, p, "bbbb")
			if scenario == "merge" {
				requireSyncText(t, writer, "/local.txt", "local")
			}
		})
	}
}

func TestSyncCheckoutCanceledNoChangeStopsBeforeCloudAccess(t *testing.T) {
	base := t.TempDir()
	repo := newAssetTestRepo(t, base, filepath.Join(base, "cloud"), "device", false)
	syncAssetTestRepo(t, repo)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	repo.SetCheckoutHooks(CheckoutHooks{Context: ctx})
	if _, _, err := repo.Sync(nil); !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled no-change sync succeeded: %v", err)
	}
	if _, err := repo.Index("canceled", false, nil); !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled index continued: %v", err)
	}
}

func TestSyncCheckoutCancellationDuringIndexWalkKeepsPreviousSnapshot(t *testing.T) {
	base := t.TempDir()
	repo := newAssetTestRepo(t, base, filepath.Join(base, "cloud"), "device", false)
	syncAssetTestRepo(t, repo)
	before, err := repo.Latest()
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	repo.SetCheckoutHooks(CheckoutHooks{Context: ctx})
	repo.pathFilter = func(info os.FileInfo, path string) (bool, error) {
		if !info.IsDir() {
			cancel()
		}
		return info.IsDir(), nil
	}
	writeAssetTestFile(t, repo, "/new.txt", "pending local edit", 10)
	if _, err = repo.Index("cancel while walking", true, nil); !errors.Is(err, context.Canceled) {
		t.Fatalf("index ignored mid-walk cancellation: %v", err)
	}
	after, err := repo.Latest()
	if err != nil || after.ID != before.ID {
		t.Fatalf("cancellation published an incomplete snapshot: %v", err)
	}
}

func TestSyncCheckoutCancellationPreservesProviderErrorIdentity(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	repo := &Repo{checkoutHooks: CheckoutHooks{Context: ctx}}
	providerErr := errors.New("upload request stopped")
	err := providerErr
	repo.normalizeCheckoutError(&err)
	if !errors.Is(err, providerErr) || !errors.Is(err, context.Canceled) {
		t.Fatalf("cancellation lost provider cause: %v", err)
	}
	err = nil
	repo.normalizeCheckoutError(&err)
	if err != nil {
		t.Fatal("a late cancellation changed a completed result")
	}
	repo.SetCheckoutHooks(CheckoutHooks{})
	err = providerErr
	repo.normalizeCheckoutError(&err)
	if err != providerErr {
		t.Fatal("an uncanceled provider error was unnecessarily wrapped")
	}
}

func TestSyncCheckoutFixesSnapshotBeforeResumingUpload(t *testing.T) {
	for _, legacy := range []bool{false, true} {
		t.Run(map[bool]string{false: "asset-downloads", true: "legacy"}[legacy], func(t *testing.T) {
			base := t.TempDir()
			remote := filepath.Join(base, "cloud")
			source := newAssetTestRepo(t, base, remote, "source", false)
			target := newAssetTestRepo(t, base, remote, "target", false)
			if legacy {
				source.assetDownloads, target.assetDownloads = nil, nil
			}
			writeAssetTestFile(t, source, "/remote.txt", "first", 2)
			syncAssetTestRepo(t, source)
			syncAssetTestRepo(t, target)
			writeAssetTestFile(t, source, "/remote.txt", "remote update", 3)
			syncAssetTestRepo(t, source)
			var applying atomic.Bool
			var uploads atomic.Int32
			target.cloud = &checkoutGuardCloud{Cloud: target.cloud, upload: func() {
				if applying.Load() {
					t.Error("network upload ran while local application held editing protection")
				}
				uploads.Add(1)
			}}
			prepared, completed := false, false
			target.SetCheckoutHooks(CheckoutHooks{Apply: func() error {
				applying.Store(true)
				if !prepared {
					prepared = true
					writeAssetTestFile(t, target, "/local.txt", "saved input", 4)
				}
				return nil
			}, Applied: func() {
				applying.Store(false)
				completed = true
				writeAssetTestFile(t, target, "/local.txt", "input after resuming", 5)
			}})
			if _, _, err := target.Sync(nil); err != nil {
				t.Fatal(err)
			}
			if !completed || applying.Load() || uploads.Load() == 0 {
				t.Fatal("missing transition back to background upload")
			}
			file := assetTestFile(t, target, "/local.txt")
			data, err := target.openFile(file)
			if err != nil || string(data) != "saved input" {
				t.Fatalf("snapshot included edits made after resuming: %s %v", data, err)
			}
			data, err = os.ReadFile(target.absPath("/local.txt"))
			if err != nil || string(data) != "input after resuming" {
				t.Fatalf("resumed edit was overwritten: %s %v", data, err)
			}
		})
	}
}

func TestSyncCheckoutCloudLockWaitsOnlyBetweenAttempts(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		attempts := 0
		repo := &Repo{cloud: &checkoutGuardCloud{download: func(string) ([]byte, error) {
			attempts++
			return []byte(fmt.Sprintf(`{"deviceID":"other-device","time":%d}`, time.Now().UnixMilli())), nil
		}}}
		start := time.Now()
		err := repo.tryLockCloud("current-device", nil)
		if !errors.Is(err, ErrCloudLocked) || attempts != 3 || time.Since(start) != 10*time.Second {
			t.Fatalf("held lock: attempts=%d elapsed=%s error=%v", attempts, time.Since(start), err)
		}
	})
}

func TestSyncCheckoutCancelsCloudLockRetryWait(t *testing.T) {
	started := make(chan struct{}, 1)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	repo := &Repo{checkoutHooks: CheckoutHooks{Context: ctx}, cloud: &checkoutGuardCloud{download: func(string) ([]byte, error) {
		started <- struct{}{}
		return []byte(fmt.Sprintf(`{"deviceID":"other-device","time":%d}`, time.Now().UnixMilli())), nil
	}}}
	done := make(chan error, 1)
	go func() { done <- repo.tryLockCloud("current-device", nil) }()
	<-started
	cancel()
	select {
	case err := <-done:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("lock retry lost cancellation: %v", err)
		}
	case <-time.After(time.Second):
		t.Fatal("cancellation waited for the cloud lock retry interval")
	}
}
