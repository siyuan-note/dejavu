package dejavu

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"

	"github.com/siyuan-note/dejavu/entity"
)

func TestAssetDownloadsRecoverIncomingConfig(t *testing.T) {
	root := t.TempDir()
	remote := filepath.Join(root, "cloud")
	writer := newAssetTestRepo(t, root, remote, "writer", false)
	reader := newAssetTestRepo(t, root, remote, "reader", true)
	const config, doc = "/book/meta", "/book/body.sy"
	reader.syncDirectoryFromConfig = func(p string) string {
		if p == config {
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
	writeAssetTestFile(t, writer, config, "config", 2)
	writeAssetTestFile(t, writer, doc, "document", 2)
	syncAssetTestRepo(t, writer)
	target, err := writer.Latest()
	must(err)
	_, _, _, err = reader.DownloadIndex(target.ID, nil)
	must(err)
	body, meta := assetTestFile(t, writer, doc), assetTestFile(t, writer, config)
	// 模拟 3.9.0 的未完成计划，正文排在配置前，恢复记录不含写入方向。
	reader.assetDownloads.state.Pending = &assetApply{Index: target, Base: target,
		Deferred: map[string]*entity.File{}, Upserts: []*entity.File{body, meta},
		Before: map[string]*entity.File{doc: nil, config: nil}}
	reader.assetDownloads.state.Recovery = &assetRecovery{ID: "old", Files: []*entity.File{body, meta}}
	must(reader.saveAssetState())
	check := func() {
		t.Helper()
		id, changes, err := reader.AssetDownloadChanges()
		must(err)
		if id == "" || len(changes.Removes) != 1 || changes.Removes[0].Path != doc {
			t.Fatalf("missing configuration reported as directory deletion: %+v", changes)
		}
	}
	check()
	reader.SetCheckoutHooks(CheckoutHooks{Apply: func() error { return context.Canceled }})
	_, _, err = reader.RecoverAssetDownloads(nil)
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("expected interrupted config write: %v", err)
	}
	check()
	var committed []string
	reader.SetCheckoutHooks(CheckoutHooks{Committed: func(f *entity.File) {
		committed = append(committed, f.Path)
	}})
	id, changes, err := reader.RecoverAssetDownloads(nil)
	must(err)
	if len(committed) != 2 || committed[0] != config || len(changes.Upserts) != 2 || len(changes.Removes) != 0 {
		t.Fatalf("unexpected recovery order %v: %+v", committed, changes)
	}
	must(reader.AcknowledgeAssetDownloadChanges(id))
	reader.SetCheckoutHooks(CheckoutHooks{})
	requireSyncText(t, reader, doc, "document")
	requireSyncText(t, reader, config, "config")
}

func TestAssetDownloadsKeepSkippedCloudVersion(t *testing.T) {
	for _, mode := range []string{"sync", "download", "history-error", "missing-chunk"} {
		t.Run(mode, func(t *testing.T) {
			root := t.TempDir()
			remote := filepath.Join(root, "cloud")
			writer := newAssetTestRepo(t, root, remote, "writer", false)
			reader := newAssetTestRepo(t, root, remote, "reader", true)
			must := func(err error) {
				t.Helper()
				if err != nil {
					t.Fatal(err)
				}
			}
			const p = "/book/note.sy"
			writeAssetTestFile(t, writer, p, "before", 2)
			syncAssetTestRepo(t, writer)
			syncAssetTestRepo(t, reader)
			writeAssetTestFile(t, writer, p, "cloud", 5)
			syncAssetTestRepo(t, writer)
			before, err := reader.Latest()
			must(err)
			reader.SetCheckoutHooks(CheckoutHooks{Before: func([]*entity.File) error { return context.Canceled }})
			apply := reader.Sync
			if mode == "download" {
				apply = reader.SyncDownload
			}
			if _, _, err = apply(nil); !errors.Is(err, context.Canceled) {
				t.Fatalf("expected cancellation: %v", err)
			}
			reader.SetCheckoutHooks(CheckoutHooks{})
			writeAssetTestFile(t, reader, p, "offline", 6)
			if mode == "missing-chunk" {
				file := assetTestFile(t, writer, p)
				_, missing := reader.store.AbsPath(file.Chunks[0])
				must(os.Remove(missing))
				if _, _, err = reader.RecoverAssetDownloads(map[string]interface{}{CtxAssetDownloadsAllowed: false}); !errors.Is(err, ErrAssetNotDownloaded) {
					t.Fatalf("archived incomplete file: %v", err)
				}
				requireSyncText(t, reader, p, "offline")
			}
			if mode == "history-error" {
				history := reader.HistoryPath
				reader.HistoryPath = filepath.Join(root, "blocked")
				must(os.WriteFile(reader.HistoryPath, []byte("blocked"), 0644))
				if _, _, err = reader.RecoverAssetDownloads(nil); !errors.Is(err, ErrCloudGenerateConflictHistory) {
					t.Fatalf("expected history error: %v", err)
				}
				latest, err := reader.Latest()
				must(err)
				if latest.ID != before.ID || reader.assetDownloads.state.Pending == nil {
					t.Fatal("advanced recovery without saving the cloud version")
				}
				requireSyncText(t, reader, p, "offline")
				reader.HistoryPath = history
			}
			id, changes, err := reader.RecoverAssetDownloads(nil)
			if !errors.Is(err, ErrIndexFileChanged) || id == "" || len(changes.RecoveryHistory) != 1 {
				t.Fatalf("expected preserved versions: %v %+v", err, changes)
			}
			must(reader.ConfigureAssetDownloads(true, reader.assetDownloads.path, "test-scope"))
			next, changes, err := reader.AssetDownloadChanges()
			must(err)
			if id != next || len(changes.RecoveryHistory) != 1 {
				t.Fatal("lost history reference before acknowledgement")
			}
			must(reader.AcknowledgeAssetDownloadChanges(id))
			syncAssetTestRepo(t, reader)
			syncAssetTestRepo(t, writer)
			requireSyncText(t, reader, p, "offline")
			requireSyncText(t, writer, p, "offline")
			history := filepath.Join(reader.HistoryPath, changes.RecoveryHistory[0].Format(syncHistoryTimeFormat)+"-sync", p)
			content, err := os.ReadFile(history)
			if err != nil || string(content) != "cloud" {
				t.Fatalf("missing skipped cloud version: %q %v", content, err)
			}
		})
	}
}

func TestAssetDownloadsAlreadyAppliedEdit(t *testing.T) {
	for _, mode := range []string{"edited", "edited-and-ignored", "ignored-only"} {
		t.Run(mode, func(t *testing.T) {
			root := t.TempDir()
			remote := filepath.Join(root, "cloud")
			writer := newAssetTestRepo(t, root, remote, "writer", false)
			reader := newAssetTestRepo(t, root, remote, "reader", true)
			const p = "/book/note.sy"
			writeAssetTestFile(t, writer, p, "before", 2)
			syncAssetTestRepo(t, writer)
			syncAssetTestRepo(t, reader)
			writeAssetTestFile(t, writer, p, "cloud", 4)
			syncAssetTestRepo(t, writer)
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			reader.SetCheckoutHooks(CheckoutHooks{Context: ctx, Committed: func(file *entity.File) {
				if file.Path == p {
					cancel()
				}
			}})
			if _, _, err := reader.Sync(nil); !errors.Is(err, context.Canceled) {
				t.Fatalf("expected cancellation after writing the document: %v", err)
			}
			reader.SetCheckoutHooks(CheckoutHooks{})
			requireSyncText(t, reader, p, "cloud")
			if mode != "ignored-only" {
				writeAssetTestFile(t, reader, p, "offline", 6)
			}
			if mode != "edited" {
				writeAssetTestFile(t, reader, reader.ignoreRulePath, p, 7)
				reader.IgnoreLines = []string{p}
			}
			id, changes, err := reader.RecoverAssetDownloads(nil)
			if err != nil || id == "" || changes == nil {
				t.Fatalf("failed recovery: %v %+v", err, changes)
			}
			if mode == "ignored-only" {
				requireSyncText(t, reader, p, "cloud")
				if len(changes.RecoveryHistory) != 0 {
					t.Fatal("duplicate history for unchanged document")
				}
				return
			}
			requireSyncText(t, reader, p, "offline")
			if len(changes.RecoveryHistory) != 1 {
				t.Fatalf("missing cloud version: %+v", changes)
			}
			history := filepath.Join(reader.HistoryPath, changes.RecoveryHistory[0].Format(syncHistoryTimeFormat)+"-sync", p)
			if content, err := os.ReadFile(history); err != nil || string(content) != "cloud" {
				t.Fatalf("unexpected cloud version: %q %v", content, err)
			}
		})
	}
}

func TestAssetDownloadsRecoveryAcknowledgement(t *testing.T) {
	base := t.TempDir()
	remote := filepath.Join(base, "cloud")
	full := newAssetTestRepo(t, base, remote, "full", false)
	writeAssetTestFile(t, full, "/document.txt", "before", 100)
	writeAssetTestFile(t, full, "/assets/file.bin", "resource", 100)
	syncAssetTestRepo(t, full)
	partial := newAssetTestRepo(t, base, remote, "partial", true)
	syncAssetTestRepo(t, partial)
	before := assetTestFile(t, partial, "/document.txt")
	writeAssetTestFile(t, full, "/document.txt", "after", 101)
	writeAssetTestFile(t, full, "/second.txt", "second", 101)
	syncAssetTestRepo(t, full)
	target, err := full.Latest()
	if err != nil {
		t.Fatal(err)
	}
	if _, _, _, err = partial.DownloadIndex(target.ID, nil); err != nil {
		t.Fatal(err)
	}
	after, second := assetTestFile(t, full, "/document.txt"), assetTestFile(t, full, "/second.txt")
	asset := assetTestFile(t, full, "/assets/file.bin")
	partial.assetDownloads.state.Pending = &assetApply{Index: target, Base: target,
		Deferred: map[string]*entity.File{asset.Path: asset}, Upserts: []*entity.File{after, second},
		Before: map[string]*entity.File{before.Path: before, second.Path: nil}}
	if err = partial.saveAssetState(); err != nil {
		t.Fatal(err)
	}
	_, missingChunk := partial.store.AbsPath(second.Chunks[0])
	if err = os.Remove(missingChunk); err != nil {
		t.Fatal(err)
	}
	if err = partial.ConfigureAssetDownloads(true, partial.assetDownloads.path, "test-scope"); err != nil {
		t.Fatal(err)
	}
	if data, readErr := os.ReadFile(partial.absPath(before.Path)); readErr != nil || string(data) != "before" {
		t.Fatalf("configuration replayed document writes: %q %v", data, readErr)
	}
	if _, err = partial.EnsureAsset(asset.Path, nil); !errors.Is(err, ErrAssetApplyPending) {
		t.Fatalf("resource read replayed pending document writes: %v", err)
	}
	id, changes, err := partial.RecoverAssetDownloads(nil)
	if err == nil || id == "" || changes == nil || len(changes.Upserts) != 1 || len(changes.Removes) != 1 {
		t.Fatalf("partial failure lost applied changes: %q %+v %v", id, changes, err)
	}
	if changes.Upserts[0].Path != after.Path || changes.Removes[0].Path != second.Path {
		t.Fatalf("recovery did not reflect physical files: %+v", changes)
	}
	if err = partial.AcknowledgeAssetDownloadChanges(id); !errors.Is(err, ErrAssetApplyPending) {
		t.Fatalf("incomplete recovery was acknowledged: %v", err)
	}
	chunk, err := full.store.GetChunk(second.Chunks[0])
	if err != nil {
		t.Fatal(err)
	}
	if err = partial.store.PutChunk(chunk); err != nil {
		t.Fatal(err)
	}
	nextID, changes, err := partial.RecoverAssetDownloads(nil)
	if err != nil || nextID == "" || nextID == id || len(changes.Upserts) != 2 || len(changes.Removes) != 0 {
		t.Fatalf("retry lost recovery changes: %q %+v %v", nextID, changes, err)
	}
	if err = partial.ConfigureAssetDownloads(true, partial.assetDownloads.path, "test-scope"); err != nil {
		t.Fatal(err)
	}
	if got, _, readErr := partial.AssetDownloadChanges(); readErr != nil || got != nextID {
		t.Fatalf("reopening lost unacknowledged changes: %q %v", got, readErr)
	}
	if err = partial.AcknowledgeAssetDownloadChanges(id); !errors.Is(err, ErrAssetApplyPending) {
		t.Fatalf("stale acknowledgement discarded newer changes: %v", err)
	}
	if _, err = partial.HasIncompleteSnapshots(); !errors.Is(err, ErrAssetApplyPending) {
		t.Fatalf("source transition ignored unacknowledged recovery: %v", err)
	}
	if err = partial.AcknowledgeAssetDownloadChanges(nextID); err != nil {
		t.Fatal(err)
	}
	if got, changes, readErr := partial.AssetDownloadChanges(); readErr != nil || got != "" || changes.DataChanged() {
		t.Fatalf("acknowledged changes remain pending: %q %+v %v", got, changes, readErr)
	}
}
