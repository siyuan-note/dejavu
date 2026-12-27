package dejavu

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/siyuan-note/dejavu/entity"
)

const moveBook = "/20260915000000-abcdefg"
const moveDoc = "/20260915000003-abcdefg"
const moveFrom = moveBook + "/20260915000001-abcdefg" + moveDoc
const moveTo = moveBook + "/20260915000002-abcdefg" + moveDoc

func newMoveTestRepo(t *testing.T, root, device string, deferred bool) *Repo {
	t.Helper()
	r := newAssetTestRepo(t, root, filepath.Join(root, "cloud"), device, deferred)
	r.syncDirectoryFromConfig = func(name string) string {
		if !strings.HasSuffix(name, "/meta") {
			return ""
		}
		return syncRootDir(name)
	}
	r.syncConfigForDocument = func(name string) string {
		if !strings.HasSuffix(name, ".sy") && !strings.Contains(name, "/assets/") {
			return ""
		}
		return "/" + syncRootDir(name) + "/meta"
	}
	return r
}

func requireMovedFile(t *testing.T, r *Repo, name, want string) {
	t.Helper()
	data, err := os.ReadFile(r.absPath(name))
	if want == "" {
		if !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("%s retained %s: %q %v", r.DeviceID, name, data, err)
		}
	} else if err != nil || string(data) != want {
		t.Fatalf("%s %s = %q, want %q: %v", r.DeviceID, name, data, want, err)
	}
}

func prepareDocumentMove(t *testing.T, deferred bool) (string, *Repo, *Repo) {
	t.Helper()
	root := t.TempDir()
	a, b := newMoveTestRepo(t, root, "a", false), newMoveTestRepo(t, root, "b", deferred)
	for _, p := range []string{moveBook + "/meta", moveBook + "/20260915000001-abcdefg.sy", moveBook + "/20260915000002-abcdefg.sy", moveFrom + ".sy"} {
		writeAssetTestFile(t, a, p, "base", 2)
	}
	syncAssetTestRepo(t, a)
	syncAssetTestRepo(t, b)
	return root, a, b
}

func TestSyncDocumentMove(t *testing.T) {
	const nested = "/20260915000004-abcdefg.sy"
	const asset = "/assets/video.mp4"
	for _, deferred := range []bool{false, true} {
		for _, scenario := range []string{"cloud", "local", "both", "conflict"} {
			t.Run(fmt.Sprintf("%s/on-demand=%t", scenario, deferred), func(t *testing.T) {
				root, a, b := prepareDocumentMove(t, deferred)
				mover, editor := a, b
				if scenario == "local" {
					mover, editor = b, a
				}
				if err := os.Remove(mover.absPath(moveFrom + ".sy")); err != nil {
					t.Fatal(err)
				}
				value := "base"
				if scenario == "conflict" {
					value = "both"
				}
				writeAssetTestFile(t, mover, moveTo+".sy", value, 3)
				edited := moveFrom
				if scenario == "both" {
					if err := os.Remove(editor.absPath(moveFrom + ".sy")); err != nil {
						t.Fatal(err)
					}
					edited = moveBook + moveDoc
				}
				writeAssetTestFile(t, editor, edited+".sy", "edit", 3)
				writeAssetTestFile(t, editor, edited+nested, "new sub-document", 3)
				writeAssetTestFile(t, editor, edited+asset, "new attachment", 3)
				syncAssetTestRepo(t, a)
				syncAssetTestRepo(t, b)
				if scenario == "conflict" {
					histories, err := filepath.Glob(filepath.Join(b.HistoryPath, "*-sync", filepath.FromSlash(strings.TrimPrefix(edited, "/"))+".sy"))
					if err != nil || len(histories) != 1 {
						t.Fatalf("wanted one archived edit: %v %v", histories, err)
					}
					if data, e := os.ReadFile(histories[0]); e != nil || string(data) != "edit" {
						t.Fatalf("sync history %q: %v", data, e)
					}
				} else {
					value = "edit"
				}
				if editor == b {
					requireMovedFile(t, b, moveTo+asset, "new attachment")
				}
				if err := b.EnsureAllAssets(nil); err != nil {
					t.Fatal(err)
				}
				syncAssetTestRepo(t, a)
				c := newMoveTestRepo(t, root, "fresh", false)
				syncAssetTestRepo(t, c)
				for _, r := range []*Repo{a, b, c} {
					for _, p := range []string{".sy", nested, asset} {
						requireMovedFile(t, r, moveFrom+p, "")
						if edited != moveFrom {
							requireMovedFile(t, r, edited+p, "")
						}
					}
					requireMovedFile(t, r, moveTo+".sy", value)
					requireMovedFile(t, r, moveTo+nested, "new sub-document")
					requireMovedFile(t, r, moveTo+asset, "new attachment")
					if _, err := r.Index("settled", false, nil); err != nil {
						t.Fatal(err)
					}
					if m, traffic, err := r.Sync(nil); err != nil || m.DataChanged() || m.HasHistory() || traffic.APIPut != 0 {
						t.Fatalf("unsettled %s: %+v %+v %v", r.DeviceID, m, traffic, err)
					}
				}
			})
		}
	}
}

func TestSyncDocumentMoveWithNotebookRemoval(t *testing.T) {
	const other = "/20260915000010-abcdefg"
	const target = other + moveDoc
	const child = "/20260915000004-abcdefg.sy"
	const attachment = "/assets/file.png"
	for _, test := range []struct {
		name                    string
		localMove, deleteSource bool
	}{
		{"cloud-move/deleted-source", false, true},
		{"cloud-move/deleted-target", false, false},
		{"local-move/deleted-source", true, true},
		{"local-move/deleted-target", true, false},
	} {
		for _, deferred := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/on-demand=%t", test.name, deferred), func(t *testing.T) {
				root, a, b := prepareDocumentMove(t, deferred)
				for _, p := range []string{other + "/meta", other + "/20260915000005-abcdefg.sy", moveFrom + child} {
					writeAssetTestFile(t, a, p, "base", 3)
				}
				syncAssetTestRepo(t, a)
				syncAssetTestRepo(t, b)
				mover, editor := a, b
				if test.localMove {
					mover, editor = b, a
				}
				b.allowCrossDirectoryMove = func(data []byte) bool { return string(data) == "base" }
				for _, ext := range []string{".sy", ""} {
					if err := os.Rename(mover.absPath(moveFrom+ext), mover.absPath(target+ext)); err != nil {
						t.Fatal(err)
					}
				}
				deleted, removed := editor, other
				if test.deleteSource {
					deleted, removed = mover, moveBook
				}
				if err := os.Rename(deleted.absPath(removed), filepath.Join(root, "deleted")); err != nil {
					t.Fatal(err)
				}

				edits := map[string]string{".sy": "edited", child: "child edit", attachment: "new asset"}
				for ext, value := range edits {
					writeAssetTestFile(t, editor, moveFrom+ext, value, 4)
				}
				syncAssetTestRepo(t, a)
				if deleted == b && removed == other {
					// 整本恢复刚写入配置就中断。重试时不能把新位置与原位置作为两份同 ID 文档发布。
					if _, err := b.Index("before", true, nil); err != nil {
						t.Fatal(err)
					}
					ctx, cancel := context.WithCancel(context.Background())
					defer cancel()
					var first string
					b.SetCheckoutHooks(CheckoutHooks{Context: ctx, Committed: func(f *entity.File) {
						if first == "" {
							first = f.Path
							cancel()
						}
					}})
					if _, _, err := b.Sync(nil); err == nil || first != other+"/meta" {
						t.Fatalf("first write %q, error %v", first, err)
					}
					b.SetCheckoutHooks(CheckoutHooks{})
					id, _, err := b.RecoverAssetDownloads(nil)
					if err != nil {
						t.Fatal(err)
					}
					if err = b.AcknowledgeAssetDownloadChanges(id); err != nil {
						t.Fatal(err)
					}
				}
				syncAssetTestRepo(t, b)
				if err := b.EnsureAllAssets(nil); err != nil {
					t.Fatal(err)
				}
				keep, drop := target, moveFrom
				// 云端已删除目标笔记本时，保留云端原位置。整本归档仍要保存配置、正文和原有子项。
				if deleted == a {
					if removed == other {
						keep, drop = moveFrom, target
					}
					configs, err := filepath.Glob(filepath.Join(b.HistoryPath, "*-sync", strings.TrimPrefix(removed, "/"), "meta"))
					if err != nil || len(configs) != 1 {
						t.Fatalf("missing notebook history: %v %v", configs, err)
					}
					dir := filepath.Dir(filepath.Dir(configs[0]))
					if _, err = os.Stat(filepath.Join(dir, SyncRemovedDirsFile)); err != nil {
						t.Fatal(err)
					}
					for _, ext := range []string{".sy", child} {
						want := "base"
						if removed == moveBook {
							want = edits[ext]
						}
						data, err := os.ReadFile(filepath.Join(dir, drop+ext))
						if err != nil || string(data) != want {
							t.Fatalf("history %s=%q, want %q: %v", drop+ext, data, want, err)
						}
					}
				}
				syncAssetTestRepo(t, a)
				c := newMoveTestRepo(t, root, "fresh", false)
				syncAssetTestRepo(t, c)
				for _, r := range []*Repo{a, b, c} {
					for ext, want := range edits {
						requireMovedFile(t, r, keep+ext, want)
						requireMovedFile(t, r, drop+ext, "")
					}
					requireMovedFile(t, r, "/"+syncRootDir(keep)+"/meta", "base")
				}
			})
		}
	}
}

func TestSyncDocumentMoveParentOrder(t *testing.T) {
	const parent = moveBook + "/20260915000009-abcdefg"
	const dest = parent + moveDoc
	for _, deferred := range []bool{false, true} {
		for _, manual := range []bool{false, true} {
			t.Run(fmt.Sprintf("on-demand=%t/download=%t", deferred, manual), func(t *testing.T) {
				_, a, b := prepareDocumentMove(t, deferred)
				must := func(err error) {
					t.Helper()
					if err != nil {
						t.Fatal(err)
					}
				}
				must(os.Remove(a.absPath(moveFrom + ".sy")))
				writeAssetTestFile(t, a, parent+".sy", "new parent", 3)
				writeAssetTestFile(t, a, dest+".sy", "base", 3)
				if !manual {
					writeAssetTestFile(t, b, moveFrom+".sy", "edit", 3)
				}
				pull := func() {
					t.Helper()
					syncAssetTestRepo(t, a)
					_, err := b.Index("refresh", true, nil)
					must(err)
					if manual {
						_, _, err = b.SyncDownload(nil)
					} else {
						_, _, err = b.Sync(nil)
					}
					must(err)
				}
				// 每次写入和删除后都可能中断。索引器看到子文档时不能缺少父文档。
				checkedWrite, checkedRemoval := false, false
				b.SetCheckoutHooks(CheckoutHooks{Committed: func(file *entity.File) {
					if file.Path == dest+".sy" {
						requireMovedFile(t, b, parent+".sy", "new parent")
						checkedWrite = true
					}
				}, Removed: func(file *entity.File) {
					if file.Path == parent+".sy" {
						requireMovedFile(t, b, dest+".sy", "")
						checkedRemoval = true
					}
				}})
				pull()
				syncAssetTestRepo(t, a)
				must(os.Remove(a.absPath(dest + ".sy")))
				must(os.Remove(a.absPath(parent + ".sy")))
				pull()
				if !checkedWrite || !checkedRemoval {
					t.Fatalf("missing checkout callbacks: write=%t removal=%t", checkedWrite, checkedRemoval)
				}
			})
		}
	}
}

func TestSyncDocumentHistoryKeepsChangedMetadata(t *testing.T) {
	const document = moveFrom + ".sy"
	for _, scenario := range []string{"conflict", "missing-rule", "download", "ordinary"} {
		t.Run(scenario, func(t *testing.T) {
			_, writer, reader := prepareDocumentMove(t, scenario == "missing-rule")
			reader.syncDirectoryMetadata = func(p string) bool { return strings.HasPrefix(p, "/db/") }
			for _, p := range []string{"/db/updated", "/db/stable", "/unrelated"} {
				writeAssetTestFile(t, writer, p, "before", 3)
			}
			writeAssetTestFile(t, writer, "/.siyuan/syncignore", "", 3)
			syncAssetTestRepo(t, writer)
			syncAssetTestRepo(t, reader)
			if err := os.Remove(writer.absPath(document)); err != nil {
				t.Fatal(err)
			}
			if scenario == "missing-rule" {
				if err := os.Remove(writer.absPath("/.siyuan/syncignore")); err != nil {
					t.Fatal(err)
				}
			}
			for _, p := range []string{"/db/updated", "/db/added", "/unrelated"} {
				writeAssetTestFile(t, writer, p, "after", 4)
			}
			syncAssetTestRepo(t, writer)
			if scenario == "conflict" || scenario == "download" {
				writeAssetTestFile(t, reader, document, "offline", 4)
			}
			if _, err := reader.Index("offline", true, nil); err != nil {
				t.Fatal(err)
			}
			apply := reader.Sync
			if scenario == "download" {
				apply = reader.SyncDownload
			}
			merge, _, err := apply(nil)
			if err != nil {
				t.Fatal(err)
			}
			requireMovedFile(t, reader, "/db/updated", "after")
			if scenario == "ordinary" {
				if len(merge.HistoryPaths) != 0 {
					t.Fatalf("unexpected history for ordinary deletion: %v", merge.HistoryPaths)
				}
				return
			}
			requireMoveHistory(t, reader, "/db/updated", "before")
			for _, p := range merge.HistoryPaths {
				if p == "/db/stable" || p == "/db/added" || p == "/unrelated" {
					t.Fatalf("unrelated history: %s", p)
				}
			}
		})
	}
}

func TestSyncDocumentMoveDeletedTree(t *testing.T) {
	const parent = moveBook + "/20260915000001-abcdefg"
	const sibling = moveBook + "/20260915000002-abcdefg"
	const asset = moveFrom + "/assets/old.jpg"
	const child = moveFrom + "/20260915000006-abcdefg.sy"
	for _, onDemand := range []bool{false, true} {
		for _, localDelete := range []bool{false, true} {
			t.Run(fmt.Sprintf("on-demand=%t/local-delete=%t", onDemand, localDelete), func(t *testing.T) {
				root, a, b := prepareDocumentMove(t, onDemand)
				must := func(err error) {
					t.Helper()
					if err != nil {
						t.Fatal(err)
					}
				}
				writeAssetTestFile(t, a, asset, "previous", 3)
				syncAssetTestRepo(t, a)
				syncAssetTestRepo(t, b)
				deleter, editor := a, b
				if localDelete {
					deleter, editor = b, a
				}
				must(os.Remove(deleter.absPath(parent + ".sy")))
				must(os.Remove(deleter.absPath(moveFrom + ".sy")))
				if !localDelete || !onDemand {
					must(os.Remove(deleter.absPath(asset)))
				}
				writeAssetTestFile(t, editor, moveFrom+".sy", "edited", 4)
				writeAssetTestFile(t, editor, child, "new child", 4)
				if !localDelete {
					must(os.Remove(b.absPath(sibling + ".sy")))
					writeAssetTestFile(t, b, parent+"/20260915000002-abcdefg.sy", "moved in", 4)
				}
				syncAssetTestRepo(t, a)
				_, err := b.Index("before", true, nil)
				must(err)
				if !localDelete {
					// 历史不可写时不能开始删除。
					history := b.HistoryPath
					b.HistoryPath = b.absPath(parent + ".sy")
					_, _, err = b.Sync(nil)
					b.HistoryPath = history
					if !errors.Is(err, ErrCloudGenerateConflictHistory) {
						t.Fatalf("expected history failure: %v", err)
					}
					requireMovedFile(t, b, moveFrom+".sy", "edited")
					requireMovedFile(t, b, child, "new child")
				}
				ctx, cancel := context.WithCancel(context.Background())
				defer cancel()
				b.SetCheckoutHooks(CheckoutHooks{Context: ctx, Committed: func(f *entity.File) {
					if localDelete && f.Path == parent+".sy" {
						cancel()
					}
				}, Removed: func(f *entity.File) {
					if !localDelete && f.Path == moveFrom+".sy" {
						cancel()
					}
				}})
				if _, _, err = b.Sync(nil); err == nil || ctx.Err() == nil {
					t.Fatalf("failed to interrupt: %v", err)
				}
				b.SetCheckoutHooks(CheckoutHooks{})
				if localDelete {
					writeAssetTestFile(t, b, parent+".sy", "after restart", 5)
				} else {
					for p, body := range map[string]string{parent + ".sy": "base", moveFrom + ".sy": "edited", child: "new child"} {
						requireMoveHistory(t, b, p, body)
					}
					if !onDemand {
						requireMoveHistory(t, b, asset, "previous")
					}
				}
				id, _, err := b.RecoverAssetDownloads(nil)
				must(err)
				must(b.AcknowledgeAssetDownloadChanges(id))
				syncAssetTestRepo(t, b)
				reader := newMoveTestRepo(t, root, "observer", false)
				syncAssetTestRepo(t, reader)
				if localDelete {
					requireMovedFile(t, reader, parent+".sy", "after restart")
					requireMovedFile(t, reader, moveFrom+".sy", "edited")
					requireMovedFile(t, reader, child, "new child")
					requireMovedFile(t, reader, asset, "previous")
				} else {
					requireMovedFile(t, reader, sibling+".sy", "moved in")
					for _, p := range []string{parent + ".sy", moveFrom + ".sy", child, asset, parent + "/20260915000002-abcdefg.sy"} {
						requireMovedFile(t, reader, p, "")
					}
				}
			})
		}
	}
}

func TestSyncDocumentParentUpdateKeepsDeletion(t *testing.T) {
	const parent = moveBook + "/20260915000001-abcdefg.sy"
	root, a, b := prepareDocumentMove(t, false)
	writeAssetTestFile(t, a, parent, "cloud update", 4)
	syncAssetTestRepo(t, a)
	if err := os.Remove(b.absPath(moveFrom + ".sy")); err != nil {
		t.Fatal(err)
	}
	if _, err := b.Index("remove child", true, nil); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	b.SetCheckoutHooks(CheckoutHooks{Context: ctx, Committed: func(f *entity.File) {
		if f.Path == parent {
			cancel()
		}
	}})
	if _, _, err := b.Sync(nil); err == nil || ctx.Err() == nil {
		t.Fatalf("failed to interrupt: %v", err)
	}
	b.SetCheckoutHooks(CheckoutHooks{})
	syncAssetTestRepo(t, b)
	reader := newMoveTestRepo(t, root, "observer", false)
	syncAssetTestRepo(t, reader)
	requireMovedFile(t, reader, parent, "cloud update")
	requireMovedFile(t, reader, moveFrom+".sy", "")
}

func TestSyncDocumentMoveCanceled(t *testing.T) {
	const child = "/20260915000004-abcdefg.sy"
	for _, deferred := range []bool{false, true} {
		for _, after := range []string{"write", "remove"} {
			t.Run(fmt.Sprintf("%s/on-demand=%t", after, deferred), func(t *testing.T) {
				root, a, b := prepareDocumentMove(t, deferred)
				if err := os.Remove(a.absPath(moveFrom + ".sy")); err != nil {
					t.Fatal(err)
				}
				writeAssetTestFile(t, a, moveTo+".sy", "base", 3)
				syncAssetTestRepo(t, a)
				writeAssetTestFile(t, b, moveFrom+".sy", "edit", 3)
				if _, err := b.Index("before", true, nil); err != nil {
					t.Fatal(err)
				}
				ctx, cancel := context.WithCancel(context.Background())
				defer cancel()
				b.SetCheckoutHooks(CheckoutHooks{Context: ctx, Committed: func(f *entity.File) {
					if after == "write" && f.Path == moveTo+".sy" {
						cancel()
					}
				}, Removed: func(f *entity.File) {
					if after == "remove" && f.Path == moveFrom+".sy" {
						cancel()
					}
				}})
				if _, _, err := b.Sync(nil); err == nil || ctx.Err() == nil {
					t.Fatalf("failed to cancel: %v", err)
				}
				b.SetCheckoutHooks(CheckoutHooks{})
				requireMovedFile(t, b, moveTo+".sy", "edit")
				if after == "write" {
					writeAssetTestFile(t, b, moveTo+".sy", "later", 4)
					// 旧位置尚未移除。重试时应同时接收在此处新建的子文档。
					writeAssetTestFile(t, b, moveFrom+child, "after cancellation", 5)
				}
				id, _, err := b.RecoverAssetDownloads(nil)
				if err != nil {
					t.Fatal(err)
				}
				if err = b.AcknowledgeAssetDownloadChanges(id); err != nil {
					t.Fatal(err)
				}
				syncAssetTestRepo(t, b)
				c := newMoveTestRepo(t, root, "last", false)
				syncAssetTestRepo(t, c)
				want := "edit"
				if after == "write" {
					want = "later"
					requireMovedFile(t, c, moveFrom+child, "")
					requireMovedFile(t, c, moveTo+child, "after cancellation")
				}
				requireMovedFile(t, c, moveFrom+".sy", "")
				requireMovedFile(t, c, moveTo+".sy", want)
			})
		}
	}
}

func TestSyncDocumentMoveHierarchy(t *testing.T) {
	const parentID = "/20260915000002-abcdefg"
	const parent = moveBook + parentID
	const photo = "/assets/photo.png"
	const child = "/20260915000004-abcdefg.sy"
	for _, scenario := range []string{"same-destination", "opposite", "missing-parent", "deferred", "both-edit"} {
		t.Run(scenario, func(t *testing.T) {
			root, a, b := prepareDocumentMove(t, true)
			remove := func(r *Repo, p string) {
				t.Helper()
				if err := os.Remove(r.absPath(p)); err != nil {
					t.Fatal(err)
				}
			}
			writeAssetTestFile(t, a, moveFrom+photo, "original", 2)
			syncAssetTestRepo(t, a)
			syncAssetTestRepo(t, b)
			requireMovedFile(t, b, moveFrom+photo, "")
			doc := "base"
			if scenario != "deferred" {
				remove(a, moveFrom+".sy")
				writeAssetTestFile(t, a, moveTo+".sy", "base", 3)
			}
			writeAssetTestFile(t, a, moveFrom+photo, "updated", 4)
			switch scenario {
			case "same-destination":
				// 两端移到相同位置，各自只编辑了一个文件。新路径上的两份修改都要生效。
				remove(a, moveFrom+photo)
				writeAssetTestFile(t, a, moveTo+photo, "updated", 4)
				remove(b, moveFrom+".sy")
				doc = "edit"
				writeAssetTestFile(t, b, moveTo+".sy", doc, 4)
				writeAssetTestFile(t, b, moveTo+photo, "original", 2)
			case "opposite":
				// 分别把对方的父文档移到自己下面，不能在合并后互为父级。
				remove(b, parent+".sy")
				writeAssetTestFile(t, b, moveFrom+parentID+".sy", "other parent", 5)
			case "missing-parent":
				// 3.9.0 已将父文档移走，但新增的子项仍在旧目录。
				a.syncConfigForDocument = nil
				writeAssetTestFile(t, a, moveFrom+child, "new child", 4)
			case "deferred":
				remove(b, moveFrom+".sy")
				writeAssetTestFile(t, b, moveTo+".sy", "base", 3)
			case "both-edit":
				writeAssetTestFile(t, b, moveFrom+photo, "local", 5)
			}
			syncAssetTestRepo(t, a)
			syncAssetTestRepo(t, b)
			if scenario == "deferred" {
				requireMovedFile(t, b, moveTo+photo, "")
			}
			if scenario == "both-edit" {
				requireMoveHistory(t, b, moveFrom+photo, "local")
			}
			if err := b.EnsureAllAssets(nil); err != nil {
				t.Fatal(err)
			}
			syncAssetTestRepo(t, a)
			c := newMoveTestRepo(t, root, "fresh", false)
			syncAssetTestRepo(t, c)
			for _, r := range []*Repo{a, b, c} {
				requireMovedFile(t, r, moveFrom+".sy", "")
				requireMovedFile(t, r, moveTo+".sy", doc)
				requireMovedFile(t, r, moveFrom+photo, "")
				requireMovedFile(t, r, moveTo+photo, "updated")
				if scenario == "opposite" {
					requireMovedFile(t, r, parent+".sy", "other parent")
					requireMovedFile(t, r, moveFrom+parentID+".sy", "")
				}
				if scenario == "missing-parent" {
					requireMovedFile(t, r, moveFrom+child, "")
					requireMovedFile(t, r, moveTo+child, "new child")
				}
			}
		})
	}
}

func requireMoveHistory(t *testing.T, r *Repo, name, want string) {
	t.Helper()
	files, err := filepath.Glob(filepath.Join(r.HistoryPath, "*-sync", filepath.FromSlash(strings.TrimPrefix(name, "/"))))
	if err != nil {
		t.Fatal(err)
	}
	for _, file := range files {
		if data, e := os.ReadFile(file); e == nil && string(data) == want {
			return
		}
	}
	t.Fatalf("missing history of %q for %s", want, name)
}

func TestSyncDocumentMoveDuplicate(t *testing.T) {
	for _, scenario := range []string{"old-client", "unignore", "manual"} {
		t.Run(scenario, func(t *testing.T) {
			root, a, b := prepareDocumentMove(t, true)
			if err := os.Remove(a.absPath(moveFrom + ".sy")); err != nil {
				t.Fatal(err)
			}
			writeAssetTestFile(t, a, moveTo+".sy", "base", 3)
			syncAssetTestRepo(t, a)
			syncAssetTestRepo(t, b)
			want := "base"
			if scenario == "old-client" {
				// 旧客户端把原路径的编辑和已移动的同 ID 文档一起上传。
				a.syncConfigForDocument = nil
				want = "remote edit"
				writeAssetTestFile(t, a, moveFrom+".sy", want, 4)
				syncAssetTestRepo(t, a)
			} else {
				// 重新纳入一份同 ID 的本机文档。归档失败时既不移除原件也不改动现用版本。
				writeAssetTestFile(t, b, moveFrom+".sy", "retained", 4)
				if _, err := b.Index("unignored", true, nil); err != nil {
					t.Fatal(err)
				}
				if scenario == "manual" {
					ctx, cancel := context.WithCancel(context.Background())
					defer cancel()
					b.SetCheckoutHooks(CheckoutHooks{Context: ctx, Removed: func(f *entity.File) {
						if f.Path == moveFrom+".sy" {
							cancel()
						}
					}})
					if _, _, err := b.SyncDownload(nil); !errors.Is(err, context.Canceled) || ctx.Err() == nil {
						t.Fatalf("failed to cancel: %v", err)
					}
					b.SetCheckoutHooks(CheckoutHooks{})
					want = "after cancellation"
					writeAssetTestFile(t, b, moveTo+".sy", want, 5)
					id, _, err := b.RecoverAssetDownloads(nil)
					if err != nil {
						t.Fatal(err)
					}
					if err = b.AcknowledgeAssetDownloadChanges(id); err != nil {
						t.Fatal(err)
					}
				} else {
					history := b.HistoryPath
					b.HistoryPath = b.absPath(moveTo + ".sy")
					if _, _, err := b.Sync(nil); err == nil {
						t.Fatal("expected history write failure")
					}
					b.HistoryPath = history
					requireMovedFile(t, b, moveFrom+".sy", "retained")
					requireMovedFile(t, b, moveTo+".sy", "base")
				}
			}
			syncAssetTestRepo(t, b)
			if scenario != "old-client" {
				requireMoveHistory(t, b, moveFrom+".sy", "retained")
			}
			c := newMoveTestRepo(t, root, "fresh", false)
			syncAssetTestRepo(t, c)
			for _, r := range []*Repo{b, c} {
				requireMovedFile(t, r, moveFrom+".sy", "")
				requireMovedFile(t, r, moveTo+".sy", want)
			}
		})
	}
}
