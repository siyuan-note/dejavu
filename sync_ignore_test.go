package dejavu

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"

	ignore "github.com/sabhiram/go-gitignore"
	"github.com/siyuan-note/dejavu/entity"
)

func TestScanIgnoreDirectories(t *testing.T) {
	repo := &Repo{IgnoreLines: []string{"", "#guide", "guide/**/*", "/book/*", "!/book/keep.txt", "/storage/av/a.json", "/.siyuan/conf.json"}}
	check := func(wantFilter bool) {
		t.Helper()
		rules := repo.compiledIgnoreRules()
		if (rules.dirs != nil) != wantFilter {
			t.Fatalf("unexpected directory filter for %q: %v", repo.IgnoreLines, rules.dirs)
		}
		original := ignore.CompileIgnoreLines(repo.IgnoreLines...)
		for _, p := range []string{"/book", "/book/x", "/book/keep.txt", "/bookx", "/book/.sy", "/book/a/b.md", "/book/guide/start.sy", "/guide/start.sy",
			"/notes/guide/start.sy", "/notes/book/keep.txt", "/notes/keep.txt", "/notes/note.sy", "/notes/storage/av/a.json", "/storage/av/a.json",
			"/.siyuan/conf.json", "/other/doc.sy", "/b.txt", "/foo", "/笔记/文档.sy", "book/keep.txt", `\book\x`} {
			if got, want := rules.matchesScanPath(p), original.MatchesPath(p); got != want {
				t.Fatalf("%q: path %q got %v, want %v", repo.IgnoreLines, p, got, want)
			}
		}
	}
	check(true)
	for _, line := range []string{"/book/", "/book/**/*.md", "notes/guide/*", "/book/keep.txt", "/other/doc.sy", "!book/x"} {
		repo.IgnoreLines[1] = line
		check(true)
	}
	for _, line := range []string{"book", "*.sy", "/book/**x", "/book/**", "/book/x|foo", "*/guide/*", "/b[oa]ok/x", " /book/x", "/book/x\r", "/笔记/*", `\!book/x`} {
		repo.IgnoreLines[1] = line
		check(false)
	}
}

func TestSyncInitialEmptyIgnoreRule(t *testing.T) {
	for _, scenario := range []string{"absent", "present", "empty", "duplicates", "local-edit"} {
		t.Run(scenario, func(t *testing.T) {
			root := t.TempDir()
			remote := filepath.Join(root, "cloud")
			writer := newAssetTestRepo(t, root, remote, "writer", false)
			reader := newAssetTestRepo(t, root, remote, "reader", false)
			const rule, doc = "/.siyuan/syncignore", "/book/doc.sy"
			content := "/book/"
			switch scenario {
			case "empty":
				content = ""
			case "duplicates":
				content = "/book/\r\n!/book/doc.sy\r\n/book/"
				writeAssetTestFile(t, writer, doc, "included", 3)
			}
			if scenario != "absent" {
				writeAssetTestFile(t, writer, rule, content, 3)
			}
			if scenario == "duplicates" {
				writer.IgnoreLines = []string{"/book/", "!/book/doc.sy"}
			} else if scenario == "present" {
				writer.IgnoreLines = []string{content}
				writeAssetTestFile(t, reader, doc, "local", 4)
			}
			syncAssetTestRepo(t, writer)
			if scenario == "local-edit" {
				syncAssetTestRepo(t, reader)
			}
			// 新工作区可能带有时间更新的默认空文件。已有同步基点后清空规则才是用户编辑。
			writeAssetTestFile(t, reader, rule, "", 900)
			if _, err := reader.Index("empty", true, nil); err != nil {
				t.Fatal(err)
			}
			merge, tr, err := reader.Sync(nil)
			if err != nil || merge.ConflictCount() != 0 {
				t.Fatalf("empty rule caused conflict: %+v %v", merge, err)
			}
			if scenario == "local-edit" {
				syncAssetTestRepo(t, writer)
				requireSyncText(t, writer, rule, "")
				return
			}
			if tr.APIPut != 0 {
				t.Fatalf("default rules changed remote: %+v", tr)
			}
			if scenario == "absent" {
				if _, err = os.Stat(reader.absPath(rule)); !errors.Is(err, os.ErrNotExist) {
					t.Fatalf("unexpected rule file: %v", err)
				}
			} else {
				requireSyncText(t, reader, rule, content)
			}
			if scenario == "duplicates" {
				requireSyncText(t, reader, doc, "included")
			} else if scenario == "present" {
				requireSyncText(t, reader, doc, "local")
			}
			reader.IgnoreLines = writer.IgnoreLines
			if _, err = reader.Index("verify", true, nil); err != nil {
				t.Fatal(err)
			}
			if m, tr, err := reader.Sync(nil); err != nil || m.DataChanged() || tr.APIPut != 0 {
				t.Fatalf("rules did not settle: %+v %+v %v", m, tr, err)
			}
		})
	}
}

func TestSyncRemovedDirsOnlyCompleteHistory(t *testing.T) {
	whole := &entity.File{Path: "/whole/book.sy"}
	modified := &entity.File{Path: "/edit/book.sy"}
	local := &entity.File{Path: "/edit/local.sy"}
	partial := &entity.File{Path: "/partial/doc.sy"}
	deferred := &entity.File{Path: "/partial/assets/later.jpg"}
	retry := &entity.File{Path: "/retry/book.sy"}
	kept := &entity.File{Path: "/shared/doc.sy"}
	cloud := &entity.File{Path: "/shared/other.sy"}
	history := t.TempDir()
	removes := []*entity.File{whole, modified, partial, deferred, kept, retry}
	files := append([]*entity.File{local}, removes...)
	archived := map[string]bool{whole.Path: true, modified.Path: true, partial.Path: true, kept.Path: true, retry.Path: true}
	interrupted := syncCheckoutBase{"/retry/removed.sy": nil}
	if err := (&Repo{}).saveSyncRemovedDirs(history, files, []*entity.File{cloud}, &MergeResult{Removes: removes}, archived, interrupted, nil); err != nil {
		t.Fatal(err)
	}
	data, err := os.ReadFile(filepath.Join(history, SyncRemovedDirsFile))
	if err != nil || string(data) != `["whole"]` {
		t.Fatalf("unexpected complete directories: %s %v", data, err)
	}
}

func TestSyncDirectoryRemovalPreservesLocalFiles(t *testing.T) {
	for _, onDemand := range []bool{false, true} {
		for _, manual := range []bool{false, true} {
			for _, scenario := range []string{"clean", "ignored", "concurrent"} {
				name := fmt.Sprintf("%s/onDemand=%t/manual=%t", scenario, onDemand, manual)
				t.Run(name, func(t *testing.T) {
					root := t.TempDir()
					remote := filepath.Join(root, "cloud")
					writer := newAssetTestRepo(t, root, remote, "a", false)
					reader := newAssetTestRepo(t, root, remote, "b", onDemand)
					must := func(err error) {
						t.Helper()
						if err != nil {
							t.Fatal(err)
						}
					}
					const config, first, second = "/book/meta", "/book/first.sy", "/book/dir/second.sy"
					const ignored = "/book/dir/local.bin"
					reader.syncDirectoryFromConfig = func(p string) string {
						if p == config {
							return "book"
						}
						return ""
					}
					reader.IgnoreLines = []string{ignored}
					reader.syncDirectoryMetadata = func(p string) bool { return strings.HasPrefix(p, "/db/") }
					var archived, edited string
					reader.onSyncDirectoryRemoved = func(dataDir, historyDir string) {
						if _, err := os.Stat(reader.absPath(config)); !os.IsNotExist(err) {
							t.Fatalf("configuration still present: %v", err)
						}
						if archived != "" || dataDir != reader.absPath("/book") {
							t.Fatalf("unexpected archive: %s %s", dataDir, historyDir)
						}
						archived = historyDir
					}
					files := []string{config, first, second}
					writeAssetTestFile(t, writer, "/.siyuan/syncignore", ignored, 2)
					if scenario == "ignored" {
						for _, p := range []string{"/db/changed", "/db/removed", "/db/stable", "/unrelated"} {
							writeAssetTestFile(t, writer, p, "before", 2)
						}
					}
					for _, p := range files {
						writeAssetTestFile(t, writer, p, p, 2)
					}
					syncAssetTestRepo(t, writer)
					syncAssetTestRepo(t, reader)
					for _, p := range files {
						must(os.Remove(writer.absPath(p)))
					}
					if scenario == "ignored" {
						must(os.Remove(writer.absPath("/db/removed")))
						for _, p := range []string{"/db/changed", "/db/added", "/unrelated"} {
							writeAssetTestFile(t, writer, p, "after", 4)
						}
					}
					syncAssetTestRepo(t, writer)
					if scenario == "ignored" {
						writeAssetTestFile(t, reader, ignored, "local", 3)
					}
					_, err := reader.Index("before", true, nil)
					must(err)
					apply := reader.Sync
					if manual {
						apply = reader.SyncDownload
					}
					if scenario == "concurrent" {
						// 在第一篇正文删除后改写另一篇。重试时需要用前一轮已删除的版本补全归档。
						reader.SetCheckoutHooks(CheckoutHooks{Removed: func(file *entity.File) {
							if edited == "" {
								edited = first
								if file.Path == first {
									edited = second
								}
								writeAssetTestFile(t, reader, edited, "new edit", 5)
							}
						}})
						if _, _, err = apply(nil); !errors.Is(err, ErrIndexFileChanged) || archived != "" {
							t.Fatalf("unexpected concurrent deletion: %v %s", err, archived)
						}
						reader.SetCheckoutHooks(CheckoutHooks{})
						requireSyncText(t, reader, config, config)
						requireSyncText(t, reader, edited, "new edit")
						if onDemand {
							_, _, err = reader.RecoverAssetDownloads(nil)
							must(err)
						}
						_, err = reader.Index("retry", true, nil)
						must(err)
					}
					merge, _, err := apply(nil)
					must(err)
					if scenario == "clean" {
						if archived != "" || merge.HasHistory() {
							t.Fatalf("unexpected extra archive: %s %v", archived, merge.HistoryPaths)
						}
						return
					}
					if archived == "" {
						t.Fatal("no complete archive")
					}
					if scenario == "ignored" {
						requireSyncText(t, reader, ignored, "local")
						requireSyncText(t, reader, "/db/changed", "after")
						for _, p := range []string{"/db/changed", "/db/removed"} {
							data, err := os.ReadFile(filepath.Join(filepath.Dir(archived), p))
							if err != nil || string(data) != "before" {
								t.Errorf("shared history %s = %q: %v", p, data, err)
							}
						}
						if len(merge.HistoryPaths) != len(files)+2 || merge.ConflictCount() != 0 {
							t.Fatalf("unexpected shared history: %v", merge.HistoryPaths)
						}
					}
					for _, p := range files {
						want := p
						if p == edited {
							want = "new edit"
						}
						data, err := os.ReadFile(filepath.Join(archived, strings.TrimPrefix(p, "/book/")))
						if err != nil || string(data) != want {
							t.Errorf("unexpected archived %s: %q %v", p, data, err)
						}
					}
				})
			}
		}
	}
}

func TestSyncDirectoryOrphanAssets(t *testing.T) {
	for _, scenario := range []string{"auto", "download", "denied", "configured", "hidden", "ignored"} {
		t.Run(scenario, func(t *testing.T) {
			root := t.TempDir()
			remote := filepath.Join(root, "cloud")
			writer := newAssetTestRepo(t, root, remote, "writer", false)
			reader := newAssetTestRepo(t, root, remote, "reader", true)
			const dir = "20260807000000-abcdefg"
			const config, rule = "/" + dir + "/meta", "/.siyuan/syncignore"
			const asset, other = "/" + dir + "/assets/new.pdf", "/assets/ordinary.bin"
			reader.syncConfigForDocument = func(p string) string {
				if p == asset {
					return config
				}
				return ""
			}
			if scenario != "hidden" {
				text := ""
				if scenario == "ignored" {
					text = config
				}
				writeAssetTestFile(t, writer, rule, text, 2)
			}
			if scenario == "configured" {
				writeAssetTestFile(t, writer, config, "config", 2)
			}
			writeAssetTestFile(t, writer, asset, "offline edit", 2)
			writeAssetTestFile(t, writer, other, "ordinary attachment", 2)
			syncAssetTestRepo(t, writer)
			apply := reader.Sync
			if scenario == "download" {
				apply = reader.SyncDownload
			}
			orphan := scenario == "auto" || scenario == "download" || scenario == "denied"
			chunk := assetTestFile(t, writer, asset).Chunks[0]
			if scenario == "denied" {
				if _, _, err := apply(map[string]interface{}{CtxAssetDownloadsAllowed: false}); !errors.Is(err, ErrAssetNotDownloaded) {
					t.Fatalf("expected unavailable attachment: %v", err)
				}
				if _, err := reader.store.Stat(chunk); !os.IsNotExist(err) {
					t.Fatalf("unexpected download before retry: %v", err)
				}
			}
			checked := false
			reader.SetCheckoutHooks(CheckoutHooks{Apply: func() error {
				// 写保护期间不能再为这批附件请求远端分块。
				if _, err := reader.store.Stat(chunk); orphan != (err == nil) {
					t.Fatalf("unexpected attachment at start of checkout: %v", err)
				}
				checked = true
				return nil
			}})
			merge, _, err := apply(nil)
			if err != nil {
				t.Fatal(err)
			}
			if orphan && !checked {
				t.Fatal("missing checkout notification")
			}
			reader.SetCheckoutHooks(CheckoutHooks{})
			for _, p := range []string{asset, other} {
				file := assetTestFile(t, reader, p)
				if !reader.deferredVersion(file) {
					t.Fatalf("unexpectedly installed %s", p)
				}
				if _, err = reader.store.Stat(file.Chunks[0]); (err == nil) != (orphan && p == asset) {
					t.Fatalf("unexpected transfer for %s: %v", p, err)
				}
			}
			history := filepath.Join(reader.HistoryPath, merge.Time.Format(syncHistoryTimeFormat)+"-sync", asset)
			if !orphan {
				if _, err = os.Stat(history); !os.IsNotExist(err) {
					t.Fatalf("unexpected history: %v", err)
				}
				return
			}
			if err = os.Remove(writer.absPath(asset)); err != nil {
				t.Fatal(err)
			}
			syncAssetTestRepo(t, writer)
			syncAssetTestRepo(t, reader)
			content, err := os.ReadFile(history)
			if err != nil || string(content) != "offline edit" {
				t.Fatalf("lost offline edit: %q %v", content, err)
			}
		})
	}
}

func TestSyncDirectoryWithOnlyAssets(t *testing.T) {
	for _, onDemand := range []bool{false, true} {
		t.Run(fmt.Sprintf("onDemand=%t", onDemand), func(t *testing.T) {
			root := t.TempDir()
			remote := filepath.Join(root, "cloud")
			writer := newAssetTestRepo(t, root, remote, "writer", false)
			reader := newAssetTestRepo(t, root, remote, "reader", onDemand)
			const dir = "20260807000000-abcdefg"
			const config, doc = "/" + dir + "/meta", "/" + dir + "/body.sy"
			const asset, rule = "/" + dir + "/assets/a.png", "/.siyuan/syncignore"
			reader.syncDirectoryFromConfig = func(p string) string {
				if p == config {
					return dir
				}
				return ""
			}
			reader.syncConfigForDocument = func(p string) string {
				if p == doc {
					return config
				}
				return ""
			}
			for _, p := range []string{config, doc, asset} {
				writeAssetTestFile(t, writer, p, p, 2)
			}
			writeAssetTestFile(t, writer, rule, "", 2)
			syncAssetTestRepo(t, writer)
			syncAssetTestRepo(t, reader)
			for _, p := range []string{config, doc, rule} {
				if err := os.Remove(writer.absPath(p)); err != nil {
					t.Fatal(err)
				}
			}
			writeAssetTestFile(t, writer, asset, "new asset", 5)
			syncAssetTestRepo(t, writer)
			merge, _, err := reader.Sync(nil)
			if err != nil {
				t.Fatal(err)
			}
			for _, f := range merge.Removes {
				if f.Path == config {
					t.Fatal("reported an entire directory as removed while assets are still present")
				}
			}
			requireSyncText(t, reader, config, config)
			if onDemand {
				if _, err := os.Stat(reader.absPath(asset)); !os.IsNotExist(err) {
					t.Fatalf("unexpected asset download: %v", err)
				}
			} else {
				requireSyncText(t, reader, asset, "new asset")
			}
			syncAssetTestRepo(t, reader)
			fresh := newAssetTestRepo(t, root, remote, "fresh", false)
			syncAssetTestRepo(t, fresh)
			requireSyncText(t, fresh, asset, "new asset")
		})
	}
}

func TestSyncPartialDirectoryConfig(t *testing.T) {
	for _, scenario := range []string{"auto", "auto-on-demand", "download", "download-on-demand", "hidden", "hidden-on-demand", "local", "upload",
		"explicit", "conflict", "conflict-remote", "download-conflict"} {
		t.Run(scenario, func(t *testing.T) {
			root := t.TempDir()
			remote := filepath.Join(root, "cloud")
			writer := newAssetTestRepo(t, root, remote, "writer", false)
			reader := newAssetTestRepo(t, root, remote, "reader", strings.HasSuffix(scenario, "on-demand"))
			const rule, config, doc = "/.siyuan/syncignore", "/book/meta", "/book/body.sy"
			reader.syncDirectoryFromConfig = func(p string) string {
				if p == config {
					return "book"
				}
				return ""
			}
			reader.syncConfigForDocument = func(p string) string {
				if p == doc {
					return config
				}
				return ""
			}
			must := func(err error) {
				t.Helper()
				if err != nil {
					t.Fatal(err)
				}
			}
			writeAssetTestFile(t, writer, rule, "", 2)
			writeAssetTestFile(t, writer, config, "config", 2)
			writeAssetTestFile(t, writer, doc, "original", 2)
			syncAssetTestRepo(t, writer)
			syncAssetTestRepo(t, reader)

			hidden := strings.HasPrefix(scenario, "hidden")
			download := strings.HasPrefix(scenario, "download")
			conflict := strings.Contains(scenario, "conflict")
			expected, primary := "edited", "edited"
			if conflict {
				writeAssetTestFile(t, reader, doc, "local edit", 5)
				_, err := reader.Index("offline edit", true, nil)
				must(err)
				if scenario == "conflict" {
					expected = "local edit"
				} else {
					primary = "local edit"
				}
			}
			if scenario == "local" || scenario == "upload" {
				// 旧版曾经移除本机配置，单向上传也不能把云端仍可用的配置一起删除。
				must(os.Remove(reader.absPath(config)))
				writeAssetTestFile(t, reader, doc, "edited", 3)
				_, err := reader.Index("edit", true, nil)
				must(err)
				if scenario == "upload" {
					_, err = reader.SyncUpload(nil)
					must(err)
				} else {
					syncAssetTestRepo(t, reader)
				}
			} else {
				// 模拟旧版收到整本删除后只发布离线编辑的正文，或同时隐藏规则和配置。
				must(os.Remove(writer.absPath(config)))
				if hidden {
					must(os.Remove(writer.absPath(rule)))
				} else if scenario == "explicit" {
					writeAssetTestFile(t, writer, rule, config, 3)
					writer.IgnoreLines = []string{config}
				}
				tick := int64(3)
				if scenario == "conflict-remote" {
					tick = 500
				}
				writeAssetTestFile(t, writer, doc, "edited", tick)
				syncAssetTestRepo(t, writer)
				head, err := reader.GetCloudLatest(nil)
				must(err)
				preview, err := reader.PreviewSyncSource(head, nil)
				must(err)
				if hidden && preview.RemoveFiles != 1 || !hidden && preview.RemoveFiles != 0 {
					t.Fatalf("unexpected preview: %+v", preview)
				}
				apply := reader.Sync
				if download {
					apply = reader.SyncDownload
				}
				merge, traffic, err := apply(nil)
				must(err)
				for _, f := range merge.Removes {
					if f.Path == config {
						t.Fatal("removed configuration of a live directory")
					}
				}
				if (hidden || download || scenario == "explicit") && traffic.APIPut != 0 {
					t.Fatalf("unexpected publish: %+v", traffic)
				}
				history := filepath.Join(reader.HistoryPath, merge.Time.Format(syncHistoryTimeFormat)+"-sync", doc)
				body, readErr := os.ReadFile(history)
				if hidden || scenario == "explicit" {
					if !os.IsNotExist(readErr) {
						t.Fatalf("duplicated document with excluded config: %v", readErr)
					}
				} else if readErr != nil || string(body) != primary {
					t.Fatalf("missing offline edits before legacy cleanup: %q %v", body, readErr)
				}
				if conflict {
					second := filepath.Join(reader.HistoryPath, merge.AdditionalHistoryTime.Format(syncHistoryTimeFormat)+"-sync", doc)
					if data, err := os.ReadFile(second); err != nil || string(data) != expected || second == history {
						t.Fatalf("missing second version: %q %v", data, err)
					}
				}
				if scenario == "explicit" {
					reader.IgnoreLines = []string{config}
				}
			}
			if scenario != "upload" {
				requireSyncText(t, reader, config, "config")
				if scenario != "explicit" {
					assetTestFile(t, reader, config)
				}
			}
			requireSyncText(t, reader, doc, expected)
			writeAssetTestFile(t, reader, "/other.txt", "shared", 4)
			syncAssetTestRepo(t, reader)
			_, traffic, err := reader.Sync(nil)
			must(err)
			if traffic.APIPut != 0 {
				t.Fatalf("repeated publish: %+v", traffic)
			}
			fresh := newAssetTestRepo(t, root, remote, "fresh", false)
			syncAssetTestRepo(t, fresh)
			requireSyncText(t, fresh, doc, expected)
			requireSyncText(t, fresh, "/other.txt", "shared")
			if hidden || scenario == "explicit" {
				if _, err = os.Stat(fresh.absPath(config)); !errors.Is(err, os.ErrNotExist) {
					t.Fatalf("republished excluded configuration: %v", err)
				}
			} else {
				requireSyncText(t, fresh, config, "config")
			}
			if hidden {
				// 隐藏期间的本机编辑已进入本地同步点，但没有发布到云端。
				writeAssetTestFile(t, reader, config, "local settings", 6)
				syncAssetTestRepo(t, reader)
				writeAssetTestFile(t, writer, rule, "", 7)
				writeAssetTestFile(t, writer, config, "remote settings", 7)
				syncAssetTestRepo(t, writer)
				apply := reader.Sync
				if scenario == "hidden-on-demand" {
					apply = reader.SyncDownload
				}
				merge, _, err := apply(nil)
				must(err)
				requireSyncText(t, reader, config, "remote settings")
				body, err := os.ReadFile(filepath.Join(reader.HistoryPath, merge.Time.Format(syncHistoryTimeFormat)+"-sync", config))
				if err != nil || string(body) != "local settings" {
					t.Fatalf("lost local settings on re-inclusion: %q %v", body, err)
				}
			}
		})
	}
}

func TestSyncRemovedDirectoryDeferredAssets(t *testing.T) {
	t.Run("expire", func(t *testing.T) { testSyncRemovedDirectoryDeferredAssets(t, false) })
	t.Run("reset", func(t *testing.T) { testSyncRemovedDirectoryDeferredAssets(t, true) })
}

func testSyncRemovedDirectoryDeferredAssets(t *testing.T, reset bool) {
	root := t.TempDir()
	remote := filepath.Join(root, "cloud")
	writer := newAssetTestRepo(t, root, remote, "writer", false)
	reader := newAssetTestRepo(t, root, remote, "reader", true)
	const dir = "20260807000000-abcdefg"
	const config = "/" + dir + "/meta"
	const doc = "/" + dir + "/body.sy"
	const attachment = "/" + dir + "/assets/item.bin"
	reader.syncDirectoryFromConfig = func(p string) string {
		if p == config {
			return dir
		}
		return ""
	}
	must := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	writeAssetTestFile(t, writer, "/.siyuan/syncignore", "", 2)
	for p, body := range map[string]string{config: "config", doc: "body", attachment: "old asset"} {
		writeAssetTestFile(t, writer, p, body, 2)
	}
	syncAssetTestRepo(t, writer)
	syncAssetTestRepo(t, reader)
	asset := assetTestFile(t, reader, attachment)
	if !reader.deferredVersion(asset) {
		t.Fatal("asset was not deferred")
	}
	for _, p := range []string{config, doc, attachment} {
		must(os.Remove(writer.absPath(p)))
	}
	syncAssetTestRepo(t, writer)
	writeAssetTestFile(t, reader, doc, "local edit", 3)
	_, err := reader.Index("edit", true, nil)
	must(err)
	merge, _, err := reader.Sync(nil)
	must(err)
	if missing, err := reader.localNotFoundChunks(asset.Chunks); err != nil || len(missing) != len(asset.Chunks) {
		t.Fatalf("archive downloaded the deferred asset: %v %v", missing, err)
	}
	history := filepath.Join(reader.HistoryPath, merge.Time.Format(syncHistoryTimeFormat)+"-sync", dir)
	staging := t.TempDir()
	noDownload := map[string]interface{}{CtxAssetDownloadsAllowed: false}
	if err = reader.RestoreSyncHistoryAssets(history, staging, noDownload); !errors.Is(err, ErrAssetNotDownloaded) {
		t.Fatalf("missing asset was not reported: %v", err)
	}
	id, _, err := reader.AssetDownloadChanges()
	must(err)
	must(reader.AcknowledgeAssetDownloadChanges(id))
	// 主动清理所有未引用快照后，切换来源仍要检查这份历史，清理本身不下载附件。
	_, err = reader.Purge(context.Background())
	must(err)
	incomplete, err := reader.HasIncompleteSnapshots()
	must(err)
	if !incomplete {
		t.Fatal("purge dropped the only reference to the deferred version")
	}
	if err = reader.ConfigureAssetDownloads(true, reader.assetDownloads.path, "other"); !errors.Is(err, ErrAssetDownloadState) {
		t.Fatalf("changed source before completing the archive: %v", err)
	}
	// 同一路径稍后有了新版本，恢复仍须使用归档当时的分块。
	writeAssetTestFile(t, writer, attachment, "new asset", 4)
	syncAssetTestRepo(t, writer)
	must(reader.RestoreSyncHistoryAssets(history, staging, nil))
	content, err := os.ReadFile(filepath.Join(staging, "assets/item.bin"))
	must(err)
	if string(content) != "old asset" {
		t.Fatalf("wrong restored asset: %q", content)
	}
	if _, err = os.Stat(reader.absPath(attachment)); !os.IsNotExist(err) {
		t.Fatalf("changed live workspace before installation: %v", err)
	}
	if err = reader.RestoreSyncHistoryAssets(history, staging, nil); !errors.Is(err, os.ErrExist) {
		t.Fatalf("overwrote a staged file: %v", err)
	}
	// 换源后也保留已下载的分块，历史过期后才允许清理。
	must(reader.ConfigureAssetDownloads(true, reader.assetDownloads.path, "other"))
	_, err = reader.Purge(context.Background())
	must(err)
	// 单本清单不可用时使用同批记录，不能把同一批次中的附件恢复到不相关的笔记本。
	must(os.Rename(SyncHistoryAssetsPath(history), filepath.Join(t.TempDir(), "manifest")))
	if tracked, err := HasSyncHistoryAssets(reader.Path, history); err != nil || !tracked {
		t.Fatalf("missing repository history reference: %v", err)
	}
	must(reader.RestoreSyncHistoryAssets(history, t.TempDir(), noDownload))
	unrelated := t.TempDir()
	must(reader.RestoreSyncHistoryAssets(filepath.Join(filepath.Dir(history), "other"), unrelated, noDownload))
	if entries, err := os.ReadDir(unrelated); err != nil || len(entries) != 0 {
		t.Fatalf("restored another notebook's attachments: %v %v", entries, err)
	}
	if reset {
		dst := filepath.Join(history, "assets", "item.bin")
		must(os.MkdirAll(filepath.Dir(dst), 0755))
		must(os.WriteFile(dst, []byte("different"), 0644))
		if err = reader.ClearAssetDownloadState(); !errors.Is(err, os.ErrExist) {
			t.Fatalf("ignored conflicting history file: %v", err)
		}
		data, err := os.ReadFile(dst)
		must(err)
		if string(data) != "different" {
			t.Fatal("replaced existing history file")
		}
		must(os.Remove(dst))
		must(reader.ClearAssetDownloadState())
		must(reader.Reset())
		data, err = os.ReadFile(dst)
		must(err)
		if string(data) != "old asset" {
			t.Fatalf("wrong attachment after reset: %q", data)
		}
		if _, err = os.Stat(SyncHistoryAssetsPath(history)); !os.IsNotExist(err) {
			t.Fatalf("history still requires the old repository: %v", err)
		}
		return
	}
	must(os.Rename(filepath.Dir(history), filepath.Join(t.TempDir(), "expired")))
	_, err = reader.Purge(context.Background())
	must(err)
	if missing, err := reader.localNotFoundChunks(asset.Chunks); err != nil || len(missing) != len(asset.Chunks) {
		t.Fatalf("expired archive kept chunks: %v %v", missing, err)
	}
	if entries, err := os.ReadDir(filepath.Join(reader.Path, syncHistoryRefs)); err != nil || len(entries) != 0 {
		t.Fatalf("expired archive kept tracking records: %v %v", entries, err)
	}
}

func TestSyncMissingSharedIgnoreRules(t *testing.T) {
	for _, scenario := range []string{"full", "on-demand", "manual", "manual-on-demand", "kept-rule", "never-shared", "earlier", "recreated"} {
		t.Run(scenario, func(t *testing.T) {
			root := t.TempDir()
			remote := filepath.Join(root, "cloud")
			writer := newAssetTestRepo(t, root, remote, "writer", false)
			onDemand := strings.HasSuffix(scenario, "on-demand")
			reader := newAssetTestRepo(t, root, remote, "reader", onDemand)
			const rule, doc, asset = "/.siyuan/syncignore", "/book/manual.sy", "/assets/sample.bin"
			if scenario == "recreated" {
				writeAssetTestFile(t, writer, rule, "", 2)
			} else if scenario != "never-shared" {
				writeAssetTestFile(t, writer, rule, "/private", 2)
			}
			writeAssetTestFile(t, writer, doc, "original", 2)
			writeAssetTestFile(t, writer, asset, "attachment", 2)
			syncAssetTestRepo(t, writer)
			syncAssetTestRepo(t, reader)
			attachment := assetTestFile(t, reader, asset)
			if reader.deferredVersion(attachment) != onDemand {
				t.Fatal("unexpected asset state")
			}
			// 模拟 3.9.0 同时或分次排除规则本身和笔记本之后发布的清单。
			if scenario == "earlier" {
				if err := os.Remove(writer.absPath(rule)); err != nil {
					t.Fatal(err)
				}
				syncAssetTestRepo(t, writer)
				syncAssetTestRepo(t, reader)
			}
			archive := scenario != "kept-rule"
			removeRule := archive && scenario != "never-shared" && scenario != "earlier" && scenario != "recreated"
			for _, p := range []string{rule, doc, asset} {
				if p == rule && !removeRule {
					continue
				}
				if err := os.Remove(writer.absPath(p)); err != nil {
					t.Fatal(err)
				}
			}
			writeAssetTestFile(t, writer, "/other.txt", "shared", 3)
			if scenario == "recreated" {
				// 旧设备删除规则后重新打开，会再次创建并上传空规则。接收方只看到最后一份快照。
				if err := os.Remove(writer.absPath(rule)); err != nil {
					t.Fatal(err)
				}
				syncAssetTestRepo(t, writer)
				writeAssetTestFile(t, writer, rule, "", 4)
			}
			syncAssetTestRepo(t, writer)
			sync := reader.Sync
			if strings.HasPrefix(scenario, "manual") {
				sync = reader.SyncDownload
			}
			if archive {
				history := reader.HistoryPath
				reader.HistoryPath = filepath.Join(reader.absPath("/seed.txt"), "history")
				_, _, err := sync(nil)
				reader.HistoryPath = history
				if !errors.Is(err, ErrCloudGenerateConflictHistory) {
					t.Fatalf("did not stop before removal when archive failed: %v", err)
				}
				requireSyncText(t, reader, doc, "original")
				if removeRule {
					requireSyncText(t, reader, rule, "/private")
				}
			}
			merge, tr, err := sync(nil)
			if err != nil || tr.APIPut != 0 || merge.ConflictCount() != 0 {
				t.Fatalf("unexpected sync: %+v %+v %v", merge, tr, err)
			}
			requireSyncText(t, reader, "/other.txt", "shared")
			for _, p := range []string{doc, asset} {
				if _, err = os.Stat(reader.absPath(p)); !errors.Is(err, os.ErrNotExist) {
					t.Fatalf("file not removed: %s %v", p, err)
				}
			}
			if !archive {
				if merge.HasHistory() {
					t.Fatalf("normal removals were archived: %v", merge.HistoryPaths)
				}
				return
			}
			want := map[string]string{doc: "original", asset: "attachment"}
			if removeRule {
				want[rule] = "/private"
			}
			if onDemand {
				delete(want, asset)
				if missing, err := reader.localNotFoundChunks(attachment.Chunks); err != nil || len(missing) != len(attachment.Chunks) {
					t.Fatalf("deferred attachment was downloaded: %v %v", missing, err)
				}
			}
			if !merge.HasHistory() || len(merge.HistoryPaths) != len(want) {
				t.Fatalf("unexpected archived files: %v", merge.HistoryPaths)
			}
			stamp := merge.Time.Format(syncHistoryTimeFormat)
			for p, content := range want {
				raw, err := os.ReadFile(filepath.Join(reader.HistoryPath, stamp+"-sync", p))
				if err != nil || string(raw) != content {
					t.Fatalf("history %s = %q, want %q: %v", p, raw, content, err)
				}
			}
			if _, err = os.Stat(filepath.Join(reader.TempPath, "repo", "sync", "conflicts", stamp)); !errors.Is(err, os.ErrNotExist) {
				t.Fatalf("unnecessary conflict copies: %v", err)
			}
			next, tr, err := sync(nil)
			if err != nil || tr.APIPut != 0 || next.HasHistory() || next.DataChanged() {
				t.Fatalf("repeated archive or upload: %+v %+v %v", next, tr, err)
			}
		})
	}
}

func TestIndexRechecksSameStampIgnoreRule(t *testing.T) {
	root := t.TempDir()
	repo := newAssetTestRepo(t, root, filepath.Join(root, "cloud"), "writer", false)
	const rule = "/.siyuan/syncignore"
	for _, ignored := range []string{"/one.txt", "/two.txt"} {
		repo.IgnoreLines = []string{ignored}
		writeAssetTestFile(t, repo, rule, ignored, 10)
		changed, err := repo.CheckSnapshot()
		if err != nil || !changed {
			t.Fatalf("missed ignore rule change: %t %v", changed, err)
		}
		if _, err = repo.Index("changed ignore rule", false, nil); err != nil {
			t.Fatal(err)
		}
		body, err := repo.OpenFile(assetTestFile(t, repo, rule))
		if err != nil || string(body) != ignored {
			t.Fatalf("snapshot stored %q, expected %q: %v", body, ignored, err)
		}
		if changed, err = repo.CheckSnapshot(); err != nil || changed {
			t.Fatalf("unchanged ignore rule: %t %v", changed, err)
		}
	}
}

func TestIndexRechecksIgnoreBeforeSaving(t *testing.T) {
	for _, scenario := range []string{"changed", "read-error"} {
		t.Run(scenario, func(t *testing.T) {
			root := t.TempDir()
			repo := newAssetTestRepo(t, root, filepath.Join(root, "cloud"), "writer", false)
			const rule, p = "/.siyuan/syncignore", "/notes.txt"
			writeAssetTestFile(t, repo, rule, "/dummy.txt", 2)
			writeAssetTestFile(t, repo, p, "local", 2)
			before, err := repo.Latest()
			if err != nil {
				t.Fatal(err)
			}
			loads := 0
			repo.SetCheckoutHooks(CheckoutHooks{ReloadIgnoreLines: func() ([]string, error) {
				loads++
				if loads == 2 {
					if scenario == "read-error" {
						return nil, os.ErrPermission
					}
					// 完成扫描后、更改最新快照之前保存规则，修改时间和文件大小不变。
					writeAssetTestFile(t, repo, rule, p, 2)
				}
				data, err := os.ReadFile(repo.absPath(rule))
				return []string{string(data)}, err
			}})
			index, err := repo.Index("changed during scan", false, nil)
			if scenario == "read-error" {
				after, readErr := repo.Latest()
				if !errors.Is(err, os.ErrPermission) || readErr != nil || before.ID != after.ID {
					t.Fatalf("snapshot advanced after reload failure: %v %v", err, readErr)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			files, err := repo.GetFiles(index)
			if err != nil || loads != 4 || filesByPath(files)[p] != nil {
				t.Fatalf("stale file selection: loads=%d err=%v", loads, err)
			}
			data, err := repo.OpenFile(assetTestFile(t, repo, rule))
			if err != nil || string(data) != p {
				t.Fatalf("stored mismatched rule: %q %v", data, err)
			}
		})
	}
}

func TestSyncRechecksIgnoreAfterSavingEdits(t *testing.T) {
	for _, scenario := range []string{"ignore", "edit", "include", "edit-on-demand", "ignore-on-demand", "include-on-demand",
		"deferred-on-demand", "unavailable", "read-error", "manual", "manual-on-demand"} {
		t.Run(scenario, func(t *testing.T) {
			root := t.TempDir()
			remote := filepath.Join(root, "cloud")
			writer := newAssetTestRepo(t, root, remote, "writer", false)
			reader := newAssetTestRepo(t, root, remote, "reader", strings.HasSuffix(scenario, "-on-demand"))
			const rule = "/.siyuan/syncignore"
			p, before := "/notes.txt", "/dummy.txt"
			if scenario == "deferred-on-demand" {
				p, before = "/assets/notes.txt", "/assets/dummy.txt"
			}
			after := p
			include := strings.HasPrefix(scenario, "include")
			if include {
				before, after = after, before
			}
			writeAssetTestFile(t, writer, rule, before, 2)
			writer.IgnoreLines = []string{before}
			writeAssetTestFile(t, writer, p, "original", 2)
			syncAssetTestRepo(t, writer)
			syncAssetTestRepo(t, reader)
			reader.IgnoreLines = []string{before, "/local.txt"}
			if scenario == "deferred-on-demand" {
				if _, err := os.Stat(reader.absPath(p)); !errors.Is(err, os.ErrNotExist) {
					t.Fatalf("resource should still be deferred: %v", err)
				}
			}
			if include {
				writeAssetTestFile(t, reader, p, "original", 2)
			}
			if err := os.Remove(writer.absPath(p)); err != nil {
				t.Fatal(err)
			}
			writeAssetTestFile(t, writer, "/incoming.txt", "incoming", 3)
			syncAssetTestRepo(t, writer)
			if _, err := reader.Index("before transfer", true, nil); err != nil {
				t.Fatal(err)
			}
			// 后台传输完成时才保存本机规则和其他编辑。新旧规则的时间和大小相同。
			want, saved, loads := "original", false, 0
			hooks := CheckoutHooks{Apply: func() error {
				if !saved {
					saved = true
					writeAssetTestFile(t, reader, rule, after, 2)
					writeAssetTestFile(t, reader, "/local.txt", "device only", 4)
					if strings.HasPrefix(scenario, "edit") {
						want = "modified"
						writeAssetTestFile(t, reader, p, want, 4)
					}
				}
				return nil
			}}
			if scenario != "unavailable" {
				hooks.ReloadIgnoreLines = func() ([]string, error) {
					loads++
					if scenario == "read-error" {
						return nil, os.ErrPermission
					}
					data, err := os.ReadFile(reader.absPath(rule))
					return []string{string(data), "/local.txt"}, err
				}
			}
			reader.SetCheckoutHooks(hooks)
			sync := reader.Sync
			manual := strings.HasPrefix(scenario, "manual")
			if manual {
				sync = reader.SyncDownload
			}
			result, traffic, err := sync(nil)
			requireSyncText(t, reader, p, want)
			if manual || scenario == "unavailable" || scenario == "read-error" {
				expected := ErrIndexFileChanged
				if scenario == "read-error" {
					expected = os.ErrPermission
				}
				if !errors.Is(err, expected) || traffic.APIPut != 0 {
					t.Fatalf("unexpected merge with stale rules: %v %v", traffic, err)
				}
				if _, err = os.Stat(reader.absPath("/incoming.txt")); !errors.Is(err, os.ErrNotExist) {
					t.Fatalf("applied before checking rules: %v", err)
				}
				if reader.assetDownloads != nil && reader.assetDownloads.state.Pending != nil {
					t.Fatal("stale download left a pending apply")
				}
				reader.SetCheckoutHooks(CheckoutHooks{})
				reader.IgnoreLines = []string{after, "/local.txt"}
				if manual {
					if _, err = reader.Index("retry", true, nil); err != nil {
						t.Fatal(err)
					}
					if _, _, err = reader.SyncDownload(nil); err != nil {
						t.Fatal(err)
					}
				} else {
					syncAssetTestRepo(t, reader)
				}
				requireSyncText(t, reader, p, want)
			} else if err != nil || result.ConflictCount() != 0 || loads != 2 {
				t.Fatalf("result=%+v loads=%d err=%v", result, loads, err)
			}
			requireSyncText(t, reader, "/incoming.txt", "incoming")
			head, err := reader.GetCloudLatest(nil)
			if err != nil {
				t.Fatal(err)
			}
			files, err := reader.GetFiles(head)
			if err != nil {
				t.Fatal(err)
			}
			byPath := filesByPath(files)
			if (byPath[p] != nil) != include || byPath["/local.txt"] != nil {
				t.Fatalf("wrong files after reload: %+v", byPath)
			}
		})
	}
}

func TestSyncSelfExcludedRulesKeepCloudFiles(t *testing.T) {
	for _, mode := range []string{"sync", "initial", "download", "upload"} {
		t.Run(mode, func(t *testing.T) {
			root := t.TempDir()
			remote := filepath.Join(root, "cloud")
			peer := newAssetTestRepo(t, root, remote, "peer", false)
			local := newAssetTestRepo(t, root, remote, "local", mode == "initial" || mode == "upload")
			const rule, doc = "/.siyuan/syncignore", "/notebook/doc.sy"
			writeAssetTestFile(t, peer, rule, "", 2)
			writeAssetTestFile(t, peer, doc, "original", 2)
			syncAssetTestRepo(t, peer)
			if mode != "initial" {
				syncAssetTestRepo(t, local)
			}
			const rules = "/.siyuan/\n/notebook/"
			writeAssetTestFile(t, local, rule, rules, 3)
			local.IgnoreLines = strings.Split(rules, "\n")
			writeAssetTestFile(t, local, "/other.txt", "new", 3)
			if _, err := local.Index("exclude", true, nil); err != nil {
				t.Fatal(err)
			}
			head, err := local.GetCloudLatest(nil)
			if err != nil {
				t.Fatal(err)
			}
			preview, err := local.PreviewSyncSource(head, nil)
			if err != nil || preview.OverwriteFiles != 0 || preview.UploadFiles != 1 || preview.RemoveFiles != 1 {
				t.Fatalf("unexpected preview: %+v %v", preview, err)
			}
			switch mode {
			case "upload":
				_, err = local.SyncUpload(nil)
			case "download":
				_, _, err = local.SyncDownload(nil)
			default:
				syncAssetTestRepo(t, local)
			}
			if err != nil {
				t.Fatal(err)
			}
			syncAssetTestRepo(t, peer)
			requireSyncText(t, peer, doc, "original")
			requireSyncText(t, peer, rule, "")
			if mode == "download" {
				if _, err = os.Stat(local.absPath("/other.txt")); !os.IsNotExist(err) {
					t.Fatalf("unexcluded file was not removed: %v", err)
				}
			} else {
				requireSyncText(t, peer, "/other.txt", "new")
			}
			writeAssetTestFile(t, peer, doc, "changed by peer", 4)
			syncAssetTestRepo(t, peer)
			syncAssetTestRepo(t, local)
			requireSyncText(t, local, rule, rules)
			if _, err = local.store.Stat(assetTestFile(t, peer, doc).Chunks[0]); !os.IsNotExist(err) {
				t.Fatalf("downloaded excluded content: %v", err)
			}
			if mode == "initial" {
				if _, err = os.Stat(local.absPath(doc)); !os.IsNotExist(err) {
					t.Fatalf("unexpected local document: %v", err)
				}
				writeAssetTestFile(t, local, rule, "", 5)
				local.IgnoreLines = nil
				syncAssetTestRepo(t, local)
				requireSyncText(t, local, doc, "changed by peer")
			} else {
				requireSyncText(t, local, doc, "original")
			}
		})
	}
}

func TestSyncSelfExcludedRulesChangedDuringTransfer(t *testing.T) {
	for _, mode := range []string{"include", "exclude", "manual"} {
		t.Run(mode, func(t *testing.T) {
			root := t.TempDir()
			remote := filepath.Join(root, "cloud")
			peer := newAssetTestRepo(t, root, remote, "peer", false)
			local := newAssetTestRepo(t, root, remote, "local", mode == "manual")
			const rule, doc = "/.siyuan/syncignore", "/notebook/doc.sy"
			writeAssetTestFile(t, peer, rule, "", 2)
			writeAssetTestFile(t, peer, doc, "incoming", 2)
			writeAssetTestFile(t, peer, "/other.txt", "other", 2)
			syncAssetTestRepo(t, peer)
			before, after := "/.siyuan/\n/notebook/", "/.siyuan/\n/another1/"
			if mode != "include" {
				before, after = after, before
			}
			writeAssetTestFile(t, local, rule, before, 3)
			local.IgnoreLines = strings.Split(before, "\n")
			if _, err := local.Index("before", true, nil); err != nil {
				t.Fatal(err)
			}
			// 只有云端存在这个文档，规则变更前后本地快照完全相同。
			flushed := false
			local.SetCheckoutHooks(CheckoutHooks{
				Apply: func() error {
					if !flushed {
						writeAssetTestFile(t, local, rule, after, 3)
						flushed = true
					}
					return nil
				},
				ReloadIgnoreLines: func() ([]string, error) {
					data, err := os.ReadFile(local.absPath(rule))
					return strings.Split(string(data), "\n"), err
				},
			})
			if mode == "manual" {
				if _, _, err := local.SyncDownload(nil); !errors.Is(err, ErrIndexFileChanged) || local.assetDownloads.state.Pending != nil {
					t.Fatalf("stale download plan survived rule change: %v", err)
				}
				if _, err := os.Stat(local.absPath("/other.txt")); !os.IsNotExist(err) {
					t.Fatalf("manual download already applied: %v", err)
				}
			} else {
				if _, _, err := local.Sync(nil); err != nil {
					t.Fatal(err)
				}
				requireSyncText(t, local, "/other.txt", "other")
			}
			if mode == "include" {
				requireSyncText(t, local, doc, "incoming")
			} else if _, err := os.Stat(local.absPath(doc)); !os.IsNotExist(err) {
				t.Fatalf("ignored document was downloaded: %v", err)
			}
		})
	}
}

func TestSyncNewIgnoreAndRemoteAddition(t *testing.T) {
	for _, scenario := range []string{"local", "absent", "matching", "local-on-demand", "absent-on-demand", "matching-on-demand"} {
		t.Run(scenario, func(t *testing.T) {
			root := t.TempDir()
			remote := filepath.Join(root, "cloud")
			writer := newAssetTestRepo(t, root, remote, "writer", false)
			reader := newAssetTestRepo(t, root, remote, "reader", strings.HasSuffix(scenario, "-on-demand"))
			const p = "/assets/hidden.txt"
			const rule = "/.siyuan/syncignore"
			writeAssetTestFile(t, writer, rule, "/unused.txt", 2)
			syncAssetTestRepo(t, writer)
			syncAssetTestRepo(t, reader)
			writeAssetTestFile(t, writer, p, "from cloud", 3)
			syncAssetTestRepo(t, writer)
			local := strings.HasPrefix(scenario, "local")
			matching := strings.HasPrefix(scenario, "matching")
			if local {
				writeAssetTestFile(t, reader, p, "from local", 4)
			} else if matching {
				writeAssetTestFile(t, reader, p, "from cloud", 4)
			}
			writeAssetTestFile(t, reader, rule, p, 5)
			reader.IgnoreLines = []string{p}
			if _, err := reader.Index("ignore shared file", true, nil); err != nil {
				t.Fatal(err)
			}
			result, _, err := reader.Sync(nil)
			if err != nil {
				t.Fatal(err)
			}
			if local {
				requireSyncText(t, reader, p, "from local")
			} else if matching {
				requireSyncText(t, reader, p, "from cloud")
			} else if _, err = os.Stat(reader.absPath(p)); !errors.Is(err, os.ErrNotExist) {
				t.Fatalf("ignored path unexpectedly installed: %v", err)
			}
			if !matching {
				requireLegacyHistory(t, reader, result, p, "from cloud")
			} else if result.ConflictCount() != 0 || len(result.HistoryPaths) != 0 {
				t.Fatalf("matching copy produced a conflict: %+v", result)
			}
			head, err := reader.Latest()
			if err != nil {
				t.Fatal(err)
			}
			files, err := reader.GetFiles(head)
			if err != nil || filesByPath(files)[p] != nil {
				t.Fatalf("ignored file in merged snapshot: %v %v", files, err)
			}
			if next, err := reader.Index("verify", true, nil); err != nil || next.ID != head.ID {
				t.Fatalf("second index changed or failed: %v %v", next, err)
			}
			_, traffic, err := reader.Sync(nil)
			if err != nil || traffic.APIPut != 0 {
				t.Fatalf("second sync uploaded: %v %v", traffic, err)
			}
			syncAssetTestRepo(t, writer)
			requireSyncText(t, writer, p, "from cloud")
			requireSyncText(t, writer, rule, p)
		})
	}
}

func TestSyncLegacyRepublishedIgnoredFile(t *testing.T) {
	for _, scenario := range []string{"unchanged", "adopt", "manual", "manual-on-demand"} {
		t.Run(scenario, func(t *testing.T) {
			root := t.TempDir()
			remote := filepath.Join(root, "cloud")
			writer := newAssetTestRepo(t, root, remote, "writer", false)
			reader := newAssetTestRepo(t, root, remote, "reader", strings.HasSuffix(scenario, "-on-demand"))
			const rule = "/.siyuan/syncignore"
			const p = "/assets/ignored.txt"
			overwrites := 1
			if scenario == "unchanged" {
				writeAssetTestFile(t, writer, rule, p, 2)
				writer.IgnoreLines, reader.IgnoreLines = []string{p}, []string{p}
				overwrites = 0
			} else {
				writeAssetTestFile(t, writer, rule, "/other.txt", 2)
				writeAssetTestFile(t, writer, p, "first", 2)
			}
			syncAssetTestRepo(t, writer)
			syncAssetTestRepo(t, reader)
			if _, err := reader.EnsureAsset(p, nil); err != nil {
				t.Fatal(err)
			}
			writeAssetTestFile(t, reader, p, "local", 3)
			if _, err := reader.Index("local", true, nil); err != nil {
				t.Fatal(err)
			}
			// 模拟 3.9.0 的合并结果，快照含有已被自身规则排除的文件。
			writer.IgnoreLines = nil
			writeAssetTestFile(t, writer, rule, p, 4)
			writeAssetTestFile(t, writer, p, "cloud", 4)
			indexSyncUploadFile(t, writer, "/added.txt", "new", 4)
			if _, err := writer.SyncUpload(nil); err != nil {
				t.Fatal(err)
			}
			head, err := reader.GetCloudLatest(nil)
			if err != nil {
				t.Fatal(err)
			}
			if preview, err := reader.PreviewSyncSource(head, nil); err != nil || preview.OverwriteFiles != overwrites || preview.RemoveFiles != 0 {
				t.Fatalf("unexpected preview: %+v %v", preview, err)
			}
			if strings.HasPrefix(scenario, "manual") {
				if _, _, err = reader.SyncDownload(nil); err != nil {
					t.Fatal(err)
				}
				reader.IgnoreLines = []string{p}
				before, err := reader.Latest()
				if err != nil {
					t.Fatal(err)
				}
				if merged, _, err := reader.SyncDownload(nil); err != nil || merged.DataChanged() {
					t.Fatalf("repeated download changed files: %+v %v", merged, err)
				}
				if next, err := reader.Latest(); err != nil || before.ID != next.ID {
					t.Fatalf("repeated download changed snapshot: %v %v", next, err)
				}
			}
			result, _, err := reader.Sync(nil)
			if err != nil {
				t.Fatal(err)
			}
			requireSyncText(t, reader, p, "local")
			requireSyncText(t, reader, "/added.txt", "new")
			requireLegacyHistory(t, reader, result, p, "cloud")
			reader.IgnoreLines = []string{p}
			if _, err = reader.Index("verify", true, nil); err != nil {
				t.Fatal(err)
			}
			if result, traffic, err := reader.Sync(nil); err != nil || result.DataChanged() || traffic.APIPut != 0 {
				t.Fatalf("stale version reappeared: %v %v %v", result, traffic, err)
			}
		})
	}
}

func TestSyncReincludedFiles(t *testing.T) {
	for _, scenario := range []string{"offline", "different", "different-on-demand", "manual", "manual-on-demand", "matching", "edited", "edited-on-demand"} {
		t.Run(scenario, func(t *testing.T) {
			root := t.TempDir()
			remote := filepath.Join(root, "cloud")
			writer := newAssetTestRepo(t, root, remote, "writer", false)
			reader := newAssetTestRepo(t, root, remote, "reader", strings.HasSuffix(scenario, "-on-demand"))
			const rule = "/.siyuan/syncignore"
			const shared = "/assets/shared.txt"
			writeAssetTestFile(t, writer, rule, shared, 2)
			writer.IgnoreLines = []string{shared}
			syncAssetTestRepo(t, writer)
			syncAssetTestRepo(t, reader)
			reader.IgnoreLines = []string{shared}

			different := scenario != "matching" && scenario != "offline"
			if scenario == "offline" {
				writeAssetTestFile(t, reader, "/offline.txt", "local document", 3)
			} else if different {
				writeAssetTestFile(t, reader, shared, "local", 3)
			} else {
				writeAssetTestFile(t, reader, shared, "cloud", 3)
			}
			writeAssetTestFile(t, writer, rule, "/other.txt", 4)
			writer.IgnoreLines = []string{"/other.txt"}
			writeAssetTestFile(t, writer, shared, "cloud", 5)
			syncAssetTestRepo(t, writer)
			if _, err := reader.Index("local files", true, nil); err != nil {
				t.Fatal(err)
			}
			head, err := reader.GetCloudLatest(nil)
			if err != nil {
				t.Fatal(err)
			}
			preview, err := reader.PreviewSyncSource(head, nil)
			wantOverwrites := 1 // 忽略规则本身
			if different {
				wantOverwrites++
				requireSyncText(t, reader, shared, "local")
			}
			if err != nil || preview.OverwriteFiles != wantOverwrites {
				t.Fatalf("unexpected preview: %+v %v", preview, err)
			}
			syncOp := reader.Sync
			if strings.HasPrefix(scenario, "manual") {
				syncOp = reader.SyncDownload
			}
			if strings.HasPrefix(scenario, "edited") {
				// 归档后到实际替换前仍可能有其他进程写入，保留用户最后一次修改。
				reader.SetCheckoutHooks(CheckoutHooks{Before: func(files []*entity.File) error {
					for _, file := range files {
						if file.Path == shared {
							writeAssetTestFile(t, reader, shared, "last edit", 6)
						}
					}
					return nil
				}})
				if _, _, err = syncOp(nil); !errors.Is(err, ErrIndexFileChanged) {
					t.Fatalf("overwrote concurrent edit: %v", err)
				}
				requireSyncText(t, reader, shared, "last edit")
				return
			}
			result, _, err := syncOp(nil)
			if err != nil {
				t.Fatal(err)
			}
			requireSyncText(t, reader, shared, "cloud")
			if different {
				requireLegacyHistory(t, reader, result, shared, "local")
			} else if result.ConflictCount() != 0 {
				t.Fatalf("unexpected conflict: %+v", result)
			}
			if scenario == "offline" {
				// 同时合并无关的本地改动时，不能按旧规则重新索引并将刚收到的文件从云端删除。
				fresh := newAssetTestRepo(t, root, remote, "fresh", false)
				syncAssetTestRepo(t, fresh)
				requireSyncText(t, fresh, "/offline.txt", "local document")
				requireSyncText(t, fresh, shared, "cloud")
			}
			reader.IgnoreLines = []string{"/other.txt"}
			syncAssetTestRepo(t, reader)
			requireSyncText(t, reader, shared, "cloud")
		})
	}
}
