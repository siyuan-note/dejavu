package dejavu

import (
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/siyuan-note/dejavu/entity"
)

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
