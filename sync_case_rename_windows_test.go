package dejavu

import (
	"errors"
	"os"
	"path/filepath"
	"testing"
)

func TestSyncCaseOnlyRename(t *testing.T) {
	const oldPath = "/assets/day1.jpg"
	const newPath = "/assets/Day1.jpg"
	const body = "asset contents"

	for _, mode := range []string{"two-way", "manual", "on-demand"} {
		t.Run(mode, func(t *testing.T) {
			root := t.TempDir()
			remote := filepath.Join(root, "cloud")
			sender := newAssetTestRepo(t, root, remote, "sender", false)
			receiver := newAssetTestRepo(t, root, remote, "receiver", mode == "on-demand")
			writeAssetTestFile(t, sender, oldPath, body, 2)
			syncAssetTestRepo(t, sender)
			syncAssetTestRepo(t, receiver)
			original := requireSyncBaseline(t, receiver)
			if mode == "on-demand" {
				if downloaded, err := receiver.EnsureAsset("assets/day1.jpg", nil); err != nil || !downloaded {
					t.Fatalf("hydrate original file: downloaded=%t, err=%v", downloaded, err)
				}
			}
			oldInfo, err := os.Lstat(sender.absPath(oldPath))
			if err != nil {
				t.Fatal(err)
			}
			alias, err := os.Lstat(sender.absPath(newPath))
			if os.IsNotExist(err) {
				t.Skip("requires a case-insensitive filesystem")
			}
			if err != nil || !os.SameFile(oldInfo, alias) {
				t.Fatalf("case alias: %v", err)
			}
			if err = os.Rename(sender.absPath(oldPath), sender.absPath(newPath)); err != nil {
				t.Fatal(err)
			}

			if mode == "manual" {
				if _, err = sender.Index("case rename", true, nil); err != nil {
					t.Fatal(err)
				}
				if _, err = sender.SyncUpload(nil); err != nil {
					t.Fatal(err)
				}
				if _, _, err = receiver.SyncDownload(nil); err != nil {
					t.Fatal(err)
				}
			} else {
				syncAssetTestRepo(t, sender)
				syncAssetTestRepo(t, receiver)
			}

			for _, repo := range []*Repo{sender, receiver} {
				names, err := os.ReadDir(repo.absPath("/assets"))
				if err != nil || len(names) != 1 || names[0].Name() != "Day1.jpg" {
					t.Fatalf("%s: entries=%v, err=%v", repo.DeviceID, names, err)
				}
				requireSyncText(t, repo, newPath, body)
				index, err := repo.Index("recheck case rename", true, nil)
				if err != nil {
					t.Fatal(err)
				}
				files, err := repo.GetFiles(index)
				if err != nil {
					t.Fatal(err)
				}
				byPath := filesByPath(files)
				if byPath[oldPath] != nil || byPath[newPath] == nil {
					t.Fatalf("%s: wrong indexed spelling", repo.DeviceID)
				}
			}
			if mode == "two-way" {
				if _, _, err = receiver.Checkout(original.ID, nil); err != nil {
					t.Fatal(err)
				}
				names, err := os.ReadDir(receiver.absPath("/assets"))
				if err != nil || len(names) != 1 || names[0].Name() != "day1.jpg" {
					t.Fatalf("checkout: entries=%v, err=%v", names, err)
				}
				requireSyncText(t, receiver, oldPath, body)
			}
		})
	}

	t.Run("omitted-file", func(t *testing.T) {
		root := t.TempDir()
		repo := newAssetTestRepo(t, root, filepath.Join(root, "cloud"), "device", false)
		writeAssetTestFile(t, repo, oldPath, body, 2)
		before, err := repo.Index("before rename", true, nil)
		if err != nil {
			t.Fatal(err)
		}
		if err = os.Rename(repo.absPath(oldPath), repo.absPath(newPath)); err != nil {
			t.Fatal(err)
		}
		if _, err = os.Lstat(repo.absPath(oldPath)); os.IsNotExist(err) {
			t.Skip("requires a case-insensitive filesystem")
		} else if err != nil {
			t.Fatal(err)
		}
		repo.pathFilter = func(info os.FileInfo, abs string) (bool, error) {
			return info.IsDir() || abs == repo.absPath(newPath), nil
		}
		if _, err = repo.Index("incomplete scan", true, nil); !errors.Is(err, ErrSnapshotScanIncomplete) {
			t.Fatalf("incomplete scan: %v", err)
		}
		after, err := repo.Latest()
		if err != nil || after.ID != before.ID {
			t.Fatalf("incomplete scan changed the snapshot: %v, %v", after, err)
		}
		requireSyncText(t, repo, newPath, body)
	})
}
