package dejavu

import (
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/siyuan-note/dejavu/entity"
)

func TestSyncHistoryPreservesSameSecondConflicts(t *testing.T) {
	root := t.TempDir()
	repo := newAssetTestRepo(t, root, filepath.Join(root, "remote"), "a", false)
	const path = "/box/doc.sy"
	first := indexSyncUploadFile(t, repo, path, "first conflict", 2)
	second := indexSyncUploadFile(t, repo, path, "second conflict", 3)
	stamp := time.Date(2026, 12, 1, 12, 0, 0, 0, time.Local)
	a, b := &MergeResult{Time: stamp}, &MergeResult{Time: stamp}
	if err := repo.archiveSyncConflicts([]*entity.File{first}, a, nil); err != nil {
		t.Fatal(err)
	}
	if err := repo.archiveSyncConflicts([]*entity.File{second}, b, nil); err != nil {
		t.Fatal(err)
	}
	for m, want := range map[*MergeResult]string{a: "first conflict", b: "second conflict"} {
		if len(m.HistoryPaths) != 1 || m.HistoryPaths[0] != path {
			t.Fatalf("history paths: %v", m.HistoryPaths)
		}
		now := m.Time.Format("2006-01-02-150405")
		for _, dir := range []string{filepath.Join(repo.HistoryPath, now+"-sync"), filepath.Join(repo.TempPath, "repo", "sync", "conflicts", now)} {
			if got, err := os.ReadFile(filepath.Join(dir, path)); err != nil || string(got) != want {
				t.Errorf("got %q, %v, want %q", got, err, want)
			}
		}
		temp := filepath.Join(repo.TempPath, "repo", "sync", "conflicts", now, path)
		if err := os.WriteFile(temp, []byte("temporary edit"), 0600); err != nil {
			t.Fatal(err)
		}
		if got, err := os.ReadFile(filepath.Join(repo.HistoryPath, now+"-sync", path)); err != nil || string(got) != want {
			t.Errorf("changing temporary copy damaged history: got %q, %v", got, err)
		}
	}
	if err := repo.archiveSyncConflicts([]*entity.File{second}, a, nil); err == nil {
		t.Fatal("duplicate path in the same merge replaced an archived conflict")
	}
}
