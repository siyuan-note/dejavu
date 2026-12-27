package dejavu

import (
	"os"
	"path/filepath"
	"testing"
)

func TestOptionsIgnoreMatcherRefresh(t *testing.T) {
	lines := []string{"/book/*", "!/book/keep.txt"}
	repo := &Repo{IgnoreLines: lines}
	first := repo.ignoreMatcher()
	if first.MatchesPath("/book/keep.txt") || !first.MatchesPath("/book/other.txt") {
		t.Fatal("unexpected initial rules")
	}
	// 重新加载的切片可能不同，规则相同时只需编译一次。
	repo.IgnoreLines = append([]string(nil), lines...)
	if repo.ignoreMatcher() != first {
		t.Fatal("identical rules were recompiled")
	}
	repo.IgnoreLines = lines
	lines[0], lines[1] = lines[1], lines[0]
	if !repo.ignoreMatcher().MatchesPath("/book/keep.txt") || first.MatchesPath("/book/keep.txt") {
		t.Fatal("in-place reorder did not select the new rules independently")
	}
	lines[1] = "/other/*"
	if repo.ignoreMatcher().MatchesPath("/book/other.txt") || !repo.ignoreMatcher().MatchesPath("/other/file") {
		t.Fatal("in-place rule replacement was missed")
	}
	repo.IgnoreLines = nil
	if repo.ignoreMatcher().MatchesPath("/other/file") {
		t.Fatal("cleared rules remained active")
	}
}

func TestOptionsIgnoreRulePath(t *testing.T) {
	for _, path := range []string{"../rules", "/rules", "a/../rules", "a\\rules", ".", "C:/rules"} {
		if _, err := NewRepoWithOptions(Options{IgnoreRulePath: path}); err == nil {
			t.Fatalf("accepted invalid path %q", path)
		}
	}
	base := t.TempDir()
	repo, err := NewRepoWithOptions(Options{DataPath: filepath.Join(base, "data"), RepoPath: filepath.Join(base, "repo"),
		HistoryPath: filepath.Join(base, "history"), TempPath: filepath.Join(base, "temp"), AESKey: []byte("0123456789abcdef0123456789abcdef"), IgnoreRulePath: ".settings/rules",
		PathFilter: func(os.FileInfo, string) (bool, error) { return false, nil },
	})
	if err != nil {
		t.Fatal(err)
	}
	writeAssetTestFile(t, repo, "/.settings/rules", "/assets/ignored.bin", 100)
	writeAssetTestFile(t, repo, "/.hidden/file", "hidden", 100)
	writeAssetTestFile(t, repo, "/private/.settings/secret.txt", "private", 100)
	index, err := repo.Index("custom rules", false, nil)
	if err != nil {
		t.Fatal(err)
	}
	files, err := repo.GetFiles(index)
	if err != nil {
		t.Fatal(err)
	}
	if len(files) != 1 || files[0].Path != "/.settings/rules" {
		t.Fatalf("unexpected files: %v", files)
	}
	matcher, err := repo.cloudAssetIgnoreMatcher(files, nil)
	if err != nil || !matcher.MatchesPath("/assets/ignored.bin") {
		t.Fatalf("custom cloud rules not read: %v", err)
	}
	info, err := os.Stat(filepath.Join(repo.DataPath, ".hidden"))
	if err != nil {
		t.Fatal(err)
	}
	if ignored, skip := repo.builtInIgnore(info, filepath.Join(repo.DataPath, ".hidden")); !ignored || skip != filepath.SkipDir {
		t.Fatal("hidden directory was not pruned")
	}
}
