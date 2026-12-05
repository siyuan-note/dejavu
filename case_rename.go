package dejavu

import (
	"errors"
	"fmt"
	"os"
	"path"
	"path/filepath"
	"strings"

	"github.com/siyuan-note/dejavu/entity"
	"golang.org/x/text/cases"
)

type caseRenamePlan struct {
	sources map[string]string
	targets map[string]string
}

// planCaseRenames 配对同目录下指向同一文件的新增和删除。快照继续记录两个路径的逻辑变更。
func (repo *Repo) planCaseRenames(upserts, removes []*entity.File) (plan caseRenamePlan, err error) {
	if len(upserts) == 0 || len(removes) == 0 {
		return
	}
	fold := cases.Fold()
	key := func(p string) string {
		return path.Join(path.Dir(p), fold.String(path.Base(p)))
	}
	removed := make(map[string][]string)
	for _, file := range removes {
		p := key(file.Path)
		removed[p] = append(removed[p], file.Path)
	}
	added := make(map[string][]string)
	for _, file := range upserts {
		p := key(file.Path)
		if len(removed[p]) != 0 {
			added[p] = append(added[p], file.Path)
		}
	}
	plan = caseRenamePlan{sources: map[string]string{}, targets: map[string]string{}}
	for p, targets := range added {
		if err = repo.checkoutCanceled(); err != nil {
			return
		}
		for _, target := range targets {
			for _, source := range removed[p] {
				if source == target || !strings.EqualFold(path.Base(source), path.Base(target)) {
					continue
				}
				alias, aliasErr := sameCaseRenameFile(repo.absPath(source), repo.absPath(target))
				if aliasErr != nil {
					return plan, aliasErr
				}
				if !alias {
					continue
				}
				if len(targets) != 1 || len(removed[p]) != 1 {
					return plan, fmt.Errorf("ambiguous case rename between %q and %q", source, target)
				}
				plan.sources[target] = source
				plan.targets[source] = target
			}
		}
	}
	return
}

// sameCaseRenameFile 需要两个拼写都能访问同一普通文件，且目录中只有一个实际条目。
func sameCaseRenameFile(source, target string) (bool, error) {
	dir, sourceName := filepath.Split(source)
	targetDir, targetName := filepath.Split(target)
	if dir != targetDir || sourceName == targetName {
		return false, nil
	}
	sourceInfo, err := os.Lstat(source)
	if errors.Is(err, os.ErrNotExist) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	targetInfo, err := os.Lstat(target)
	if errors.Is(err, os.ErrNotExist) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	if !sourceInfo.Mode().IsRegular() || !os.SameFile(sourceInfo, targetInfo) {
		return false, nil
	}
	entries, err := os.ReadDir(dir)
	if err != nil {
		return false, err
	}
	var hasSource, hasTarget bool
	for _, entry := range entries {
		hasSource = hasSource || entry.Name() == sourceName
		hasTarget = hasTarget || entry.Name() == targetName
	}
	if !hasSource && !hasTarget {
		return false, fmt.Errorf("%w: no directory entry for case rename %q to %q", ErrIndexFileChanged, source, target)
	}
	return hasSource != hasTarget, nil
}

func hasExactFileName(abs string) (bool, error) {
	dir, name := filepath.Split(abs)
	entries, err := os.ReadDir(dir)
	if err != nil {
		return false, err
	}
	for _, entry := range entries {
		if entry.Name() == name {
			return true, nil
		}
	}
	return false, nil
}
