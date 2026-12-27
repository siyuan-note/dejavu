package dejavu

import (
	"errors"
	"os"
	"slices"
	"strings"

	ignore "github.com/sabhiram/go-gitignore"
	"github.com/siyuan-note/dejavu/entity"
)

func (repo *Repo) changesIgnoreRule(merge *MergeResult) bool {
	isRule := func(file *entity.File) bool { return file.Path == repo.ignoreRulePath }
	return repo.ignoreRulePath != "" && (slices.ContainsFunc(merge.Upserts, isRule) || slices.ContainsFunc(merge.Removes, isRule))
}

func (repo *Repo) syncIgnoreFile(files []*entity.File) *entity.File {
	for _, file := range files {
		if file.Path == repo.ignoreRulePath {
			return file
		}
	}
	return nil
}

// 不知道调用方如何组合本机规则时，不能用旧过滤条件产生的清单决定删除或上传。
func (repo *Repo) checkUnchangedIgnoreRule(previous []*entity.File, next *entity.Index) error {
	files, err := repo.getFiles(next.Files)
	if err != nil {
		return err
	}
	if !equalFileContent(repo.syncIgnoreFile(previous), repo.syncIgnoreFile(files)) {
		return ErrIndexFileChanged
	}
	return nil
}

// 单向下载不能擅自改变用户确认的下载范围。在保存本地输入之后、写入恢复日志之前，
// 即使云端没有修改规则本身，也要核对本轮删除及替换所依据的本地规则。
func (repo *Repo) checkDownloadIgnoreRule(files []*entity.File, links syncLinkView) error {
	if repo.ignoreRulePath == "" {
		return nil
	}
	if err := repo.prepareCheckout(); err != nil {
		return err
	}
	rule := repo.syncIgnoreFile(files)
	if links.paths[repo.ignoreRulePath] || rule == nil && repo.ignoreMatcher().MatchesPath(repo.ignoreRulePath) {
		// 规则本身不参与快照时，只能依靠调用方重读，不能用空文件记录核对。
		if reload := repo.checkoutHooks.ReloadIgnoreLines; reload != nil {
			lines, err := reload()
			if err != nil {
				return err
			}
			if !slices.Equal(lines, repo.IgnoreLines) {
				return ErrIndexFileChanged
			}
		}
		return nil
	}
	return repo.checkAssetBefore(repo.ignoreRulePath, rule)
}

// 取消按需下载后用户可能新增忽略规则。恢复未完成的操作前核对当前规则，
// 但计划自身将替换旧规则时，不能因此跳过原本要重新纳入的文件。
func (repo *Repo) resumedIgnoreRules(pending *assetApply, applied syncCheckoutBase) (*ignore.GitIgnore, error) {
	if repo.ignoreRulePath == "" {
		return nil, nil
	}
	if err := repo.prepareCheckout(); err != nil {
		return nil, err
	}
	if before, changes := pending.Before[repo.ignoreRulePath]; changes {
		if _, done := applied[repo.ignoreRulePath]; !done {
			if err := repo.checkAssetBefore(repo.ignoreRulePath, before); err == nil {
				return nil, nil
			} else if !errors.Is(err, ErrIndexFileChanged) {
				return nil, err
			}
		}
	}
	if reload := repo.checkoutHooks.ReloadIgnoreLines; reload != nil {
		lines, err := reload()
		if err != nil {
			return nil, err
		}
		return ignore.CompileIgnoreLines(lines...), nil
	}
	return repo.ignoreMatcher(), nil
}

type syncIgnoreRules struct {
	selected   *ignore.GitIgnore
	cloud      *entity.File
	applyCloud bool
}

// 先按相同的三方合并策略选定规则。只读取入库的规则正文，不把设备专属过滤条件应用到其他设备。
func (repo *Repo) selectSyncIgnoreRules(versions []*syncFileVersions, links syncLinkView, conflicts legacySyncConflicts,
	inherited map[string]bool, context map[string]interface{}) (rules syncIgnoreRules, err error) {
	if repo.ignoreRulePath == "" || links.paths[repo.ignoreRulePath] {
		return
	}
	i, ok := slices.BinarySearchFunc(versions, repo.ignoreRulePath, func(v *syncFileVersions, p string) int {
		return strings.Compare(v.Path, p)
	})
	if !ok {
		return
	}
	v := versions[i]
	selected := v.Local
	if !equalSyncFileVersion(v.Local, v.Cloud) {
		rules.cloud = v.Cloud
		if repo.decideSyncVersion(v, conflicts, inherited).Winner == syncFileWinnerCloud {
			selected = v.Cloud
			rules.applyCloud = true
		}
	}
	if selected != nil && selected.Size != 0 {
		rules.selected, err = repo.cloudAssetIgnoreMatcher([]*entity.File{selected}, context)
	}
	return
}

// 单向下载与预览都遵循远端快照中的规则，不用旧快照中误收录的文件覆盖本地副本。
func (repo *Repo) filterIgnoredUpserts(upserts []*entity.File, matcher *ignore.GitIgnore) []*entity.File {
	return slices.DeleteFunc(upserts, func(file *entity.File) bool {
		return file.Path != repo.ignoreRulePath && matcher.MatchesPath(file.Path)
	})
}

// 已忽略的本地副本没有快照记录。只在确认内容相同时省去冲突副本，无法核对时仍归档云端版本。
func (repo *Repo) matchesIgnoredCopy(file *entity.File) bool {
	abs := repo.absPath(file.Path)
	info, err := os.Lstat(abs)
	if err != nil || !info.Mode().IsRegular() || info.Size() != file.Size || repo.rejectWorkspaceLink(file.Path) != nil {
		return false
	}
	matches, err := repo.matchesObservedContent(file, stampFile(abs, info))
	return err == nil && matches
}

// 取消忽略后，云端新增路径可能对应一份从未进入本地快照的文件。
// 只处理本次规则变更明确恢复的常规文件，其他未索引的写入仍由落盘前检查阻止。
func (repo *Repo) visitReincludedFiles(local []*entity.File, merge *MergeResult, context map[string]interface{},
	visit func(*entity.File, os.FileInfo) error) error {
	if len(merge.Upserts) == 0 || !repo.changesIgnoreRule(merge) {
		return nil
	}
	previous := filesByPath(local)
	if previous[repo.ignoreRulePath] == nil {
		return nil
	}
	oldRules, err := repo.cloudAssetIgnoreMatcher(local, context)
	if err != nil {
		return err
	}
	newRules, err := repo.cloudAssetIgnoreMatcher(merge.Upserts, context)
	if err != nil {
		return err
	}
	for _, file := range merge.Upserts {
		if previous[file.Path] != nil || !oldRules.MatchesPath(file.Path) || newRules.MatchesPath(file.Path) {
			continue
		}
		abs := repo.absPath(file.Path)
		info, err := os.Lstat(abs)
		if errors.Is(err, os.ErrNotExist) {
			continue
		}
		if err != nil {
			return err
		}
		if !info.Mode().IsRegular() {
			continue
		}
		if ignored, checkErr := repo.builtInIgnore(info, abs); checkErr != nil {
			return checkErr
		} else if ignored {
			continue
		}
		if err = repo.rejectWorkspaceLink(file.Path); err != nil {
			return err
		}
		if matches, matchErr := repo.matchesAssetFile(file); matchErr != nil {
			return matchErr
		} else if matches {
			continue
		}
		if err = visit(file, info); err != nil {
			return err
		}
	}
	return nil
}

// 采用云端规则和内容时先将原有本地副本存入同步历史，并在实际替换前再次验证。
func (repo *Repo) preserveReincludedFiles(local []*entity.File, merge *MergeResult, automatic bool, context map[string]interface{}) error {
	return repo.visitReincludedFiles(local, merge, context, func(incoming *entity.File, info os.FileInfo) error {
		file := entity.NewFile(incoming.Path, info.Size(), info.ModTime().UnixMilli())
		if err := repo.putFileChunks(file, stampFile(repo.absPath(file.Path), info), context, 1, 1); err != nil {
			return err
		}
		merge.reincluded = append(merge.reincluded, file)
		merge.Conflicts = append(merge.Conflicts, file)
		if automatic {
			merge.ConflictDetails = append(merge.ConflictDetails, &ConflictDetail{
				Path: file.Path, Type: ConflictTypeLocalUpsertCloudUpsert, Local: file, Cloud: incoming, Winner: ConflictSideCloud,
			})
		}
		return nil
	})
}

func (merge *MergeResult) beforeCheckout(files []*entity.File) map[string]*entity.File {
	before := filesByPath(files)
	for _, file := range merge.reincluded {
		before[file.Path] = file
	}
	return before
}
