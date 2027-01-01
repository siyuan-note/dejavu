package dejavu

import (
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strings"

	"github.com/88250/gulu"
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

// 子项先于父文档删除，配置最后删除。中断后剩余文档仍有完整的父级和笔记本配置。
func (repo *Repo) orderDirectoryRemovals(files []*entity.File) (configs []*entity.File) {
	if repo.syncDirectoryFromConfig == nil {
		return nil
	}
	others := files[:0]
	for _, file := range files {
		if repo.syncDirectoryFromConfig(file.Path) != "" {
			configs = append(configs, file)
		} else {
			others = append(others, file)
		}
	}
	if repo.syncConfigForDocument != nil {
		slices.SortFunc(others, func(a, b *entity.File) int { return strings.Compare(b.Path, a.Path) })
	}
	copy(files[len(others):], configs)
	return
}

// 自动合并和单向下载都需要为冲突保留完整目录。
func (repo *Repo) prepareDirectoryRemovals(merge *MergeResult) map[string]bool {
	configs := repo.orderDirectoryRemovals(merge.Removes)
	if len(configs) == 0 || len(merge.Conflicts) == 0 {
		return nil
	}
	changed := map[string]bool{}
	for _, file := range merge.Conflicts {
		changed[syncRootDir(file.Path)] = true
	}
	dirs := map[string]bool{}
	for _, file := range configs {
		if dir := repo.syncDirectoryFromConfig(file.Path); changed[dir] {
			dirs[dir] = true
		}
	}
	return dirs
}

// 3.9.0 可能先发布已删除笔记本内的离线编辑和附件，再清理本机目录，下一轮又发布删除。
// 仅在共享规则允许配置却缺少配置时保护这批内容，规则未共享时由删除前归档保护。
func (repo *Repo) unconfiguredSyncFiles(merge *MergeResult, cloud []*entity.File, traffic *TrafficStat, context map[string]interface{}) ([]*entity.File, error) {
	if repo.syncConfigForDocument == nil {
		return nil, nil
	}
	// 两端同时编辑时，普通冲突历史只包含未采用的版本。旧版清理还可能删除本次选中的版本。
	candidates := slices.Clip(merge.Upserts)
	for _, detail := range merge.ConflictDetails {
		if detail.Winner == ConflictSideLocal && detail.Local != nil && detail.Cloud != nil {
			candidates = append(candidates, detail.Local)
		}
	}
	missing := map[string]bool{}
	for _, file := range candidates {
		if config := repo.syncConfigForDocument(file.Path); config != "" {
			missing[config] = true
		}
	}
	for _, file := range cloud {
		if len(missing) == 0 {
			return nil, nil
		}
		delete(missing, file.Path)
	}
	if len(missing) == 0 || repo.ignoreRulePath != "" && repo.syncIgnoreFile(cloud) == nil {
		return nil, nil
	}
	matcher, err := repo.cloudAssetIgnoreMatcher(cloud, context)
	if err != nil {
		return nil, err
	}
	for config := range missing {
		if matcher.MatchesPath(config) {
			delete(missing, config)
		}
	}
	if len(missing) == 0 {
		return nil, nil
	}
	var ret, pending []*entity.File
	for _, file := range candidates {
		if missing[repo.syncConfigForDocument(file.Path)] {
			ret = append(ret, file)
			if repo.shouldDeferAsset(file) {
				pending = append(pending, file)
			}
		}
	}
	if len(pending) != 0 {
		// 这批附件可能只在云端短暂存在，且没有配置可挂载整本恢复清单。
		// 进入写保护前批量补齐缺失分块，只写历史，保留工作区原有的按需下载状态。
		ids, err := repo.localNotFoundChunks(repo.getChunks(pending))
		if err != nil {
			return nil, err
		}
		if allowed, specified := context[CtxAssetDownloadsAllowed].(bool); specified && !allowed && len(ids) > 0 {
			return nil, ErrAssetNotDownloaded
		}
		if err = repo.downloadSyncChunkIDs(ids, traffic, context, nil); err != nil {
			return nil, err
		}
	}
	return ret, nil
}

// 旧设备隐藏了共享规则和配置期间，本机配置仍随本地快照推进。不能将此期间的修改当成已共享内容覆盖。
func (repo *Repo) replacedSyncConfigs(base, local, upserts []*entity.File) []*entity.File {
	if repo.syncDirectoryFromConfig == nil || len(base) == 0 || repo.ignoreRulePath == "" {
		return nil
	}
	incoming := map[string]*entity.File{}
	for _, file := range upserts {
		if repo.syncDirectoryFromConfig(file.Path) != "" {
			incoming[file.Path] = file
		}
	}
	if len(incoming) == 0 || repo.syncIgnoreFile(base) != nil {
		return nil
	}
	var originals []*entity.File
	for _, file := range local {
		if next := incoming[file.Path]; next != nil && !equalFileContent(file, next) {
			originals = append(originals, file)
		}
	}
	return originals
}

// 3.9.0 可能先排除规则文件自身，再分次排除其他目录。另一台旧设备还可能在本机上线前重新上传空规则。
// 规则缺失或被替换时，先将无法区分忽略和删除的本机原件写入同步历史，不重复写入已归档的冲突。
func (repo *Repo) archiveUncertainSyncRemovals(base, local, cloud []*entity.File, interrupted syncCheckoutBase,
	removed map[string]*entity.File, unconfigured []*entity.File, merge *MergeResult, context map[string]interface{}) error {
	originals := repo.replacedSyncConfigs(base, local, merge.Upserts)
	archiveExtra := len(unconfigured) > 0 || len(originals) > 0 || len(merge.HistoryPaths) > 0
	if len(merge.Removes) == 0 && !archiveExtra {
		return nil
	}
	dirs := repo.prepareDirectoryRemovals(merge)
	uncertain := false
	if len(base) > 0 && repo.ignoreRulePath != "" {
		previous, current := repo.syncIgnoreFile(base), repo.syncIgnoreFile(cloud)
		uncertain = previous == nil || current == nil || previous.Updated != current.Updated || !equalFileContent(previous, current)
	}
	if (!uncertain || len(removed) > 0) && repo.onSyncDirectoryRemoved != nil && repo.syncDirectoryFromConfig != nil {
		var planned map[string]*entity.File
		for _, file := range merge.Removes {
			dir := repo.syncDirectoryFromConfig(file.Path)
			if dir == "" || dir != syncRootDir(file.Path) || dirs[dir] {
				continue
			}
			if planned == nil {
				planned = filesByPath(merge.Removes)
			}
			extra, err := repo.hasLocalDirectoryFiles(dir, planned)
			if err != nil {
				return err
			}
			if extra {
				if dirs == nil {
					dirs = map[string]bool{}
				}
				dirs[dir] = true
			}
		}
	}
	if !uncertain && len(dirs) == 0 && len(merge.removedTreeFiles) == 0 && !archiveExtra {
		return nil
	}
	archived := make(map[string]bool, len(merge.HistoryPaths))
	for _, p := range merge.HistoryPaths {
		archived[p] = true
	}
	var files, additional []*entity.File
	for _, file := range originals {
		if !archived[file.Path] {
			files = append(files, file)
		}
	}
	for _, file := range unconfigured {
		if archived[file.Path] {
			additional = append(additional, file)
		} else {
			files = append(files, file)
		}
	}
	if len(additional) > 0 {
		second := &MergeResult{Time: merge.Time}
		if _, err := repo.writeSyncHistoryFiles(second, additional, context); err != nil {
			return err
		}
		merge.AdditionalHistoryTime = second.Time
	}
	// 取消后再次编辑或新增的文件需要一份新的整目录历史。用上次实际删除的版本补齐，
	// 同名文件已经重新创建时保留当前原件，不重复归档未发生冲突的目录。
	if len(dirs) > 0 && len(removed) > 0 {
		current := filesByPath(local)
		for p, file := range removed {
			if dirs[syncRootDir(p)] && current[p] == nil && !archived[p] && !repo.deferredVersion(file) {
				files = append(files, file)
			}
		}
	}
	for _, file := range merge.Removes {
		if (uncertain || dirs[syncRootDir(file.Path)] || merge.removedTreeFiles[file.Path]) && !archived[file.Path] && !repo.deferredVersion(file) {
			files = append(files, file)
		}
	}
	if len(files) == 0 && len(archived) == 0 {
		return nil
	}
	history, err := repo.writeSyncHistoryFiles(merge, files, context)
	if err != nil {
		return err
	}
	for _, file := range files {
		archived[file.Path] = true
	}
	if err = repo.saveSyncRemovedDirs(history, local, cloud, merge, archived, interrupted, context); err != nil {
		return fmt.Errorf("%w: %w", ErrCloudGenerateConflictHistory, err)
	}
	return nil
}

// 忽略的正文和附件不在快照中。只检查即将删除配置的目录，找到首个本机文件即可停止。
func (repo *Repo) hasLocalDirectoryFiles(dir string, planned map[string]*entity.File) (found bool, err error) {
	err = filepath.WalkDir(repo.absPath(dir), func(name string, entry os.DirEntry, readErr error) error {
		if readErr != nil {
			if errors.Is(readErr, os.ErrNotExist) {
				return nil
			}
			return readErr
		}
		if entry.IsDir() {
			if err := repo.checkoutCanceled(); err != nil {
				return err
			}
			if linked, err := isWorkspaceLink(name); err != nil {
				return err
			} else if linked {
				return filepath.SkipDir
			}
			return nil
		}
		if entry.Type().IsRegular() && planned[repo.relPath(name)] == nil {
			found = true
			return filepath.SkipAll
		}
		return nil
	})
	return
}

func (repo *Repo) notifySyncRemoval(file *entity.File, archived map[string]string) {
	if repo.checkoutHooks.Removed != nil {
		repo.checkoutHooks.Removed(file)
	}
	if history := archived[file.Path]; history != "" && repo.onSyncDirectoryRemoved != nil {
		repo.onSyncDirectoryRemoved(repo.absPath(syncRootDir(file.Path)), history)
	}
}

func (repo *Repo) writeSyncHistoryFiles(merge *MergeResult, files []*entity.File, context map[string]interface{}) (string, error) {
	history, err := repo.syncHistoryDir(merge)
	if err != nil {
		return "", fmt.Errorf("%w: %w", ErrCloudGenerateConflictHistory, err)
	}
	// 这里不生成冲突文档，复用小批量刷盘，避免在临时目录再写一份笔记本。
	for i := 0; i < len(files); {
		if err = repo.checkoutCanceled(); err != nil {
			return "", err
		}
		n := syncCheckoutBatchSize(files[i:], nil)
		if err = repo.checkoutBatch(files[i:i+n], history, i+1, len(files), context); err != nil {
			return "", fmt.Errorf("%w: %w", ErrCloudGenerateConflictHistory, err)
		}
		for _, file := range files[i : i+n] {
			merge.HistoryPaths = append(merge.HistoryPaths, file.Path)
		}
		i += n
	}
	return history, nil
}

// SyncRemovedDirsFile 记录本次同步历史中可以整目录恢复的顶层目录名，仅保存在本机。
const SyncRemovedDirsFile = ".sync-removed-dirs.json"

// 归档全部成功后再登记。保留了本地修改或云端仍有文件的目录不能作为完整备份。
func (repo *Repo) saveSyncRemovedDirs(history string, local, cloud []*entity.File, merge *MergeResult, archived map[string]bool,
	interrupted syncCheckoutBase, context map[string]interface{}) error {
	removes := merge.Removes
	dirs := map[string]bool{}
	configured := map[string]string{}
	for _, file := range removes {
		if dir := syncRootDir(file.Path); dir != "" && !strings.HasPrefix(dir, ".") {
			dirs[dir] = true
			if repo.syncDirectoryFromConfig != nil && repo.syncDirectoryFromConfig(file.Path) == dir {
				configured[dir] = file.Path
			}
		}
	}
	// 整本和单篇文档的删除都可能清理绑定行和单向关联。只保存本轮即将变更的数据库，
	// 在标记完整目录前完成归档，文档冲突没有删除配置时也能按同一份历史回滚。
	if repo.syncDirectoryMetadata != nil && (len(configured) > 0 || repo.archivedSyncDocument(archived)) {
		if err := repo.archiveDirectoryMetadata(local, merge, archived, context); err != nil {
			return err
		}
	}
	if len(dirs) == 0 {
		return nil
	}
	removed := filesByPath(removes)
	deferred := map[string]map[string]*entity.File{}
	for _, file := range local {
		dir := syncRootDir(file.Path)
		if removed[file.Path] == nil {
			delete(dirs, dir)
		} else if !archived[file.Path] {
			if configured[dir] == "" || !repo.deferredVersion(file) {
				delete(dirs, dir)
				continue
			}
			if deferred[dir] == nil {
				deferred[dir] = map[string]*entity.File{}
			}
			deferred[dir][file.Path] = file
		}
	}
	for _, file := range cloud {
		delete(dirs, syncRootDir(file.Path))
	}
	// 上次删除到一半时完整备份已存在，本轮只会归档工作区中剩余的部分。
	for p, applied := range interrupted {
		if applied == nil && !archived[p] && deferred[syncRootDir(p)][p] == nil {
			delete(dirs, syncRootDir(p))
		}
	}
	if len(dirs) == 0 {
		return nil
	}
	// 未下载的附件只保存原来源和分块清单。整本恢复时按归档版本补齐，避免删除时批量下载。
	var historyAssets map[string]*entity.File
	for dir, files := range deferred {
		if dirs[dir] {
			state := &assetDownloadState{Version: 1, Scope: repo.assetDownloads.state.Scope, Deferred: files}
			if err := repo.writeAssetState(SyncHistoryAssetsPath(filepath.Join(history, dir)), state); err != nil {
				return err
			}
			if historyAssets == nil {
				historyAssets = make(map[string]*entity.File, len(files))
			}
			maps.Copy(historyAssets, files)
		}
	}
	if len(historyAssets) > 0 {
		// 仓库只登记本机产生的延期归档。清理和切换来源时不扫描工作区全部历史。
		state := &assetDownloadState{Version: 1, Scope: repo.assetDownloads.state.Scope, Deferred: historyAssets}
		if err := repo.writeAssetState(syncHistoryRefPath(repo.Path, history), state); err != nil {
			return err
		}
	}
	data, err := json.Marshal(slices.Sorted(maps.Keys(dirs)))
	if err != nil {
		return err
	}
	if err = gulu.File.WriteFileSafer(filepath.Join(history, SyncRemovedDirsFile), data, 0600); err != nil {
		return err
	}
	if repo.onSyncDirectoryRemoved != nil && len(configured) > 0 {
		merge.archivedDirs = map[string]string{}
		for dir, config := range configured {
			if dirs[dir] {
				merge.archivedDirs[config] = filepath.Join(history, dir)
			}
		}
	}
	return nil
}

func (repo *Repo) archivedSyncDocument(archived map[string]bool) bool {
	if repo.syncConfigForDocument != nil {
		for p := range archived {
			if strings.HasSuffix(p, ".sy") && repo.syncConfigForDocument(p) != "" {
				return true
			}
		}
	}
	return false
}

func (repo *Repo) archiveDirectoryMetadata(local []*entity.File, merge *MergeResult, archived map[string]bool, context map[string]interface{}) error {
	var originals []*entity.File
	for _, file := range merge.Removes {
		if !archived[file.Path] && repo.syncDirectoryMetadata(file.Path) {
			originals = append(originals, file)
		}
	}
	updates := map[string]*entity.File{}
	for _, file := range merge.Upserts {
		if !archived[file.Path] && repo.syncDirectoryMetadata(file.Path) {
			updates[file.Path] = file
		}
	}
	if len(updates) > 0 {
		for _, file := range local {
			if next := updates[file.Path]; next != nil && !equalFileContent(file, next) {
				originals = append(originals, file)
			}
		}
	}
	if len(originals) == 0 {
		return nil
	}
	_, err := repo.writeSyncHistoryFiles(merge, originals, context)
	return err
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
	decision   syncFileDecision
}

// 先按相同的三方合并策略选定规则。只读取入库的规则正文，不把设备专属过滤条件应用到其他设备。
func (repo *Repo) selectSyncIgnoreRules(versions []*syncFileVersions, links syncLinkView, conflicts legacySyncConflicts,
	inherited map[string]bool, joining bool, context map[string]interface{}) (rules syncIgnoreRules, err error) {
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
	rules.decision = repo.decideSyncVersion(v, conflicts, inherited)
	// 初次连接已有仓库时，本机自动创建的空规则不能覆盖云端规则，也不能回传给排除规则自身的旧设备。
	// 已有同步基点后，用户主动清空规则仍按普通编辑处理。
	if joining && v.Base == nil && v.Local != nil && v.Local.Size == 0 && conflicts[v.Path] == nil {
		rules.decision = syncFileDecision{Winner: syncFileWinnerCloud}
	}
	selected := v.Local
	if !equalSyncFileVersion(v.Local, v.Cloud) {
		rules.cloud = v.Cloud
		if rules.decision.Winner == syncFileWinnerCloud {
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
