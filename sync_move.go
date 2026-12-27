package dejavu

import (
	"path"
	"slices"
	"strings"

	"github.com/siyuan-note/dejavu/entity"
)

// 移动后的路径可能需要写入本机编辑，而非直接签出云端文件。
// 中断后仍以当时接收的云端版本为基点，不能把本机编辑误判成下一次下载应当撤销的内容。
type syncMoveTarget struct {
	cloud     *entity.File
	keepLocal bool
}

type syncMovePair struct {
	first, second *syncFileVersions
	base          *entity.File
	ambiguous     bool
}

type syncMoveFolder struct {
	to        string
	fromLocal bool
}

func movedDocumentPath(name string, folders map[string]syncMoveFolder, cloudSourceOnly bool) string {
	for parent := name; ; {
		i := strings.LastIndexByte(parent, '/')
		if i <= 0 {
			return ""
		}
		parent = parent[:i]
		if folder, ok := folders[parent]; ok {
			if cloudSourceOnly && folder.fromLocal {
				return ""
			}
			return folder.to + name[i:]
		}
	}
}

const syncDocFilenameLen = len("20260807000000-abcdefg.sy")

// 只有文档树中的规范路径可以按 ID 匹配。资源目录内的同名文件、插件及模板不参与。
func moveDocumentName(p string) string {
	if !strings.HasSuffix(p, ".sy") || len(p) < len("/20260807000000-abcdefg/")+syncDocFilenameLen || p[0] != '/' {
		return ""
	}
	for dir := range strings.SplitSeq(p[1:len(p)-3], "/") {
		if !isAssetDocumentDirectory(dir) {
			return ""
		}
	}
	return p[len(p)-syncDocFilenameLen:]
}

func syncVersionAt(versions []*syncFileVersions, p string) *syncFileVersions {
	if i, ok := slices.BinarySearchFunc(versions, p, func(v *syncFileVersions, p string) int { return strings.Compare(v.Path, p) }); ok {
		return versions[i]
	}
	return nil
}

// 上次同步可能已写入新路径，但还没清理旧路径。应用按根 ID 移除索引时，也要在同一批次
// 刷新依然存在的文档。只复查本机内容，既不改写文件，也不把本机修改记成已接收的云端版本。
func (repo *Repo) retainedSyncDocuments(merge *MergeResult, local []*entity.File) (ret []*entity.File) {
	if repo.syncConfigForDocument == nil || len(merge.Removes) == 0 {
		return
	}
	removed := map[string]bool{}
	ids := map[string]bool{}
	for _, f := range merge.Removes {
		if name := moveDocumentName(f.Path); name != "" {
			ids[name] = true
			removed[f.Path] = true
		}
	}
	if len(ids) == 0 {
		return
	}
	for _, f := range merge.Upserts {
		if name := moveDocumentName(f.Path); name != "" {
			delete(ids, name)
		}
	}
	if len(ids) == 0 {
		return
	}
	for _, f := range local {
		if len(f.Path) >= syncDocFilenameLen && ids[f.Path[len(f.Path)-syncDocFilenameLen:]] && !removed[f.Path] && moveDocumentName(f.Path) != "" {
			ret = append(ret, f)
		}
	}
	return
}

func (repo *Repo) refreshRetainedDocuments(files []*entity.File) error {
	for _, f := range files {
		if err := repo.checkoutCanceled(); err != nil {
			return err
		}
		if err := repo.checkAssetBefore(f.Path, f); err != nil {
			return err
		}
		if repo.checkoutHooks.Committed != nil {
			repo.checkoutHooks.Committed(f)
		}
	}
	return nil
}

// 为单端存在、两端都离开原位置的文档和缺失的父文档收集候选，
// 不为正常的未变更文档单独建表。清单按路径排列，子文档总是在对应父文档之后。
func locateSyncDocumentMoves(versions []*syncFileVersions, previous []*entity.File, restoring map[string]bool) (pairs, together, parents []*syncMovePair, missing map[string]*syncMovePair) {
	candidates := map[string]*syncMovePair{}
	candidate := func(name string) *syncMovePair {
		if pair := candidates[name]; pair != nil {
			return pair
		}
		pair := &syncMovePair{}
		candidates[name] = pair
		return pair
	}
	// 同一目录内只查询一次父文档。旧版逐路径合并会把新增的子文档和附件留在被移动的父文档原处。
	var lastDir string
	edited := len(restoring) != 0
	for _, v := range versions {
		if v.Local == nil && v.Cloud == nil {
			if name := moveDocumentName(v.Path); name != "" {
				candidate(name)
			}
			continue
		}
		if v.Local != nil && v.Cloud != nil {
			continue
		}
		var parent string
		edited = edited || v.LocalDelta == syncFileUpsert || v.CloudDelta == syncFileUpsert
		if name := moveDocumentName(v.Path); name != "" {
			candidate(name)
			parent = v.Path[:len(v.Path)-len(name)-1]
		} else if dir, _, ok := strings.Cut(v.Path, "/assets/"); ok {
			parent = dir
		} else {
			continue
		}
		if len(parent) < len("/20260807000000-abcdefg/20260807000000-abcdefg") || parent == lastDir {
			continue
		}
		lastDir = parent
		doc := parent + ".sy"
		name := moveDocumentName(doc)
		if name == "" {
			continue
		}
		if p := syncVersionAt(versions, doc); p != nil && (p.Local != nil || p.Cloud != nil) {
			if p.Base != nil && (p.Local == nil || p.Cloud == nil || restoring[doc]) {
				parents = append(parents, candidate(name))
			}
			continue
		}
		if missing == nil {
			missing = map[string]*syncMovePair{}
		}
		missing[doc] = candidate(name)
	}
	if !edited {
		parents = nil
	}
	if len(candidates) == 0 {
		return
	}
	match := func(p string) *syncMovePair {
		if len(p) < syncDocFilenameLen {
			return nil
		}
		pair := candidates[p[len(p)-syncDocFilenameLen:]]
		if pair == nil || moveDocumentName(p) == "" {
			return nil
		}
		return pair
	}
	for _, v := range versions {
		if v.Local == nil && v.Cloud == nil {
			continue
		}
		pair := match(v.Path)
		if pair == nil {
			continue
		}
		switch {
		case pair.first == nil:
			pair.first = v
			if v.Local != nil && v.Cloud != nil && v.Base == nil {
				together = append(together, pair)
			}
		case pair.second == nil:
			pair.second = v
			pairs = append(pairs, pair)
		default:
			pair.ambiguous = true
		}
	}
	if len(pairs) == 0 && len(together) == 0 {
		return
	}
	// 中断时可能已经写入新路径。判断移动方向仍看上次成功同步时的位置。
	for _, f := range previous {
		if pair := match(f.Path); pair != nil {
			if pair.base != nil {
				pair.ambiguous = true
			}
			pair.base = f
		}
	}
	return
}

func (pair *syncMovePair) direction(folders map[string]syncMoveFolder) (from, to *syncFileVersions) {
	a, b := pair.first, pair.second
	if a.Local != nil && a.Cloud != nil {
		return b, a
	}
	if b.Local != nil && b.Cloud != nil {
		return a, b
	}
	if a.Cloud == nil && b.Cloud == nil {
		return nil, nil
	}
	if a.Local == nil && b.Local == nil {
		// 新设备首次收到旧版产生的两条同 ID 路径。选择更新时间较晚的路径，另一个版本先归档。
		// 不通过这个分支撤销本机已经明确删除的文档。
		if pair.base != nil || syncRootDir(a.Path) != syncRootDir(b.Path) {
			return nil, nil
		}
		if a.Cloud.Updated > b.Cloud.Updated {
			return b, a
		}
		return a, b
	}
	if a.Local == nil {
		a, b = b, a
	}
	if pair.base != nil && pair.base.Path == b.Path || pair.base == nil && movedDocumentPath(b.Path, folders, true) == a.Path {
		return b, a
	}
	return a, b
}

type syncDocumentMove struct {
	from, to *syncFileVersions
	base     *entity.File
}

func (m *syncDocumentMove) record(folders map[string]syncMoveFolder) {
	folders[strings.TrimSuffix(m.from.Path, ".sy")] = syncMoveFolder{to: strings.TrimSuffix(m.to.Path, ".sy"), fromLocal: m.from.Local != nil}
}

// 一端移动父文档，另一端将文档移到它下面时，逐一选择路径可能让子项悬空，甚至让双方互为父级。
// 仅在两端选中的路径无法共存时，沿用冲突部分的云端层级。正文仍按各自的版本合并。
func alignSyncDocumentMoves(moves []syncDocumentMove, folders map[string]syncMoveFolder) {
	n := 0
	for i := range moves {
		if moves[i].to.Cloud != nil {
			n++
		}
	}
	if n == 0 || n == len(moves) {
		return
	}
	keepCloud := make([]*syncDocumentMove, 0, n)
	parents := map[string]*syncDocumentMove{}
	children := map[string][]*syncDocumentMove{}
	for i := range moves {
		m := &moves[i]
		if m.to.Cloud != nil {
			keepCloud = append(keepCloud, m)
			continue
		}
		parents[strings.TrimSuffix(m.from.Path, ".sy")] = m
		for p := path.Dir(m.to.Path); p != "/"; p = path.Dir(p) {
			children[p] = append(children[p], m)
		}
	}
	// 每个位置最多切换一次。保留的云端文档需要其父级，被替换的本机位置也不能再保留子项。
	requireCloud := func(m *syncDocumentMove) {
		if m == nil || m.to.Cloud != nil {
			return
		}
		delete(folders, strings.TrimSuffix(m.from.Path, ".sy"))
		m.from, m.to = m.to, m.from
		m.record(folders)
		keepCloud = append(keepCloud, m)
	}
	for i := 0; i < len(keepCloud); i++ {
		m := keepCloud[i]
		for p := path.Dir(m.to.Path); p != "/"; p = path.Dir(p) {
			requireCloud(parents[p])
		}
		if m.from.Local != nil {
			for _, child := range children[strings.TrimSuffix(m.from.Path, ".sy")] {
				requireCloud(child)
			}
		}
	}
}

type syncMovePlan struct {
	repo        *Repo
	versions    []*syncFileVersions
	merge       *MergeResult
	decisions   map[string]syncFileDecision
	directories map[string]bool
	blocked     func(string) bool
	allowed     map[string]bool
}

func (plan *syncMovePlan) removedOnCloud(p string) bool {
	removedLocally, whole := plan.directories[syncRootDir(p)]
	return whole && !removedLocally
}

// 一端删除父文档及其目录，另一端仍在添加或编辑子项时，逐路径合并可能留下没有父文档的子项。
// 仅对没有移动的完整子树沿用云端层级。实际移动的子项仍由移动计划合并两端正文。
func (plan *syncMovePlan) deletedTrees(parents []*syncMovePair, interrupted syncCheckoutBase) map[*syncFileVersions]bool {
	var trees map[*syncFileVersions]bool
	var scanned string
nextParent:
	for _, pair := range parents {
		parent := pair.first
		if parent == nil || pair.second != nil || scanned != "" && strings.HasPrefix(parent.Path, scanned) || plan.blocked(parent.Path) {
			continue
		}
		if _, whole := plan.directories[syncRootDir(parent.Path)]; whole {
			continue
		}
		prefix := strings.TrimSuffix(parent.Path, ".sy") + "/"
		first, _ := slices.BinarySearchFunc(plan.versions, prefix, func(v *syncFileVersions, p string) int { return strings.Compare(v.Path, p) })
		resuming := parent.Local != nil && parent.Cloud != nil
		removedLocally := parent.Local == nil || resuming
		changed := resuming
		end := first
		for ; end < len(plan.versions); end++ {
			v := plan.versions[end]
			if !strings.HasPrefix(v.Path, prefix) {
				break
			}
			if removedLocally && plan.repo.hasLocalSyncContent(v, resuming, interrupted) || !removedLocally && v.Cloud != nil || plan.blocked(v.Path) {
				continue nextParent
			}
			changed = changed || v.LocalDelta == syncFileUpsert || v.CloudDelta == syncFileUpsert
		}
		// 即使子树没有编辑，也不需要逐层重复扫描。
		scanned = prefix
		if !changed {
			continue
		}
		if trees == nil {
			trees = map[*syncFileVersions]bool{}
		}
		trees[parent] = removedLocally
		for _, v := range plan.versions[first:end] {
			trees[v] = removedLocally
		}
	}
	return trees
}

// 两端分别移动同一文档、或一端移动而另一端编辑时，逐路径合并会留下同 ID 的两篇文档。
// 排除有多处候选和不参与同步的路径。双方分别移动时沿用云端位置。
func (repo *Repo) planSyncDocumentMoves(versions []*syncFileVersions, previous []*entity.File, rules syncIgnoreRules, links syncLinkView,
	directories map[string]bool, legacy legacySyncConflicts, inherited map[string]bool, interrupted syncCheckoutBase, restoring map[string]bool, merge *MergeResult) (map[string]syncFileDecision, error) {
	if repo.syncConfigForDocument == nil {
		return nil, nil
	}
	pairs, together, parents, missing := locateSyncDocumentMoves(versions, previous, restoring)
	if len(pairs) == 0 && len(together) == 0 && len(parents) == 0 && len(missing) == 0 {
		return nil, nil
	}

	matcher := rules.selected
	if matcher == nil && !rules.applyCloud {
		matcher = repo.ignoreMatcher()
	}
	blocked := func(p string) bool {
		return links.paths[p] || legacy[p] != nil || inherited[p] || matcher != nil && matcher.MatchesPath(p)
	}
	plan := syncMovePlan{
		repo: repo, versions: versions, merge: merge, decisions: map[string]syncFileDecision{},
		directories: directories, blocked: blocked, allowed: map[string]bool{},
	}
	folders := map[string]syncMoveFolder{}
	trees := plan.deletedTrees(parents, interrupted)
	// 先处理原同步点已存在的文档。新子文档中断后可能在两端各出现一次，此时跟随父文档。
	var moves []syncDocumentMove
	for _, newDocument := range []bool{false, true} {
		for _, pair := range pairs {
			if (pair.base == nil) != newDocument {
				continue
			}
			if pair.ambiguous {
				continue
			}
			from, to := pair.direction(folders)
			if from == nil || pair.base == nil && syncRootDir(from.Path) != syncRootDir(to.Path) {
				continue
			}
			if ok, err := plan.canPair(from.Path, to.Path); err != nil {
				return nil, err
			} else if !ok {
				continue
			}
			// 本机把文档移入了云端已删除的笔记本或子树。保留云端原位置，并带回本机编辑。
			if _, removed := trees[to]; (removed || plan.removedOnCloud(to.Path)) && to.Cloud == nil && from.Cloud != nil {
				from, to = to, from
			}
			m := syncDocumentMove{from: from, to: to, base: pair.base}
			m.record(folders)
			moves = append(moves, m)
		}
	}
	alignSyncDocumentMoves(moves, folders)
	// 文档移动不改变其下附件的相对路径。双方移动时要从原位置查找共同版本，不能把单端编辑当成两份新增。
	originals := map[string]string{}
	for _, m := range moves {
		if m.base != nil && m.base.Path != m.from.Path {
			originals[strings.TrimSuffix(m.from.Path, ".sy")] = strings.TrimSuffix(m.base.Path, ".sy")
		}
		if err := plan.resolve(m.from, m.to, m.to.Path, m.base); err != nil {
			return nil, err
		}
	}
	// 有的 3.9.0 快照只有孤立的子项，旧父文档已经从两端消失。仅在同本内有唯一且将被保留的父文档时补齐路径。
	for source, pair := range missing {
		if _, whole := directories[syncRootDir(source)]; whole {
			continue
		}
		dest := pair.first
		if dest == nil || pair.second != nil || syncRootDir(source) != syncRootDir(dest.Path) || blocked(source) || blocked(dest.Path) {
			continue
		}
		// 云端已删除整棵子树，不能把旧路径的按需附件重新挂到即将删除的父文档下面。
		if localDelete, conflict := trees[dest]; conflict && !localDelete {
			continue
		}
		d := repo.decideSyncVersion(dest, legacy, inherited)
		if dest.Local == nil && d.Winner != syncFileWinnerCloud || dest.Cloud == nil && d.Winner == syncFileWinnerCloud {
			continue
		}
		folders[strings.TrimSuffix(source, ".sy")] = syncMoveFolder{to: strings.TrimSuffix(dest.Path, ".sy")}
	}
	// 两端把文档移动到同一位置时，文件名不再有分歧，仍需用移动前的正文判断哪一端有新编辑。
	for _, pair := range together {
		if pair.ambiguous || pair.second != nil || pair.base == nil || pair.base.Path == pair.first.Path {
			continue
		}
		doc := pair.first
		if ok, err := plan.canPair(pair.base.Path, doc.Path); err != nil {
			return nil, err
		} else if !ok {
			continue
		}
		originals[strings.TrimSuffix(doc.Path, ".sy")] = strings.TrimSuffix(pair.base.Path, ".sy")
		decideCommonSyncMove(doc, pair.base, plan.decisions)
	}
	if len(folders) != 0 || len(originals) != 0 {
		if err := plan.moveChildren(folders, originals, legacy, inherited); err != nil {
			return nil, err
		}
	}
	for v, removedLocally := range trees {
		if _, moved := plan.decisions[v.Path]; moved {
			continue
		}
		if removedLocally && (v.Local != nil || v.Cloud == nil) || !removedLocally && v.Local == nil {
			continue
		}
		plan.decisions[v.Path] = decideSyncDirectoryFile(v, removedLocally, repo.decideSyncVersion(v, legacy, inherited))
		if removedLocally {
			if moveDocumentName(v.Path) != "" {
				merge.restoreTree(v.Path)
			}
		} else {
			if merge.removedTreeFiles == nil {
				merge.removedTreeFiles = map[string]bool{}
			}
			merge.removedTreeFiles[v.Path] = true
		}
	}
	// 跨本移动只改变仍存在的那一端。云端已删除的整本仍按目录冲突归档，保留配置和未移动的原件。
	if len(directories) != 0 {
		for p := range plan.decisions {
			if plan.removedOnCloud(p) {
				delete(plan.decisions, p)
			}
		}
	}
	return plan.decisions, nil
}

// 加密笔记本有独立的 ID 空间。跨笔记本时由调用方核实两端配置都允许移动。
func (plan *syncMovePlan) canCross(p string) (bool, error) {
	if plan.repo.allowCrossDirectoryMove == nil {
		return false, nil
	}
	config := plan.repo.syncConfigForDocument(p)
	if ok, known := plan.allowed[config]; known {
		return ok, nil
	}
	v := syncVersionAt(plan.versions, config)
	if v == nil || plan.blocked(config) || v.Local == nil && v.Cloud == nil {
		return false, nil
	}
	// 新笔记本只在创建端有配置。旧笔记本仅在确认整本删除冲突后才可用同步基点补验缺失的一侧，
	// 不允许按忽略规则隐藏的配置、缺少配置的散落文档或独立的加密笔记本参与跨本移动。
	var previous *entity.File
	if v.Base != nil && (v.Local == nil || v.Cloud == nil) {
		if _, whole := plan.directories[syncRootDir(config)]; !whole {
			return false, nil
		}
		previous = v.Base
	}
	for _, f := range []*entity.File{v.Local, v.Cloud, previous} {
		if f == nil {
			continue
		}
		raw, err := plan.repo.openFile(f)
		if err != nil {
			return false, err
		}
		if !plan.repo.allowCrossDirectoryMove(raw) {
			plan.allowed[config] = false
			return false, nil
		}
	}
	plan.allowed[config] = true
	return true, nil
}

func (plan *syncMovePlan) canPair(source, target string) (bool, error) {
	if plan.blocked(source) || plan.blocked(target) {
		return false, nil
	}
	if syncRootDir(source) == syncRootDir(target) {
		_, whole := plan.directories[syncRootDir(source)]
		return !whole, nil
	}
	if ok, err := plan.canCross(source); err != nil || !ok {
		return false, err
	}
	return plan.canCross(target)
}

// 源路径应当消失。只有目标一侧没有改过正文时才带过去另一侧的编辑；
// 两份正文都改变时按目标位置保留现用版本，先归档另一份。
func (plan *syncMovePlan) resolve(from, to *syncFileVersions, targetPath string, base *entity.File) error {
	src := from.Local
	fromLocal := src != nil
	drop := syncFileDecision{Winner: syncFileWinnerCloud}
	if !fromLocal {
		src = from.Cloud
		drop = syncFileDecision{Winner: syncFileWinnerLocal, PublishLocal: true}
	}
	var dst, current, remote *entity.File
	if to != nil {
		current, remote = to.Local, to.Cloud
		dst = remote
		if !fromLocal && current != nil {
			dst = current
		}
	}
	plan.decisions[from.Path] = drop
	// 层级冲突时目标可能正是原同步点的路径。本机移动带来的删除不能再次删掉选定的父文档。
	if to != nil && (current == nil) != (remote == nil) {
		decision := syncFileDecision{Winner: syncFileWinnerCloud}
		if remote == nil {
			decision = syncFileDecision{Winner: syncFileWinnerLocal, PublishLocal: true}
		}
		plan.decisions[targetPath] = decision
	}
	duplicate := fromLocal && current != nil || !fromLocal && remote != nil
	if equalFileContent(src, dst) || equalFileContent(src, base) {
		// 取消忽略或旧版合并留下的重复路径没有同步基点。即便正文一致，也先归档原位置。
		if from.Base == nil && duplicate {
			drop.HistoryFile = src
			plan.decisions[from.Path] = drop
		}
		return nil
	}
	// 旧版可能把原位置的编辑和未编辑的移动副本一起上传。按需附件也可能仍有原位置的占位记录。
	// 只有目标仍是已知原文时才带入这份编辑。取消忽略后重新出现的本机副本只归档，不接管现用正文。
	canReplace := dst != nil && equalFileContent(dst, base)
	if duplicate {
		canReplace = current != nil && remote != nil && (!fromLocal || plan.repo.deferredVersion(current)) &&
			equalFileContent(current, base) && equalFileContent(remote, base)
	}
	if to != nil && !canReplace {
		drop.HistoryFile = src
		drop.ConflictType = ConflictTypeLocalUpsertCloudRemove
		if !fromLocal {
			drop.ConflictType = ConflictTypeLocalRemoveCloudUpsert
		}
		plan.decisions[from.Path] = drop
		return nil
	}
	moved := *src
	moved.Path = targetPath
	// 旧版只比较秒级时间和大小，原目标版本需要能识别这次正文更新。
	if remote != nil && equalFile(&moved, remote) {
		moved.Updated += 1000
	}
	if err := plan.repo.putRecoveredFile(&moved); err != nil {
		return err
	}
	if plan.merge.moved == nil {
		plan.merge.moved = map[string]syncMoveTarget{}
	}
	plan.merge.moved[targetPath] = syncMoveTarget{cloud: remote, keepLocal: fromLocal && !plan.repo.deferredVersion(src)}
	plan.merge.Upserts = append(plan.merge.Upserts, &moved)
	plan.decisions[targetPath] = syncFileDecision{}
	return nil
}

// 新增子文档和附件按最近的已移动祖先换算路径，避免留在空目录。
func (plan *syncMovePlan) moveChildren(folders map[string]syncMoveFolder, originals map[string]string, legacy legacySyncConflicts, inherited map[string]bool) error {
	for _, v := range plan.versions {
		if v.Local == nil && v.Cloud == nil {
			continue
		}
		if _, done := plan.decisions[v.Path]; done {
			continue
		}
		dir, _, asset := strings.Cut(v.Path, "/assets/")
		if !asset && moveDocumentName(v.Path) == "" {
			continue
		}
		base := v.Base
		if asset && base == nil {
			if prior := originals[dir]; prior != "" {
				if it := syncVersionAt(plan.versions, prior+v.Path[len(dir):]); it != nil && !plan.blocked(it.Path) {
					base = it.Base
				}
			}
		}
		both := v.Local != nil && v.Cloud != nil
		if both && base != nil && v.Base == nil && !plan.blocked(v.Path) {
			decideCommonSyncMove(v, base, plan.decisions)
		}
		target := movedDocumentPath(v.Path, folders, false)
		if target == "" || plan.blocked(v.Path) || plan.blocked(target) {
			continue
		}
		if _, used := plan.decisions[target]; used {
			continue
		}
		dst := syncVersionAt(plan.versions, target)
		var prior syncFileDecision
		if both {
			// 只移动了父文档文件，或按需下载仍有旧路径的附件记录。两端旧位置的内容先正常合并，
			// 再把选出的版本放到新位置。目标已有第三份内容且两端也在冲突时，不猜测应舍弃哪个版本。
			prior = plan.repo.decideSyncVersion(v, legacy, inherited)
			if dst != nil && prior.HistoryFile != nil {
				continue
			}
			source := *v
			if prior.Winner == syncFileWinnerCloud || plan.repo.deferredVersion(v.Local) {
				source.Local = nil
			} else {
				source.Cloud = nil
			}
			v = &source
			if dst == nil {
				base = nil
			}
		} else if dst == nil && v.Base != nil {
			// 对端移动时已删除这个子项，不能因路径变化把它重新加入新目录。
			if v.Local != nil && v.LocalDelta == syncFileUpsert {
				plan.decisions[v.Path] = syncFileDecision{Winner: syncFileWinnerCloud, HistoryFile: v.Local, ConflictType: ConflictTypeLocalUpsertCloudRemove}
			}
			continue
		}
		if base == nil && dst != nil {
			base = dst.Base
		}
		if err := plan.resolve(v, dst, target, base); err != nil {
			return err
		}
		if both {
			drop := plan.decisions[v.Path]
			if prior.HistoryFile != nil {
				drop = prior
			}
			drop.RemoveSource = true
			plan.decisions[v.Path] = drop
		}
	}
	return nil
}

func decideCommonSyncMove(v *syncFileVersions, base *entity.File, decisions map[string]syncFileDecision) {
	if equalFileContent(v.Local, v.Cloud) {
		return
	}
	if equalFileContent(v.Local, base) {
		decisions[v.Path] = syncFileDecision{Winner: syncFileWinnerCloud}
	} else if equalFileContent(v.Cloud, base) {
		decisions[v.Path] = syncFileDecision{Winner: syncFileWinnerLocal, PublishLocal: true}
	}
}
