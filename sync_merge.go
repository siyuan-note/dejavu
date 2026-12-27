// DejaVu - Data snapshot and sync.
// Copyright (c) 2022-present, b3log.org
//
// This program is free software: you can redistribute it and/or modify
// it under the terms of the GNU Affero General Public License as published by
// the Free Software Foundation, either version 3 of the License, or
// (at your option) any later version.
//
// This program is distributed in the hope that it will be useful,
// but WITHOUT ANY WARRANTY; without even the implied warranty of
// MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.  See the
// GNU Affero General Public License for more details.
//
// You should have received a copy of the GNU Affero General Public License
// along with this program.  If not, see <https://www.gnu.org/licenses/>.

package dejavu

import (
	"bytes"
	"encoding/json"
	"io"
	"reflect"
	"slices"
	"strings"

	"github.com/siyuan-note/dejavu/entity"
)

type ConflictType string

const (
	ConflictTypeLocalUpsertCloudUpsert ConflictType = "local-upsert-cloud-upsert"
	ConflictTypeLocalRemoveCloudUpsert ConflictType = "local-remove-cloud-upsert"
	ConflictTypeLocalUpsertCloudRemove ConflictType = "local-upsert-cloud-remove"
)

type ConflictSide string

const (
	ConflictSideLocal ConflictSide = "local"
	ConflictSideCloud ConflictSide = "cloud"
)

// ConflictDetail 描述同一路径在上次同步、本地和云端的冲突版本及最终采用的一侧。
type ConflictDetail struct {
	Path   string
	Type   ConflictType
	Base   *entity.File
	Local  *entity.File
	Cloud  *entity.File
	Winner ConflictSide
}

// CopyFile 返回需要生成冲突副本的未采用版本，返回 nil 表示只记录和提示冲突。
func (detail *ConflictDetail) CopyFile() *entity.File {
	if ConflictSideCloud == detail.Winner {
		return detail.Local
	}
	return detail.Cloud
}

type syncFileDelta uint8

const (
	syncFileUnchanged syncFileDelta = iota
	syncFileMetadataOnly
	syncFileUpsert
	syncFileRemove
)

func (delta syncFileDelta) contentChanged() bool {
	return syncFileUpsert == delta || syncFileRemove == delta
}

type syncFileVersions struct {
	Path               string
	Base, Local, Cloud *entity.File
	LocalDelta         syncFileDelta
	CloudDelta         syncFileDelta
}

type syncFileWinner uint8

const (
	syncFileWinnerNone syncFileWinner = iota
	syncFileWinnerLocal
	syncFileWinnerCloud
)

type syncFileDecision struct {
	Winner       syncFileWinner
	ConflictType ConflictType
	HistoryFile  *entity.File
	PublishLocal bool
	RemoveSource bool // 移动前的路径在两端都存在，合并选出的版本已经另存到新位置。
}

func classifySyncFileDelta(base, current *entity.File) syncFileDelta {
	if nil == base {
		if nil == current {
			return syncFileUnchanged
		}
		return syncFileUpsert
	}
	if nil == current {
		return syncFileRemove
	}
	if !equalFileContent(base, current) {
		return syncFileUpsert
	}
	if !equalFile(base, current) {
		return syncFileMetadataOnly
	}
	return syncFileUnchanged
}

func classifySyncFileVersions(baseFiles, localFiles, cloudFiles []*entity.File) []*syncFileVersions {
	// 大多数路径同时出现在三份快照中。共用一张路径表，按最大清单预分配版本记录。
	n := max(len(baseFiles), len(localFiles), len(cloudFiles))
	records := make([]syncFileVersions, n)
	byPath := make(map[string]*syncFileVersions, n)
	ret := make([]*syncFileVersions, 0, n)
	get := func(path string) *syncFileVersions {
		if v := byPath[path]; v != nil {
			return v
		}
		var v *syncFileVersions
		if len(ret) < n {
			v = &records[len(ret)]
		} else {
			v = &syncFileVersions{}
		}
		v.Path = path
		byPath[path] = v
		ret = append(ret, v)
		return v
	}
	for _, f := range baseFiles {
		get(f.Path).Base = f
	}
	for _, f := range localFiles {
		get(f.Path).Local = f
	}
	for _, f := range cloudFiles {
		get(f.Path).Cloud = f
	}
	for _, v := range ret {
		v.LocalDelta = classifySyncFileDelta(v.Base, v.Local)
		v.CloudDelta = classifySyncFileDelta(v.Base, v.Cloud)
	}
	slices.SortFunc(ret, func(a, b *syncFileVersions) int { return strings.Compare(a.Path, b.Path) })
	return ret
}

func syncRootDir(p string) string {
	dir, _, nested := strings.Cut(strings.TrimPrefix(p, "/"), "/")
	if !nested {
		return ""
	}
	return dir
}

// 3.9.0 可能只发布正文，或排除配置和正文后仍保留附件。目录内只要还有同步文件就不是整目录删除，
// 否则应用层清理无配置目录时会移走仍在同步的文件，下一轮再把这些删除传回云端。
func (repo *Repo) missingSyncConfigs(configs, files []*entity.File) map[string]bool {
	missing := map[string]bool{}
	if repo.syncDirectoryFromConfig == nil || repo.syncConfigForDocument == nil || len(configs) == 0 || len(files) == 0 {
		return missing
	}
	byDir := map[string]string{}
	for _, file := range configs {
		if dir := repo.syncDirectoryFromConfig(file.Path); dir != "" {
			byDir[dir] = file.Path
		}
	}
	for _, file := range files {
		if len(byDir) == 0 {
			break
		}
		dir := syncRootDir(file.Path)
		config := byDir[dir]
		if config == "" {
			continue
		}
		if config == file.Path {
			delete(byDir, dir)
			delete(missing, config)
		} else {
			missing[config] = true
		}
	}
	return missing
}

func (repo *Repo) retainSyncConfigs(removes, cloud []*entity.File) []*entity.File {
	if len(removes) == 0 || repo.syncDirectoryFromConfig == nil {
		return removes
	}
	keep := repo.missingSyncConfigs(removes, cloud)
	if len(keep) == 0 {
		return removes
	}
	return slices.DeleteFunc(removes, func(file *entity.File) bool { return keep[file.Path] })
}

// 配置文件和所在目录一起删除、另一端却有新内容时，逐文件合并会留下无法打开的孤立文档。
// 仅处理整目录冲突，普通文件增删和显式忽略仍按各自规则合并。
func (repo *Repo) syncDirectoryConflicts(versions []*syncFileVersions, links syncLinkView, rules syncIgnoreRules,
	interrupted syncCheckoutBase, restoring map[string]bool, legacy legacySyncConflicts, inherited map[string]bool) map[string]bool {
	if repo.syncDirectoryFromConfig == nil {
		return nil
	}
	type candidate struct {
		removedLocally, resuming, edited bool
	}
	dirs := map[string]*candidate{}
	for _, v := range versions {
		if v.Base == nil || v.Local == nil && v.Cloud == nil {
			continue
		}
		resuming := v.Local != nil && v.Cloud != nil
		if resuming && !restoring[v.Path] {
			continue
		}
		dir := repo.syncDirectoryFromConfig(v.Path)
		if dir == "" || rules.selected != nil && rules.selected.MatchesPath(v.Path) {
			continue
		}
		// 全量恢复时配置先落盘，取消后要继续补齐尚未下载的旧文档。
		dirs[dir] = &candidate{removedLocally: v.Local == nil || resuming, resuming: resuming}
	}
	if len(dirs) == 0 {
		return nil
	}
	for _, v := range versions {
		dir := syncRootDir(v.Path)
		c := dirs[dir]
		if c == nil {
			continue
		}
		if links.paths[v.Path] || c.removedLocally && repo.hasLocalSyncContent(v, c.resuming, interrupted) ||
			!c.removedLocally && v.Cloud != nil {
			delete(dirs, dir)
			continue
		}
		if c.removedLocally {
			c.edited = c.edited || v.CloudDelta == syncFileUpsert || legacy[v.Path] != nil
		} else {
			c.edited = c.edited || v.LocalDelta == syncFileUpsert || inherited[v.Path]
		}
	}
	ret := make(map[string]bool, len(dirs))
	for dir, c := range dirs {
		if c.edited || c.resuming {
			ret[dir] = c.removedLocally
		}
	}
	return ret
}

// 未下载的附件不能证明本机目录仍在。续传时已写入或新增的文件由普通合并保护。
func (repo *Repo) hasLocalSyncContent(v *syncFileVersions, resuming bool, interrupted syncCheckoutBase) bool {
	return v.Local != nil && !repo.deferredVersion(v.Local) && !(resuming && (interrupted[v.Path] != nil || v.LocalDelta == syncFileUpsert))
}

// 云端已删除时先归档本地整份目录，反向冲突则下载完整云端版本。续传不覆盖已落盘后的新编辑。
func decideSyncDirectoryFile(v *syncFileVersions, removedLocally bool, decision syncFileDecision) syncFileDecision {
	if removedLocally {
		if v.Local != nil || v.Cloud == nil {
			return decision
		}
		if v.CloudDelta == syncFileUpsert || decision.ConflictType != "" {
			return syncFileDecision{Winner: syncFileWinnerCloud, ConflictType: ConflictTypeLocalRemoveCloudUpsert}
		}
	} else if v.LocalDelta == syncFileUpsert || decision.ConflictType != "" {
		return syncFileDecision{Winner: syncFileWinnerCloud, HistoryFile: v.Local, ConflictType: ConflictTypeLocalUpsertCloudRemove}
	}
	return syncFileDecision{Winner: syncFileWinnerCloud}
}

func (repo *Repo) decideSyncVersion(v *syncFileVersions, conflicts legacySyncConflicts, inherited map[string]bool) syncFileDecision {
	if original := conflicts[v.Path]; original != nil {
		return decideLegacySyncFile(v, original)
	}
	if inherited[v.Path] {
		// 沿用云端已推进的版本，在覆盖或删除前归档本机分歧，避免把碰撞的旧 ID 再发布到云端。
		kind := ConflictTypeLocalUpsertCloudUpsert
		if v.Cloud == nil {
			kind = ConflictTypeLocalUpsertCloudRemove
		}
		return syncFileDecision{Winner: syncFileWinnerCloud, HistoryFile: v.Local, ConflictType: kind}
	}
	decision := decideSyncFile(v)
	if decision.ConflictType == ConflictTypeLocalUpsertCloudUpsert && repo.onlyLocalFoldChanged(v.Local, v.Base) {
		// 本地仅变更了折叠属性，使用云端内容进行合并。
		return syncFileDecision{Winner: syncFileWinnerCloud, HistoryFile: v.Local}
	}
	return decision
}

func decideSyncFile(versions *syncFileVersions) syncFileDecision {
	if equalFileContent(versions.Local, versions.Cloud) {
		return decideSameContentSyncFile(versions)
	}

	localContentChanged := versions.LocalDelta.contentChanged()
	cloudContentChanged := versions.CloudDelta.contentChanged()
	if !localContentChanged && !cloudContentChanged {
		return decideSameContentSyncFile(versions)
	}

	if localContentChanged && cloudContentChanged {
		return decideConflictedSyncFile(versions)
	}

	if localContentChanged {
		return syncFileDecision{Winner: syncFileWinnerLocal, PublishLocal: true}
	}

	return syncFileDecision{Winner: syncFileWinnerCloud}
}

func decideSameContentSyncFile(versions *syncFileVersions) syncFileDecision {
	if syncFileUnchanged == versions.LocalDelta && syncFileUnchanged == versions.CloudDelta {
		return syncFileDecision{}
	}
	if nil == versions.Local && nil == versions.Cloud {
		return syncFileDecision{}
	}
	if preferCloudMetadata(versions.Local, versions.Cloud) {
		return syncFileDecision{Winner: syncFileWinnerCloud}
	}
	return syncFileDecision{Winner: syncFileWinnerLocal, PublishLocal: true}
}

func decideConflictedSyncFile(versions *syncFileVersions) syncFileDecision {
	if nil == versions.Local {
		return syncFileDecision{
			Winner:       syncFileWinnerLocal,
			ConflictType: ConflictTypeLocalRemoveCloudUpsert,
			HistoryFile:  versions.Cloud,
			PublishLocal: true,
		}
	}
	if nil == versions.Cloud {
		return syncFileDecision{
			Winner:       syncFileWinnerLocal,
			ConflictType: ConflictTypeLocalUpsertCloudRemove,
			HistoryFile:  versions.Local,
			PublishLocal: true,
		}
	}
	if syncFileVersionTooOld(versions.Local, versions.Cloud) {
		return syncFileDecision{
			Winner:       syncFileWinnerCloud,
			ConflictType: ConflictTypeLocalUpsertCloudUpsert,
			HistoryFile:  versions.Local,
		}
	}
	return syncFileDecision{
		Winner:       syncFileWinnerLocal,
		ConflictType: ConflictTypeLocalUpsertCloudUpsert,
		HistoryFile:  versions.Cloud,
		PublishLocal: true,
	}
}

// resolveTmpSyncFile 避免将云端 `.tmp` 临时文件迁出到数据目录 https://github.com/siyuan-note/siyuan/issues/7087
func resolveTmpSyncFile(versions *syncFileVersions, decision syncFileDecision) syncFileDecision {
	if syncFileWinnerCloud != decision.Winner || nil == versions.Cloud || !strings.HasSuffix(versions.Path, ".tmp") {
		return decision
	}
	ret := syncFileDecision{Winner: syncFileWinnerLocal}
	if "" != decision.ConflictType {
		ret.ConflictType = decision.ConflictType
		ret.HistoryFile = versions.Cloud
		ret.PublishLocal = true
	}
	return ret
}

func syncFileVersionTooOld(candidate, other *entity.File) bool {
	return nil != candidate && nil != other && candidate.Updated < other.Updated-7*60*1000
}

func preferCloudMetadata(local, cloud *entity.File) bool {
	if nil == cloud {
		return false
	}
	if nil == local {
		return true
	}
	if cloud.Updated != local.Updated {
		return cloud.Updated > local.Updated
	}
	return cloud.ID > local.ID
}

func equalSyncFileVersion(left, right *entity.File) bool {
	if nil == left || nil == right {
		return left == right
	}
	return equalFile(left, right) && equalFileContent(left, right)
}

func conflictSide(winner syncFileWinner) ConflictSide {
	if syncFileWinnerCloud == winner {
		return ConflictSideCloud
	}
	return ConflictSideLocal
}

func filesByPath(files []*entity.File) map[string]*entity.File {
	ret := make(map[string]*entity.File, len(files))
	for _, file := range files {
		ret[file.Path] = file
	}
	return ret
}

// 仅当文档整体等价时才省略冲突副本。逐块比较纯文本会漏掉标题、块顺序、层级和行内格式。
func (repo *Repo) onlyLocalFoldChanged(local, base *entity.File) bool {
	if base == nil || !strings.HasSuffix(local.Path, ".sy") {
		return false
	}
	read := func(file *entity.File) map[string]any {
		data, err := repo.openFile(file)
		if err != nil || int64(len(data)) != file.Size {
			return nil
		}
		decoder := json.NewDecoder(bytes.NewReader(data))
		decoder.UseNumber()
		var doc map[string]any
		if decoder.Decode(&doc) != nil || doc["Type"] != "NodeDocument" {
			return nil
		}
		if _, err = decoder.Token(); err != io.EOF {
			return nil
		}
		stripSyncFoldAttributes(doc)
		return doc
	}
	current := read(local)
	return current != nil && reflect.DeepEqual(current, read(base))
}

// 保留未知字段和子节点顺序，只忽略折叠时会改写的属性。
func stripSyncFoldAttributes(node map[string]any) {
	if props, ok := node["Properties"].(map[string]any); ok {
		delete(props, "fold")
		delete(props, "heading-fold")
		delete(props, "updated")
	}
	children, _ := node["Children"].([]any)
	for _, child := range children {
		if next, ok := child.(map[string]any); ok {
			stripSyncFoldAttributes(next)
		}
	}
}
