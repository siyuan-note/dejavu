package dejavu

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"iter"
	"maps"
	"os"
	"path"
	"path/filepath"
	"reflect"
	"slices"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/88250/gulu"
	"github.com/restic/chunker"
	ignore "github.com/sabhiram/go-gitignore"
	"github.com/siyuan-note/dejavu/cloud"
	"github.com/siyuan-note/dejavu/entity"
	"github.com/siyuan-note/dejavu/util"
	"github.com/siyuan-note/filelock"
	"github.com/siyuan-note/logging"
)

var ErrAssetDownloadState = errors.New("invalid asset download state")
var ErrAssetNotDownloaded = errors.New("asset not downloaded")
var ErrAssetApplyPending = errors.New("asset sync recovery required")

// CtxAssetDownloadsAllowed 可由调用方显式禁止本次操作访问远端资源分块。
const CtxAssetDownloadsAllowed = "assetDownloadsAllowed"

// 状态读写使用独立锁，路径解析不等待整个仓库同步过程。
var assetStateFileMu sync.RWMutex

func readAssetStateFile(p string) ([]byte, error) {
	assetStateFileMu.RLock()
	defer assetStateFileMu.RUnlock()
	return os.ReadFile(p)
}

// AssetDownloadStateExists 在同一状态读锁下检查状态与标记，避免文件替换期间误报状态丢失。
func AssetDownloadStateExists(statePath, repoPath string) (bool, error) {
	assetStateFileMu.RLock()
	defer assetStateFileMu.RUnlock()
	_, err := os.Stat(statePath)
	if !errors.Is(err, os.ErrNotExist) {
		return err == nil, err
	}
	_, markerErr := os.Stat(filepath.Join(repoPath, "asset-downloads-v1"))
	if errors.Is(markerErr, os.ErrNotExist) {
		return false, nil
	}
	if markerErr != nil {
		return false, markerErr
	}
	return false, fmt.Errorf("%w: state missing", ErrAssetDownloadState)
}

type assetDownloads struct {
	path     string
	onDemand bool
	state    assetDownloadState
}

type assetDownloadState struct {
	Version  int                     `json:"version"`
	Scope    string                  `json:"scope"`
	Deferred map[string]*entity.File `json:"deferred"`
	Pending  *assetApply             `json:"pending,omitempty"`
	Recovery *assetRecovery          `json:"recovery,omitempty"`
}

// assetApply 在修改工作空间前保存目标和前置版本，恢复时保留额外的本地修改。
type assetApply struct {
	Source       string                    `json:"source,omitempty"`
	Index        *entity.Index             `json:"index"`
	Base         *entity.Index             `json:"base"`
	Deferred     map[string]*entity.File   `json:"deferred"`
	Upserts      []*entity.File            `json:"upserts"`
	Removes      []*entity.File            `json:"removes"`
	retained     []*entity.File            // 已在新位置的文档只刷新索引，恢复时重新从快照判断。
	Before       map[string]*entity.File   `json:"before"`
	ReplanMoves  bool                      `json:"replanMoves,omitempty"` // 新版的移动计划中断后需要补入在旧位置新增的文件，旧版计划按原流程继续执行。
	moved        map[string]syncMoveTarget // 仅首次执行时用于记录实际接收的云端版本。
	restoreTrees map[string]bool           // 整目录恢复的父项在首次落盘时写入进度。
	archivedDirs map[string]string         // 只在本轮使用，配置仍在的中断任务恢复时会重新计算整目录归档。
}

func (pending *assetApply) writesFiles() bool {
	return pending != nil && len(pending.Upserts)+len(pending.Removes) != 0
}

// IsAssetDownloadPath 仅匹配全局、笔记本和文档下的资源目录，包内资源及辅助元数据始终完整下载。
func IsAssetDownloadPath(p string) bool {
	p = "/" + strings.TrimPrefix(filepath.ToSlash(p), "/")
	if !isStoredAssetDownloadPath(p) {
		return false
	}
	parts := strings.Split(strings.TrimPrefix(p, "/"), "/")
	for _, part := range parts[:len(parts)-1] {
		if part == "assets" {
			return true
		}
		if !isAssetDocumentDirectory(part) {
			return false
		}
	}
	return false
}

func isAssetDocumentDirectory(name string) bool {
	if len(name) != 22 || name[14] != '-' {
		return false
	}
	for i, c := range name {
		if i == 14 {
			continue
		}
		if (c < '0' || c > '9') && (i < 15 || c < 'a' || c > 'z') {
			return false
		}
	}
	return true
}

// isStoredAssetDownloadPath 保留已认证的旧版延期清单读取能力，后续索引和同步会补齐不再延期的文件。
func isStoredAssetDownloadPath(p string) bool {
	p = "/" + strings.TrimPrefix(filepath.ToSlash(p), "/")
	if path.Clean(p) != p || !strings.Contains(p, "/assets/") {
		return false
	}
	name := path.Base(p)
	return name != "ocr-texts.json" && !strings.HasSuffix(strings.ToLower(name), ".sya") && !strings.HasPrefix(name, ".")
}

func sameAssetVersion(a, b *entity.File) bool {
	return reflect.DeepEqual(a, b)
}

func validAssetFile(file *entity.File) bool {
	return assetFileProblem(file) == ""
}

func assetFileProblem(file *entity.File) string {
	if file == nil {
		return "missing file"
	}
	if !strings.HasPrefix(file.Path, "/") || path.Clean(file.Path) != file.Path || strings.ContainsAny(file.Path, "\\:\x00") {
		return "invalid path"
	}
	return fileMetadataProblem(file)
}

func fileMetadataProblem(file *entity.File) string {
	if file.Size < 0 {
		return "negative size"
	}
	if len(file.ID) != 40 {
		return "invalid file ID length"
	}
	if !util.IsValidID(file.ID) {
		return "invalid file ID"
	}
	if len(file.Chunks) == 0 {
		return "missing chunks"
	}
	for _, id := range file.Chunks {
		if len(id) != 40 {
			return "invalid chunk ID length"
		}
		if !util.IsValidID(id) {
			return "invalid chunk ID"
		}
	}
	return ""
}

func invalidAssetFileError(stage string, file *entity.File) error {
	if file == nil {
		return fmt.Errorf("%w: %s: nil file entry", ErrAssetDownloadState, stage)
	}
	return fmt.Errorf("%w: %s: invalid file entry [path=%q, id=%q, size=%d, chunks=%d, reason=%s]",
		ErrAssetDownloadState, stage, file.Path, file.ID, file.Size, len(file.Chunks), assetFileProblem(file))
}

func (repo *Repo) assetStateMarker() string {
	return filepath.Join(repo.Path, "asset-downloads-v1")
}

// ConfigureAssetDownloads 绑定当前设备的持久状态；切换模式不会清除尚未下载的资源。
func (repo *Repo) ConfigureAssetDownloads(onDemand bool, statePath, scope string) error {
	lock.Lock()
	defer lock.Unlock()
	if statePath == "" || scope == "" {
		return fmt.Errorf("%w: configure: state path or source is empty", ErrAssetDownloadState)
	}
	state := assetDownloadState{Version: 1, Scope: scope, Deferred: map[string]*entity.File{}}
	data, err := readAssetStateFile(statePath)
	needsSave := errors.Is(err, os.ErrNotExist)
	if err == nil {
		if len(data) < 28 {
			return fmt.Errorf("%w: configure: truncated state [bytes=%d]", ErrAssetDownloadState, len(data))
		}
		data, err = repo.store.decodeData(data)
		if err != nil {
			return fmt.Errorf("%w: %v", ErrAssetDownloadState, err)
		}
		if err = json.Unmarshal(data, &state); err != nil {
			return fmt.Errorf("%w: configure: decode state: %v", ErrAssetDownloadState, err)
		}
		if state.Version != 1 || state.Deferred == nil {
			return fmt.Errorf("%w: configure: invalid state [version=%d, deferredMissing=%t]", ErrAssetDownloadState, state.Version, state.Deferred == nil)
		}
		if state.Scope != scope {
			if len(state.Deferred) != 0 || state.Pending != nil || state.Recovery != nil {
				return fmt.Errorf("%w: repository changed", ErrAssetDownloadState)
			}
			files, filesErr := repo.snapshotFilesForScope(state.Scope)
			if filesErr != nil {
				return filesErr
			}
			missing, missingErr := repo.localNotFoundChunks(repo.getChunks(files))
			if missingErr != nil {
				return missingErr
			}
			if len(missing) != 0 {
				return fmt.Errorf("%w: incomplete historical snapshot", ErrAssetDownloadState)
			}
			state.Scope = scope
			needsSave = true
		}
	} else if !errors.Is(err, os.ErrNotExist) {
		return err
	} else if _, markerErr := os.Stat(repo.assetStateMarker()); markerErr == nil || !errors.Is(markerErr, os.ErrNotExist) {
		return fmt.Errorf("%w: state missing", ErrAssetDownloadState)
	} else if !onDemand {
		repo.assetDownloads = nil
		return nil
	}
	for p, f := range state.Deferred {
		if !validAssetFile(f) || p != f.Path || !isStoredAssetDownloadPath(p) {
			return fmt.Errorf("configure deferred entry %q: %w", p, invalidAssetFileError("deferred path or metadata", f))
		}
		stored, getErr := repo.store.GetFile(f.ID)
		if getErr != nil || !sameAssetVersion(stored, f) {
			return fmt.Errorf("%w: resource metadata mismatch", ErrAssetDownloadState)
		}
	}
	repo.assetDownloads = &assetDownloads{path: statePath, onDemand: onDemand, state: state}
	// 打开仓库时仍验证每份延期记录，只在首次启用或来源变化时保存清单。
	if needsSave {
		if err = repo.saveAssetState(); err != nil {
			return err
		}
	}
	if marker, readErr := os.ReadFile(repo.assetStateMarker()); readErr == nil && string(marker) == "1" {
		return nil
	}
	if err = os.MkdirAll(repo.Path, 0700); err != nil {
		return err
	}
	if err = gulu.File.WriteFileSafer(repo.assetStateMarker(), []byte("1"), 0600); err != nil {
		return err
	}
	return nil
}

// ReadAssetDownloadScope 只读认证后的来源身份，供离线本地操作保持原仓库绑定。
func ReadAssetDownloadScope(statePath string, aesKey []byte) (string, error) {
	data, err := readAssetStateFile(statePath)
	if errors.Is(err, os.ErrNotExist) {
		return "", nil
	}
	if err != nil {
		return "", err
	}
	if len(data) < 28 {
		return "", ErrAssetDownloadState
	}
	store, err := NewStore("", aesKey)
	if err != nil {
		return "", err
	}
	defer store.compressDecoder.Close()
	defer store.compressEncoder.Close()
	data, err = store.decodeData(data)
	if err != nil {
		return "", fmt.Errorf("%w: %v", ErrAssetDownloadState, err)
	}
	state := &assetDownloadState{}
	if err = json.Unmarshal(data, state); err != nil || state.Version != 1 || state.Scope == "" || state.Deferred == nil {
		return "", ErrAssetDownloadState
	}
	return state.Scope, nil
}

// ReadDeferredAssets 只读认证后的资源元数据，不获取仓库锁或触发网络、恢复与文件落盘。
func ReadDeferredAssets(statePath string, aesKey []byte) ([]*entity.File, error) {
	data, err := readAssetStateFile(statePath)
	if errors.Is(err, os.ErrNotExist) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	if len(data) < 28 {
		return nil, ErrAssetDownloadState
	}
	store, err := NewStore("", aesKey)
	if err != nil {
		return nil, err
	}
	defer store.compressDecoder.Close()
	defer store.compressEncoder.Close()
	data, err = store.decodeData(data)
	if err != nil {
		return nil, fmt.Errorf("%w: %v", ErrAssetDownloadState, err)
	}
	state := &assetDownloadState{}
	if err = json.Unmarshal(data, state); err != nil || state.Version != 1 || state.Scope == "" || state.Deferred == nil {
		return nil, ErrAssetDownloadState
	}
	files := state.Deferred
	if state.Pending != nil {
		for p, f := range state.Pending.Deferred {
			files[p] = f
		}
	}
	var ret []*entity.File
	for p, f := range files {
		if !validAssetFile(f) || p != f.Path || !isStoredAssetDownloadPath(p) {
			return nil, ErrAssetDownloadState
		}
		ret = append(ret, f)
	}
	sort.Slice(ret, func(i, j int) bool { return ret[i].Path < ret[j].Path })
	return ret, nil
}

// HasIncompleteSnapshots 检查保留快照是否缺少内容，不触发网络下载。
func (repo *Repo) HasIncompleteSnapshots() (bool, error) {
	lock.Lock()
	defer lock.Unlock()
	if err := repo.checkAssetState(); err != nil {
		return false, err
	}
	if repo.assetDownloads != nil && repo.assetDownloads.state.Recovery != nil {
		return false, ErrAssetApplyPending
	}
	files, err := repo.snapshotFiles()
	if err != nil {
		return false, err
	}
	missing, err := repo.localNotFoundChunks(repo.getChunks(files))
	return len(missing) != 0, err
}

// EnsureAllSnapshotChunks 补齐所有保留快照，来源切换前必须保留这些历史版本的恢复能力。
func (repo *Repo) EnsureAllSnapshotChunks(context map[string]interface{}) error {
	lock.Lock()
	defer lock.Unlock()
	context, report := repo.assetTrafficContext(context)
	defer report()
	if err := repo.checkAssetState(); err != nil {
		return err
	}
	files, err := repo.snapshotFiles()
	if err != nil {
		return err
	}
	for _, f := range files {
		if err = repo.ensureFileChunks(f, context); err != nil {
			return err
		}
	}
	return nil
}

// ClearAssetDownloadState 仅在当前资源和保留快照均完整时清除状态，用于安全重建仓库或更换密钥。
func (repo *Repo) ClearAssetDownloadState() error {
	lock.Lock()
	defer lock.Unlock()
	if err := repo.checkAssetState(); err != nil {
		return err
	}
	if repo.assetDownloads == nil {
		return nil
	}
	if len(repo.assetDownloads.state.Deferred) != 0 {
		return ErrAssetNotDownloaded
	}
	if repo.assetDownloads.state.Recovery != nil {
		return ErrAssetApplyPending
	}
	files, err := repo.snapshotFiles()
	if err != nil {
		return err
	}
	missing, err := repo.localNotFoundChunks(repo.getChunks(files))
	if err != nil {
		return err
	}
	if len(missing) != 0 {
		return ErrAssetNotDownloaded
	}
	if err = repo.materializeHistoryAssets(); err != nil {
		return err
	}
	assetStateFileMu.Lock()
	defer assetStateFileMu.Unlock()
	if err = os.Remove(repo.assetStateMarker()); err != nil && !errors.Is(err, os.ErrNotExist) {
		return err
	}
	if err = os.Remove(repo.assetDownloads.path); err != nil && !errors.Is(err, os.ErrNotExist) {
		return err
	}
	repo.assetDownloads = nil
	return nil
}

func (repo *Repo) snapshotFiles() ([]*entity.File, error) {
	var scope string
	if repo.assetDownloads != nil {
		scope = repo.assetDownloads.state.Scope
	}
	return repo.snapshotFilesForScope(scope)
}

func (repo *Repo) snapshotFilesForScope(scope string) ([]*entity.File, error) {
	entries, err := os.ReadDir(filepath.Join(repo.Path, "indexes"))
	if err != nil && !errors.Is(err, os.ErrNotExist) {
		return nil, err
	}
	seen := map[string]bool{}
	var ret []*entity.File
	for _, entry := range entries {
		if entry.IsDir() || len(entry.Name()) != 40 {
			continue
		}
		index, getErr := repo.store.GetIndex(entry.Name())
		if getErr != nil {
			return nil, getErr
		}
		for _, id := range index.Files {
			if seen[id] {
				continue
			}
			seen[id] = true
			file, fileErr := repo.store.GetFile(id)
			if fileErr != nil {
				return nil, fileErr
			}
			ret = append(ret, file)
		}
	}
	if scope == "" {
		return ret, nil
	}
	// 清理后旧快照可能已经不存在。切换来源前还要补齐仅由本来源的同步历史引用的版本。
	err = repo.visitSyncHistoryAssets(context.Background(), false, func(_ string, state assetDownloadState) error {
		if state.Scope != scope {
			return nil
		}
		for _, file := range state.Deferred {
			// 3.9.0 的文件 ID 可以对应不同正文，按含分块的版本去重。
			id := file.ContentID()
			if !seen[id] {
				seen[id] = true
				ret = append(ret, file)
			}
		}
		return nil
	})
	return ret, err
}

func (repo *Repo) saveAssetState() error {
	return repo.writeAssetState(repo.assetDownloads.path, &repo.assetDownloads.state)
}

func (repo *Repo) writeAssetState(name string, state *assetDownloadState) error {
	assetStateFileMu.Lock()
	defer assetStateFileMu.Unlock()
	data, err := json.Marshal(state)
	if err != nil {
		return err
	}
	if data, err = repo.store.encodeData(data); err != nil {
		return err
	}
	if err = os.MkdirAll(filepath.Dir(name), 0700); err != nil {
		return err
	}
	return gulu.File.WriteFileSafer(name, data, 0600)
}

func (repo *Repo) checkAssetState() error {
	if err := repo.reloadAssetState(); err != nil {
		return err
	}
	if repo.assetDownloads != nil && repo.assetDownloads.state.Pending != nil {
		return ErrAssetApplyPending
	}
	return nil
}

func (repo *Repo) readAssetState(name string) (assetDownloadState, error) {
	var state assetDownloadState
	data, err := readAssetStateFile(name)
	if err != nil || len(data) < 28 {
		return state, fmt.Errorf("%w: state unavailable", ErrAssetDownloadState)
	}
	data, err = repo.store.decodeData(data)
	if err != nil {
		return state, fmt.Errorf("%w: %v", ErrAssetDownloadState, err)
	}
	if err = json.Unmarshal(data, &state); err != nil {
		return state, fmt.Errorf("%w: reload: decode state: %v", ErrAssetDownloadState, err)
	}
	return state, nil
}

func (repo *Repo) reloadAssetState() error {
	if repo.assetDownloads != nil {
		state, err := repo.readAssetState(repo.assetDownloads.path)
		if err != nil {
			return err
		}
		if state.Version != 1 || state.Deferred == nil || state.Scope != repo.assetDownloads.state.Scope {
			return fmt.Errorf("%w: reload: state mismatch [version=%d, deferredMissing=%t, sourceChanged=%t]",
				ErrAssetDownloadState, state.Version, state.Deferred == nil, state.Scope != repo.assetDownloads.state.Scope)
		}
		// 3.9.0 的恢复记录只有文件清单。整目录删除可能触发重新规划，清除旧计划前先补记配置的方向。
		if state.Pending != nil && state.Recovery != nil && state.Recovery.ConfigUpserts == nil {
			repo.recordIncomingConfigs(state.Recovery, state.Pending.Upserts)
		}
		repo.assetDownloads.state = state
		return nil
	}
	if _, err := os.Stat(repo.assetStateMarker()); errors.Is(err, os.ErrNotExist) {
		return nil
	}
	return fmt.Errorf("%w: configuration required", ErrAssetDownloadState)
}

// DeferredAssets 返回逻辑存在但尚未物化的资源版本。
func (repo *Repo) DeferredAssets() ([]*entity.File, error) {
	lock.Lock()
	defer lock.Unlock()
	if err := repo.checkAssetState(); err != nil {
		return nil, err
	}
	var ret []*entity.File
	if repo.assetDownloads != nil {
		for _, f := range repo.assetDownloads.state.Deferred {
			copyFile := *f
			copyFile.Chunks = append([]string{}, f.Chunks...)
			ret = append(ret, &copyFile)
		}
	}
	sort.Slice(ret, func(i, j int) bool { return ret[i].Path < ret[j].Path })
	return ret, nil
}

// EnsureFileChunks 补齐指定历史版本的分块，不覆盖工作空间。
func (repo *Repo) EnsureFileChunks(file *entity.File, context map[string]interface{}) error {
	lock.Lock()
	defer lock.Unlock()
	return repo.ensureFileChunks(file, context)
}

func (repo *Repo) ensureFileChunks(file *entity.File, context map[string]interface{}) error {
	if err := repo.fetchMissingFileChunks(file, context); err != nil {
		return err
	}
	return repo.checkFileChunkSizes(file, nil)
}

func (repo *Repo) fetchMissingFileChunks(file *entity.File, context map[string]interface{}) error {
	return repo.fetchFileChunks(file, context, nil)
}

func (repo *Repo) fetchFileChunks(file *entity.File, context map[string]interface{}, notFound map[string]bool) error {
	validated := file
	if file != nil && repo.repairWidgetPathsOnDownload && strings.Contains(file.Path, "\\") {
		target := strings.ReplaceAll(file.Path, "\\", "/")
		if isLegacyWidgetDownloadPath(file.Path, target) && validDownloadPath(target) {
			// 补齐历史分块只校验规范路径，不改写历史快照中的文件记录。
			normalized := *file
			normalized.Path = target
			validated = &normalized
		}
	}
	if !validAssetFile(validated) {
		return invalidAssetFileError("ensure chunks", file)
	}
	missing, err := repo.localNotFoundChunks(file.Chunks)
	if err != nil {
		return err
	}
	if len(missing) != 0 {
		if allowed, specified := context[CtxAssetDownloadsAllowed].(bool); specified && !allowed {
			return ErrAssetNotDownloaded
		}
		if repo.cloud == nil {
			return ErrAssetNotDownloaded
		}
		stat, downloadErr := repo.downloadChunksPut(missing, context, notFound, nil)
		traffic := &cloud.Traffic{DownloadBytes: stat.CloudBytes, APIGet: stat.CloudCount}
		if total, ok := context[assetTrafficContextKey].(*cloud.Traffic); ok {
			total.DownloadBytes += traffic.DownloadBytes
			total.APIGet += traffic.APIGet
		} else if traffic.APIGet != 0 {
			go repo.cloud.AddTraffic(traffic)
		}
		if err = downloadErr; err != nil {
			return err
		}
	}
	return nil
}

// 上传时复用本轮已核验分块的明文大小，避免重复读取和解码。
func (repo *Repo) checkFileChunkSizes(file *entity.File, verified map[string]int64) error {
	var size int64
	for _, id := range file.Chunks {
		if length, ok := verified[id]; ok {
			size += length
			continue
		}
		chunk, getErr := repo.store.GetChunk(id)
		if getErr != nil {
			return getErr
		}
		size += int64(len(chunk.Data))
	}
	if size != file.Size {
		logging.LogErrorf("resource size mismatch [path=%s, fileID=%s, updated=%d, expectedSize=%d, actualSize=%d, chunkCount=%d]",
			file.Path, file.ID, file.Updated, file.Size, size, len(file.Chunks))
		return fmt.Errorf("resource size mismatch: %s", file.Path)
	}
	return nil
}

// EnsureAsset 获取当前逻辑版本，同一路径的下载和同步由仓库锁串行处理。
func (repo *Repo) EnsureAsset(p string, context map[string]interface{}) (bool, error) {
	completed, err := repo.EnsureAssets([]string{p}, context)
	return len(completed) != 0, err
}

// EnsureAssets 按调用顺序补齐指定资源，遇错返回已完成并保存的路径。不存在或已补齐的路径会跳过。
func (repo *Repo) EnsureAssets(paths []string, context map[string]interface{}) ([]string, error) {
	lock.Lock()
	defer lock.Unlock()
	if err := repo.checkAssetState(); err != nil {
		return nil, err
	}
	return repo.ensureAssets(slices.Values(paths), nil, context)
}

// 同一批次只保存一次资源清单。中途失败也保存已完成的部分，保存失败则恢复内存记录供重试。
func (repo *Repo) ensureAssets(paths iter.Seq[string], matcher *ignore.GitIgnore, context map[string]interface{}) (completed []string, err error) {
	if repo.assetDownloads == nil || len(repo.assetDownloads.state.Deferred) == 0 {
		return nil, nil
	}
	context, report := repo.assetTrafficContext(context)
	defer report()
	deferred := repo.assetDownloads.state.Deferred
	var pending []*entity.File
	save := func() error {
		if len(pending) == 0 {
			return nil
		}
		if saveErr := repo.saveAssetState(); saveErr != nil {
			for _, file := range pending {
				deferred[file.Path] = file
			}
			return saveErr
		}
		for _, file := range pending {
			completed = append(completed, file.Path)
		}
		pending = pending[:0]
		return nil
	}
	for p := range paths {
		if !strings.HasPrefix(p, "/") || strings.Contains(p, "\\") {
			p = "/" + strings.TrimPrefix(filepath.ToSlash(p), "/")
		}
		f := deferred[p]
		if f == nil {
			continue
		}
		if f.Path != p || !isStoredAssetDownloadPath(p) {
			err = ErrAssetDownloadState
			break
		}
		if matcher != nil && !matcher.MatchesPath(p) && IsAssetDownloadPath(p) {
			continue
		}
		if err = repo.checkoutCanceled(); err != nil {
			break
		}
		var applied bool
		if applied, err = repo.materializeAsset(f, matcher != nil, context); err != nil {
			break
		}
		delete(deferred, p)
		pending = append(pending, f)
		// 交互式同步在解除写保护前必须先提交本批状态，不能把保护延长到下一次网络请求。
		if applied && repo.checkoutHooks.Applied != nil {
			if err = save(); err != nil {
				return
			}
			repo.completeCheckout()
		}
	}
	if saveErr := save(); saveErr != nil {
		err = errors.Join(err, saveErr)
	}
	return
}

func (repo *Repo) materializeAsset(f *entity.File, preserveLocal bool, context map[string]interface{}) (bool, error) {
	p := f.Path
	if err := repo.ensureFileChunks(f, context); err != nil {
		return false, err
	}
	if preserveLocal {
		if _, err := os.Stat(repo.absPath(p)); err == nil {
			return false, nil
		} else if !errors.Is(err, os.ErrNotExist) {
			return false, err
		}
	}
	if err := repo.preflightCheckout([]*entity.File{f}, nil, context); err != nil {
		return false, err
	}
	if _, err := os.Stat(repo.absPath(p)); err == nil {
		matches, matchErr := func() (bool, error) {
			abs := repo.absPath(p)
			filelock.Lock(abs)
			defer filelock.Unlock(abs)
			return repo.alignMatchingFileTime(f, false)
		}()
		if matchErr != nil {
			return false, matchErr
		}
		if !matches {
			return false, fmt.Errorf("%w: local resource changed: %s", ErrIndexFileChanged, p)
		}
		return true, nil
	} else if !errors.Is(err, os.ErrNotExist) {
		return false, err
	}
	err := repo.checkoutFile(f, repo.DataPath, 1, 1, context, nil)
	return err == nil, err
}

// EnsureAllAssets 物化当前清单中的全部资源，失败时保留尚未完成的状态。
func (repo *Repo) EnsureAllAssets(context map[string]interface{}) error {
	lock.Lock()
	defer lock.Unlock()
	if err := repo.checkAssetState(); err != nil {
		return err
	}
	return repo.ensureAllAssets(context)
}

const assetTrafficContextKey = "assetDownloadTraffic"

// assetTrafficContext 合并批量补齐的云端流量，局域网和本地缓存不计入云端流量
func (repo *Repo) assetTrafficContext(context map[string]interface{}) (map[string]interface{}, func()) {
	ret := make(map[string]interface{}, len(context)+1)
	for key, value := range context {
		ret[key] = value
	}
	traffic := &cloud.Traffic{}
	ret[assetTrafficContextKey] = traffic
	return ret, func() {
		if traffic.APIGet != 0 {
			go repo.cloud.AddTraffic(traffic)
		}
	}
}

// NeedsAssetDownloadsForIndex 检查忽略规则或资源路径范围变更是否需要从远端补齐文件，不发起网络请求。
func (repo *Repo) NeedsAssetDownloadsForIndex() (bool, error) {
	lock.Lock()
	defer lock.Unlock()
	if err := repo.checkAssetState(); err != nil {
		return false, err
	}
	if repo.assetDownloads == nil {
		return false, nil
	}
	matcher := repo.ignoreMatcher()
	for p, file := range repo.assetDownloads.state.Deferred {
		if !matcher.MatchesPath(p) && IsAssetDownloadPath(p) {
			continue
		}
		missing, err := repo.localNotFoundChunks(file.Chunks)
		if err != nil {
			return false, err
		}
		if len(missing) != 0 {
			return true, nil
		}
	}
	return false, nil
}

func (repo *Repo) ensureAllAssets(context map[string]interface{}) error {
	if repo.assetDownloads == nil {
		return nil
	}
	_, err := repo.ensureAssets(maps.Keys(repo.assetDownloads.state.Deferred), nil, context)
	return err
}

func (repo *Repo) deferredVersion(file *entity.File) bool {
	return repo.assetDownloads != nil && sameAssetVersion(repo.assetDownloads.state.Deferred[file.Path], file)
}

func (repo *Repo) usesAssetDownloads() bool {
	return repo.assetDownloads != nil && (repo.assetDownloads.onDemand || len(repo.assetDownloads.state.Deferred) != 0)
}

func (repo *Repo) shouldDeferAsset(file *entity.File) bool {
	if repo.assetDownloads == nil || !repo.assetDownloads.onDemand || !IsAssetDownloadPath(file.Path) {
		return false
	}
	_, err := os.Stat(repo.absPath(file.Path))
	return errors.Is(err, os.ErrNotExist)
}

// 为兼容旧客户端而调高发布时间或替换旧 ID 后，未下载资源也必须跟随同一内容的新版本。
// 最新快照和延期清单分别落盘，索引时再次核对以恢复中途退出或旧版本留下的时间差。
func (repo *Repo) alignDeferredVersions(files []*entity.File) error {
	if repo.assetDownloads == nil || len(repo.assetDownloads.state.Deferred) == 0 {
		return nil
	}
	state := &repo.assetDownloads.state
	var next map[string]*entity.File
	for _, file := range files {
		old := state.Deferred[file.Path]
		if old == nil || old.ID == file.ID || file.Updated < old.Updated || !equalFileContent(old, file) || file.ID != file.ContentID() {
			continue
		}
		stored, err := repo.store.readFile(file.ID)
		if err != nil {
			return err
		}
		if !sameAssetVersion(stored, file) {
			return fmt.Errorf("%w: deferred file mismatch [%s]", ErrAssetDownloadState, file.Path)
		}
		if next == nil {
			next = maps.Clone(state.Deferred)
		}
		next[file.Path] = file
	}
	if next == nil {
		return nil
	}
	previous := state.Deferred
	state.Deferred = next
	if err := repo.saveAssetState(); err != nil {
		state.Deferred = previous
		return err
	}
	return nil
}

// appendDeferredAssets 将未下载版本加入逻辑扫描，实际存在的文件继续按本地变更索引。
func (repo *Repo) appendDeferredAssets(files []*entity.File, stamps map[string]fileStamp) []*entity.File {
	if repo.assetDownloads != nil {
		for p, f := range repo.assetDownloads.state.Deferred {
			if _, onDisk := stamps[p]; !onDisk {
				files = append(files, f)
			}
		}
	}
	return files
}

// 本地导入的副本可能与未下载的逻辑版本完全相同，普通索引会沿用旧文件记录。
// 清除延期标记前需要将缺少的分块从磁盘补入仓库，仍沿用原有版本及时间。
func (repo *Repo) storeLocalAssetChunks(file *entity.File, stamp fileStamp, context map[string]interface{}) error {
	missing, err := repo.localNotFoundChunks(file.Chunks)
	if err != nil || len(missing) == 0 {
		return err
	}
	// 完整索引是派生缓存，恢复分块前需要核对实际保存的文件记录。
	stored, err := repo.store.readFile(file.ID)
	if err != nil {
		return err
	}
	if !sameAssetVersion(stored, file) {
		return ErrInconsistentIndexedFile
	}
	if !repo.deferredVersion(file) {
		matched, matchErr := repo.matchesObservedContent(file, stamp)
		if matchErr != nil {
			return matchErr
		}
		if !matched {
			return ErrMissingSnapshotChunk
		}
	}
	local := entity.NewFile(file.Path, file.Size, file.Updated)
	if err = repo.putFileChunks(local, stamp, context, 1, 1); err != nil {
		return err
	}
	if !equalFileContent(local, file) {
		return fmt.Errorf("%w: local resource changed: %s", ErrIndexFileChanged, file.Path)
	}
	repo.rememberFile(file, stamp)
	return nil
}

// 旧版索引可能已将外部复制的相同资源移出延期清单，却没有保存其分块。
// 仅在完整检查发现缺块时尝试恢复，并由调用方再次检查整个快照。
func (repo *Repo) recoverLocalAssetChunks(files []*entity.File, stamps map[string]fileStamp, context map[string]interface{}) error {
	for _, file := range files {
		if err := repo.checkoutCanceled(); err != nil {
			return err
		}
		stamp, ok := stamps[file.Path]
		if !ok || stamp.Size != file.Size || !isStoredAssetDownloadPath(file.Path) || repo.deferredVersion(file) {
			continue
		}
		if err := repo.storeLocalAssetChunks(file, stamp, context); err != nil {
			return err
		}
	}
	return nil
}

func (repo *Repo) promoteIndexedAssets(files []*entity.File, stamps map[string]fileStamp, context map[string]interface{}) error {
	if repo.assetDownloads == nil || len(repo.assetDownloads.state.Deferred) == 0 {
		return nil
	}
	removed := map[string]*entity.File{}
	for p, f := range repo.assetDownloads.state.Deferred {
		// 只提升本轮实际扫描的文件。扫描后才出现的文件留给下一轮，避免提前失去延期记录。
		if _, ok := stamps[p]; ok {
			removed[p] = f
		}
	}
	if len(removed) == 0 {
		return nil
	}
	for _, file := range files {
		if original := removed[file.Path]; original != nil && sameAssetVersion(file, original) {
			if err := repo.storeLocalAssetChunks(file, stamps[file.Path], context); err != nil {
				return err
			}
		}
	}
	for p := range removed {
		delete(repo.assetDownloads.state.Deferred, p)
	}
	if err := repo.saveAssetState(); err != nil {
		for p, f := range removed {
			repo.assetDownloads.state.Deferred[p] = f
		}
		return err
	}
	return nil
}

func (repo *Repo) downloadedCloudFiles(files []*entity.File) []*entity.File {
	if repo.assetDownloads == nil || !repo.assetDownloads.onDemand {
		return files
	}
	var ret []*entity.File
	for _, f := range files {
		if !repo.shouldDeferAsset(f) {
			ret = append(ret, f)
		}
	}
	return ret
}

// materializeIgnoredAssets 补齐被忽略或不再允许延期的文件，下载失败时保留原状态及本地修改。
func (repo *Repo) materializeIgnoredAssets(matcher *ignore.GitIgnore, context map[string]interface{}) (map[string]bool, error) {
	ignored := map[string]bool{}
	if repo.assetDownloads == nil {
		return ignored, nil
	}
	completed, err := repo.ensureAssets(maps.Keys(repo.assetDownloads.state.Deferred), matcher, context)
	if err != nil {
		return nil, err
	}
	for _, p := range completed {
		if matcher.MatchesPath(p) {
			ignored[p] = true
		}
	}
	return ignored, nil
}

func (repo *Repo) cloudAssetIgnoreMatcher(files []*entity.File, context map[string]interface{}) (*ignore.GitIgnore, error) {
	for _, file := range files {
		if file.Path != repo.ignoreRulePath {
			continue
		}
		if err := repo.ensureFileChunks(file, context); err != nil {
			return nil, err
		}
		data, err := repo.openFile(file)
		if err != nil {
			return nil, err
		}
		// 与本机快照沿用相同的去重顺序，重复规则之间可能有反向匹配。
		lines := strings.Split(strings.ReplaceAll(string(data), "\r\n", "\n"), "\n")
		return ignore.CompileIgnoreLines(gulu.Str.RemoveDuplicatedElem(lines)...), nil
	}
	return ignore.CompileIgnoreLines(), nil
}

func (repo *Repo) matchesAssetFile(expected *entity.File) (bool, error) {
	if expected == nil {
		return false, nil
	}
	return repo.matchesFileAt(repo.absPath(expected.Path), expected)
}

func (repo *Repo) matchesFileAt(absPath string, expected *entity.File) (bool, error) {
	return repo.checkFileAt(absPath, expected, &fileCheckBuffer{})
}

// 缓冲区仅供同一校验任务串行复用，结束后释放，避免每个大文件重新分配最大分块。
type fileCheckBuffer struct {
	data []byte
}

func (b *fileCheckBuffer) bytes(size int) []byte {
	if cap(b.data) < size {
		b.data = make([]byte, size)
	}
	return b.data[:size]
}

func (repo *Repo) checkFileAt(absPath string, expected *entity.File, buf *fileCheckBuffer) (bool, error) {
	f, err := os.Open(absPath)
	if errors.Is(err, os.ErrNotExist) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	defer f.Close()
	if err = repo.checkoutCanceled(); err != nil {
		return false, err
	}
	info, err := f.Stat()
	if err != nil || info.Size() != expected.Size {
		return false, err
	}
	if expected.Size < chunker.MinSize {
		// 多读一个字节，不能只用原文件长度的前缀确认内容。
		data := buf.bytes(int(expected.Size) + 1)
		n, readErr := io.ReadFull(f, data)
		if readErr != nil && readErr != io.EOF && readErr != io.ErrUnexpectedEOF {
			return false, readErr
		}
		return int64(n) == expected.Size && len(expected.Chunks) == 1 && util.Hash(data[:n]) == expected.Chunks[0], nil
	}
	reader := chunker.NewWithBoundaries(f, repo.chunkPol, chunker.MinSize, chunker.MaxSize)
	data := buf.bytes(int(min(expected.Size, chunker.MaxSize)))
	for i := 0; ; i++ {
		if err = repo.checkoutCanceled(); err != nil {
			return false, err
		}
		chunk, readErr := reader.Next(data)
		if readErr == io.EOF {
			return i == len(expected.Chunks), nil
		}
		if readErr != nil {
			return false, readErr
		}
		if i >= len(expected.Chunks) || util.Hash(chunk.Data) != expected.Chunks[i] {
			return false, nil
		}
	}
}

func (repo *Repo) finishAssetSync(merge *MergeResult, localChanged, publish bool, latest, cloudLatest *entity.Index,
	cloudFiles []*entity.File, traffic *TrafficStat, context map[string]interface{}, ignoredAssets map[string]bool,
	links syncLinkView, repairedPaths bool, base cloudSyncBase, cloudFileVersions map[string]*entity.File) error {
	files, err := repo.getFiles(latest.Files)
	if err != nil {
		return err
	}
	logical := appliedSyncFiles(files, merge)
	before := merge.beforeCheckout(files)
	for p := range ignoredAssets {
		delete(logical, p)
		localChanged = true
	}
	target := latest
	if merge.DataChanged() || len(ignoredAssets) != 0 {
		if !localChanged && len(links.paths) == 0 && !repairedPaths {
			target = cloudLatest
		} else {
			target = repo.newSyncMergeIndex(logical)
		}
	}
	if len(traffic.legacyTimes) == 0 {
		target = reuseCloudFileVersions(target, cloudLatest, cloudFileVersions)
	} else if target.ID != cloudLatest.ID {
		cloudFileVersions = nil
	}
	// 单向下载也可能只需清理旧位置。取消后新位置可能又被编辑，不能复用过期的复查记录。
	retained := repo.retainedSyncDocuments(merge, files)
	pending := &assetApply{Source: repo.syncSource, Index: target, Base: cloudLatest, archivedDirs: merge.archivedDirs,
		ReplanMoves: merge.replanMoves || len(retained) != 0, moved: merge.moved, retained: retained, restoreTrees: merge.restoreTrees,
		Deferred: map[string]*entity.File{}, Before: map[string]*entity.File{}}
	// 只对本轮接收的文件判断是否延期。其余资源沿用索引时的状态，避免把后台传输期间的删除
	// 当成未下载，或把刚出现、尚未索引的本地副本当成已下载。
	deferFile := func(f *entity.File) {
		if cloudFile := cloudFileVersions[f.ID]; cloudFile != nil {
			f = cloudFile
		}
		pending.Deferred[f.Path] = f
	}
	for p, previous := range repo.assetDownloads.state.Deferred {
		if sameAssetVersion(previous, logical[p]) {
			deferFile(previous)
		}
	}
	for _, f := range merge.Upserts {
		if logical[f.Path] != nil && !merge.moved[f.Path].keepLocal && repo.shouldDeferAsset(f) {
			deferFile(f)
		}
		if pending.Deferred[f.Path] != nil {
			continue
		}
		if err = repo.ensureFileChunks(f, context); err != nil {
			return err
		}
		pending.Upserts = append(pending.Upserts, f)
		pending.Before[f.Path] = before[f.Path]
	}
	for _, f := range merge.Removes {
		pending.Removes = append(pending.Removes, f)
		pending.Before[f.Path] = before[f.Path]
	}
	if !publish && pending.writesFiles() {
		if err = repo.checkDownloadIgnoreRule(files, links); err != nil {
			return err
		}
	}
	if err = repo.store.PutIndex(target); err != nil {
		return err
	}
	if cloudLatest.ID != "" {
		if err = repo.store.PutIndex(cloudLatest); err != nil {
			return err
		}
	}
	if err = repo.checkCloudSyncBase(base, context, "before-asset-sync-state"); err != nil {
		return err
	}
	repo.assetDownloads.state.Pending = pending
	if err = repo.saveAssetState(); err != nil {
		repo.assetDownloads.state.Pending = nil
		return err
	}
	if err = repo.applyAssetChanges(context, false); err != nil {
		return err
	}
	merge.Upserts = append(merge.Upserts, retained...)
	if publish && (cloudLatest.ID == "" || (localChanged && target.ID != cloudLatest.ID)) {
		if target, err = repo.uploadCloud(context, target, cloudLatest, cloudFiles, traffic, links); err != nil {
			return err
		}
		if err = repo.updateCloudIndexes(target, traffic, context, links, base); err != nil {
			return err
		}
	} else if err = repo.updateSyncSourceView(target, cloudLatest, links); err != nil {
		return err
	}
	if !repo.assetDownloads.onDemand {
		return repo.ensureAllAssets(context)
	}
	return nil
}

func (repo *Repo) applyAssetChanges(context map[string]interface{}, resuming bool) error {
	pending := repo.assetDownloads.state.Pending
	if pending == nil {
		return nil
	}
	if pending.Index == nil || pending.Base == nil || pending.Deferred == nil || pending.Before == nil {
		return fmt.Errorf("%w: recover apply: incomplete pending record [indexMissing=%t, baseMissing=%t, deferredMissing=%t, beforeMissing=%t]",
			ErrAssetDownloadState, pending.Index == nil, pending.Base == nil, pending.Deferred == nil, pending.Before == nil)
	}
	// 旧日志没有来源字段，沿用已认证资源范围；新日志绑定其创建时已选定的来源。
	if pending.Source != "" && pending.Source != repo.syncSource {
		return ErrSyncSourceChanged
	}
	if repo.syncSource != "" {
		if _, err := repo.readSyncSource(); err != nil && !errors.Is(err, os.ErrNotExist) {
			return err
		}
	}
	for p, f := range pending.Deferred {
		if !validAssetFile(f) || p != f.Path || !isStoredAssetDownloadPath(p) {
			return fmt.Errorf("recover apply deferred entry %q: %w", p, invalidAssetFileError("deferred path or metadata", f))
		}
	}
	for _, f := range append(append([]*entity.File{}, pending.Upserts...), pending.Removes...) {
		if !validAssetFile(f) || (pending.Before[f.Path] != nil && !validAssetFile(pending.Before[f.Path])) {
			return invalidAssetFileError("recover apply current or previous entry", f)
		}
	}
	if resuming {
		if replan, err := repo.replanSyncRemoval(pending, context); replan || err != nil {
			return err
		}
	}
	// 单向下载和旧版未完成计划中的顺序不固定。先落盘规则和笔记本配置，
	// 避免只写入部分正文便中断时，调用方按缺失配置清理或从旧历史补回错误版本。
	if repo.syncDirectoryFromConfig != nil {
		next := 0
		for i, file := range pending.Upserts {
			if file.Path == repo.ignoreRulePath || repo.syncDirectoryFromConfig(file.Path) != "" {
				pending.Upserts[i], pending.Upserts[next] = pending.Upserts[next], file
				next++
			}
		}
		if repo.syncConfigForDocument != nil {
			// 同步生成的移动目标、单向下载和旧计划都可能先列出子文档。配置就位后按路径写入，
			// 让父文档 .sy 排在同名目录 / 之前，避免中断时索引器自动补出一个空白父文档。
			slices.SortFunc(pending.Upserts[next:], func(a, b *entity.File) int { return strings.Compare(a.Path, b.Path) })
			if resuming {
				repo.orderDirectoryRemovals(pending.Removes)
			}
		}
	}
	if err := repo.preflightCheckout(pending.Upserts, pending.Removes, context); err != nil {
		return err
	}
	renames, err := repo.planCaseRenames(pending.Upserts, pending.Removes)
	if err != nil {
		return err
	}
	if err := repo.recordAssetRecovery(pending); err != nil {
		return err
	}
	if err := repo.checkoutCanceled(); err != nil {
		return err
	}
	// 纯上传及仅变更延期清单时不会写入下载临时文件，无需再次遍历整个工作区。
	if len(pending.Upserts) != 0 {
		released, cleanupErr := repo.cleanupCheckoutTemps(pending.Upserts)
		if cleanupErr != nil {
			return cleanupErr
		}
		if released > 0 && repo.checkoutHooks.Cleaned != nil {
			repo.checkoutHooks.Cleaned(released)
		}
	}
	var applied syncCheckoutBase
	if pending.writesFiles() {
		if err := repo.refreshRetainedDocuments(pending.retained); err != nil {
			return err
		}
		var finish func()
		applied, finish, err = repo.trackAssetCheckout(pending)
		if err != nil {
			return err
		}
		defer finish()
	}
	var protected *ignore.GitIgnore
	if resuming && pending.writesFiles() {
		protected, err = repo.resumedIgnoreRules(pending, applied)
		if err != nil {
			return err
		}
	}
	ignored := func(p string) bool {
		return protected != nil && p != "" && p != repo.ignoreRulePath && protected.MatchesPath(p)
	}
	var history []*entity.File
	var localChangeErr error
	appliedRenames := make(map[string]bool, len(renames.sources))
	for index, f := range pending.Upserts {
		if err := repo.checkoutCanceled(); err != nil {
			return err
		}
		prior := pending.Before[f.Path]
		source := renames.sources[f.Path]
		if ignored(f.Path) || ignored(source) {
			// 进度只说明曾经写入。中断后再编辑并忽略文件时，磁盘上可能已没有这个云端版本。
			if !repo.matchesIgnoredCopy(f) {
				history = append(history, f)
			}
			continue
		}
		if source != "" {
			prior = pending.Before[source]
		}
		matches, err := func() (bool, error) {
			abs := repo.absPath(f.Path)
			filelock.Lock(abs)
			defer filelock.Unlock(abs)
			return repo.alignMatchingFileTime(f, prior == nil || prior.Path != f.Path)
		}()
		if err != nil {
			return err
		}
		if !matches && applied[f.Path] != nil {
			// 中断后已经落盘的版本又被编辑或撤销，重试不覆盖本机操作。
			history = append(history, f)
		} else if !matches {
			if err = repo.checkAssetBefore(f.Path, prior); err == nil {
				err = repo.checkoutFile(f, repo.DataPath, index+1, len(pending.Upserts), context, prior)
			}
			if err != nil {
				if errors.Is(err, ErrIndexFileChanged) && !pending.ReplanMoves {
					// 本机在传输或暂停期间另有修改。推进同步点前保留未能写入的云端版本，
					// 否则下一轮只会看到本机一侧的变更。
					history = append(history, f)
					localChangeErr = err
					continue
				}
				return err
			}
		}
		if source != "" {
			appliedRenames[source] = true
		}
	}
	for _, f := range pending.Removes {
		if previous, done := applied[f.Path]; done && previous == nil || ignored(f.Path) {
			continue
		}
		// 正文删除期间发现新编辑时，保留排在最后的配置和待处理记录。
		// 恢复时才能按原同步点重新归档整本笔记本，避免清理残留目录时带走新编辑。
		if localChangeErr != nil && repo.syncDirectoryFromConfig != nil && repo.syncDirectoryFromConfig(f.Path) != "" {
			return localChangeErr
		}
		if err := repo.prepareCheckout(); err != nil {
			return err
		}
		if err := repo.checkoutCanceled(); err != nil {
			return err
		}
		if renames.targets[f.Path] != "" {
			if appliedRenames[f.Path] && repo.checkoutHooks.Removed != nil {
				repo.checkoutHooks.Removed(f)
			}
			continue
		}
		if err := func() error {
			abs := repo.absPath(f.Path)
			filelock.Lock(abs)
			defer filelock.Unlock(abs)
			if _, err := os.Stat(abs); errors.Is(err, os.ErrNotExist) {
				return nil
			}
			if err := repo.checkAssetBefore(f.Path, pending.Before[f.Path]); err != nil {
				return err
			}
			return os.Remove(abs)
		}(); err != nil {
			if errors.Is(err, ErrIndexFileChanged) {
				// 移动过程中旧位置出现新编辑时也要保留父文档，让重试能重新定位子文档和附件。
				if pending.ReplanMoves || repo.syncDirectoryFromConfig != nil && repo.syncDirectoryFromConfig(f.Path) != "" {
					return err
				}
				localChangeErr = err
				continue
			}
			return err
		}
		repo.notifySyncRemoval(f, pending.archivedDirs)
	}
	if err := repo.checkoutCanceled(); err != nil {
		return err
	}
	// 这批不同的云端版本只进入同步历史，避免为冲突副本重复写入大型附件。
	if len(history) > 0 {
		if resuming {
			for _, file := range history {
				if err := repo.fetchMissingFileChunks(file, context); err != nil {
					return err
				}
			}
		}
		archive := &MergeResult{Time: time.Now()}
		if _, err := repo.writeSyncHistoryFiles(archive, history, context); err != nil {
			return err
		}
		recovery := repo.assetDownloads.state.Recovery
		recovery.HistoryTimes = append(recovery.HistoryTimes, archive.Time)
	}
	if err := repo.UpdateLatest(pending.Index); err != nil {
		return err
	}
	if pending.Base.ID != "" {
		// 来源与同步基点一起完成持久化，失败时保留日志以便重试。
		if err := repo.updateLatestSyncSource(pending.Base); err != nil {
			return err
		}
	}
	previous := repo.assetDownloads.state.Deferred
	repo.assetDownloads.state.Deferred = pending.Deferred
	repo.assetDownloads.state.Pending = nil
	if err := repo.saveAssetState(); err != nil {
		repo.assetDownloads.state.Deferred = previous
		repo.assetDownloads.state.Pending = pending
		return err
	}
	if localChangeErr == nil {
		repo.completeCheckout()
	}
	return localChangeErr
}

// alignMatchingFileTime 在持有文件锁时对齐相同内容的修改时间，使磁盘文件与目标索引版本一致。
func (repo *Repo) alignMatchingFileTime(expected *entity.File, requireExactName bool) (bool, error) {
	matches, err := repo.matchesAssetFile(expected)
	if err != nil || !matches {
		return matches, err
	}
	abs := repo.absPath(expected.Path)
	// 大小写不敏感的查找可以读到旧拼写；内容相同时也需要提交新的目录条目。
	if requireExactName {
		exact, err := hasExactFileName(abs)
		if err != nil || !exact {
			return false, err
		}
	}
	updated := time.UnixMilli(expected.Updated)
	if err = os.Chtimes(abs, updated, updated); err != nil {
		return false, err
	}
	info, err := os.Stat(abs)
	if err != nil {
		return false, err
	}
	repo.rememberFile(expected, stampFile(abs, info))
	return true, nil
}

func (repo *Repo) checkAssetBefore(p string, expected *entity.File) error {
	if _, err := os.Stat(repo.absPath(p)); errors.Is(err, os.ErrNotExist) {
		if expected == nil || repo.deferredVersion(expected) {
			return nil
		}
		return fmt.Errorf("%w: file missing: %s", ErrIndexFileChanged, p)
	} else if err != nil {
		return err
	}
	matches, err := repo.matchesAssetFile(expected)
	if err != nil {
		return err
	}
	if !matches {
		// 外部编辑可能保留原来的大小和时间。既然已确认内容不同，下一轮就不能再沿用这条观察记录。
		if expected != nil {
			MarkFileChanged(repo.absPath(expected.Path))
		}
		return fmt.Errorf("%w: file changed during recovery: %s", ErrIndexFileChanged, p)
	}
	return nil
}
