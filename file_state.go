package dejavu

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"

	"github.com/siyuan-note/dejavu/entity"
	"github.com/siyuan-note/filelock"
	"github.com/siyuan-note/logging"
	"golang.org/x/sync/errgroup"
)

type fileStamp struct {
	Size         int64 `json:"size"`
	Modified     int64 `json:"modified"`
	writeVersion uint64
}

var fileWrites sync.Map
var fileWriteSequence atomic.Uint64

// MarkFileChanged 标记本进程已完成的文件写入，使相同大小和时间的已知修改也参与内容校验。
// 调用方应在释放写入锁之前调用；外部保留全部文件属性的修改需要通过完整校验发现。
func MarkFileChanged(path string) {
	fileWrites.Store(filepath.Clean(path), fileWriteSequence.Add(1))
}

type fileObservation struct {
	ID string `json:"id"`
	fileStamp
}

// localFileState 只记录本机已确认内容对应的文件属性，不作为可同步的文件版本。
type localFileState struct {
	Version  int                        `json:"version"`
	IndexID  string                     `json:"indexID"`
	DataPath string                     `json:"dataPath"`
	DeviceID string                     `json:"deviceID"`
	Files    map[string]fileObservation `json:"files"`
	dirty    bool
}

func stampFile(path string, info os.FileInfo) fileStamp {
	stamp := fileStamp{Size: info.Size(), Modified: info.ModTime().UnixNano()}
	if version, ok := fileWrites.Load(filepath.Clean(path)); ok {
		stamp.writeVersion = version.(uint64)
	}
	return stamp
}

func (repo *Repo) fileStatePath() string {
	return filepath.Join(repo.Path, fileStateName)
}

const fileStateName = "file-state-v1.json"

// ForgetFileObservations 在批量替换工作空间文件前清除对应的持久化校验记录，重启后也会重新校验内容。
// paths 使用数据目录下的相对路径，调用方在文件替换完成前应阻止快照和同步。
func ForgetFileObservations(repoDir string, paths []string) error {
	if len(paths) == 0 {
		return nil
	}
	lock.Lock()
	defer lock.Unlock()
	name := filepath.Join(repoDir, fileStateName)
	data, err := os.ReadFile(name)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	var state localFileState
	if json.Unmarshal(data, &state) != nil || state.Version != 1 {
		return nil
	}
	before := len(state.Files)
	changed := make(map[string]bool, len(paths))
	for _, p := range paths {
		changed[downloadPathKey("/"+filepath.ToSlash(p))] = true
	}
	// 大小写或 Unicode 形式不同的路径在部分文件系统上指向同一文件。
	for p := range state.Files {
		if changed[downloadPathKey(p)] {
			delete(state.Files, p)
		}
	}
	if len(state.Files) == before {
		return nil
	}
	data, err = json.Marshal(&state)
	if err != nil {
		return err
	}
	return writeFileState(name, data)
}

func (repo *Repo) newFileState() *localFileState {
	return &localFileState{Version: 1, DataPath: repo.DataPath, DeviceID: repo.DeviceID, Files: map[string]fileObservation{}}
}

// loadFileState 读取本机派生缓存；缓存不可用时从空记录开始，重新核对源文件内容。
func (repo *Repo) loadFileState(indexID string) error {
	state := repo.newFileState()
	data, err := os.ReadFile(repo.fileStatePath())
	if err != nil && !errors.Is(err, os.ErrNotExist) {
		logging.LogWarnf("read local file observations failed, verify file content instead: %s", err)
	}
	if err == nil {
		var saved localFileState
		if json.Unmarshal(data, &saved) == nil && saved.Version == 1 && saved.IndexID == indexID &&
			saved.DataPath == repo.DataPath && saved.DeviceID == repo.DeviceID && saved.Files != nil {
			state = &saved
		} else {
			logging.LogInfof("rebuild local file observations")
		}
	}
	// 全量同步中断后，持久化的观察记录仍属于写入前的版本。大小和修改时间都可能与新内容完全一致。
	if len(state.Files) != 0 {
		if err = repo.store.visitSyncCheckout("", func(file *entity.File, _ bool) {
			delete(state.Files, file.Path)
		}); err != nil {
			return err
		}
	}
	repo.fileStateMu.Lock()
	repo.fileState = state
	repo.fileStateMu.Unlock()
	return nil
}

func (repo *Repo) observedFile(file *entity.File, stamp fileStamp) bool {
	repo.fileStateMu.Lock()
	defer repo.fileStateMu.Unlock()
	if repo.fileState == nil {
		return false
	}
	previous, ok := repo.fileState.Files[file.Path]
	return ok && previous.ID == file.ID && previous.Size == file.Size && previous.fileStamp == stamp
}

func (repo *Repo) rememberFile(file *entity.File, stamp fileStamp) {
	repo.fileStateMu.Lock()
	defer repo.fileStateMu.Unlock()
	if repo.fileState == nil {
		repo.fileState = repo.newFileState()
	}
	observed := fileObservation{ID: file.ID, fileStamp: stamp}
	if repo.fileState.Files[file.Path] != observed {
		repo.fileState.Files[file.Path] = observed
		repo.fileState.dirty = true
	}
}

// saveFileState 只发布已验证且属于目标快照的记录；缓存读写失败不影响已认证的快照。
// 缓存未成功保存时保留写入标记，后续操作重新核对内容。
func (repo *Repo) saveFileState(index *entity.Index, files []*entity.File) error {
	repo.fileStateMu.Lock()
	defer repo.fileStateMu.Unlock()
	if repo.fileState == nil || (!repo.fileState.dirty && repo.fileState.IndexID == index.ID) {
		return nil
	}
	state := repo.newFileState()
	state.IndexID = index.ID
	for _, file := range files {
		if observation, ok := repo.fileState.Files[file.Path]; ok && observation.ID == file.ID && observation.Size == file.Size {
			state.Files[file.Path] = observation
		}
	}
	data, err := json.Marshal(state)
	if err != nil {
		return err
	}
	previous, readErr := os.ReadFile(repo.fileStatePath())
	if readErr != nil && !errors.Is(readErr, os.ErrNotExist) {
		logging.LogWarnf("read local file observations failed, skip cache update: %s", readErr)
		return nil
	}
	if !bytes.Equal(data, previous) {
		if err = writeFileState(repo.fileStatePath(), data); err != nil {
			logging.LogWarnf("save local file observations failed, verify file content next time: %s", err)
			return nil
		}
	}
	for p, observation := range state.Files {
		if observation.writeVersion != 0 {
			fileWrites.CompareAndDelete(filepath.Clean(repo.absPath(p)), observation.writeVersion)
			observation.writeVersion = 0
			state.Files[p] = observation
		}
	}
	repo.fileState = state
	return nil
}

// writeFileState 原子替换派生缓存，并在写入或重命名失败后清理本次临时文件。
func writeFileState(path string, data []byte) error {
	file, err := os.CreateTemp(filepath.Dir(path), filepath.Base(path)+".*.tmp")
	if err != nil {
		return err
	}
	defer os.Remove(file.Name())
	defer file.Close()
	if _, err = file.Write(data); err != nil {
		return err
	}
	if err = file.Sync(); err != nil {
		return err
	}
	if err = file.Close(); err != nil {
		return err
	}
	return os.Rename(file.Name(), path)
}

// matchesObservedContent 在同一文件锁内验证内容及前后属性，防止将读取期间的修改记为已确认。
func (repo *Repo) matchesObservedContent(file *entity.File, stamp fileStamp) (bool, error) {
	return repo.checkObservedContent(file, stamp, &fileCheckBuffer{})
}

func (repo *Repo) checkObservedContent(file *entity.File, stamp fileStamp, buf *fileCheckBuffer) (bool, error) {
	abs := repo.absPath(file.Path)
	filelock.Lock(abs)
	defer filelock.Unlock(abs)
	info, err := os.Stat(abs)
	if errors.Is(err, os.ErrNotExist) {
		return false, ErrIndexFileChanged
	}
	if err != nil {
		return false, err
	}
	if actual := stampFile(abs, info); actual != stamp {
		return false, indexFileStampChanged(file.Path, stamp, actual)
	}
	matched, err := repo.checkFileAt(abs, file, buf)
	if err != nil {
		return false, err
	}
	info, err = os.Stat(abs)
	if errors.Is(err, os.ErrNotExist) {
		return false, ErrIndexFileChanged
	}
	if err != nil {
		return false, err
	}
	if actual := stampFile(abs, info); actual != stamp {
		return false, indexFileStampChanged(file.Path, stamp, actual)
	}
	if matched {
		repo.rememberFile(file, stamp)
	}
	return matched, nil
}

func (repo *Repo) diffLocalFiles(files, previous []*entity.File, stamps map[string]fileStamp, fullCheck bool) (upserts, removes []*entity.File, err error) {
	byPath := filesByPath(previous)
	// 本机文件已经在扫描结果中，仅补充未落盘的逻辑资源，无需再为整个工作区建一份路径表。
	deferred := make(map[string]bool, max(0, len(files)-len(stamps)))
	changed := make([]bool, len(files))
	var pending []int
	for i, file := range files {
		if err = repo.checkoutCanceled(); err != nil {
			return
		}
		old := byPath[file.Path]
		if old == nil {
			changed[i] = true
			continue
		}
		stamp, onDisk := stamps[file.Path]
		if !onDisk {
			deferred[file.Path] = true
			changed[i] = !equalFile(file, old)
			continue
		}
		// 忽略规则决定整个快照的文件范围。外部替换可能保留原有时间及大小，必须核对规则正文。
		if !fullCheck && (file.Path != repo.ignoreRulePath || file.Size == 0) && repo.observedFile(old, stamp) {
			files[i] = old
			continue
		}
		if file.Size == old.Size {
			pending = append(pending, i)
		} else {
			changed[i] = true
		}
	}
	// 与写入分块时一样限制为四路。每个文件仍在独立的锁内校验前后属性，按扫描顺序汇总变更。
	if len(pending) > 0 {
		var next atomic.Int64
		checks, ctx := errgroup.WithContext(context.Background())
		for range min(4, len(pending)) {
			checks.Go(func() error {
				var buf fileCheckBuffer
				for ctx.Err() == nil {
					if err := repo.checkoutCanceled(); err != nil {
						return err
					}
					n := int(next.Add(1) - 1)
					if n >= len(pending) {
						break
					}
					i := pending[n]
					path := files[i].Path
					old := byPath[path]
					same, err := repo.checkObservedContent(old, stamps[path], &buf)
					if err != nil {
						return err
					}
					if same {
						files[i] = old
					} else {
						changed[i] = true
					}
				}
				return nil
			})
		}
		if err = checks.Wait(); err != nil {
			return
		}
	}
	for i, modified := range changed {
		if modified {
			upserts = append(upserts, files[i])
		}
	}
	ignoreMatcher := repo.ignoreMatcher()
	links := repo.newWorkspaceLinkProbe()
	for _, file := range previous {
		if _, onDisk := stamps[file.Path]; !onDisk && !deferred[file.Path] {
			if !ignoreMatcher.MatchesPath(file.Path) {
				if err = repo.verifySnapshotRemoval(file, links, byPath, stamps); err != nil {
					return
				}
			}
			removes = append(removes, file)
		}
	}
	return
}

// verifySnapshotRemoval 保护遍历遗漏的既有文件。大小写改名要求本轮已扫描到同一文件，且新路径此前未被跟踪。
func (repo *Repo) verifySnapshotRemoval(file *entity.File, links *workspaceLinkProbe, previous map[string]*entity.File, stamps map[string]fileStamp) error {
	if err := repo.checkoutCanceled(); err != nil {
		return err
	}
	abs := repo.absPath(file.Path)
	if linked, err := links.ancestor(abs); linked || err != nil {
		return err
	}
	info, err := os.Lstat(abs)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return fmt.Errorf("verify snapshot removal [%s]: %w", file.Path, err)
	}
	if ignored, filterErr := repo.builtInIgnore(info, abs); ignored || filterErr != nil {
		return filterErr
	}
	detail, deterministic, renamedPath := repo.snapshotScanDiagnostic(file.Path, info)
	if stamp, scanned := stamps[renamedPath]; scanned && previous[renamedPath] == nil {
		if current := stampFile(repo.absPath(renamedPath), info); current != stamp {
			return indexFileStampChanged(renamedPath, stamp, current)
		}
		return nil
	}
	return &snapshotScanOmission{path: file.Path, size: info.Size(), modified: info.ModTime().UnixNano(),
		detail: detail, retryable: !deterministic}
}

type snapshotScanOmission struct {
	path      string
	size      int64
	modified  int64
	detail    string
	retryable bool
}

func (e *snapshotScanOmission) Error() string {
	return fmt.Sprintf("%s: scan omitted existing source [%s], size [%d], modifiedNS [%d], %s",
		ErrSnapshotScanIncomplete, e.path, e.size, e.modified, e.detail)
}

func (e *snapshotScanOmission) Is(target error) bool {
	return target == ErrSnapshotScanIncomplete || (target == ErrIndexFileChanged && e.retryable)
}

func stopSnapshotScanRetry(err error, previous **snapshotScanOmission) bool {
	var omission *snapshotScanOmission
	if !errors.As(err, &omission) {
		*previous = nil
		return false
	}
	if last := *previous; last != nil && last.path == omission.path && last.size == omission.size &&
		last.modified == omission.modified && last.detail == omission.detail {
		// 相同遗漏连续出现时停止全量扫描，保留现有快照供诊断和恢复。
		omission.retryable = false
	}
	*previous = omission
	return !omission.retryable
}

func indexFileStampChanged(path string, before, after fileStamp) error {
	return fmt.Errorf("%w: [%s], size [%d -> %d], modifiedNS [%d -> %d], writeVersion [%d -> %d]",
		ErrIndexFileChanged, path, before.Size, after.Size, before.Modified, after.Modified, before.writeVersion, after.writeVersion)
}

func (repo *Repo) diffCheckoutFiles(target, files []*entity.File, stamps map[string]fileStamp) (upserts, removes []*entity.File, err error) {
	byPath := filesByPath(files)
	desired := filesByPath(target)
	for _, file := range target {
		if err = repo.checkoutCanceled(); err != nil {
			return
		}
		if current := byPath[file.Path]; current != nil && equalFile(file, current) {
			var same bool
			if same, err = repo.matchesObservedContent(file, stamps[file.Path]); err != nil {
				return
			}
			if same {
				continue
			}
		}
		upserts = append(upserts, file)
	}
	for _, file := range files {
		if desired[file.Path] == nil {
			removes = append(removes, file)
		}
	}
	return
}
