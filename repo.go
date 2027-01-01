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
	stdcontext "context"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"maps"
	"math"
	"os"
	"path"
	"path/filepath"
	"regexp"
	"slices"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/88250/gulu"
	"github.com/88250/lute/ast"
	"github.com/88250/lute/html"
	jsoniter "github.com/json-iterator/go"
	"github.com/panjf2000/ants/v2"
	"github.com/restic/chunker"
	ignore "github.com/sabhiram/go-gitignore"
	"github.com/siyuan-note/dejavu/cloud"
	"github.com/siyuan-note/dejavu/entity"
	"github.com/siyuan-note/dejavu/util"
	"github.com/siyuan-note/eventbus"
	"github.com/siyuan-note/filelock"
	"github.com/siyuan-note/logging"
	"golang.org/x/sync/errgroup"
)

// Repo 描述了逮虾户数据仓库。
type Repo struct {
	DataPath         string   // 数据文件夹的绝对路径，如：F:\\SiYuan\\data\\
	Path             string   // 仓库的绝对路径，如：F:\\SiYuan\\repo\\
	HistoryPath      string   // 数据历史文件夹的绝对路径，如：F:\\SiYuan\\history\\
	TempPath         string   // 临时文件夹的绝对路径，如：F:\\SiYuan\\temp\\
	DeviceID         string   // 设备 ID
	DeviceName       string   // 设备名称
	DeviceOS         string   // 操作系统
	IgnoreLines      []string // 忽略配置文件内容行，是用 .gitignore 语法
	ignoreRulePath   string
	ignoreCache      atomic.Pointer[compiledIgnoreRules]
	pathFilter       func(os.FileInfo, string) (bool, error)
	onCloudIndexList func(error)
	checkoutHooks    CheckoutHooks
	syncSource       string
	verifiedSyncHead string
	fileStateMu      sync.Mutex
	fileState        *localFileState

	syncDirectoryFromConfig        func(string) string
	syncConfigForDocument          func(string) string
	allowCrossDirectoryMove        func([]byte) bool
	syncDirectoryMetadata          func(string) bool
	onSyncDirectoryRemoved         func(string, string)
	repairWidgetPathsOnDownload    bool
	preferCanonicalPathsOnDownload bool

	store      *Store      // 仓库的存储
	chunkPol   chunker.Pol // 文件分块多项式值
	cloud      cloud.Cloud // 云端存储服务
	cloudLease *cloudSyncLease

	chunkSource    ChunkSource     // 同步时可选的只读分块来源
	assetDownloads *assetDownloads // 当前设备的资源下载状态
}

// SetChunkSource 设置同步时可选的只读分块来源。
func (repo *Repo) SetChunkSource(source ChunkSource) {
	repo.chunkSource = source
}

// NewRepo 创建一个新的仓库。
func NewRepo(dataPath, repoPath, historyPath, tempPath, deviceID, deviceName, deviceOS string, aesKey []byte, ignoreLines []string, cloud cloud.Cloud) (ret *Repo, err error) {
	if nil != cloud {
		cloud.GetConf().RepoPath = repoPath
	}
	ret = &Repo{
		DataPath:    filepath.Clean(dataPath),
		Path:        filepath.Clean(repoPath),
		HistoryPath: filepath.Clean(historyPath),
		TempPath:    filepath.Clean(tempPath),
		DeviceID:    deviceID,
		DeviceName:  deviceName,
		DeviceOS:    deviceOS,
		cloud:       cloud,
		chunkPol:    chunker.Pol(0x3DA3358B4DC173), // 固定分块多项式值
	}
	if !strings.HasSuffix(ret.DataPath, string(os.PathSeparator)) {
		ret.DataPath += string(os.PathSeparator)
	}
	if !strings.HasSuffix(ret.Path, string(os.PathSeparator)) {
		ret.Path += string(os.PathSeparator)
	}
	if !strings.HasSuffix(ret.HistoryPath, string(os.PathSeparator)) {
		ret.HistoryPath += string(os.PathSeparator)
	}
	ignoreLines = gulu.Str.RemoveDuplicatedElem(ignoreLines)
	ret.IgnoreLines = ignoreLines
	ret.ignoreRulePath = "/.siyuan/syncignore"
	ret.store, err = NewStore(ret.Path, aesKey)
	return
}

var (
	ErrRepoFatal  = errors.New("repo fatal error")
	ErrEmptyIndex = errors.New("empty index")
	// ErrIndexFileChanged indicates that the file has changed during the index process.
	// Improve data snapshot and sync robustness https://github.com/siyuan-note/siyuan/issues/9941
	ErrIndexFileChanged       = errors.New("file changed")
	ErrSnapshotScanIncomplete = errors.New("snapshot scan incomplete")
)

var lock = sync.Mutex{} // 仓库锁，Checkout、Index 和 Sync 等不能同时执行

func (repo *Repo) CountIndexes() (ret int, err error) {
	dir := filepath.Join(repo.Path, "indexes")
	files, err := os.ReadDir(dir)
	if nil != err {
		logging.LogErrorf("read dir [%s] failed: %s", dir, err)
		return
	}

	for _, file := range files {
		if file.IsDir() {
			continue
		}

		id := file.Name()
		if 40 == len(id) {
			ret++
		}
	}
	return
}

// Reset 重置仓库，清空所有数据。
func (repo *Repo) Reset() (err error) {
	lock.Lock()
	defer lock.Unlock()
	if err = repo.checkAssetState(); err != nil {
		return
	}
	if repo.assetDownloads != nil && len(repo.assetDownloads.state.Deferred) != 0 {
		return ErrAssetNotDownloaded
	}
	if err = repo.materializeHistoryAssets(); err != nil {
		return err
	}
	if err = os.RemoveAll(repo.Path); nil != err {
		return
	}
	if err = os.MkdirAll(repo.Path, 0755); nil != err {
		return
	}
	return
}

// Purge 清理所有未引用数据，retentionIndexIDs 为保留的索引 ID 列表，如果不传入的话则清理所有未引用数据。
func (repo *Repo) Purge(ctx stdcontext.Context, retentionIndexIDs ...string) (ret *entity.PurgeStat, err error) {
	return repo.purge(ctx, retentionIndexIDs, nil)
}

func (repo *Repo) purge(ctx stdcontext.Context, retentionIndexIDs []string, policy *indexRetention) (ret *entity.PurgeStat, err error) {
	lock.Lock()
	defer lock.Unlock()
	if err = repo.checkAssetState(); err != nil {
		return
	}
	return repo.store.purge(ctx, retentionIndexIDs, policy, repo.deferredVersion, repo.retainSyncHistoryChunks)
}

var cloudProbeObject = regexp.MustCompile(`^\.s/siyuan-probe-[a-zA-Z0-9]{16}-probe$`)

// PurgeCloud 清理云端所有未引用数据。
// Support manual purge of unreferenced data snapshots in the S3/WebDAV cloud storage https://github.com/siyuan-note/siyuan/issues/10081
func (repo *Repo) PurgeCloud() (ret *entity.PurgeStat, err error) {
	lock.Lock()
	defer lock.Unlock()

	lockCtx := map[string]interface{}{eventbus.CtxPushMsg: eventbus.CtxPushMsgToNone}
	err = repo.tryLockCloud("", lockCtx)
	if nil != err {
		return
	}
	defer repo.unlockCloud(lockCtx)

	start := time.Now()
	logging.LogInfof("purging cloud...")
	context := map[string]interface{}{eventbus.CtxPushMsg: eventbus.CtxPushMsgToStatusBarAndProgress}
	eventbus.Publish(eventbus.EvtCloudPurgeListObjects, context)
	objInfos, listErr := repo.cloud.ListObjects("objects/")
	if nil != listErr {
		logging.LogErrorf("list objects failed: %s", listErr)
		err = listErr
		return
	}

	eventbus.Publish(eventbus.EvtCloudPurgeListIndexes, context)
	indexIDs, listErr := repo.cloud.ListObjects("indexes/")
	if nil != listErr {
		logging.LogErrorf("list indexes failed: %s", listErr)
		err = listErr
		return
	}

	// .s 是 S3 配置探针的专用前缀，独立于快照引用和十六进制对象。
	var unreferencedObjPaths []string
	var probeSize int64
	listedObjects := objInfos
	for key, info := range listedObjects {
		if cloudProbeObject.MatchString(key) && info != nil {
			if len(unreferencedObjPaths) == 0 {
				// 保存清理前的完整列表，只有存在探针对象时才需要独立副本。
				objInfos = maps.Clone(listedObjects)
			}
			unreferencedObjPaths = append(unreferencedObjPaths, "objects/"+key)
			probeSize += info.Size
			delete(objInfos, key)
		}
	}
	if len(indexIDs) == 0 || len(objInfos) == 0 {
		if len(unreferencedObjPaths) > 0 {
			if err := repo.removeCloudObjects(unreferencedObjPaths); err != nil {
				return nil, err
			}
			return &entity.PurgeStat{Objects: len(unreferencedObjPaths), Size: probeSize}, nil
		}
		logging.LogInfof("skip purge cloud")
		return &entity.PurgeStat{}, nil
	}

	// 只有完整、规范的对象叶节点才能进入删除计划。
	objIDs := make(map[string]bool, len(objInfos))
	for key, info := range objInfos {
		id := strings.ReplaceAll(key, "/", "")
		object, err := objectKey(id)
		if err != nil || object != "objects/"+key || info == nil {
			return nil, fmt.Errorf("%w: invalid cloud object key %q", cloud.ErrCloudCheckFailed, key)
		}
		objIDs[id] = true
	}
	for id := range indexIDs {
		if !util.IsValidID(id) {
			return nil, fmt.Errorf("%w: invalid cloud index key %q", cloud.ErrCloudCheckFailed, id)
		}
	}

	eventbus.Publish(eventbus.EvtCloudPurgeListRefs, context)
	refs, err := repo.cloudPurgeRefs(false)
	if err != nil {
		return nil, err
	}
	if len(refs) == 0 {
		return nil, fmt.Errorf("%w: no cloud snapshot references", cloud.ErrCloudCheckFailed)
	}
	refIndexIDs := make(map[string]bool, len(refs))
	for _, id := range refs {
		if indexIDs[id] == nil {
			return nil, fmt.Errorf("%w: missing referenced cloud index %s", cloud.ErrCloudCheckFailed, id)
		}
		refIndexIDs[id] = true
	}

	unreferencedIndexIDs := map[string]bool{}
	for indexID := range indexIDs {
		if !refIndexIDs[indexID] {
			unreferencedIndexIDs[indexID] = true
		}
	}

	if _, hasLatest := refs["latest"]; !hasLatest && len(unreferencedIndexIDs) != 0 {
		return nil, fmt.Errorf("%w: cloud latest missing with unreferenced snapshots", cloud.ErrCloudCheckFailed)
	}
	eventbus.Publish(eventbus.EvtCloudPurgeDownloadIndexes, context)
	indexDigests := map[string]string{}
	referencedChecks := map[string]bool{}
	referencedFileIDs := map[string]bool{}
	var protectedIndexes []*entity.Index
	referencedObjIDs := map[string]bool{}
	ids := slices.Sorted(maps.Keys(refIndexIDs))
	indexesStart := time.Now()
	retained := make([]*entity.Index, len(ids))
	var indexBytes atomic.Int64
	if err = cloud.ReadMetadataBatch(repo.cloud, len(ids), func(i int) error {
		if err := repo.checkoutCanceled(); err != nil {
			return err
		}
		id := ids[i]
		n, index, err := repo.readPurgeIndex(id, indexIDs[id], context)
		if err != nil {
			return fmt.Errorf("read purge index %s: %w", id, err)
		}
		retained[i] = index
		indexBytes.Add(n)
		return nil
	}); err != nil {
		return nil, err
	}
	logging.LogInfof("cloud purge indexes [gets=%d, downloaded=%d, cost=%s]", len(ids), indexBytes.Load(), time.Since(indexesStart))
	for i, index := range retained {
		refID := ids[i]
		indexDigests[refID] = purgeIndexDigest(index)
		if len(index.Files) == 0 || index.Count != len(index.Files) {
			return nil, fmt.Errorf("%w: incomplete cloud index %s", cloud.ErrCloudCheckFailed, refID)
		}
		if index.CheckIndexID != "" {
			referencedChecks[index.CheckIndexID] = true
		}
		verify := len(index.FileVersionsMAC) != 0
		if verify {
			protectedIndexes = append(protectedIndexes, index)
		}
		seen := make(map[string]bool, len(index.Files))
		for _, fileID := range index.Files {
			if seen[fileID] {
				return nil, fmt.Errorf("%w: duplicate cloud file %s", cloud.ErrCloudCheckFailed, fileID)
			}
			seen[fileID] = true
			if !objIDs[fileID] {
				return nil, fmt.Errorf("%w: missing cloud file %s", cloud.ErrCloudCheckFailed, fileID)
			}
			referencedObjIDs[fileID] = true
			referencedFileIDs[fileID] = referencedFileIDs[fileID] || verify
		}
	}

	// 部分云端仍保留校验索引，已引用快照的校验记录随快照保留。
	checkIndexIDs, err := repo.cloud.ListObjects("check/indexes/")
	if err != nil {
		return nil, err
	}
	var unreferencedCheckIndexPaths []string
	for checkIndexID := range checkIndexIDs {
		if !util.IsValidID(checkIndexID) {
			return nil, fmt.Errorf("%w: invalid cloud check index %q", cloud.ErrCloudCheckFailed, checkIndexID)
		}
		if referencedChecks[checkIndexID] {
			continue
		}
		checkIndexPath := path.Join("check", "indexes", checkIndexID)
		unreferencedCheckIndexPaths = append(unreferencedCheckIndexPaths, checkIndexPath)
	}

	if err = repo.checkoutCanceled(); err != nil {
		return nil, err
	}
	cacheKey := repo.purgeCacheKey()
	saved := repo.readPurgeCache(cacheKey)
	_, hasLatest := refs["latest"]
	if saved.Summary != "" && len(unreferencedIndexIDs)+len(unreferencedCheckIndexPaths)+len(unreferencedObjPaths) == 0 &&
		saved.Summary == purgeSummary(refs, indexDigests, objInfos) {
		pending, _, readErr := repo.readPurgeIndexesV2(refIndexIDs, indexIDs, hasLatest)
		if readErr != nil {
			return nil, readErr
		}
		if pending == nil {
			if err = repo.checkPurgeRefs(refs, false); err != nil {
				return nil, err
			}
			return &entity.PurgeStat{}, nil
		}
	}

	filesStart := time.Now()
	next := purgeCache{Files: make(map[string]purgeFile)}
	legacyFiles := make(map[string][]string)
	s3, _ := repo.cloud.(*cloud.S3)
	var versions map[string]string
	if s3 != nil && len(unreferencedObjPaths) == 0 && saved.hasVersions() {
		// 不具备版本列举权限或历史过多时，仍然可以全量回读文件。
		versions, listErr = s3.PurgeObjectVersions(objInfos)
		if listErr != nil {
			if errors.Is(listErr, cloud.ErrCloudCheckFailed) {
				return nil, listErr
			}
			versions = nil
		}
	}
	// 旧文件 ID 可能在不同设备上对应不同分块；保留集合只采用云端文件记录。
	eventbus.Publish(eventbus.EvtCloudPurgeDownloadFiles, context)
	purgeContext := stdcontext.Background()
	if repo.checkoutHooks.Context != nil {
		purgeContext = repo.checkoutHooks.Context
	}
	group, groupCtx := errgroup.WithContext(purgeContext)
	group.SetLimit(max(1, repo.cloud.GetConcurrentReqs()))
	var retainedMu sync.Mutex
	var fileGets int
	var fileBytes int64
	for fileID, needProof := range referencedFileIDs {
		if groupCtx.Err() != nil {
			break
		}
		group.Go(func() error {
			if err := groupCtx.Err(); err != nil {
				return err
			}
			key := fileID[:2] + "/" + fileID[2:]
			file, err := repo.purgeFileChunks(fileID, len(referencedFileIDs), objInfos[key], versions[key], saved.Files[fileID], needProof, lockCtx)
			if err != nil {
				return err
			}
			for _, id := range file.Chunks {
				if !objIDs[id] {
					return fmt.Errorf("%w: missing cloud chunk %s", cloud.ErrCloudCheckFailed, id)
				}
			}
			retainedMu.Lock()
			if file.downloaded > 0 {
				fileGets++
				fileBytes += file.downloaded
			}
			if file.Version != "" || file.Checksum || needProof {
				next.Files[fileID] = file
			}
			if file.recheck {
				legacyFiles[fileID] = file.Chunks
			}
			for _, id := range file.Chunks {
				referencedObjIDs[id] = true
			}
			retainedMu.Unlock()
			return nil
		})
	}
	if err = group.Wait(); err != nil {
		return nil, err
	}
	if err = purgeContext.Err(); err != nil {
		return nil, err
	}

	logging.LogInfof("cloud purge files [gets=%d, reused=%d, downloaded=%d, cost=%s]", fileGets, len(referencedFileIDs)-fileGets, fileBytes, time.Since(filesStart))
	// 文件并发读取，按各快照原有顺序校验。没有可靠版本号或密文摘要的记录仅在本次清理中使用。
	for _, index := range protectedIndexes {
		digest := repo.store.newFileVersionsDigest(index.ID)
		if digest.mac != nil {
			for _, id := range index.Files {
				f := next.Files[id]
				digest.add(&entity.File{ID: id, Path: f.Path, Size: f.Size, Updated: f.Updated, Chunks: f.Chunks})
			}
		}
		if err = digest.check(index); err != nil {
			return nil, err
		}
	}
	if len(protectedIndexes) > 0 {
		maps.DeleteFunc(next.Files, func(_ string, file purgeFile) bool { return file.Version == "" && !file.Checksum })
	}

	ret = &entity.PurgeStat{Indexes: len(unreferencedIndexIDs), Size: probeSize}
	for key, info := range objInfos {
		if !referencedObjIDs[key[:2]+key[3:]] {
			unreferencedObjPaths = append(unreferencedObjPaths, "objects/"+key)
			ret.Size += info.Size
		}
	}
	ret.Objects = len(unreferencedObjPaths)

	if versions != nil {
		current, listErr := s3.PurgeObjectVersions(objInfos)
		if listErr != nil {
			return nil, listErr
		}
		if !maps.Equal(versions, current) {
			return nil, ErrCloudSyncChanged
		}
	}
	// 清理索引列表
	eventbus.Publish(eventbus.EvtCloudPurgeRemoveIndexesV2, context)
	indexes, historyVersion, err := repo.readPurgeIndexesV2(refIndexIDs, indexIDs, hasLatest)
	if err != nil {
		return nil, err
	}
	// 只在需要写入或删除时重新核对保留集合和待删对象。版本列表已逐项核对过对象时，不再重复列举。
	commit := indexes != nil || len(unreferencedIndexIDs)+len(unreferencedCheckIndexPaths)+len(unreferencedObjPaths) > 0
	if len(unreferencedObjPaths) != 0 && versions == nil {
		if err = repo.checkPurgeListing("objects/", listedObjects); err != nil {
			return nil, err
		}
	}
	if len(unreferencedObjPaths) != 0 && len(legacyFiles) != 0 {
		if err = repo.checkPurgeLegacyFiles(legacyFiles, lockCtx); err != nil {
			return nil, err
		}
	}
	if len(unreferencedIndexIDs) != 0 {
		if err = repo.checkPurgeListing("indexes/", indexIDs); err != nil {
			return nil, err
		}
	}
	if len(unreferencedCheckIndexPaths) != 0 {
		if err = repo.checkPurgeListing("check/indexes/", checkIndexIDs); err != nil {
			return nil, err
		}
	}
	if err = repo.checkPurgeRefs(refs, commit); err != nil {
		return nil, err
	}
	if commit {
		// 两个目录也可能同时漏项。只用同一同步来源此前核实过的云端标签名补查，不依据缓存决定保留或删除。
		var unlisted []string
		for _, name := range saved.Tags {
			if refs[name] == "" && strings.HasPrefix(name, "tags/") && fs.ValidPath(name) && !strings.Contains(name, "\\") {
				unlisted = append(unlisted, "refs/"+name)
			}
		}
		if err = repo.checkUnlistedPurgeObjects(unlisted); err != nil {
			return nil, err
		}
		if err = repo.checkPurgeIndexes(indexDigests, indexIDs, lockCtx); err != nil {
			return nil, err
		}
		if indexes == nil {
			if err = repo.checkCloudHistory(historyVersion, &TrafficStat{}); err != nil {
				return nil, err
			}
		} else {
			err = repo.writeCloudHistory(indexes, historyVersion, &TrafficStat{})
		}
	}
	if nil != err {
		logging.LogErrorf("purge indexes-v2.json failed: %s", err)
		return
	}

	eventbus.Publish(eventbus.EvtCloudPurgeRemoveIndexes, context)
	err = repo.removeCloudObjects(unreferencedCheckIndexPaths)
	if nil != err {
		logging.LogErrorf("remove unreferenced check indexes failed: %s", err)
		return
	}

	// 删除索引
	var unreferencedIndexPaths []string
	for unreferencedID := range unreferencedIndexIDs {
		indexPath := path.Join("indexes", unreferencedID)
		unreferencedIndexPaths = append(unreferencedIndexPaths, indexPath)
	}

	eventbus.Publish(eventbus.EvtCloudPurgeRemoveIndexes, context)
	err = repo.removeCloudObjects(unreferencedIndexPaths)
	if nil != err {
		logging.LogErrorf("remove unreferenced indexes failed: %s", err)
		return
	}

	// 删除对象
	eventbus.Publish(eventbus.EvtCloudPurgeRemoveObjects, context)
	err = repo.removeCloudObjects(unreferencedObjPaths)
	if nil != err {
		logging.LogErrorf("remove unreferenced objects failed: %s", err)
		return
	}

	if len(cacheKey) > 0 {
		for _, key := range unreferencedObjPaths {
			delete(objInfos, strings.TrimPrefix(key, "objects/"))
		}
		for name := range refs {
			if strings.HasPrefix(name, "tags/") {
				next.Tags = append(next.Tags, name)
			}
		}
		// 本轮无需改写云端时没有补查目录中消失的标签，下次删除前仍需核对。
		if !commit {
			for _, name := range saved.Tags {
				if refs[name] == "" {
					next.Tags = append(next.Tags, name)
				}
			}
		}
		next.Summary = purgeSummary(refs, indexDigests, objInfos)
		repo.writePurgeCache(cacheKey, next)
	}
	logging.LogInfof("purged cloud, [%d] indexes, [%d] objects, [%d] bytes, cost=%s", ret.Indexes, ret.Objects, ret.Size, time.Since(start))
	return
}

func (repo *Repo) cloudPurgeRefs(checkTags bool) (map[string]string, error) {
	refs, err := repo.cloud.ListObjects("refs/")
	if err != nil {
		return nil, err
	}
	if checkTags {
		// 两次列举父目录都可能遗漏整个标签目录。清理前单独核对备份标签，不能把仍被引用的快照当作孤立快照。
		tags := map[string]*entity.ObjectInfo{}
		for name, info := range refs {
			if tag, ok := strings.CutPrefix(name, "tags/"); ok {
				tags[tag] = info
			}
		}
		if err := repo.checkPurgeListing("refs/tags/", tags); err != nil {
			return nil, err
		}
	}
	names := slices.Sorted(maps.Keys(refs))
	ids := make([]string, len(names))
	err = cloud.ReadMetadataBatch(repo.cloud, len(names), func(i int) error {
		if err := repo.checkoutCanceled(); err != nil {
			return err
		}
		name := names[i]
		if refs[name] == nil || !fs.ValidPath(name) || name == "." || strings.Contains(name, "\\") {
			return fmt.Errorf("%w: invalid cloud ref %q", cloud.ErrCloudCheckFailed, name)
		}
		data, readErr := repo.readPurgeMetadata(path.Join("refs", name), refs[name])
		if readErr != nil {
			return readErr
		}
		ids[i] = strings.TrimSpace(string(data))
		if !util.IsValidID(ids[i]) {
			return fmt.Errorf("%w: invalid cloud ref %q", cloud.ErrCloudCheckFailed, name)
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	result := make(map[string]string, len(names))
	for i, name := range names {
		result[name] = ids[i]
	}
	return result, nil
}

// 同一份缓存可能连续两次返回旧内容。清理所用的引用和索引还要与目录列出的版本核对。
func (repo *Repo) readPurgeMetadata(key string, listed *entity.ObjectInfo) ([]byte, error) {
	reader, ok := repo.cloud.(conditionalCloudReader)
	if !ok || listed == nil || listed.ETag == "" || strings.HasPrefix(listed.ETag, "W/") {
		return repo.cloud.DownloadObject(key)
	}
	var data []byte
	var tag string
	var unchanged bool
	var err error
	if dav, ok := repo.cloud.(*cloud.WebDAV); ok {
		// 清理已经取得目录版本，只接受 GET 自身的版本，不能用前后两次 PROPFIND 替代。
		data, tag, err = dav.DownloadFileRecord(key)
	} else {
		data, tag, unchanged, err = reader.DownloadObjectIfChanged(key, "")
	}
	if err != nil {
		return nil, err
	}
	if unchanged || tag == "" || strings.HasPrefix(tag, "W/") || repo.cloudVersionMismatch(listed.ETag, tag) {
		return nil, ErrCloudSyncChanged
	}
	return data, nil
}

func (repo *Repo) readPurgeIndex(id string, listed *entity.ObjectInfo, ctx map[string]interface{}) (int64, *entity.Index, error) {
	return repo.readCloudIndex(id, ctx, func(key string) ([]byte, error) {
		return repo.readPurgeMetadata(key, listed)
	})
}

func (repo *Repo) checkPurgeRefs(refs map[string]string, checkTags bool) error {
	currentRefs, err := repo.cloudPurgeRefs(checkTags)
	if err != nil {
		return err
	}
	if !maps.Equal(refs, currentRefs) {
		return ErrCloudSyncChanged
	}
	if err = repo.checkoutCanceled(); err != nil {
		return err
	}
	return repo.checkCloudLease("before-purge-commit")
}

func (repo *Repo) checkPurgeListing(prefix string, listed map[string]*entity.ObjectInfo) error {
	if err := repo.checkoutCanceled(); err != nil {
		return err
	}
	current, err := repo.cloud.ListObjects(prefix)
	if err != nil {
		return err
	}
	if !maps.EqualFunc(current, listed, func(a, b *entity.ObjectInfo) bool {
		return a != nil && b != nil && a.Size == b.Size && a.ETag == b.ETag && a.LastModified.Equal(b.LastModified)
	}) {
		return ErrCloudSyncChanged
	}
	return nil
}

// 引用本身未变时，旧客户端仍可能用不同的文件清单覆盖同 ID 的索引。
func (repo *Repo) checkPurgeIndexes(digests map[string]string, listed map[string]*entity.ObjectInfo, ctx map[string]interface{}) error {
	ids := slices.Sorted(maps.Keys(digests))
	return cloud.ReadMetadataBatch(repo.cloud, len(ids), func(i int) error {
		if err := repo.checkoutCanceled(); err != nil {
			return err
		}
		id := ids[i]
		_, index, err := repo.readPurgeIndex(id, listed[id], ctx)
		if err != nil {
			return err
		}
		if purgeIndexDigest(index) != digests[id] {
			return ErrCloudSyncChanged
		}
		return nil
	})
}

func (repo *Repo) readPurgeIndexesV2(refIndexIDs map[string]bool, listed map[string]*entity.ObjectInfo, hasLatest bool) (indexes *cloud.Indexes, version cloudHistoryVersion, err error) {
	data, version, err := repo.readCloudHistory()
	if nil != err {
		if !errors.Is(err, cloud.ErrCloudObjectNotFound) {
			return
		}
		err = nil
		return
	}

	data, err = util.DecodeCloudMetadata(data)
	if nil != err {
		return
	}

	indexes, err = cloud.DecodeIndexes(data)
	if err != nil {
		return nil, cloudHistoryVersion{}, err
	}
	if !hasLatest && len(indexes.Indexes) != 0 {
		return nil, cloudHistoryVersion{}, cloud.ErrCloudCheckFailed
	}
	tmp := make([]*cloud.Index, 0, len(indexes.Indexes))
	var unlisted []string
	for _, index := range indexes.Indexes {
		if refIndexIDs[index.ID] {
			tmp = append(tmp, index)
		} else if listed[index.ID] == nil {
			unlisted = append(unlisted, "indexes/"+index.ID)
		}
	}
	if err = repo.checkUnlistedPurgeObjects(unlisted); err != nil {
		return nil, cloudHistoryVersion{}, err
	}
	if len(tmp) == len(indexes.Indexes) {
		return nil, version, nil
	}
	indexes.Indexes = tmp
	return indexes, version, nil
}

// 旧清单或缓存里可能保留已删除的条目。直接读取仍存在的条目说明目录不完整，不能继续删除它所引用的对象。
func (repo *Repo) checkUnlistedPurgeObjects(keys []string) error {
	return cloud.ReadMetadataBatch(repo.cloud, len(keys), func(i int) error {
		if err := repo.checkoutCanceled(); err != nil {
			return err
		}
		_, err := repo.cloud.DownloadObject(keys[i])
		if errors.Is(err, cloud.ErrCloudObjectNotFound) {
			return nil
		}
		if err != nil {
			return err
		}
		return ErrCloudSyncChanged
	})
}

// GetIndex 从仓库根据 id 获取索引。
func (repo *Repo) GetIndex(id string) (index *entity.Index, err error) {
	lock.Lock()
	defer lock.Unlock()
	return repo.store.GetIndex(id)
}

// PutIndex 将索引 index 写入仓库。
func (repo *Repo) PutIndex(index *entity.Index) (err error) {
	lock.Lock()
	defer lock.Unlock()
	return repo.store.PutIndex(index)
}

var workspaceDataDirs = []string{"assets", "emojis", "snippets", "storage", "templates", "widgets", "plugins", "public", "snippets"}
var removeEmptyDirExcludes = append(workspaceDataDirs, ".git")

// Checkout 将仓库中的数据迁出到 repo 数据文件夹下。context 参数用于发布事件时传递调用上下文。
func (repo *Repo) Checkout(id string, context map[string]interface{}) (upserts, removes []*entity.File, err error) {
	lock.Lock()
	defer lock.Unlock()
	stage, mayHaveApplied := "asset state", false
	defer func() {
		if err != nil {
			err = &CheckoutError{Stage: stage, MayHaveApplied: mayHaveApplied, Err: err}
		}
	}()
	if err = repo.checkAssetState(); err != nil {
		return
	}
	stage = "current assets"
	mayHaveApplied = repo.assetDownloads != nil && len(repo.assetDownloads.state.Deferred) != 0
	if err = repo.ensureAllAssets(context); err != nil {
		return
	}

	stage = "target index"
	index, err := repo.store.GetIndex(id)
	if nil != err {
		return
	}
	if repo.assetDownloads != nil {
		stage = "target files"
		var targetFiles []*entity.File
		if targetFiles, err = repo.getFiles(index.Files); err != nil {
			return
		}
		for _, f := range targetFiles {
			if err = repo.ensureFileChunks(f, context); err != nil {
				return
			}
		}
	}

	stage = "workspace scan"
	if err = os.MkdirAll(repo.DataPath, 0755); nil != err {
		return
	}
	var files []*entity.File
	stamps := map[string]fileStamp{}
	rules := repo.compiledIgnoreRules()
	eventbus.Publish(eventbus.EvtCheckoutBeforeWalkData, context, repo.DataPath)
	err = filelock.Walk(repo.DataPath, func(path string, d fs.DirEntry, err error) error {
		if nil != err {
			logging.LogErrorf("walk data failed: %s", err)
			return err
		}

		info, err := d.Info()
		if nil != err {
			logging.LogErrorf("walk data failed: %s", err)
			return err
		}
		if ignored, ignoreResult := repo.builtInIgnore(info, path); ignored || nil != ignoreResult {
			return ignoreResult
		}

		p := repo.relPath(path)
		if rules.matchesScanPath(p) {
			return nil
		}

		files = append(files, entity.NewFile(p, info.Size(), info.ModTime().UnixMilli()))
		stamps[p] = stampFile(path, info)
		eventbus.Publish(eventbus.EvtCheckoutWalkData, context, p)
		return nil
	})
	if nil != err {
		return
	}

	latestFiles, err := repo.getFiles(index.Files)
	if nil != err {
		return
	}

	if err = repo.loadFileState(index.ID); err != nil {
		return
	}
	upserts, removes, err = repo.diffCheckoutFiles(latestFiles, files, stamps)
	if err != nil {
		return
	}
	if 1 > len(upserts) && 1 > len(removes) {
		gulu.File.RemoveEmptyDirs(repo.DataPath, removeEmptyDirExcludes...)
		err = repo.saveFileState(index, latestFiles)
		return
	}
	stage = "preflight"
	if err = repo.preflightCheckout(upserts, removes, context); err != nil {
		return
	}
	renames, err := repo.planCaseRenames(upserts, removes)
	if err != nil {
		return
	}
	defer gulu.File.RemoveEmptyDirs(repo.DataPath, removeEmptyDirExcludes...)

	stage, mayHaveApplied = "apply files", true
	err = repo.checkoutFiles(upserts, context)
	if nil != err {
		return
	}

	total := len(removes)
	eventbus.Publish(eventbus.EvtCheckoutRemoveFiles, context, total)
	for i, f := range removes {
		if renames.targets[f.Path] == "" {
			if err = filelock.Remove(repo.absPath(f.Path)); nil != err {
				return
			}
		}
		eventbus.Publish(eventbus.EvtCheckoutRemoveFile, context, i+1, total)
	}
	err = repo.saveFileState(index, latestFiles)
	return
}

// Index 将数据文件索引到仓库，复用本机已确认的文件属性。
func (repo *Repo) Index(memo string, checkChunks bool, context map[string]interface{}) (ret *entity.Index, err error) {
	return repo.IndexWithOptions(memo, checkChunks, context, IndexOptions{})
}

// IndexWithOptions 根据选项索引文件；完整校验读取所有已落盘文件，不主动下载资源。
func (repo *Repo) IndexWithOptions(memo string, checkChunks bool, context map[string]interface{}, options IndexOptions) (ret *entity.Index, err error) {
	lock.Lock()
	defer lock.Unlock()

	ret, err = repo.index(memo, checkChunks, context, options.FullCheck)
	return
}

// GetFiles 返回快照索引 index 中的文件列表。
func (repo *Repo) GetFiles(index *entity.Index) (ret []*entity.File, err error) {
	ret, err = repo.getFiles(index.Files)
	return
}

func (repo *Repo) GetFilesIter(index *entity.Index, handler func(file *entity.File) error) (err error) {
	for _, fileID := range index.Files {
		file, getErr := repo.GetFile(fileID)
		if nil != getErr {
			err = getErr
			return
		}

		if err = handler(file); nil != err {
			return
		}
	}
	return
}

func (repo *Repo) GetFile(fileID string) (ret *entity.File, err error) {
	ret, err = repo.store.GetFile(fileID)
	return
}

func (repo *Repo) OpenFile(file *entity.File) (ret []byte, err error) {
	ret, err = repo.openFile(file)
	return
}

func (repo *Repo) SearchFile(keyword string, page int, pageSize int) (ret []*entity.File, fileIndexIDs map[string]string, totalCount, pageCount int, err error) {
	keyword = strings.ToLower(keyword)
	return repo.searchFile(page, pageSize, func(file *entity.File) (matched bool, matchErr error) {
		name := path.Base(file.Path)
		if strings.HasSuffix(name, ".sy") && !ast.IsNodeIDPattern(keyword) {
			var data []byte
			for _, c := range file.Chunks {
				chunk, chunkErr := repo.store.GetChunk(c)
				if nil != chunkErr {
					logging.LogErrorf("get chunk [%s] for file [%s] failed: %s", c, file.Path, chunkErr)
					matchErr = chunkErr
					return
				}
				data = append(data, chunk.Data...)
			}

			docIAL := map[string]string{}
			iter := jsoniter.ParseBytes(jsoniter.ConfigCompatibleWithStandardLibrary, data)
			for field := iter.ReadObject(); field != ""; field = iter.ReadObject() {
				if field == "Properties" {
					iter.ReadVal(&docIAL)
					break
				}
				iter.Skip()
			}

			for k, v := range docIAL {
				docIAL[k] = html.UnescapeAttrVal(v)
			}
			if title := docIAL["title"]; "" != title {
				name = title
			}
		}

		matched = strings.Contains(strings.ToLower(name), keyword)
		return
	})
}

// SearchFileByName 精确搜索所有快照中具有指定文件名的文件版本。
func (repo *Repo) SearchFileByName(name string, page int, pageSize int) (ret []*entity.File, fileIndexIDs map[string]string, totalCount, pageCount int, err error) {
	return repo.searchFile(page, pageSize, func(file *entity.File) (matched bool, matchErr error) {
		matched = strings.EqualFold(path.Base(file.Path), name)
		return
	})
}

func (repo *Repo) searchFile(page int, pageSize int, matcher func(file *entity.File) (matched bool, err error)) (ret []*entity.File, fileIndexIDs map[string]string, totalCount, pageCount int, err error) {
	if page <= 0 {
		page = 1
	}
	if pageSize <= 0 {
		pageSize = 32
	}

	// Phase 1: 持有锁收集所有索引中的文件 ID（去重），同时记录文件所属的最新快照 ID
	var allFileIDs []string
	idSet := map[string]bool{}
	fileIndexIDsMap := map[string]string{}
	var collectErr error
	lock.Lock()
	{
		_, _, collectErr = repo.getIndexesIter(1, math.MaxInt, func(index *entity.Index) error {
			for _, fileID := range index.Files {
				if !idSet[fileID] {
					idSet[fileID] = true
					allFileIDs = append(allFileIDs, fileID)
					fileIndexIDsMap[fileID] = index.ID
				}
			}
			return nil
		})
	}
	lock.Unlock()
	if nil != collectErr {
		err = collectErr
		return
	}
	idSet = nil // 释放给 GC

	if 0 == len(allFileIDs) {
		return
	}

	// Phase 2: 并发搜索匹配文件
	var matches []*entity.File
	matchSeen := map[string]bool{}
	var mu sync.Mutex
	var wg sync.WaitGroup
	var workerErrs []error
	var errMu sync.Mutex

	poolSize := 4
	if len(allFileIDs) < poolSize {
		poolSize = len(allFileIDs)
	}

	p, _ := ants.NewPoolWithFunc(poolSize, func(arg interface{}) {
		defer wg.Done()

		fileID := arg.(string)
		file, getErr := repo.store.GetFile(fileID)
		if nil != getErr {
			logging.LogErrorf("get file [%s] failed: %s", fileID, getErr)
			return
		}

		mu.Lock()
		if matchSeen[file.ID] {
			mu.Unlock()
			return
		}
		mu.Unlock()

		matched, matchErr := matcher(file)
		if nil != matchErr {
			errMu.Lock()
			workerErrs = append(workerErrs, matchErr)
			errMu.Unlock()
			return
		}
		if matched {
			mu.Lock()
			if !matchSeen[file.ID] {
				matches = append(matches, file)
				matchSeen[file.ID] = true
			}
			mu.Unlock()
		}
	})

	for _, fileID := range allFileIDs {
		wg.Add(1)
		p.Invoke(fileID)
	}
	wg.Wait()
	p.Release()

	if 0 < len(workerErrs) {
		err = workerErrs[0]
		return
	}

	sort.Slice(matches, func(i, j int) bool {
		if matches[i].Updated == matches[j].Updated {
			return matches[i].ID > matches[j].ID
		}
		return matches[i].Updated > matches[j].Updated
	})

	// Phase 3: 分页
	totalCount = len(matches)
	if totalCount == 0 {
		pageCount = 0
		return
	}
	pageCount = int(math.Ceil(float64(totalCount) / float64(pageSize)))
	start := (page - 1) * pageSize
	end := page * pageSize
	if start > totalCount {
		start = totalCount
	}
	if end > totalCount {
		end = totalCount
	}
	ret = matches[start:end]
	fileIndexIDs = make(map[string]string, len(ret))
	for _, f := range ret {
		fileIndexIDs[f.ID] = fileIndexIDsMap[f.ID]
	}
	return
}

func (repo *Repo) GetIndexesIter(page, pageSize int, handler func(index *entity.Index) error) (totalCount, pageCount int, err error) {
	lock.Lock()
	defer lock.Unlock()
	return repo.getIndexesIter(page, pageSize, handler)
}

func (repo *Repo) getIndexesIter(page, pageSize int, handler func(index *entity.Index) error) (totalCount, pageCount int, err error) {
	if page <= 0 {
		page = 1
	}
	if pageSize <= 0 {
		pageSize = 32
	}
	if handler == nil {
		return 0, 0, fmt.Errorf("handler is nil")
	}

	dir := filepath.Join(repo.Path, "indexes")
	entries, readErr := os.ReadDir(dir)
	if readErr != nil {
		logging.LogErrorf("read dir [%s] failed: %s", dir, readErr)
		err = readErr
		return
	}

	type idxEntry struct {
		id  string
		mod time.Time
	}
	var list []idxEntry
	for _, e := range entries {
		if e.IsDir() {
			continue
		}
		name := e.Name()
		if len(name) != 40 {
			continue
		}
		info, infoErr := e.Info()
		if infoErr != nil {
			logging.LogWarnf("get info for index file [%s] failed: %s", name, infoErr)
			continue
		}
		list = append(list, idxEntry{id: name, mod: info.ModTime()})
	}

	sort.Slice(list, func(i, j int) bool {
		return list[i].mod.After(list[j].mod)
	})

	totalCount = len(list)
	if totalCount == 0 {
		pageCount = 0
		return
	}
	pageCount = int(math.Ceil(float64(totalCount) / float64(pageSize)))

	start := (page - 1) * pageSize
	end := page * pageSize
	if start > totalCount {
		start = totalCount
	}
	if end > totalCount {
		end = totalCount
	}

	for _, it := range list[start:end] {
		index, getErr := repo.store.GetIndex(it.id)
		if getErr != nil {
			err = getErr
			return
		}
		if hErr := handler(index); hErr != nil {
			err = hErr
			return
		}
	}
	return
}

func (repo *Repo) GetIndexes(page, pageSize int) (ret []*entity.Index, totalCount, pageCount int, err error) {
	lock.Lock()
	defer lock.Unlock()

	dir := filepath.Join(repo.Path, "indexes")
	entries, err := os.ReadDir(dir)
	if nil != err {
		logging.LogErrorf("read dir [%s] failed: %s", dir, err)
		return
	}

	sort.Slice(entries, func(i, j int) bool {
		infoI, _ := entries[i].Info()
		infoJ, _ := entries[j].Info()
		if nil == infoI || nil == infoJ {
			return false
		}
		return infoI.ModTime().After(infoJ.ModTime())
	})

	i := 0
	for _, entry := range entries {
		name := entry.Name()
		if 40 == len(name) {
			entries[i] = entry
			i++
		}
	}
	for j := i; j < len(entries); j++ {
		entries[j] = nil
	}
	entries = entries[:i]
	totalCount = i
	pageCount = int(math.Ceil(float64(totalCount) / float64(pageSize)))

	start := (page - 1) * pageSize
	end := page * pageSize

	if start > totalCount {
		start = totalCount
	}
	if end > totalCount {
		end = totalCount
	}

	for _, entry := range entries[start:end] {
		index, getErr := repo.store.GetIndex(entry.Name())
		if nil != getErr {
			err = getErr
			return
		}

		ret = append(ret, index)
	}
	return
}

func (repo *Repo) removeCloudObjects(objects []string) error {
	limit := max(1, repo.cloud.GetConcurrentReqs())
	s3, _ := repo.cloud.(*cloud.S3)
	for len(objects) > 0 {
		if err := repo.checkoutCanceled(); err != nil {
			return err
		}
		if err := repo.checkCloudLease("before-cloud-object-removal"); err != nil {
			return err
		}
		if s3 != nil && len(objects) > 1 {
			n := min(cloud.S3DeleteLimit, len(objects))
			err := s3.RemoveObjects(objects[:n])
			if errors.Is(err, cloud.ErrUnsupported) {
				s3 = nil
				continue
			}
			if err != nil {
				return err
			}
			objects = objects[n:]
			continue
		}
		n := min(limit, len(objects))
		var group errgroup.Group
		for _, key := range objects[:n] {
			group.Go(func() error { return repo.cloud.RemoveObject(key) })
		}
		if err := group.Wait(); err != nil {
			return err
		}
		objects = objects[n:]
	}
	return nil
}

func (repo *Repo) index(memo string, checkChunks bool, context map[string]interface{}, fullCheck ...bool) (ret *entity.Index, err error) {
	var previousOmission *snapshotScanOmission
	for i := 0; i < 7; i++ {
		ret, err = repo.index0(memo, checkChunks, context, len(fullCheck) > 0 && fullCheck[0])
		if nil == err {
			return
		}
		if stopSnapshotScanRetry(err, &previousOmission) {
			return
		}

		if !errors.Is(err, ErrIndexFileChanged) {
			return
		}

		logging.LogWarnf("index failed, caused by: %s, retrying [%d]", err, i)
	}

	logging.LogWarnf("index failed after 7 retries, caused by: %s", err)
	return
}

func (repo *Repo) index0(memo string, checkChunks bool, context map[string]interface{}, fullCheck bool) (ret *entity.Index, err error) {
	if err = repo.checkoutCanceled(); err != nil {
		return
	}
	if err = repo.checkAssetState(); err != nil {
		return
	}
	// 打开仓库后还可能恢复未完成的下载，首次扫描和重试都需要使用此时生效的规则。
	reload := repo.checkoutHooks.ReloadIgnoreLines
	if reload != nil {
		lines, loadErr := reload()
		if loadErr != nil {
			return nil, loadErr
		}
		repo.IgnoreLines = lines
	}
	var files []*entity.File
	ignoreMatcher := repo.ignoreMatcher()
	if _, err = repo.materializeIgnoredAssets(ignoreMatcher, context); err != nil {
		return
	}
	files, stamps, err := repo.walkSnapshotFiles(context)
	if err != nil {
		return
	}
	if len(files) == 0 && (repo.assetDownloads == nil || len(repo.assetDownloads.state.Deferred) == 0) {
		// 如果没有文件，则不创建快照 Abandon snapshot if file does not exist when creating snapshot https://github.com/siyuan-note/siyuan/issues/9948
		err = ErrEmptyIndex
		logging.LogErrorf("empty index [%s]", repo.DataPath)
		return
	}

	latest, err := repo.Latest()
	init := false
	if nil != err {
		if ErrNotFoundIndex != err {
			logging.LogErrorf("get latest index failed: %s", err)
			return
		}

		// 如果没有索引，则创建第一个索引
		latest = &entity.Index{
			ID:         util.RandHash(),
			Memo:       memo,
			Created:    time.Now().UnixMilli(),
			SystemID:   repo.DeviceID,
			SystemName: repo.DeviceName,
			SystemOS:   repo.DeviceOS,
		}
		latest.InitAESKeyVerifyVal(repo.store.AesKey)
		init = true
		err = nil
	}

	var upserts, removes, latestFiles []*entity.File
	recovered := false
	fullLatest := repo.getFullLatest(latest)
	if nil != fullLatest {
		latestFiles = fullLatest.Files
	} else {
		var workerErrs []error
		workerErrLock := sync.Mutex{}
		if !init {
			start := time.Now()
			count := atomic.Int32{}
			total := len(files)
			eventbus.Publish(eventbus.EvtIndexBeforeGetLatestFiles, context, total)
			lock := &sync.Mutex{}
			waitGroup := &sync.WaitGroup{}
			p, _ := ants.NewPoolWithFunc(4, func(arg interface{}) {
				defer waitGroup.Done()
				if repo.checkoutCanceled() != nil {
					return
				}

				count.Add(1)
				eventbus.Publish(eventbus.EvtIndexGetLatestFile, context, int(count.Load()), total)

				fileID := arg.(string)
				file, getErr := repo.store.GetFile(fileID)
				if nil != getErr {
					logging.LogErrorf("get file [%s] failed: %s", fileID, getErr)
					workerErrLock.Lock()
					workerErrs = append(workerErrs, snapshotFileReadError(getErr))
					workerErrLock.Unlock()
					return
				}

				lock.Lock()
				latestFiles = append(latestFiles, file)
				lock.Unlock()
			})

			for _, f := range latest.Files {
				waitGroup.Add(1)
				err = p.Invoke(f)
				if nil != err {
					logging.LogErrorf("invoke failed: %s", err)
					return
				}
			}
			waitGroup.Wait()
			p.Release()
			if err = repo.checkoutCanceled(); err != nil {
				return
			}
			logging.LogInfof("get latest files [files=%d] cost [%s]", len(latestFiles), time.Since(start))
			if 0 < len(workerErrs) {
				for _, failure := range workerErrs {
					if failure != ErrMissingSnapshotFile {
						return nil, failure
					}
				}
				err = ErrMissingSnapshotFile
			}
		}
	}

	if err == nil {
		err = repo.alignDeferredVersions(latestFiles)
	}
	if err == nil && checkChunks {
		err = repo.checkIndexObjects(latestFiles)
		if errors.Is(err, ErrMissingSnapshotChunk) && repo.assetDownloads != nil {
			if err = repo.recoverLocalAssetChunks(latestFiles, stamps, context); err == nil {
				err = repo.checkIndexObjects(latestFiles)
			}
		}
	}
	// 旧版缺失记录可能仍在缓存中。无论在哪一步发现缺失，都只从本机上次同步的快照恢复。
	if errors.Is(err, ErrMissingSnapshotFile) {
		latestFiles, err = repo.legacySnapshotFiles(latest)
		if err == nil && checkChunks {
			err = repo.checkIndexObjects(latestFiles)
		}
		// 即使工作空间没有变化，也必须发布完整的新快照，不能继续沿用缺少文件记录的索引。
		recovered = true
		fullCheck = true
	}
	if err != nil {
		return nil, err
	}
	if err = repo.loadFileState(latest.ID); err != nil {
		return
	}
	files = repo.appendDeferredAssets(files, stamps)
	upserts, removes, err = repo.diffLocalFiles(files, latestFiles, stamps, fullCheck)
	if err != nil {
		return
	}
	if err = repo.checkoutCanceled(); err != nil {
		return
	}
	if !recovered && 1 > len(upserts) && 1 > len(removes) {
		ret = latest
		err = repo.promoteIndexedAssets(files, stamps, context)
		if err == nil {
			err = repo.saveFileState(latest, latestFiles)
		}
		return
	}

	if init {
		ret = latest
	} else {
		ret = &entity.Index{
			ID:         util.RandHash(),
			Memo:       memo,
			Created:    time.Now().UnixMilli(),
			SystemID:   repo.DeviceID,
			SystemName: repo.DeviceName,
			SystemOS:   repo.DeviceOS,
		}
		ret.InitAESKeyVerifyVal(repo.store.AesKey)
	}

	count := atomic.Int32{}
	total := len(upserts)
	var workerErrs []error
	workerErrLock := sync.Mutex{}
	eventbus.Publish(eventbus.EvtIndexUpsertFiles, context, total)
	waitGroup := &sync.WaitGroup{}
	p, _ := ants.NewPoolWithFunc(4, func(arg interface{}) {
		defer waitGroup.Done()

		count.Add(1)
		file := arg.(*entity.File)
		putErr := repo.putFileChunks(file, stamps[file.Path], context, int(count.Load()), total)
		if nil != putErr {
			workerErrLock.Lock()
			workerErrs = append(workerErrs, putErr)
			workerErrLock.Unlock()
			return
		}

		if 1 > len(file.Chunks) {
			workerErrLock.Lock()
			putErr = fmt.Errorf("file [%s, %s, %s, %d] has no chunks", file.ID, file.Path, time.UnixMilli(file.Updated).Format("2006-01-02 15:04:05"), file.Size)
			workerErrs = append(workerErrs, putErr)
			workerErrLock.Unlock()
			return
		}
	})

	for _, file := range upserts {
		if repo.deferredVersion(file) {
			continue
		}
		waitGroup.Add(1)
		err = p.Invoke(file)
		if nil != err {
			logging.LogErrorf("invoke failed: %s", err)
			return
		}
	}
	waitGroup.Wait()
	p.Release()
	if err = repo.checkoutCanceled(); err != nil {
		return
	}

	if 0 < len(workerErrs) {
		for _, e := range workerErrs {
			if errors.Is(e, ErrIndexFileChanged) {
				err = e
				return
			}
		}

		err = workerErrs[0]
		logging.LogErrorf("put file chunks failed: %s", err)
		return
	}

	// 扫描期间过滤条件发生变化时，不能将新规则和旧文件集合保存为同一份快照。
	if reload != nil {
		lines, loadErr := reload()
		if loadErr != nil {
			return nil, loadErr
		}
		if !slices.Equal(lines, repo.IgnoreLines) {
			return nil, ErrIndexFileChanged
		}
	}
	for _, file := range files {
		ret.Files = append(ret.Files, file.ID)
		ret.Size += file.Size
	}
	ret.Count = len(ret.Files)

	err = repo.UpdateLatest(ret)
	if nil != err {
		logging.LogErrorf("update latest failed: %s", err)
		return
	}
	if recovered {
		logging.LogInfof("rebuilt snapshot [%s] with legacy file references as [%s]", latest.ID, ret.ID)
	}
	err = repo.promoteIndexedAssets(files, stamps, context)
	return
}

func (repo *Repo) builtInIgnore(info os.FileInfo, absPath string) (ignored bool, err error) {
	if repo.pathFilter != nil {
		return repo.pathFilter(info, absPath)
	}
	name := info.Name()
	if info.IsDir() {
		if strings.HasPrefix(name, ".") {
			if ".siyuan" == name {
				return true, nil
			}
			return true, filepath.SkipDir
		}
		if "filesys_status_check" == name {
			// 数据同步忽略用于文件系统检查的文件 https://github.com/siyuan-note/siyuan/issues/7744
			return true, filepath.SkipDir
		}
		return true, nil
	} else {
		if strings.HasPrefix(name, ".") || strings.HasSuffix(name, ".tmp") {
			return true, nil
		}

		slashAbsPath := filepath.ToSlash(absPath)
		if strings.HasSuffix(slashAbsPath, "data/storage/local.json") {
			// localStorage 不再支持同步 https://github.com/siyuan-note/siyuan/issues/6964
			return true, nil
		}
		if strings.HasSuffix(slashAbsPath, "data/storage/recent-doc.json") {
			// 数据同步忽略最近文档存储 https://github.com/siyuan-note/siyuan/issues/7246
			return true, nil
		}
		if strings.HasSuffix(slashAbsPath, "data/storage/ref-used.json") {
			// 数据同步忽略最近引用存储 https://github.com/siyuan-note/siyuan/issues/16468
			return true, nil
		}
	}

	if gulu.File.IsHidden(absPath) {
		return true, nil
	}

	if !info.Mode().IsRegular() {
		return true, nil
	}
	return false, nil
}

type compiledIgnoreRules struct {
	lines   []string
	matcher *ignore.GitIgnore
	dirs    map[string]bool
}

// 只识别首段必须是完整目录名的规则。通配符、转义和正则字符可能改变首段边界，
// 例如旧匹配器允许 book/**x 匹配 bookx。无法确定时，整组规则仍交给原匹配器。
var scanDirectoryRule = regexp.MustCompile(`^/?([a-zA-Z0-9._-]+)/([a-zA-Z0-9._/*-]*)$`)

func scanIgnoreDirectories(lines []string) map[string]bool {
	dirs := make(map[string]bool)
	for _, line := range lines {
		if line == "" || line[0] == '#' || line[0] == '!' {
			continue
		}
		parts := scanDirectoryRule.FindStringSubmatch(line)
		if parts == nil || strings.HasPrefix(parts[2], "**") && !strings.HasPrefix(parts[2], "**/") {
			return nil
		}
		dirs[parts[1]] = true
	}
	return dirs
}

// 指南和存储目录的规则不必对每篇普通文档逐一匹配。任意一级同名都要保留完整的匹配顺序，
// 包括反向规则。仅在没有任何排除规则可能命中时提前返回。
func (rules *compiledIgnoreRules) matchesScanPath(p string) bool {
	if rules.dirs != nil {
		for part := range strings.SplitSeq(filepath.ToSlash(p), "/") {
			if rules.dirs[part] {
				return rules.matcher.MatchesPath(p)
			}
		}
		return false
	}
	return rules.matcher.MatchesPath(p)
}

func (repo *Repo) ignoreMatcher() *ignore.GitIgnore {
	return repo.compiledIgnoreRules().matcher
}

// 同一次同步的扫描、删除核对和按需下载常使用相同规则。只保留当前仓库的最近一份，
// 每次比较完整顺序及内容，调用方原地修改切片或重试时重新加载规则也会生效。
func (repo *Repo) compiledIgnoreRules() *compiledIgnoreRules {
	if cached := repo.ignoreCache.Load(); cached != nil && slices.Equal(cached.lines, repo.IgnoreLines) {
		return cached
	}
	lines := slices.Clone(repo.IgnoreLines)
	rules := &compiledIgnoreRules{lines: lines, matcher: ignore.CompileIgnoreLines(lines...), dirs: scanIgnoreDirectories(lines)}
	repo.ignoreCache.Store(rules)
	return rules
}

func (repo *Repo) absPath(relPath string) string {
	return filepath.Join(repo.DataPath, relPath)
}

func (repo *Repo) relPath(absPath string) string {
	absPath = filepath.Clean(absPath)
	return "/" + filepath.ToSlash(strings.TrimPrefix(absPath, repo.DataPath))
}

func (repo *Repo) putFileChunks(file *entity.File, stamp fileStamp, context map[string]interface{}, count, total int) (err error) {
	if err = repo.checkoutCanceled(); err != nil {
		return
	}
	absPath := repo.absPath(file.Path)

	if chunker.MinSize > file.Size {
		var data []byte
		data, err = filelock.ReadFile(absPath)
		if nil != err {
			logging.LogErrorf("read file [%s] failed: %s", absPath, err)
			return
		}

		chunkHash := util.Hash(data)
		file.Chunks = append(file.Chunks, chunkHash)
		chunk := &entity.Chunk{ID: chunkHash, Data: data}
		if err = repo.store.PutChunk(chunk); nil != err {
			logging.LogErrorf("put chunk [%s] failed: %s", chunkHash, err)
			return
		}

		eventbus.Publish(eventbus.EvtIndexUpsertFile, context, count, total)
		err = repo.putIndexedFile(file, stamp)
		if nil != err {
			return
		}
		repo.rememberFile(file, stamp)
		return
	}

	reader, err := filelock.OpenFile(absPath, os.O_RDONLY, 0644)
	if nil != err {
		logging.LogErrorf("open file [%s] failed: %s", absPath, err)
		return
	}

	chnkr := chunker.NewWithBoundaries(reader, repo.chunkPol, chunker.MinSize, chunker.MaxSize)
	buf := make([]byte, chunker.MaxSize)
	for {
		if err = repo.checkoutCanceled(); err != nil {
			_ = filelock.CloseFile(reader)
			return
		}
		chnk, chnkErr := chnkr.Next(buf)
		if io.EOF == chnkErr {
			break
		}
		if nil != chnkErr {
			err = chnkErr
			logging.LogErrorf("chunk file [%s] failed: %s", absPath, chnkErr)
			if closeErr := filelock.CloseFile(reader); nil != closeErr {
				logging.LogErrorf("close file [%s] failed: %s", absPath, closeErr)
			}
			return
		}

		chunkHash := util.Hash(chnk.Data)
		file.Chunks = append(file.Chunks, chunkHash)
		chunk := &entity.Chunk{ID: chunkHash, Data: chnk.Data}
		if err = repo.store.PutChunk(chunk); nil != err {
			logging.LogErrorf("put chunk [%s] failed: %s", chunkHash, err)
			if closeErr := filelock.CloseFile(reader); nil != closeErr {
				logging.LogErrorf("close file [%s] failed: %s", absPath, closeErr)
			}
			return
		}
	}

	if err = filelock.CloseFile(reader); nil != err {
		logging.LogErrorf("close file [%s] failed: %s", absPath, err)
		return
	}

	eventbus.Publish(eventbus.EvtIndexUpsertFile, context, count, total)
	err = repo.putIndexedFile(file, stamp)
	if err == nil {
		repo.rememberFile(file, stamp)
	}
	return
}

func (repo *Repo) getFiles(fileIDs []string) (ret []*entity.File, err error) {
	for _, fileID := range fileIDs {
		file, getErr := repo.store.GetFile(fileID)
		if nil != getErr {
			err = getErr
			return
		}
		ret = append(ret, file)
	}
	return
}

func (repo *Repo) openFile(file *entity.File) (ret []byte, err error) {
	for _, c := range file.Chunks {
		var chunk *entity.Chunk
		chunk, err = repo.store.GetChunk(c)
		if nil != err {
			return
		}
		ret = append(ret, chunk.Data...)
	}
	return
}

func (repo *Repo) removeFiles(merge *MergeResult, renames caseRenamePlan, context map[string]interface{}, before map[string]*entity.File) (err error) {
	files := merge.Removes
	total := len(files)
	if 1 > total {
		return
	}
	if err = repo.prepareCheckout(); err != nil {
		return
	}

	eventbus.Publish(eventbus.EvtCheckoutRemoveFiles, context, total)
	for i, file := range files {
		if err = repo.checkoutCanceled(); err != nil {
			return err
		}
		if renames.targets[file.Path] == "" {
			absPath := repo.absPath(file.Path)
			if err = repo.rejectWorkspaceLink(file.Path); err != nil {
				return
			}
			if _, statErr := os.Stat(absPath); errors.Is(statErr, os.ErrNotExist) {
				continue
			}
			err = func() error {
				filelock.Lock(absPath)
				defer filelock.Unlock(absPath)
				if err := repo.checkAssetBefore(file.Path, before[file.Path]); err != nil {
					return err
				}
				return os.Remove(absPath)
			}()
			if err != nil {
				return
			}
		}
		repo.notifySyncRemoval(file, merge.archivedDirs)
		eventbus.Publish(eventbus.EvtCheckoutRemoveFile, context, i+1, total)
	}
	return
}

func (repo *Repo) checkoutFiles(files []*entity.File, context map[string]interface{}, before ...map[string]*entity.File) (err error) {
	if 1 > len(files) {
		return
	}
	if err = repo.checkoutCanceled(); err != nil {
		return err
	}
	released, cleanupErr := repo.cleanupCheckoutTemps(files)
	if cleanupErr != nil {
		return cleanupErr
	}
	if released > 0 && repo.checkoutHooks.Cleaned != nil {
		repo.checkoutHooks.Cleaned(released)
	}

	var dotSiYuans, assets, emojis, storage, plugins, widgets, templates, public, others, all []*entity.File
	for _, file := range files {
		// 与按需下载一致，先写规则和笔记本配置，恢复进度才能识别只签出了一部分的笔记本。
		if repo.syncDirectoryFromConfig != nil && (file.Path == repo.ignoreRulePath || repo.syncDirectoryFromConfig(file.Path) != "") {
			all = append(all, file)
		} else if strings.Contains(file.Path, ".siyuan") {
			dotSiYuans = append(dotSiYuans, file)
		} else if strings.HasPrefix(file.Path, "/assets/") {
			assets = append(assets, file)
		} else if strings.HasPrefix(file.Path, "/emojis/") {
			emojis = append(emojis, file)
		} else if strings.HasPrefix(file.Path, "/storage/") {
			storage = append(storage, file)
		} else if strings.HasPrefix(file.Path, "/plugins/") {
			plugins = append(plugins, file)
		} else if strings.HasPrefix(file.Path, "/widgets/") {
			widgets = append(widgets, file)
		} else if strings.HasPrefix(file.Path, "/templates/") {
			templates = append(templates, file)
		} else if strings.HasPrefix(file.Path, "/public/") {
			public = append(public, file)
		} else {
			others = append(others, file)
		}
	}
	files = nil

	sort.Slice(dotSiYuans, func(i, j int) bool {
		return strings.Count(dotSiYuans[i].Path, "/") < strings.Count(dotSiYuans[j].Path, "/")
	})
	all = append(all, dotSiYuans...)
	dotSiYuans = nil

	sort.Slice(assets, func(i, j int) bool { return strings.Count(assets[i].Path, "/") < strings.Count(assets[j].Path, "/") })
	all = append(all, assets...)
	assets = nil

	sort.Slice(emojis, func(i, j int) bool { return strings.Count(emojis[i].Path, "/") < strings.Count(emojis[j].Path, "/") })
	all = append(all, emojis...)
	emojis = nil

	sort.Slice(storage, func(i, j int) bool { return strings.Count(storage[i].Path, "/") < strings.Count(storage[j].Path, "/") })
	all = append(all, storage...)
	storage = nil

	sort.Slice(plugins, func(i, j int) bool { return strings.Count(plugins[i].Path, "/") < strings.Count(plugins[j].Path, "/") })
	all = append(all, plugins...)
	plugins = nil

	sort.Slice(widgets, func(i, j int) bool { return strings.Count(widgets[i].Path, "/") < strings.Count(widgets[j].Path, "/") })
	all = append(all, widgets...)
	widgets = nil

	sort.Slice(templates, func(i, j int) bool {
		return strings.Count(templates[i].Path, "/") < strings.Count(templates[j].Path, "/")
	})
	all = append(all, templates...)
	templates = nil

	sort.Slice(public, func(i, j int) bool { return strings.Count(public[i].Path, "/") < strings.Count(public[j].Path, "/") })
	all = append(all, public...)
	public = nil

	sort.Slice(others, func(i, j int) bool { return strings.Count(others[i].Path, "/") < strings.Count(others[j].Path, "/") })
	all = append(all, others...)
	others = nil

	files = all
	total := len(files)
	eventbus.Publish(eventbus.EvtCheckoutUpsertFiles, context, total)
	for count := 0; count < total; {
		n := 1
		if len(before) > 0 {
			n = syncCheckoutBatchSize(files[count:], before[0])
		}
		if err = repo.checkoutBatch(files[count:count+n], repo.DataPath, count+1, total, context, before...); err != nil {
			return err
		}
		count += n
	}
	return nil
}

// 仅同步新增的小文件可以一起刷盘。覆盖、大小写重命名和单独恢复仍逐个处理，避免同时保留多份旧文件和临时文件。
func syncCheckoutBatchSize(files []*entity.File, before map[string]*entity.File) int {
	const maxBatch = 4
	n := 0
	for _, file := range files[:min(len(files), maxBatch)] {
		if before[file.Path] != nil || file.Size > 1<<20 {
			break
		}
		n++
	}
	return max(1, n)
}

func (repo *Repo) checkoutFile(file *entity.File, checkoutDir string, count, total int, context map[string]interface{}, before ...*entity.File) error {
	files := []*entity.File{file}
	if len(before) != 0 {
		return repo.checkoutBatch(files, checkoutDir, count, total, context, map[string]*entity.File{file.Path: before[0]})
	}
	return repo.checkoutBatch(files, checkoutDir, count, total, context)
}

func (repo *Repo) checkoutBatch(files []*entity.File, checkoutDir string, first, total int, context map[string]interface{}, before ...map[string]*entity.File) error {
	active := filepath.Clean(checkoutDir) == filepath.Clean(repo.DataPath)
	temps := make([]*os.File, len(files))
	defer func() {
		for _, f := range temps {
			if f != nil {
				f.Close()
				os.Remove(f.Name())
			}
		}
	}()

	// 顺序检查空间、写入和报告进度，回调不并发。整个小批次刷盘、关闭都成功后才逐个加锁复核并替换。
	for i, file := range files {
		var err error
		temps[i], err = repo.openCheckoutTemp(file, checkoutDir, first+i, total, active)
		if err != nil {
			return err
		}
		if err = repo.writeCheckoutTemp(temps[i], file, first+i, total, active); err != nil {
			return err
		}
	}
	if err := flushCheckoutTemps(temps); err != nil {
		return err
	}
	for i, file := range files {
		if active {
			if err := repo.checkoutCanceled(); err != nil {
				return err
			}
		}
		if err := repo.installCheckoutFile(file, checkoutDir, temps[i].Name(), first+i, total, active, context, before...); err != nil {
			return err
		}
	}
	return nil
}

func flushCheckoutTemps(temps []*os.File) error {
	flush := func(f *os.File) error {
		if err := f.Sync(); err != nil {
			return err
		}
		return f.Close()
	}
	if len(temps) == 1 {
		return flush(temps[0])
	}
	var group errgroup.Group
	for _, f := range temps {
		group.Go(func() error { return flush(f) })
	}
	return group.Wait()
}

func (repo *Repo) openCheckoutTemp(file *entity.File, checkoutDir string, count, total int, active bool) (*os.File, error) {
	if active {
		if err := repo.prepareCheckout(); err != nil {
			return nil, err
		}
		if repo.checkoutHooks.Before != nil {
			if err := repo.checkoutHooks.Before([]*entity.File{file}); err != nil {
				return nil, err
			}
		}
		repo.reportCheckout(file, 0, count, total)
		if err := repo.rejectWorkspaceLink(file.Path); err != nil {
			return nil, err
		}
	}
	absPath := filepath.Join(checkoutDir, file.Path)
	dir, _ := filepath.Split(absPath)
	if err := os.MkdirAll(dir, 0755); nil != err {
		return nil, err
	}

	return os.CreateTemp(dir, ".siyuan-checkout-"+util.Hash([]byte(file.Path))+"-*.tmp")
}

func (repo *Repo) writeCheckoutTemp(f *os.File, file *entity.File, count, total int, active bool) (err error) {
	written := int64(0)
	for _, c := range file.Chunks {
		if active {
			if err = repo.checkoutCanceled(); err != nil {
				return err
			}
		}
		var chunk *entity.Chunk
		chunk, err = repo.store.GetChunk(c)
		if nil != err {
			return
		}

		for offset := 0; offset < len(chunk.Data); {
			if active {
				if err = repo.checkoutCanceled(); err != nil {
					return err
				}
			}
			end := min(offset+1024*1024, len(chunk.Data))
			var n int
			n, err = f.Write(chunk.Data[offset:end])
			written += int64(n)
			if err != nil {
				return err
			}
			offset = end
			if active {
				repo.reportCheckout(file, written, count, total)
			}
		}
	}

	if written != file.Size {
		return fmt.Errorf("%w: checkout size mismatch [%s], expected %d, got %d", ErrInconsistentIndexedFile, file.Path, file.Size, written)
	}
	if active {
		return repo.checkoutCanceled()
	}
	return nil
}

func (repo *Repo) installCheckoutFile(file *entity.File, checkoutDir, temp string, count, total int, active bool, context map[string]interface{}, before ...map[string]*entity.File) (err error) {
	absPath := filepath.Join(checkoutDir, file.Path)
	filelock.Lock(absPath)
	defer filelock.Unlock(absPath)
	if active {
		if err = repo.rejectWorkspaceLink(file.Path); err != nil {
			return
		}
	}
	if len(before) != 0 {
		prior := before[0][file.Path]
		if matches, matchErr := repo.alignMatchingFileTime(file, prior == nil || prior.Path != file.Path); matchErr != nil {
			return matchErr
		} else if matches {
			return nil
		}
		if err = repo.checkAssetBefore(file.Path, prior); err != nil {
			return
		}
	}
	if active {
		if err = repo.checkoutCanceled(); err != nil {
			return err
		}
	}

	for i := 0; i < 3; i++ {
		err = os.Rename(temp, absPath) // Windows 上重命名是非原子的
		if nil == err {
			break
		}

		if errMsg := strings.ToLower(err.Error()); strings.Contains(errMsg, "access is denied") || strings.Contains(errMsg, "used by another process") { // 文件可能是被锁定
			time.Sleep(200 * time.Millisecond)
			continue
		}
		break
	}
	if nil != err {
		logging.LogErrorf("write file [%s] failed: %s", absPath, err)
		return
	}
	if active && repo.checkoutHooks.Committed != nil {
		repo.checkoutHooks.Committed(file)
	}

	updated := time.UnixMilli(file.Updated)
	if err = os.Chtimes(absPath, updated, updated); nil != err {
		logging.LogErrorf("change [%s] time [file.Updated=%d, updated=%v] failed: %s", absPath, file.Updated, updated, err)
		return
	}
	info, err := os.Stat(absPath)
	if err != nil {
		return err
	}
	if active {
		repo.rememberFile(file, stampFile(absPath, info))
	}
	eventbus.Publish(eventbus.EvtCheckoutUpsertFile, context, count, total)
	return
}

func isNoSuchFileOrDirErr(err error) bool {
	if nil == err {
		return false
	}
	return os.IsNotExist(err) || strings.Contains(err.Error(), "no such file or directory")
}

func (repo *Repo) isCloudS3() bool {
	if nil == repo.cloud {
		return false
	}

	switch repo.cloud.(type) {
	case *cloud.S3:
		return true
	default:
		return false
	}
}

func (repo *Repo) isCloudWebDAV() bool {
	if nil == repo.cloud {
		return false
	}

	switch repo.cloud.(type) {
	case *cloud.WebDAV:
		return true
	default:
		return false
	}
}

func (repo *Repo) isCloudSiYuan() bool {
	if nil == repo.cloud {
		return false
	}

	switch repo.cloud.(type) {
	case *cloud.SiYuan:
		return true
	default:
		return false
	}
}

func (repo *Repo) walkSnapshotFiles(context map[string]interface{}) (files []*entity.File, stamps map[string]fileStamp, err error) {
	stamps = map[string]fileStamp{}
	rules := repo.compiledIgnoreRules()
	eventbus.Publish(eventbus.EvtIndexBeforeWalkData, context, repo.DataPath)
	start := time.Now()
	err = filelock.Walk(repo.DataPath, func(path string, d fs.DirEntry, err error) error {
		if canceled := repo.checkoutCanceled(); canceled != nil {
			return canceled
		}
		if nil != err {
			if isNoSuchFileOrDirErr(err) {
				return fmt.Errorf("%w: scan path disappeared [%s]: %v", ErrIndexFileChanged, path, err)
			}
			logging.LogErrorf("walk data failed: %s", err)
			return err
		}

		info, err := d.Info()
		if nil != err {
			if isNoSuchFileOrDirErr(err) {
				return fmt.Errorf("%w: scan attributes disappeared [%s]: %v", ErrIndexFileChanged, path, err)
			}
			logging.LogErrorf("walk data failed: %s", err)
			return err
		}
		if ignored, ignoreErr := repo.builtInIgnore(info, path); ignored || nil != ignoreErr {
			return ignoreErr
		}

		p := repo.relPath(path)
		if rules.matchesScanPath(p) {
			return nil
		}

		// 扫描只收集属性，未变化的文件沿用原记录，有变化的文件在分块完成后才确定内容 ID。
		files = append(files, &entity.File{Path: p, Size: info.Size(), Updated: info.ModTime().UnixMilli()})
		stamps[p] = stampFile(path, info)
		eventbus.Publish(eventbus.EvtIndexWalkData, context, p)
		return nil
	})
	if nil != err {
		logging.LogErrorf("walk data failed: %s", err)
		return
	}
	logging.LogInfof("walk data [files=%d] cost [%s]", len(files), time.Since(start))
	return
}
