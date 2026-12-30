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
	"context"
	"encoding/hex"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/88250/gulu"
	"github.com/dgraph-io/ristretto"
	"github.com/klauspost/compress/zstd"
	"github.com/siyuan-note/dejavu/entity"
	"github.com/siyuan-note/dejavu/util"
	"github.com/siyuan-note/encryption"
	"github.com/siyuan-note/filelock"
	"github.com/siyuan-note/logging"
)

var ErrNotFoundObject = errors.New("not found object")

var errInvalidIndexID = errors.New("invalid index ID")
var errInvalidObjectID = errors.New("invalid object ID")

// Store 描述了存储库。
type Store struct {
	cachePrefix string
	Path        string // 存储库文件夹的绝对路径，如：F:\\SiYuan\\repo\\
	AesKey      []byte

	compressEncoder *zstd.Encoder
	compressDecoder *zstd.Decoder
}

func NewStore(path string, aesKey []byte) (ret *Store, err error) {
	ret = &Store{Path: path, AesKey: aesKey, cachePrefix: path + "\x00" + util.Hash(aesKey) + "\x00"}

	ret.compressEncoder, err = zstd.NewWriter(nil,
		zstd.WithEncoderLevel(zstd.SpeedDefault),
		zstd.WithEncoderCRC(false),
		zstd.WithWindowSize(512*1024))
	if nil != err {
		return
	}
	ret.compressDecoder, err = zstd.NewReader(nil,
		zstd.WithDecoderMaxMemory(16*1024*1024*1024))
	return
}

func isCancelled(ctx context.Context) bool {
	select {
	case <-ctx.Done():
		return true
	default:
		return false
	}
}

func (store *Store) Purge(ctx context.Context, retentionIndexIDs ...string) (ret *entity.PurgeStat, err error) {
	return store.purge(ctx, retentionIndexIDs, nil, nil, nil)
}

func (store *Store) purge(ctx context.Context, retentionIndexIDs []string, policy *indexRetention, deferred func(*entity.File) bool,
	retainHistory func(context.Context, map[string]bool) error) (ret *entity.PurgeStat, err error) {
	objectsDir := filepath.Join(store.Path, "objects")
	info, err := os.Stat(objectsDir)
	if errors.Is(err, os.ErrNotExist) {
		return &entity.PurgeStat{}, nil
	}
	if err != nil {
		return nil, err
	}
	if !info.IsDir() {
		return nil, fmt.Errorf("objects path [%s] is not a directory", objectsDir)
	}

	indexIDs, err := store.purgeIndexes()
	if err != nil {
		return nil, err
	}
	if isCancelled(ctx) {
		return nil, nil
	}
	versions := purgeVersions{}
	if policy != nil {
		retentionIndexIDs, err = policy.selectIndexes(ctx, store, indexIDs, time.Now(), versions)
		if err != nil {
			return nil, err
		}
		if len(retentionIndexIDs) < 3 {
			return &entity.PurgeStat{}, nil
		}
	}
	logging.LogInfof("purging data repo [%s], retention indexes [%d]", store.Path, len(retentionIndexIDs))
	// 收集所有引用的索引
	refIndexIDs, latest, err := store.readRefs()
	if nil != err {
		logging.LogErrorf("read refs failed: %s", err)
		return
	}
	for _, retentionIndexID := range retentionIndexIDs { // 指定保留的索引算作被引用
		if _, exists := refIndexIDs[retentionIndexID]; !exists {
			refIndexIDs[retentionIndexID] = purgeRef{name: "retention", historical: true}
		}
	}
	unreferencedIndexIDs := map[string]bool{}
	for indexID := range indexIDs {
		if _, retained := refIndexIDs[indexID]; !retained {
			unreferencedIndexIDs[indexID] = true
		}
	}

	// 丢失最新引用时无法判断哪些历史快照应保留。纯备份仓库可以只有标签。
	if len(unreferencedIndexIDs) > 0 && latest == "" {
		return nil, ErrInvalidSnapshotRef
	}
	if len(refIndexIDs) == 0 {
		return &entity.PurgeStat{}, nil
	}
	if isCancelled(ctx) {
		return nil, nil
	}
	refs := make([]string, 0, len(refIndexIDs))
	if latest != "" {
		refs = append(refs, latest)
	}
	for id := range refIndexIDs {
		if !indexIDs[id] {
			return nil, fmt.Errorf("%w: %s", ErrMissingSnapshotIndex, id)
		}
		if id != latest {
			refs = append(refs, id)
		}
	}
	plan, err := store.markPurgeObjects(ctx, refs, refIndexIDs, latest, deferred, versions)
	if err != nil || plan == nil {
		return nil, err
	}
	if retainHistory != nil {
		if err = retainHistory(ctx, plan.objects); err != nil || isCancelled(ctx) {
			return nil, err
		}
	}
	unused, err := plan.unreferencedObjects(ctx, objectsDir)
	if err != nil || isCancelled(ctx) {
		return nil, err
	}
	ret = &entity.PurgeStat{}
	if len(unreferencedIndexIDs) == 0 && len(unused) == 0 {
		return
	}
	if err = versions.check(ctx, store); err != nil || isCancelled(ctx) {
		return nil, err
	}
	if err = store.checkLocalPurgeRoots(indexIDs, refIndexIDs, latest); err != nil {
		return nil, err
	}

	// 清理未引用的索引对象
	for id := range unreferencedIndexIDs {
		if isCancelled(ctx) {
			return
		}
		if err = os.Remove(filepath.Join(store.Path, "indexes", id)); err != nil {
			logging.LogErrorf("remove unreferenced index [%s] failed: %s", id, err)
			return
		}
		indexCache.Del(store.cachePrefix + id)
		ret.Indexes++
	}

	// 清理校验索引
	// Clear check index when purging data repo https://github.com/siyuan-note/siyuan/issues/9665
	checkIndexesDir := filepath.Join(store.Path, "check", "indexes")
	if len(unreferencedIndexIDs) > 0 && gulu.File.IsDir(checkIndexesDir) {
		entries, readDirErr := os.ReadDir(checkIndexesDir)
		if readDirErr != nil {
			logging.LogErrorf("read check indexes dir [%s] failed: %s", checkIndexesDir, readDirErr)
			return ret, readDirErr
		} else {
			for _, entry := range entries {
				if isCancelled(ctx) {
					logging.LogWarnf("purging data repo [%s] cancelled while cleaning check indexes", store.Path)
					return
				}

				id := entry.Name()
				if !entry.Type().IsRegular() || !util.IsValidID(id) {
					continue
				}

				data, readErr := os.ReadFile(filepath.Join(checkIndexesDir, id))
				if nil != readErr {
					logging.LogErrorf("read check index [%s] failed: %s", id, readErr)
					continue
				}

				if data, readErr = store.compressDecoder.DecodeAll(data, nil); nil != readErr {
					logging.LogErrorf("decode check index [%s] failed: %s", id, readErr)
					continue
				}

				checkIndex := &entity.CheckIndex{}
				if readErr = gulu.JSON.UnmarshalJSON(data, checkIndex); nil != readErr {
					logging.LogErrorf("unmarshal check index [%s] failed: %s", id, readErr)
					continue
				}

				if checkIndex.ID != id || plan.checks[id] || !unreferencedIndexIDs[checkIndex.IndexID] {
					continue
				}
				if removeErr := os.Remove(filepath.Join(checkIndexesDir, id)); removeErr != nil {
					logging.LogErrorf("remove check index [%s] failed: %s", id, removeErr)
				}
			}
		}
	}

	// 清理未引用的数据对象
	for _, unreferencedObjID := range unused {
		if isCancelled(ctx) {
			logging.LogWarnf("purging data repo [%s] cancelled while removing unreferenced objects", store.Path)
			return
		}

		stat, statErr := store.Stat(unreferencedObjID)
		if errors.Is(statErr, os.ErrNotExist) {
			continue
		}
		if statErr != nil {
			return ret, statErr
		}
		if !stat.Mode().IsRegular() {
			return ret, fmt.Errorf("invalid object [%s]", unreferencedObjID)
		}

		if err = store.Remove(unreferencedObjID); err != nil {
			logging.LogErrorf("remove unreferenced object [%s] failed: %s", unreferencedObjID, err)
			return
		}
		fileCache.Del(store.cachePrefix + unreferencedObjID)
		ret.Size += stat.Size()
		ret.Objects++
	}

	logging.LogInfof("purged data repo [%s], [%d] indexes, [%d] objects, [%d] bytes", store.Path, ret.Indexes, ret.Objects, ret.Size)
	return
}

type purgeRef struct {
	name       string
	historical bool
}

func (store *Store) readRefs() (ret map[string]purgeRef, latest string, err error) {
	ret = map[string]purgeRef{}
	pending, err := readSiYuanPublication(store.Path)
	if err != nil {
		return
	}
	if pending != nil {
		ret[pending.Local] = purgeRef{name: "pending publication"}
	}
	binding, err := readSyncSourceBinding(store.Path)
	if err != nil && !errors.Is(err, os.ErrNotExist) {
		return
	}
	if binding != nil {
		// 写入来源绑定前中断时，latest-sync 可能已更新。旧绑定指向的本地基点在两者重新一致前仍可用于恢复。
		_, indexPath := store.IndexAbsPath(binding.Baseline)
		if _, statErr := os.Stat(indexPath); statErr == nil {
			ret[binding.Baseline] = purgeRef{name: "sync baseline"}
		} else if !errors.Is(statErr, os.ErrNotExist) {
			return nil, "", statErr
		}
	}
	refsDir := filepath.Join(store.Path, "refs")
	info, err := os.Lstat(refsDir)
	if errors.Is(err, os.ErrNotExist) {
		return ret, "", nil
	}
	if err != nil {
		return nil, "", err
	}
	if !info.IsDir() {
		return nil, "", ErrInvalidSnapshotRef
	}
	latestPath := filepath.Join(refsDir, "latest")
	err = filepath.Walk(refsDir, func(path string, info os.FileInfo, err error) error {
		if nil != err {
			return err
		}

		if info.IsDir() {
			return nil
		}

		if !info.Mode().IsRegular() || 42 < info.Size() {
			logging.LogWarnf("ref file [%s] is invalid", path)
			return errors.New("invalid ref file [" + path + "]")
		}

		data, err := os.ReadFile(path)
		if nil != err {
			return err
		}

		content := strings.TrimSpace(string(data))
		if 40 != len(content) {
			logging.LogWarnf("ref file [%s] is invalid", path)
			return errors.New("invalid ref file [" + path + "]")
		}
		if _, err := hex.DecodeString(content); err != nil {
			return errors.New("invalid ref file [" + path + "]")
		}

		if path == latestPath {
			latest = content
		}
		// 同一快照也可能被当前引用或同步基点使用，此时不能按历史标签处理。
		name := filepath.ToSlash(strings.TrimPrefix(path, refsDir+string(filepath.Separator)))
		ref := purgeRef{name: name, historical: strings.HasPrefix(name, "tags/")}
		if previous, ok := ret[content]; !ok || previous.historical || path == latestPath {
			ret[content] = ref
		}
		return nil
	})
	return
}

func (store *Store) PutIndex(index *entity.Index) error {
	_, err := store.putIndex(index)
	return err
}

// 返回与落盘内容一致的编码，上传时无需重新打开可能已变化的索引文件。
func (store *Store) putIndex(index *entity.Index) (data []byte, err error) {
	dir, file, err := store.indexAbsPath(index.ID)
	if nil != err {
		return
	}
	if err = os.MkdirAll(dir, 0755); nil != err {
		return nil, errors.New("put index failed: " + err.Error())
	}

	data, err = gulu.JSON.MarshalJSON(index)
	if nil != err {
		return nil, errors.New("put index failed: " + err.Error())
	}

	// Index 仅压缩，不加密
	data = store.compressEncoder.EncodeAll(data, nil)

	err = gulu.File.WriteFileSafer(file, data, 0644)
	if nil != err {
		return nil, errors.New("put index failed: " + err.Error())
	}

	created := time.UnixMilli(index.Created)
	if err = os.Chtimes(file, created, created); nil != err {
		logging.LogWarnf("change index [%s] time failed: %s", index.ID, err.Error())
	}

	indexCache.Set(store.cachePrefix+index.ID, index, int64(len(data)))
	return
}

func (store *Store) GetIndex(id string) (ret *entity.Index, err error) {
	return store.getIndex(id, true)
}

func (store *Store) getIndex(id string, useCache bool) (*entity.Index, error) {
	index, _, err := store.readIndex(id, useCache)
	return index, err
}

// 备份需要与校验时完全一致的原始字节。允许使用缓存的调用方无需读取原始文件。
func (store *Store) readIndex(id string, useCache bool) (ret *entity.Index, encoded []byte, err error) {
	_, file, err := store.indexAbsPath(id)
	if nil != err {
		return
	}

	if useCache {
		if cached, _ := indexCache.Get(store.cachePrefix + id); cached != nil {
			return cached.(*entity.Index), nil, nil
		}
	}

	encoded, err = os.ReadFile(file)
	if nil != err {
		return
	}

	// Index 没有加密，直接解压
	data, err := store.compressDecoder.DecodeAll(encoded, nil)
	if nil == err {
		ret = &entity.Index{}
		err = gulu.JSON.UnmarshalJSON(data, ret)
	}
	if nil != err {
		return
	}

	indexCache.Set(store.cachePrefix+id, ret, int64(len(data)))
	return
}

func (store *Store) PutFile(file *entity.File) error {
	return store.putFile(file, nil)
}

// 下载时直接保留已通过解码和文件 ID 校验的密文。重新加密会让下次校验无法复用云端摘要。
func (store *Store) putFile(file *entity.File, encoded []byte) (err error) {
	dir, f, err := store.objectAbsPath(file.ID)
	if err != nil {
		return err
	}
	if gulu.File.IsExist(f) {
		return
	}
	if err = os.MkdirAll(dir, 0755); nil != err {
		return errors.New("put failed: " + err.Error())
	}

	if encoded == nil {
		data, marshalErr := gulu.JSON.MarshalJSON(file)
		if marshalErr != nil {
			return errors.New("put file failed: " + marshalErr.Error())
		}
		if encoded, err = store.encodeData(data); err != nil {
			return
		}
	}

	err = gulu.File.WriteFileSafer(f, encoded, 0644)
	if nil != err {
		return errors.New("put file failed: " + err.Error())
	}

	fileCache.Set(store.cachePrefix+file.ID, file, int64(len(encoded)))
	return
}

func (store *Store) GetFile(id string) (ret *entity.File, err error) {
	cached, _ := fileCache.Get(store.cachePrefix + id)
	if nil != cached {
		ret = cached.(*entity.File)
		return
	}
	return store.readFile(id)
}

func (store *Store) readFile(id string) (ret *entity.File, err error) {
	_, file, err := store.objectAbsPath(id)
	if err != nil {
		return
	}
	data, err := os.ReadFile(file)
	if nil != err {
		return
	}
	return store.decodeFile(id, data)
}

func (store *Store) decodeFile(id string, data []byte) (ret *entity.File, err error) {
	if data, err = store.decodeData(data); nil != err {
		return
	}
	ret = &entity.File{}
	err = gulu.JSON.UnmarshalJSON(data, ret)
	if nil != err {
		ret = nil
		return
	}

	fileCache.Set(store.cachePrefix+id, ret, int64(len(data)))
	return
}

func (store *Store) PutChunk(chunk *entity.Chunk) error {
	return store.putChunk(chunk, nil)
}

// encoded 仅用于已经解码并与分块 ID 核对过的云端数据。
func (store *Store) putChunk(chunk *entity.Chunk, encoded []byte) (err error) {
	dir, file, err := store.objectAbsPath(chunk.ID)
	if err != nil {
		return err
	}
	filelock.Lock(file)
	defer filelock.Unlock(file)
	if gulu.File.IsExist(file) {
		// 重用已有分块前核对内容，不能让新快照引用已损坏的分块或覆盖不可读的旧数据。
		_, _, err = store.readChunkLocked(chunk.ID, file)
		return
	}

	if err = os.MkdirAll(dir, 0755); nil != err {
		return errors.New("put chunk failed: " + err.Error())
	}

	if encoded == nil {
		if encoded, err = store.encodeData(chunk.Data); err != nil {
			return
		}
	}

	err = gulu.File.WriteFileSafer(file, encoded, 0644)
	if nil != err {
		return errors.New("put chunk failed: " + err.Error())
	}
	return
}

func (store *Store) GetChunk(id string) (ret *entity.Chunk, err error) {
	ret, _, err = store.readChunk(id)
	return
}

// 同时返回校验过的原始字节，上传无需再次打开对象文件。
func (store *Store) readChunk(id string) (ret *entity.Chunk, encoded []byte, err error) {
	_, file, err := store.objectAbsPath(id)
	if err != nil {
		return
	}
	filelock.Lock(file)
	defer filelock.Unlock(file)
	return store.readChunkLocked(id, file)
}

func (store *Store) readChunkLocked(id, file string) (ret *entity.Chunk, encoded []byte, err error) {
	encoded, err = os.ReadFile(file)
	if nil != err {
		return
	}
	data, err := store.decodeData(encoded)
	if nil != err {
		return
	}
	// 下载时核验过的分块仍可能在本地被放错位置，不能仅凭能解码就用于恢复。
	if util.Hash(data) != id {
		return nil, nil, fmt.Errorf("%w: snapshot chunk mismatch [%s]", ErrInconsistentIndexedFile, id)
	}
	ret = &entity.Chunk{ID: id, Data: data}
	return
}

func (store *Store) Remove(id string) (err error) {
	_, file, err := store.objectAbsPath(id)
	if err != nil {
		return err
	}
	err = os.Remove(file)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	return
}

func (store *Store) Stat(id string) (stat os.FileInfo, err error) {
	_, file, err := store.objectAbsPath(id)
	if err != nil {
		return
	}
	stat, err = os.Stat(file)
	return
}

// IndexAbsPath 返回索引文件路径，调用方需保证 id 通过 util.IsValidID。
func (store *Store) IndexAbsPath(id string) (dir, file string) {
	dir = filepath.Join(store.Path, "indexes")
	file = filepath.Join(dir, id)
	return
}

// indexAbsPath 校验索引 ID 并保证结果仍在 indexes 目录内，索引 ID 可能来自远端。
func (store *Store) indexAbsPath(id string) (dir, file string, err error) {
	if !util.IsValidID(id) {
		err = errInvalidIndexID
		return
	}
	dir, file = store.IndexAbsPath(id)
	if filepath.Dir(file) != dir {
		err = errInvalidIndexID
		return
	}
	return
}

// AbsPath 返回对象的目录和文件路径，ID 无效时两个路径均为空。
func (store *Store) AbsPath(id string) (dir, file string) {
	dir, file, _ = store.objectAbsPath(id)
	return
}

func (store *Store) objectAbsPath(id string) (dir, file string, err error) {
	key, err := objectKey(id)
	if err != nil {
		return "", "", err
	}
	file = filepath.Join(store.Path, filepath.FromSlash(key))
	return filepath.Dir(file), file, nil
}

func objectKey(id string) (string, error) {
	if !util.IsValidID(id) {
		return "", errInvalidObjectID
	}
	return "objects/" + id[:2] + "/" + id[2:], nil
}

func (store *Store) encodeData(data []byte) ([]byte, error) {
	data = store.compressEncoder.EncodeAll(data, nil)
	return encryption.AesEncrypt(data, store.AesKey)
}

const minimumEncryptedObjectSize = 28

func (store *Store) decodeData(data []byte) (ret []byte, err error) {
	if len(data) < minimumEncryptedObjectSize {
		return nil, errors.New("invalid encrypted object")
	}
	ret, err = encryption.AesDecrypt(data, store.AesKey)
	if nil != err {
		return
	}
	ret, err = store.compressDecoder.DecodeAll(ret, nil)
	return
}

var fileCache, _ = ristretto.NewCache(&ristretto.Config{
	NumCounters: 200000,
	MaxCost:     1000 * 1000 * 32, // 1 个文件按 300 字节计算，32MB 大概可以缓存 10W 个文件实例
	BufferItems: 64,
})

var indexCache, _ = ristretto.NewCache(&ristretto.Config{
	NumCounters: 200000,
	MaxCost:     1000 * 1000 * 128, // 1 个文件按 300K 字节（大约 1.5W 个文件）计算，128MB 大概可以缓存 400 个索引
	BufferItems: 64,
})

func (store *Store) cacheFile(file *entity.File) {
	key := store.cachePrefix + file.ID
	// 连续扫描时大部分记录已在缓存中。旧版 ID 可能相同，仍需逐项核对时间和分块。
	if entry, ok := fileCache.Get(key); ok {
		cached := entry.(*entity.File)
		if cached.ID == file.ID && cached.Path == file.Path && cached.Updated == file.Updated && equalFileContent(cached, file) {
			return
		}
	}
	fileCache.Set(key, file, 256 /* 直接使用合理的均值以免进行实际计算消耗性能 */)
}
