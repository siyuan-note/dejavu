package dejavu

import (
	"bytes"
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"maps"
	"math"
	"math/rand/v2"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"time"

	"github.com/88250/gulu"
	"github.com/siyuan-note/dejavu/entity"
	"github.com/siyuan-note/dejavu/util"
	"github.com/siyuan-note/logging"
	"github.com/vmihailenco/msgpack/v5"
)

// PurgeWithRetention 按快照创建时间保留最近 days 天的索引。当天全部保留，往日保留最后一份并随机补足 daily 份。
// 保留计划和清理共用仓库锁，保证刚创建的快照不会因为缺席前一次扫描而被删除。
func (repo *Repo) PurgeWithRetention(ctx context.Context, days, daily int) (*entity.PurgeStat, error) {
	if days < 1 || int64(days) > math.MaxInt64/dayMillis || daily < 1 {
		return nil, errors.New("invalid snapshot retention")
	}
	return repo.purge(ctx, nil, &indexRetention{days: days, daily: daily})
}

const dayMillis = int64(24 * time.Hour / time.Millisecond)

// 各来源已经补齐的历史附件都可以离线恢复。只保护本地已有的分块，清理不触发下载。
func (repo *Repo) retainSyncHistoryChunks(ctx context.Context, objects map[string]bool) error {
	return repo.visitSyncHistoryAssets(ctx, true, func(_ string, state assetDownloadState) error {
		for _, file := range state.Deferred {
			for _, chunk := range file.Chunks {
				objects[chunk] = true
			}
		}
		return nil
	})
}

type indexRetention struct {
	days, daily int
}

// 快照 ID 与索引内容无关，旧版文件 ID 也没有绑定分块。只在准备删除时重新核对这些数据。
type purgeRecord struct {
	id   string
	kind purgeRecordKind
}

type purgeRecordKind uint8

const (
	purgeIndex purgeRecordKind = iota
	purgeLegacyFile
	purgeVerifiedChunk
	purgeCheckIndex
	purgeFullLatest
)

type purgeVersions map[purgeRecord][sha256.Size]byte

func readPurgeMetadata(name string, packed *bytes.Buffer) ([]byte, error) {
	f, err := os.Open(name)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	packed.Reset()
	if _, err = packed.ReadFrom(f); err != nil {
		return nil, err
	}
	return packed.Bytes(), nil
}

func (versions purgeVersions) check(ctx context.Context, store *Store) error {
	var packed bytes.Buffer
	for key, expected := range versions {
		if isCancelled(ctx) {
			return nil
		}
		var name string
		switch key.kind {
		case purgeLegacyFile, purgeVerifiedChunk:
			_, name = store.AbsPath(key.id)
		case purgeCheckIndex:
			name = filepath.Join(store.Path, "check", "indexes", key.id)
		case purgeFullLatest:
			name = filepath.Join(store.Path, "full-latest.json")
		case purgeIndex:
			_, name = store.IndexAbsPath(key.id)
		}
		data, err := readPurgeMetadata(name, &packed)
		if err == nil && sha256.Sum256(data) == expected {
			continue
		}
		if key.kind == purgeLegacyFile {
			fileCache.Del(store.cachePrefix + key.id)
		} else if key.kind == purgeIndex {
			indexCache.Del(store.cachePrefix + key.id)
		}
		if err != nil {
			return err
		}
		return fmt.Errorf("snapshot metadata changed during purge: %s", key.id)
	}
	return nil
}

type indexTime struct {
	ID      string `json:"id"`
	Created int64  `json:"created"`
}

func (policy indexRetention) selectIndexes(ctx context.Context, store *Store, ids map[string]bool, now time.Time, versions purgeVersions) ([]string, error) {
	cutoff := now.UnixMilli() - int64(policy.days)*dayMillis
	today := now.Format(time.DateOnly)
	days := map[string][]indexTime{}
	var keep []string
	var buf []byte
	var packed bytes.Buffer
	for id := range ids {
		if isCancelled(ctx) {
			return nil, nil
		}
		// 复制或恢复后，文件修改时间可能与创建时间不符。只解析保留计划所需的两个字段，避免常驻所有文件列表。
		_, name := store.IndexAbsPath(id)
		data, err := readPurgeMetadata(name, &packed)
		if err != nil {
			return nil, err
		}
		versions[purgeRecord{id: id, kind: purgeIndex}] = sha256.Sum256(data)
		buf, err = store.compressDecoder.DecodeAll(data, buf[:0])
		if err != nil {
			return nil, err
		}
		var index indexTime
		if err = gulu.JSON.UnmarshalJSON(buf, &index); err != nil {
			return nil, err
		}
		if index.ID != id || index.Created <= 0 {
			return nil, fmt.Errorf("%w: %s", ErrInvalidSnapshotIndex, id)
		}
		if index.Created < cutoff {
			continue
		}
		date := time.UnixMilli(index.Created).In(now.Location()).Format(time.DateOnly)
		if date == today {
			keep = append(keep, id)
			continue
		}
		group := append(days[date], index)
		if index.Created > group[0].Created || index.Created == group[0].Created && id > group[0].ID {
			group[0], group[len(group)-1] = index, group[0]
		}
		days[date] = group
	}
	for _, group := range days {
		// 首项固定为当日最后一份，其余无放回抽取。
		for i := 0; i < min(policy.daily, len(group)); i++ {
			if i > 0 && len(group) > policy.daily {
				j := i + rand.IntN(len(group)-i)
				group[i], group[j] = group[j], group[i]
			}
			keep = append(keep, group[i].ID)
		}
	}
	return keep, nil
}

// 标记阶段只信任磁盘上的记录。多个快照共享的文件只读取一次。
type localPurgePlan struct {
	objects        map[string]bool
	checks         map[string]bool
	requiredChunks map[string]bool
}

func (store *Store) markPurgeObjects(ctx context.Context, refs []string, sources map[string]purgeRef, latest string, deferred func(*entity.File) bool, versions purgeVersions) (*localPurgePlan, error) {
	plan := &localPurgePlan{
		objects:        map[string]bool{},
		checks:         map[string]bool{},
		requiredChunks: map[string]bool{},
	}
	// 全量下载中断后，已写入工作区的版本可能尚未进入任何本地快照。重试合并仍要核对这些文件。
	if err := store.visitSyncCheckout("", func(file *entity.File, _ bool) {
		plan.objects[file.ID] = true
		for _, id := range file.Chunks {
			plan.objects[id] = true
		}
	}); err != nil {
		return nil, err
	}
	var packed bytes.Buffer
	files := map[string]*entity.File{}
	verifiedChunks := map[string]int64{}
	seen := map[string]bool{}
	for _, id := range refs {
		if isCancelled(ctx) {
			return nil, nil
		}
		indexCache.Del(store.cachePrefix + id)
		index, encoded, err := store.readIndex(id, false)
		if err != nil {
			return nil, err
		}
		key := purgeRecord{id: id, kind: purgeIndex}
		version := sha256.Sum256(encoded)
		if previous, ok := versions[key]; ok && previous != version {
			indexCache.Del(store.cachePrefix + id)
			return nil, fmt.Errorf("snapshot changed during purge: %s", id)
		}
		versions[key] = version
		ref := sources[id]
		var invalid string
		switch {
		case index.ID != id:
			invalid = "index ID mismatch"
		case !index.VerifyAESKey(store.AesKey):
			invalid = "key verification failed"
		case validateSyncIndex(index) != nil:
			invalid = fmt.Sprintf("invalid file list (count %d, files %d, size %d)", index.Count, len(index.Files), index.Size)
		}
		if invalid != "" {
			indexCache.Del(store.cachePrefix + id)
			return nil, fmt.Errorf("%w: %s (%s): %s", ErrInvalidSnapshotIndex, id, ref.name, invalid)
		}
		if index.CheckIndexID != "" {
			plan.checks[index.CheckIndexID] = true
		}
		clear(seen)
		var expected map[string][]string
		loaded := false
		var digest fileVersionsDigest
		if len(index.FileVersionsMAC) != 0 {
			digest = store.newFileVersionsDigest(id)
		}
		allLegacy := true
		var size int64
		for _, fileID := range index.Files {
			if isCancelled(ctx) {
				return nil, nil
			}
			file, ok := files[fileID]
			if !ok {
				file, err = store.readPurgeFile(fileID, versions, &packed)
				if err != nil {
					return nil, err
				}
				files[fileID] = file
				plan.objects[fileID] = true
				// 最新快照先于历史快照扫描。历史快照可能只有云端分块，当前快照只有明确延期的资源可以缺少本地分块。
				required := id == latest && (deferred == nil || !deferred(file))
				for _, chunkID := range file.Chunks {
					plan.objects[chunkID] = true
					if required {
						plan.requiredChunks[chunkID] = true
					}
				}
			}
			if digest.mac != nil {
				digest.add(file)
			}
			if _, legacy := versions[purgeRecord{id: fileID, kind: purgeLegacyFile}]; legacy {
				if !loaded {
					expected, err = store.purgeLegacyChunks(index, id == latest, versions, &packed)
					if err != nil {
						return nil, err
					}
					loaded = true
				}
				if expected != nil && !slices.Equal(expected[fileID], file.Chunks) {
					return nil, fmt.Errorf("%w: legacy file %s disagrees with snapshot %s", ErrInconsistentIndexedFile, fileID, id)
				}
			} else {
				allLegacy = false
			}
			if seen[file.Path] {
				return nil, fmt.Errorf("%w: %s (%s): duplicate path at file %s", ErrInvalidSnapshotIndex, id, ref.name, fileID)
			}
			if file.Size > math.MaxInt64-size {
				return nil, fmt.Errorf("%w: %s (%s): size overflow", ErrInvalidSnapshotIndex, id, ref.name)
			}
			seen[file.Path] = true
			size += file.Size
		}
		if err = digest.check(index); err != nil {
			return nil, err
		}
		if (index.Size != 0 || index.AesKeyVerifyVal != "") && size != index.Size {
			detail := fmt.Sprintf("%s (%s): index size %d, file total %d", id, ref.name, index.Size, size)
			if !ref.historical || !allLegacy || index.Count != len(index.Files) ||
				len(index.FileVersionsMAC) != 0 || len(index.LegacyObjectsMAC) != 0 {
				return nil, fmt.Errorf("%w: %s", ErrInvalidSnapshotIndex, detail)
			}
			// 旧版同路径同秒的另一版文件也能通过 ID 校验。仅当该快照的独立清单已逐项核对分块，
			// 且本地可恢复所有文件时，才把差异视为汇总错误。缺少清单时保留其他快照和散落的原分块。
			if expected == nil {
				return nil, fmt.Errorf("%w: %s, cannot verify legacy file versions without a local check index", ErrInvalidSnapshotIndex, detail)
			}
			for _, fileID := range index.Files {
				file := files[fileID]
				if !validRecoveryFile(file, fileID) {
					return nil, fmt.Errorf("%w: %s, invalid legacy file %s", ErrInconsistentIndexedFile, detail, fileID)
				}
				err = store.verifyPurgeFileChunks(ctx, file, verifiedChunks, versions)
				if isCancelled(ctx) {
					return nil, nil
				}
				if err != nil {
					return nil, fmt.Errorf("%s: %w", detail, err)
				}
			}
			logging.LogWarnf("retaining verified legacy snapshot during local purge: %s", detail)
		}
	}
	for id := range verifiedChunks {
		plan.requiredChunks[id] = true
	}
	return plan, nil
}

// 仅用于总大小异常的历史快照。共享分块只解码一次，删除前与文件记录、校验清单一起复核磁盘版本。
func (store *Store) verifyPurgeFileChunks(ctx context.Context, file *entity.File, verified map[string]int64, versions purgeVersions) error {
	remaining := file.Size
	for _, id := range file.Chunks {
		if isCancelled(ctx) {
			return ctx.Err()
		}
		size, ok := verified[id]
		if !ok {
			chunk, encoded, err := store.readChunk(id)
			if errors.Is(err, os.ErrNotExist) {
				return fmt.Errorf("%w: %s", ErrMissingSnapshotChunk, id)
			}
			if err != nil {
				return fmt.Errorf("%w: cannot verify chunk %s: %w", ErrInconsistentIndexedFile, id, err)
			}
			size = int64(len(chunk.Data))
			verified[id] = size
			versions[purgeRecord{id: id, kind: purgeVerifiedChunk}] = sha256.Sum256(encoded)
		}
		remaining -= size
		if remaining < 0 {
			break
		}
	}
	if remaining != 0 {
		return fmt.Errorf("%w: chunk sizes disagree with file %s", ErrInconsistentIndexedFile, file.ID)
	}
	return nil
}

// 官方云发布后本地可能留有同一快照的校验清单。其他后端也可能记录清单 ID，
// 但没有保存清单。当前快照还可以用文件列表完全一致的本地完整索引核对旧文件。
func (store *Store) purgeLegacyChunks(index *entity.Index, latest bool, versions purgeVersions, packed *bytes.Buffer) (map[string][]string, error) {
	if id := index.CheckIndexID; id != "" {
		if !util.IsValidID(id) {
			return nil, ErrInvalidSnapshotIndex
		}
		data, err := readPurgeMetadata(filepath.Join(store.Path, "check", "indexes", id), packed)
		if err == nil {
			versions[purgeRecord{id: id, kind: purgeCheckIndex}] = sha256.Sum256(data)
			raw, err := store.compressDecoder.DecodeAll(data, nil)
			if err != nil {
				return nil, err
			}
			chunks, err := decodeLegacyFileChunks(index, raw)
			if err != nil {
				return nil, fmt.Errorf("%w: inconsistent local check index %s", ErrInvalidSnapshotIndex, id)
			}
			return chunks, nil
		}
		if !errors.Is(err, os.ErrNotExist) {
			return nil, err
		}
	}
	if !latest {
		return nil, nil
	}
	// 完整索引是可丢弃的加速缓存。忽略失效的缓存，不调用会回填缓存或删除文件的 getFullLatest。
	data, err := readPurgeMetadata(filepath.Join(store.Path, "full-latest.json"), packed)
	var full FullIndex
	if err != nil || msgpack.Unmarshal(data, &full) != nil || full.ID != index.ID || len(full.Files) != len(index.Files) {
		return nil, nil
	}
	chunks := make(map[string][]string, len(full.Files))
	for i, file := range full.Files {
		if !validRecoveryFile(file, index.Files[i]) {
			return nil, nil
		}
		chunks[file.ID] = file.Chunks
	}
	versions[purgeRecord{id: index.ID, kind: purgeFullLatest}] = sha256.Sum256(data)
	return chunks, nil
}
func (store *Store) readPurgeFile(id string, versions purgeVersions, packed *bytes.Buffer) (*entity.File, error) {
	fileCache.Del(store.cachePrefix + id)
	_, name, err := store.objectAbsPath(id)
	if err != nil {
		return nil, err
	}
	data, err := readPurgeMetadata(name, packed)
	if err != nil {
		return nil, err
	}
	version := sha256.Sum256(data)
	file, err := store.decodeFile(id, data)
	if err != nil {
		return nil, err
	}
	contentID := file.ContentID()
	if file.ID != id || (contentID != id && !matchesLegacyFileID(file)) || file.Path == "" || file.Size < 0 || len(file.Chunks) == 0 ||
		slices.ContainsFunc(file.Chunks, func(chunk string) bool { return !util.IsValidID(chunk) }) {
		fileCache.Del(store.cachePrefix + id)
		return nil, fmt.Errorf("%w: %s", ErrInconsistentIndexedFile, id)
	}
	if contentID != id {
		versions[purgeRecord{id: id, kind: purgeLegacyFile}] = version
	}
	return file, nil
}

// 在遍历对象目录时顺带检查当前快照的分块。Windows 的目录项已包含文件大小，无需再打开每个分块。
func (plan *localPurgePlan) unreferencedObjects(ctx context.Context, dir string) ([]string, error) {
	entries, err := os.ReadDir(dir)
	if err != nil {
		return nil, err
	}
	var unused []string
	for _, entry := range entries {
		if isCancelled(ctx) {
			return nil, nil
		}
		if !entry.IsDir() || len(entry.Name()) != 2 {
			continue
		}
		shard, err := os.ReadDir(filepath.Join(dir, entry.Name()))
		if err != nil {
			return nil, err
		}
		for _, obj := range shard {
			id := entry.Name() + obj.Name()
			if !obj.Type().IsRegular() || !util.IsValidID(id) {
				continue
			}
			if plan.requiredChunks[id] {
				info, err := obj.Info()
				if err != nil {
					return nil, err
				}
				if !info.Mode().IsRegular() || info.Size() < minimumEncryptedObjectSize {
					return nil, fmt.Errorf("%w: %s", ErrInconsistentIndexedFile, id)
				}
				delete(plan.requiredChunks, id)
			}
			if !plan.objects[id] && strings.ToLower(id) == id {
				unused = append(unused, id)
			}
		}
	}
	for id := range plan.requiredChunks {
		return nil, fmt.Errorf("%w: %s", ErrMissingSnapshotChunk, id)
	}
	return unused, nil
}

func (store *Store) purgeIndexes() (map[string]bool, error) {
	indexes := map[string]bool{}
	dir := filepath.Join(store.Path, "indexes")
	entries, err := os.ReadDir(dir)
	if errors.Is(err, os.ErrNotExist) {
		return indexes, nil
	}
	if err != nil {
		return nil, err
	}
	for _, entry := range entries {
		id := entry.Name()
		if len(id) != 40 {
			continue
		}
		if !entry.Type().IsRegular() || !util.IsValidID(id) {
			return nil, fmt.Errorf("%w: %s", ErrInvalidSnapshotIndex, id)
		}
		indexes[id] = true
	}
	return indexes, nil
}

// 进程内的仓库锁不能阻止其他进程写入。删除前再检查一次索引和引用，发现清理计划未覆盖的快照就停止。
func (store *Store) checkLocalPurgeRoots(indexes map[string]bool, retained map[string]purgeRef, latest string) error {
	current, err := store.purgeIndexes()
	if err != nil {
		return err
	}
	refs, head, err := store.readRefs()
	if err != nil {
		return err
	}
	if !maps.Equal(indexes, current) || head != latest {
		return errors.New("snapshot indexes changed during purge")
	}
	for id, ref := range refs {
		if previous, ok := retained[id]; !ok || previous.historical && !ref.historical {
			return fmt.Errorf("snapshot reference changed during purge: %s", id)
		}
	}
	return nil
}
