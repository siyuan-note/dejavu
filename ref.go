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
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/88250/go-humanize"
	"github.com/88250/gulu"
	"github.com/siyuan-note/dejavu/cloud"
	"github.com/siyuan-note/dejavu/entity"
	"github.com/siyuan-note/dejavu/util"
	"github.com/siyuan-note/filelock"
	"github.com/siyuan-note/logging"
	"github.com/vmihailenco/msgpack/v5"
)

var ErrNotFoundIndex = errors.New("not found index")

func (repo *Repo) Latest() (ret *entity.Index, err error) {
	latest := filepath.Join(repo.Path, "refs", "latest")
	data, err := os.ReadFile(latest)
	if errors.Is(err, os.ErrNotExist) {
		return nil, ErrNotFoundIndex
	}
	if nil != err {
		logging.LogErrorf("read latest index [%s] failed: %s", latest, err)
		return
	}
	return repo.refIndex(string(data), nil, ErrMissingLatestIndex)
}

// refIndex 只从云端补回引用指定的快照。已有索引损坏或验证失败时保留现场。
func (repo *Repo) refIndex(id string, context map[string]interface{}, missingRemote error) (*entity.Index, error) {
	if !util.IsValidID(id) {
		return nil, fmt.Errorf("%w: invalid index ID %q", ErrInvalidSnapshotRef, id)
	}
	_, file := repo.store.IndexAbsPath(id)
	var index *entity.Index
	_, err := os.Stat(file)
	if err == nil {
		index, err = repo.store.GetIndex(id)
	}
	if errors.Is(err, os.ErrNotExist) {
		if repo.cloud == nil {
			return nil, fmt.Errorf("%w: %s", ErrMissingSnapshotIndex, id)
		}
		_, index, err = repo.downloadCloudIndex(id, context)
		if errors.Is(err, cloud.ErrCloudObjectNotFound) {
			return nil, fmt.Errorf("%w: %s", missingRemote, id)
		}
		if err == nil {
			err = repo.store.PutIndex(index)
		}
	}
	if err != nil {
		return nil, err
	}
	if index.ID != id {
		return nil, fmt.Errorf("%w: %s", ErrSnapshotIndexMismatch, id)
	}
	if !index.VerifyAESKey(repo.store.AesKey) {
		return nil, cloud.ErrDecryptFailed
	}
	return index, nil
}

// FullIndex 描述了完整的索引结构。
type FullIndex struct {
	ID    string         `json:"id"`
	Files []*entity.File `json:"files"`
	Spec  int            `json:"spec"`
}

func (repo *Repo) UpdateLatest(index *entity.Index) (err error) {
	start := time.Now()

	// 先读取所有文件记录。即使更新同一个 ID，缺少记录时也不能覆盖可用索引或推进引用。
	files, err := repo.GetFiles(index)
	if err != nil {
		return
	}
	fullIndex := &FullIndex{ID: index.ID, Files: files, Spec: 0}
	data, err := msgpack.Marshal(fullIndex)
	if err != nil {
		return
	}
	if err = repo.store.PutIndex(index); err != nil {
		return
	}

	refs := filepath.Join(repo.Path, "refs")
	if err = os.MkdirAll(refs, 0755); err != nil {
		return
	}
	// 完整索引是派生缓存，引用写入失败时会按旧引用回退，不能让引用先于快照准备完成。
	if err = gulu.File.WriteFileSafer(filepath.Join(repo.Path, "full-latest.json"), data, 0644); err != nil {
		return
	}
	if err = gulu.File.WriteFileSafer(filepath.Join(refs, "latest"), []byte(index.ID), 0644); err != nil {
		return
	}

	logging.LogInfof("updated local latest to [%s], full latest [size=%s], cost [%s]", index.String(), humanize.Bytes(uint64(len(data))), time.Since(start))
	err = repo.saveFileState(index, files)
	return
}

func (repo *Repo) getFullLatest(latest *entity.Index) (ret *FullIndex) {
	start := time.Now()

	fullLatestPath := filepath.Join(repo.Path, "full-latest.json")
	if !gulu.File.IsExist(fullLatestPath) {
		return
	}

	data, err := os.ReadFile(fullLatestPath)
	if nil != err {
		logging.LogErrorf("read full latest failed: %s", err)
		return
	}

	ret = &FullIndex{}
	if err = msgpack.Unmarshal(data, ret); nil != err {
		logging.LogErrorf("unmarshal full latest [%s] failed: %s", fullLatestPath, err)
		ret = nil
		if err = os.RemoveAll(fullLatestPath); nil != err {
			logging.LogErrorf("remove full latest [%s] failed: %s", fullLatestPath, err)
		}
		return
	}

	if ret.ID != latest.ID {
		logging.LogErrorf("full latest ID [%s] not match latest ID [%s]", ret.ID, latest.ID)
		ret = nil
		if err = os.RemoveAll(fullLatestPath); nil != err {
			logging.LogErrorf("remove full latest [%s] failed: %s", fullLatestPath, err)
		}
		return
	}

	// 完整索引只是加速缓存。先核对整份清单，避免部分记录污染文件缓存后再回退。
	if len(ret.Files) != len(latest.Files) {
		return nil
	}
	for i, file := range ret.Files {
		if !validRecoveryFile(file, latest.Files[i]) {
			return nil
		}
	}
	for _, f := range ret.Files {
		repo.store.cacheFile(f)
	}

	logging.LogInfof("got local full latest [files=%d, size=%s], cost [%s]", len(ret.Files), humanize.Bytes(uint64(len(data))), time.Since(start))
	return
}

func validateTagName(tag string) error {
	if tag == "." || !filepath.IsLocal(tag) || strings.ContainsRune(tag, 0) || !gulu.File.IsValidFilename(tag) {
		return errors.New("invalid tag name")
	}
	return nil
}

func (repo *Repo) GetTag(tag string) (id string, err error) {
	if err = validateTagName(tag); err != nil {
		return
	}
	tag = filepath.Join(repo.Path, "refs", "tags", tag)
	data, err := filelock.ReadFile(tag)
	if nil != err {
		return
	}
	id = string(data)
	return
}

func (repo *Repo) AddTag(id, tag string) (err error) {
	lock.Lock()
	defer lock.Unlock()
	return repo.addTagLocked(id, tag)
}

// 快照校验与标签写入共用调用方持有的仓库锁，避免清理穿插执行或下载完成后重复加锁。
func (repo *Repo) addTagLocked(id, tag string) (err error) {
	if err = validateTagName(tag); err != nil {
		return
	}

	_, err = repo.store.GetIndex(id)
	if nil != err {
		return
	}

	tags := filepath.Join(repo.Path, "refs", "tags")
	if err = os.MkdirAll(tags, 0755); nil != err {
		return
	}
	tag = filepath.Join(tags, tag)
	err = gulu.File.WriteFileSafer(tag, []byte(id), 0644)
	return
}

func (repo *Repo) RemoveTag(tag string) (err error) {
	if err = validateTagName(tag); err != nil {
		return
	}
	lock.Lock()
	defer lock.Unlock()
	tag = filepath.Join(repo.Path, "refs", "tags", tag)
	if !gulu.File.IsExist(tag) {
		return
	}

	err = os.Remove(tag)
	return
}
