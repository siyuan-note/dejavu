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

package cloud

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path"
	"path/filepath"
	"sort"
	"strings"
	"time"

	"github.com/88250/gulu"
	"github.com/siyuan-note/dejavu/entity"
	"github.com/siyuan-note/dejavu/util"
	"github.com/siyuan-note/logging"
)

// Local 描述了本地文件系统服务实现。
type Local struct {
	*BaseCloud
}

func NewLocal(baseCloud *BaseCloud) (local *Local) {
	local = &Local{
		BaseCloud: baseCloud,
	}
	return
}

func (local *Local) CreateRepo(name string) (err error) {
	repoPath := path.Join(local.Local.Endpoint, name)
	err = os.MkdirAll(repoPath, 0755)
	return
}

func (local *Local) RemoveRepo(name string) (err error) {
	repoPath := path.Join(local.Local.Endpoint, name)
	err = os.RemoveAll(repoPath)
	return
}

func (local *Local) GetRepos() (repos []*Repo, size int64, err error) {
	repos, err = local.listRepos()
	if err != nil {
		return
	}

	for _, repo := range repos {
		size += repo.Size
	}
	return
}

func (local *Local) UploadObject(filePath string, overwrite bool) (length int64, err error) {
	absFilePath := filepath.Join(local.Conf.RepoPath, filePath)
	file, err := os.Open(absFilePath)
	if err != nil {
		return
	}
	defer file.Close()

	info, err := file.Stat()
	if err != nil {
		return
	}
	return local.upload(filePath, file, info.Size(), overwrite)
}

func (local *Local) UploadBytes(filePath string, data []byte, overwrite bool) (length int64, err error) {
	return local.upload(filePath, bytes.NewReader(data), int64(len(data)), overwrite)
}

func (local *Local) upload(filePath string, body io.Reader, size int64, overwrite bool) (int64, error) {
	key := filepath.Join(local.getCurrentRepoDirPath(), filePath)
	if !overwrite {
		if _, err := os.Lstat(key); err == nil {
			return 0, nil
		} else if !os.IsNotExist(err) {
			return 0, err
		}
	}

	folder := filepath.Dir(key)
	if err := os.MkdirAll(folder, 0755); err != nil {
		return 0, err
	}
	// 新建和覆盖都先写到同一目录的临时文件。源文件可能在 Stat 后被改写，正常 EOF 也不足以证明已读到预期长度。
	temp := filepath.Join(folder, ".upload-"+util.RandHash())
	mode := os.FileMode(0644)
	if overwrite {
		mode = 0600
	}
	file, err := os.OpenFile(temp, os.O_WRONLY|os.O_CREATE|os.O_EXCL, mode)
	if err != nil {
		return 0, err
	}
	defer os.Remove(temp)
	defer file.Close()
	length, err := io.Copy(file, body)
	if err != nil {
		return 0, err
	}
	if length != size {
		return 0, fmt.Errorf("%w: local upload size changed from %d to %d", ErrCloudCheckFailed, size, length)
	}
	if err = file.Sync(); err != nil {
		return 0, err
	}
	if err = file.Close(); err != nil {
		return 0, err
	}
	if overwrite {
		if err = os.Chmod(temp, 0644); err != nil {
			return 0, err
		}
		// 保留 Windows 目标文件短暂被占用时的替换重试。
		for attempt := 0; ; attempt++ {
			if err = os.Rename(temp, key); err == nil {
				return length, nil
			}
			if attempt >= 2 || (!errors.Is(err, fs.ErrPermission) && !strings.Contains(strings.ToLower(err.Error()), "used by another process")) {
				return 0, err
			}
			time.Sleep(200 * time.Millisecond)
		}
	}
	// 只创建不可变对象时，目标路径上的并发创建由文件系统裁决。
	if err = publishLocalUpload(temp, key); err != nil {
		if errors.Is(err, os.ErrExist) {
			return 0, nil
		}
		return 0, err
	}
	return length, nil
}

func (local *Local) DownloadObject(filePath string) (data []byte, err error) {
	key := path.Join(local.getCurrentRepoDirPath(), filePath)
	data, err = os.ReadFile(key)
	if err != nil {
		if os.IsNotExist(err) {
			err = ErrCloudObjectNotFound
		}
		return
	}

	//logging.LogInfof("downloaded object [%s]", key)
	return
}

func (local *Local) RemoveObject(filePath string) (err error) {
	key := path.Join(local.getCurrentRepoDirPath(), filePath)
	err = os.Remove(key)
	if err != nil {
		if os.IsNotExist(err) {
			err = nil
		} else {
			logging.LogErrorf("remove object [%s] failed: %s", key, err)
		}
		return
	}

	//logging.LogInfof("removed object [%s]", key)
	return
}

func (local *Local) ListObjects(pathPrefix string) (map[string]*entity.ObjectInfo, error) {
	objects := map[string]*entity.ObjectInfo{}
	root := filepath.Join(local.getCurrentRepoDirPath(), pathPrefix)
	err := filepath.WalkDir(root, func(name string, entry fs.DirEntry, err error) error {
		if err != nil {
			if name == root && errors.Is(err, fs.ErrNotExist) {
				return nil
			}
			return err
		}
		if entry.IsDir() {
			return nil
		}
		if !entry.Type().IsRegular() {
			return &fs.PathError{Op: "list objects", Path: name, Err: fs.ErrInvalid}
		}
		rel, err := filepath.Rel(root, name)
		if err != nil {
			return err
		}
		info, err := entry.Info()
		if err != nil {
			return err
		}
		key := filepath.ToSlash(rel)
		objects[key] = &entity.ObjectInfo{Path: key, Size: info.Size(), LastModified: info.ModTime()}
		return nil
	})
	return objects, err
}

func (local *Local) GetTags() (tags []*Ref, err error) {
	return readRepositoryRefs(local, "refs/tags/")
}

func (local *Local) GetIndexes(page int) (indexes []*entity.Index, pageCount, totalCount int, err error) {
	return readRepositoryPage(local, page)
}

func (local *Local) GetRefsFiles() (fileIDs []string, refs []*Ref, err error) {
	return readReferencedFiles(local)
}

func (local *Local) GetChunks(checkChunkIDs []string) (chunkIDs []string, err error) {
	repoObjectsPath := path.Join(local.getCurrentRepoDirPath(), "objects")
	var keys []string
	for _, chunkID := range checkChunkIDs {
		key := path.Join(repoObjectsPath, chunkID[:2], chunkID[2:])
		keys = append(keys, key)
	}

	notFound, err := local.getNotFound(keys)
	if err != nil {
		return
	}

	var notFoundChunkIDs []string
	for _, key := range notFound {
		chunkID := strings.TrimPrefix(key, repoObjectsPath)
		chunkID = strings.ReplaceAll(chunkID, "/", "")
		notFoundChunkIDs = append(notFoundChunkIDs, chunkID)
	}

	chunkIDs = append(chunkIDs, notFoundChunkIDs...)
	chunkIDs = gulu.Str.RemoveDuplicatedElem(chunkIDs)
	if 1 > len(chunkIDs) {
		chunkIDs = []string{}
	}
	return
}

// func (local *Local) GetStat() (stat *Stat, err error)

func (local *Local) GetIndex(id string) (index *entity.Index, err error) {
	return readRepositoryIndex(local, id)
}

func (local *Local) GetConcurrentReqs() (ret int) {
	ret = local.Local.ConcurrentReqs
	if ret < 1 {
		ret = 16
	}
	if ret > 1024 {
		ret = 1024
	}
	return
}

func (local *Local) GetConf() *Conf {
	return local.Conf
}

func (local *Local) GetAvailableSize() int64 {
	return util.GetFreeDiskSpace(local.Local.Endpoint)
}

func (local *Local) AddTraffic(*Traffic) {
	return
}

func (local *Local) listRepos() (repos []*Repo, err error) {
	entries, err := os.ReadDir(local.Local.Endpoint)
	if err != nil {
		logging.LogErrorf("list repos [%s] failed: %s", local.Local.Endpoint, err)
		return
	}

	for _, entry := range entries {
		if !entry.IsDir() {
			continue
		}

		entryInfo, infoErr := entry.Info()
		if infoErr != nil {
			err = infoErr
			logging.LogErrorf("get repo [%s] info failed: %s", path.Join(local.Local.Endpoint, entry.Name()), err)
			return
		}
		repos = append(repos, &Repo{
			Name:    entry.Name(),
			Size:    entryInfo.Size(),
			Updated: entryInfo.ModTime().Local().Format("2006-01-02 15:04:05"),
		})
	}
	sort.Slice(repos, func(i, j int) bool { return repos[i].Name < repos[j].Name })
	return
}

func (local *Local) getNotFound(keys []string) (ret []string, err error) {
	if 1 > len(keys) {
		return
	}
	for _, key := range keys {
		info, statErr := os.Stat(key)
		if statErr != nil || !info.Mode().IsRegular() || info.Size() <= 0 {
			ret = append(ret, key)
		}
	}
	return
}

func (local *Local) getCurrentRepoDirPath() string {
	return path.Join(local.Local.Endpoint, local.Dir)
}
