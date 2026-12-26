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
	"context"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"maps"
	"net/http"
	"os"
	"path"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/88250/gulu"
	"github.com/siyuan-note/dejavu/entity"
	"github.com/siyuan-note/dejavu/util"
	"github.com/siyuan-note/logging"
	"github.com/studio-b12/gowebdav"
	"golang.org/x/sync/errgroup"
)

// WebDAV 描述了 WebDAV 云端存储服务实现。
type WebDAV struct {
	*BaseCloud
	Client *gowebdav.Client

	lock        sync.Mutex
	dirs        map[string]*webDAVDirectory
	verifiedRef struct{ key, etag, id string }
}

// ErrWebDAVInvalidResponse 表示端点没有返回 WebDAV 集合或同步元数据。
var ErrWebDAVInvalidResponse = errors.New("WebDAV endpoint did not return a collection or repository data")

func NewWebDAV(baseCloud *BaseCloud, client *gowebdav.Client) (ret *WebDAV) {
	ret = &WebDAV{
		BaseCloud: baseCloud,
		Client:    client,
		lock:      sync.Mutex{},
		dirs:      map[string]*webDAVDirectory{},
	}
	client.SetInterceptor(func(_ string, request *http.Request) {
		*request = *request.WithContext(ret.Context())
	})
	return
}

func (webdav *WebDAV) GetRepos() (repos []*Repo, size int64, err error) {
	repos, err = webdav.listRepos()
	if nil != err {
		return
	}

	for _, repo := range repos {
		size += repo.Size
	}
	return
}

// UploadObject 和 UploadBytes 直接向目标路径 PUT。
// overwrite 由 Cloud 接口定义，即使传入 false，同名对象也可能被覆盖。
func (webdav *WebDAV) UploadObject(filePath string, overwrite bool) (length int64, err error) {
	absFilePath := filepath.Join(webdav.Conf.RepoPath, filePath)
	file, err := os.Open(absFilePath)
	if nil != err {
		return
	}
	defer file.Close()

	info, err := file.Stat()
	if nil != err {
		return
	}
	length = info.Size()

	key := path.Join(webdav.Dir, "siyuan", "repo", filePath)
	defer func() {
		if nil != err {
			webdav.clearDirs()
		}
	}()
	folder := path.Dir(key)
	if err = webdav.mkdirAll(folder); nil != err {
		return
	}

	err = webdav.Client.WriteStreamWithLength(key, file, length, 0644)
	err = webdav.parseErr(err)
	if nil != err {
		logging.LogErrorf("upload object [%s] failed: %s", key, err)
		return
	}
	if "refs/latest" == filePath {
		// WebDAV 可能允许写入无扩展名文件，但拒绝随后读取，不能将这种上传报告为成功。
		if _, err = webdav.readMetadata(key); nil != err {
			err = webdav.parseErr(err)
			if errors.Is(err, ErrCloudObjectNotFound) {
				err = fmt.Errorf("read uploaded WebDAV refs/latest: %w", ErrCloudCheckFailed)
			}
		}
	}
	return
}

// gowebdav 不向调用方返回响应头。按请求记录版本，避免把并发传输或后续目录查询的结果配给本次正文。
type webDAVResponseKey struct{}

type webDAVResponse struct {
	etag   string
	status int
}

// ObserveWebDAVResponse 由 WebDAV 的 HTTP 传输层在返回响应前调用。不支持观察响应头时仍能通过回读核验。
func ObserveWebDAVResponse(req *http.Request, resp *http.Response) {
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return
	}
	if result, ok := req.Context().Value(webDAVResponseKey{}).(*webDAVResponse); ok {
		result.etag = resp.Header.Get("ETag")
		result.status = resp.StatusCode
	}
}

// 每次请求复制客户端，只给目标方法附加条件头并记录本次响应。
func (webdav *WebDAV) requestClient(method, header, value string, result *webDAVResponse) *gowebdav.Client {
	client := *webdav.Client
	client.SetInterceptor(func(m string, req *http.Request) {
		ctx := webdav.Context()
		if m == method {
			if result != nil {
				ctx = context.WithValue(ctx, webDAVResponseKey{}, result)
			}
			if header != "" {
				req.Header.Set(header, value)
			}
			if method == http.MethodGet {
				req.Header.Set("Cache-Control", "no-cache")
			}
		}
		*req = *req.WithContext(ctx)
	})
	return &client
}

// DownloadFileRecord 读取文件记录或清理所需的元数据，仅保留与内容一起返回的版本。
func (webdav *WebDAV) DownloadFileRecord(filePath string) ([]byte, string, error) {
	var result webDAVResponse
	data, err := webdav.requestClient(http.MethodGet, "", "", &result).Read(path.Join(webdav.Dir, "siyuan", "repo", filePath))
	return data, result.etag, webdav.parseErr(err)
}

// UploadSyncBytes 返回本次 PUT 的 ETag。服务端未提供可核对的内容摘要时由调用方核验实际写入。
func (webdav *WebDAV) UploadSyncBytes(filePath string, data []byte) (int64, string, error) {
	var result webDAVResponse
	length, err := webdav.uploadBytes(webdav.requestClient(http.MethodPut, "", "", &result), filePath, data)
	return length, result.etag, err
}

func (webdav *WebDAV) UploadBytes(filePath string, data []byte, overwrite bool) (length int64, err error) {
	return webdav.uploadBytes(webdav.Client, filePath, data)
}

func (webdav *WebDAV) uploadBytes(client *gowebdav.Client, filePath string, data []byte) (length int64, err error) {
	defer func() {
		if nil != err {
			webdav.clearDirs()
		}
	}()
	length = int64(len(data))
	key := path.Join(webdav.Dir, "siyuan", "repo", filePath)
	folder := path.Dir(key)
	err = webdav.mkdirAll(folder)
	if nil != err {
		return
	}

	err = client.Write(key, data, 0644)
	err = webdav.parseErr(err)
	if nil != err {
		logging.LogErrorf("upload object [%s] failed: %s", key, err)
		return
	}
	//logging.LogInfof("uploaded object [%s]", key)
	return
}

func (webdav *WebDAV) DownloadObject(filePath string) (data []byte, err error) {
	key := path.Join(webdav.Dir, "siyuan", "repo", filePath)
	data, err = webdav.Client.Read(key)
	if nil == err && (strings.HasPrefix(filePath, "refs/") || filePath == "lock-sync") && webDAVHTML(data) {
		return nil, ErrWebDAVInvalidResponse
	}
	err = webdav.parseErr(err)
	if nil != err {
		if "refs/latest" == filePath && errors.Is(err, ErrCloudObjectNotFound) {
			// 非空索引清单说明云端已有数据，不能把无法读取的同步指针当作空仓库。
			indexesData, readErr := webdav.Client.Read(path.Join(webdav.Dir, "siyuan", "repo", "indexes-v2.json"))
			if nil != readErr {
				if readErr = webdav.parseErr(readErr); !errors.Is(readErr, ErrCloudObjectNotFound) {
					err = readErr
				}
				return
			}
			indexesData, readErr = util.DecodeCloudMetadata(indexesData)
			if nil != readErr {
				err = readErr
				return
			}
			indexes, readErr := DecodeIndexes(indexesData)
			if readErr != nil {
				err = readErr
				return
			}
			if nil == indexes || 0 < len(indexes.Indexes) {
				err = fmt.Errorf("missing WebDAV refs/latest with existing cloud indexes: %w", ErrCloudCheckFailed)
			}
		}
		return
	}

	//logging.LogInfof("downloaded object [%s]", key)
	return
}

func (webdav *WebDAV) objectETag(key string) string {
	info, err := webdav.Client.Stat(key)
	if err != nil {
		return ""
	}
	return webDAVObjectStat(info).ETag
}

func webDAVObjectStat(info os.FileInfo) SyncObjectStat {
	// 空的多状态响应可能得到装有 nil 指针的 FileInfo，不能直接调用其方法。
	if file, ok := info.(*gowebdav.File); info == nil || (ok && file == nil) || info.IsDir() {
		return SyncObjectStat{}
	}
	stat := SyncObjectStat{Size: info.Size()}
	file, ok := info.(interface{ ETag() string })
	if !ok {
		return stat
	}
	etag := file.ETag()
	if len(etag) < 2 || etag[0] != '"' || etag[len(etag)-1] != '"' || strings.ContainsAny(etag, "\r\n") {
		return stat
	}
	stat.ETag = etag
	return stat
}

func (webdav *WebDAV) DownloadObjectIfChanged(filePath, previous string) ([]byte, string, bool, error) {
	return webdav.downloadObjectIfChanged(filePath, previous, false)
}

// DownloadSyncRef 用于锁内合并与发布。不能把目录的版本直接赋给代理返回的无版本旧引用。
func (webdav *WebDAV) DownloadSyncRef(filePath string) ([]byte, string, error) {
	data, tag, _, err := webdav.downloadObjectIfChanged(filePath, "", true)
	return data, tag, err
}

func webDAVConditionUnsupported(err error) bool {
	return gowebdav.IsErrCode(err, http.StatusBadRequest) || gowebdav.IsErrCode(err, http.StatusMethodNotAllowed) || gowebdav.IsErrCode(err, http.StatusNotImplemented)
}

func (webdav *WebDAV) downloadObjectIfChanged(filePath, previous string, syncRef bool) ([]byte, string, bool, error) {
	key := path.Join(webdav.Dir, "siyuan", "repo", filePath)
	info, statErr := webdav.Client.Stat(key)
	etag := webDAVObjectStat(info).ETag
	if statErr != nil {
		if syncRef && !webDAVConditionUnsupported(statErr) && !gowebdav.IsErrCode(statErr, http.StatusNotFound) {
			return nil, "", false, webdav.parseErr(statErr)
		}
		etag = ""
	}
	if etag == "" {
		data, err := webdav.DownloadObject(filePath)
		if err == nil && syncRef {
			if gowebdav.IsErrCode(statErr, http.StatusNotFound) {
				return nil, "", false, ErrCloudObjectChanged
			}
			err = webdav.verifyRefHistory(key, "", data)
		}
		return data, "", false, err
	}
	if etag == previous {
		return nil, etag, true, nil
	}
	var result webDAVResponse
	data, err := webdav.requestClient(http.MethodGet, "If-Match", etag, &result).Read(key)
	if gowebdav.IsErrCode(err, http.StatusPreconditionFailed) {
		return nil, "", false, ErrCloudObjectChanged
	}
	if webDAVConditionUnsupported(err) {
		if !syncRef {
			data, err = webdav.DownloadObject(filePath)
			return data, "", false, err
		}
		data, err = webdav.requestClient(http.MethodGet, "", "", &result).Read(key)
	}
	if syncRef && gowebdav.IsErrCode(err, http.StatusNotFound) {
		return nil, "", false, ErrCloudObjectChanged
	}
	if err != nil {
		return nil, "", false, webdav.parseErr(err)
	}
	if strings.HasPrefix(filePath, "refs/") && webDAVHTML(data) {
		return nil, "", false, ErrWebDAVInvalidResponse
	}
	if result.etag != "" && result.etag != etag {
		return nil, "", false, ErrCloudObjectChanged
	}
	if syncRef && result.etag == "" {
		if err = webdav.verifyUntaggedRef(key, etag, data, result.status != 0); err != nil {
			return nil, "", false, err
		}
	} else if current := webdav.objectETag(key); current != etag {
		return nil, "", false, ErrCloudObjectChanged
	}
	return data, etag, false, nil
}

// 只记住最后一次核对过的强版本和快照 ID。写入响应自带的版本可用于辅助清单上传中断后的重试。
func (webdav *WebDAV) rememberRef(key, etag, id string) {
	if len(etag) < 2 || etag[0] != '"' || etag[len(etag)-1] != '"' || !util.IsValidID(id) {
		return
	}
	webdav.lock.Lock()
	webdav.verifiedRef.key, webdav.verifiedRef.etag, webdav.verifiedRef.id = key, etag, id
	webdav.lock.Unlock()
}

// 部分服务只在 PROPFIND 中提供版本，还会忽略条件和范围请求。用另一路径的历史清单核对正文，
// 不用历史清单代替主引用。
func (webdav *WebDAV) verifyRefHistory(key, etag string, data []byte) error {
	id := strings.TrimSpace(string(data))
	if !util.IsValidID(id) {
		return ErrCloudObjectChanged
	}
	if etag != "" {
		webdav.lock.Lock()
		ref := webdav.verifiedRef
		webdav.lock.Unlock()
		if ref.key == key && ref.etag == etag {
			if id != ref.id {
				return ErrCloudObjectChanged
			}
			return nil
		}
	}
	raw, err := webdav.requestClient(http.MethodGet, "", "", nil).Read(path.Join(webdav.Dir, "siyuan", "repo", "indexes-v2.json"))
	if err != nil {
		if gowebdav.IsErrCode(err, http.StatusNotFound) && etag != "" {
			return ErrCloudObjectNotFound
		}
		return fmt.Errorf("%w: cannot verify WebDAV reference: %v", ErrCloudObjectChanged, err)
	}
	raw, err = util.DecodeCloudMetadata(raw)
	if err != nil {
		return err
	}
	list, err := DecodeIndexes(raw)
	if err != nil {
		return err
	}
	if len(list.Indexes) == 0 || list.Indexes[0].ID != id {
		return ErrCloudObjectChanged
	}
	webdav.rememberRef(key, etag, id)
	return nil
}

func (webdav *WebDAV) verifyUntaggedRef(key, etag string, data []byte, observed bool) error {
	// 支持响应头的客户端在正常的带版本 GET 上不会进入这里。代理可以缓存整个无版本的 206 响应。
	if observed {
		if err := webdav.verifyRefHistory(key, etag, data); !errors.Is(err, ErrCloudObjectNotFound) {
			return err
		}
		// 老仓库可能没有历史清单，至少要求范围读取返回相同版本，或服务端确实执行了条件判断。
		var result webDAVResponse
		stream, err := webdav.requestClient(http.MethodGet, "If-Range", etag, &result).ReadStreamRange(key, 0, int64(len(data)+1))
		if err == nil {
			got, readErr := io.ReadAll(io.LimitReader(stream, int64(len(data)+1)))
			stream.Close()
			if readErr != nil {
				return readErr
			}
			if !bytes.Equal(data, got) || result.etag != "" && result.etag != etag {
				return ErrCloudObjectChanged
			}
			if result.etag == etag {
				return nil
			}
		} else if !webDAVConditionUnsupported(err) && !gowebdav.IsErrCode(err, http.StatusRequestedRangeNotSatisfiable) {
			return fmt.Errorf("%w: cannot verify WebDAV reference: %v", ErrCloudObjectChanged, err)
		}
	}
	// 旧传输层看不到响应头，先尝试轻量的反向条件。
	_, err := webdav.requestClient(http.MethodGet, "If-None-Match", etag, nil).Read(key)
	if gowebdav.IsErrCode(err, http.StatusNotModified) {
		return nil
	}
	if !observed && (err == nil || webDAVConditionUnsupported(err)) {
		if historyErr := webdav.verifyRefHistory(key, etag, data); !errors.Is(historyErr, ErrCloudObjectNotFound) {
			return historyErr
		}
	}
	return ErrCloudObjectChanged
}

func (webdav *WebDAV) UploadBytesIfUnchanged(filePath string, data []byte, etag string, exists bool) (int64, error) {
	key := path.Join(webdav.Dir, "siyuan", "repo", filePath)
	header, value := "If-None-Match", "*"
	if exists {
		if etag == "" {
			return 0, ErrCloudConditionalWriteUnsupported
		}
		header, value = "If-Match", etag
	}
	if err := webdav.mkdirAll(path.Dir(key)); err != nil {
		return 0, err
	}
	var result webDAVResponse
	err := webdav.requestClient(http.MethodPut, header, value, &result).Write(key, data, 0644)
	if err != nil {
		webdav.clearDirs()
		switch {
		case gowebdav.IsErrCode(err, http.StatusPreconditionFailed):
			return 0, ErrCloudObjectChanged
		case webDAVConditionUnsupported(err):
			return 0, ErrCloudConditionalWriteUnsupported
		default:
			return 0, webdav.parseErr(err)
		}
	}
	got, err := webdav.DownloadObject(filePath)
	if err != nil {
		return 0, err
	}
	if !bytes.Equal(got, data) {
		return 0, ErrCloudObjectChanged
	}
	if filePath == "refs/latest" {
		webdav.rememberRef(key, result.etag, string(data))
	}
	return int64(len(data)), nil
}

func (webdav *WebDAV) RemoveObject(filePath string) (err error) {
	defer webdav.clearDirs()
	key := path.Join(webdav.Dir, "siyuan", "repo", filePath)
	err = webdav.Client.Remove(key)
	err = webdav.parseErr(err)
	if nil != err {
		return
	}

	//logging.LogInfof("removed object [%s]", key)
	return
}

func (webdav *WebDAV) GetTags() (tags []*Ref, err error) {
	return readRepositoryRefs(webdav, "refs/tags/")
}

func (webdav *WebDAV) GetIndexes(page int) (ret []*entity.Index, pageCount, totalCount int, err error) {
	return readRepositoryPage(webdav, page)
}

func (webdav *WebDAV) GetRefsFiles() (fileIDs []string, refs []*Ref, err error) {
	return readReferencedFiles(webdav)
}

func (webdav *WebDAV) GetChunks(checkChunkIDs []string) ([]string, error) {
	sizes, _ := webdav.GetSyncObjectSizes(checkChunkIDs)
	return gulu.Str.RemoveDuplicatedElem(missingSizedObjects(checkChunkIDs, sizes)), nil
}

func (webdav *WebDAV) GetSyncObjectSizes(ids []string) (map[string]int64, int) {
	return syncObjectSizes(webdav.GetSyncObjects(ids))
}

func (webdav *WebDAV) GetSyncObjects(ids []string) (map[string]SyncObjectStat, int) {
	root := path.Join(webdav.Dir, "siyuan", "repo", "objects")
	keys, idsByKey := objectKeysByID(ids, root)
	// 先查询命中较多的分片。仅当已经读取的目录都较小且查询完整时，合并其余小组的逐个查询。
	// 按已看到的最大目录估算，目录条目数不超过单个查询数的四倍，避免在大仓库中反复下载长列表。
	var mu sync.Mutex
	minimum := 2
	concurrent := webdav.GetConcurrentReqs()
	found, unchecked, lists := statsByObjectListing(keys, concurrent, minimumListKeys, func(prefix string, count int) (map[string]SyncObjectStat, bool, int) {
		entries, complete, n := webdav.listObjectDirectory(prefix, count)
		mu.Lock()
		if !complete {
			minimum = minimumListKeys
		} else {
			minimum = max(minimum, (len(entries)+3)/4)
		}
		mu.Unlock()
		return entries, complete, n
	})
	if lists > 0 && minimum < minimumListKeys && len(unchecked) >= minimumListKeys {
		extra, remaining, n := statsByObjectListing(unchecked, concurrent, minimum, webdav.listObjectDirectory)
		maps.Copy(found, extra)
		unchecked = remaining
		lists += n
	}
	var stats errgroup.Group
	stats.SetLimit(concurrent)
	for _, key := range unchecked {
		stats.Go(func() error {
			info, err := webdav.Client.Stat(key)
			if errors.Is(webdav.parseErr(err), ErrCloudObjectNotFound) {
				return nil
			}
			var stat SyncObjectStat
			if err == nil {
				stat = webDAVObjectStat(info)
			}
			mu.Lock()
			found[key] = stat
			mu.Unlock()
			return nil
		})
	}
	_ = stats.Wait()
	return statsByObjectID(found, idsByKey), lists + len(unchecked)
}

func (webdav *WebDAV) GetIndex(id string) (index *entity.Index, err error) {
	return readRepositoryIndex(webdav, id)
}

func (webdav *WebDAV) GetConcurrentReqs() (ret int) {
	// 使用现有客户端探测仓库时可能只配置了目录。
	if webdav.Conf.WebDAV == nil {
		return 1
	}
	ret = webdav.Conf.WebDAV.ConcurrentReqs
	if 1 > ret {
		ret = 1
	}
	if 16 < ret {
		ret = 16
	}
	return
}

func (webdav *WebDAV) ListObjects(pathPrefix string) (map[string]*entity.ObjectInfo, error) {
	objects := map[string]*entity.ObjectInfo{}
	root := path.Join(webdav.Dir, "siyuan", "repo", pathPrefix)
	dirs := []string{""}
	collections := map[string]bool{}
	for len(dirs) > 0 {
		dir := dirs[len(dirs)-1]
		dirs = dirs[:len(dirs)-1]
		entries, err := webdav.Client.ReadDir(path.Join(root, dir) + "/")
		if err != nil {
			err = webdav.parseErr(err)
			if dir == "" && errors.Is(err, ErrCloudObjectNotFound) {
				return objects, nil
			}
			return nil, err
		}
		for _, entry := range entries {
			name := entry.Name()
			if name == "." || !fs.ValidPath(name) || strings.ContainsAny(name, "/\\") {
				return nil, ErrWebDAVInvalidResponse
			}
			rel := path.Join(dir, name)
			if _, duplicate := objects[rel]; duplicate || collections[rel] {
				return nil, ErrWebDAVInvalidResponse
			}
			if entry.IsDir() {
				collections[rel] = true
				dirs = append(dirs, rel)
			} else {
				info := &entity.ObjectInfo{Path: rel, Size: entry.Size(), LastModified: entry.ModTime()}
				if tagged, ok := entry.(interface{ ETag() string }); ok {
					info.ETag = tagged.ETag()
				}
				objects[rel] = info
			}
		}
	}
	return objects, nil
}

func (webdav *WebDAV) listRepos() (ret []*Repo, err error) {
	infos, err := webdav.Client.ReadDir("/")
	if nil != err {
		err = webdav.parseErr(err)
		if ErrCloudObjectNotFound == err {
			err = nil
		}
		return
	}

	for _, repoInfo := range infos {
		if !repoInfo.IsDir() {
			continue
		}

		ret = append(ret, &Repo{
			Name:    repoInfo.Name(),
			Size:    0,
			Updated: repoInfo.ModTime().Local().Format("2006-01-02 15:04:05"),
		})
	}
	sort.Slice(ret, func(i, j int) bool { return ret[i].Name < ret[j].Name })
	return
}

func (webdav *WebDAV) repoLatest(repoDir string) (id string, err error) {
	latestPath := path.Join(repoDir, "refs", "latest")
	_, err = webdav.Client.Stat(latestPath)
	if nil != err {
		err = webdav.parseErr(err)
		return
	}

	data, err := webdav.readMetadata(latestPath)
	if nil != err {
		return
	}
	id = string(data)
	return
}

func (webdav *WebDAV) listObjectDirectory(prefix string, _ int) (map[string]SyncObjectStat, bool, int) {
	entries, err := webdav.Client.ReadDir(prefix)
	if err != nil {
		return nil, errors.Is(webdav.parseErr(err), ErrCloudObjectNotFound), 1
	}
	stats := make(map[string]SyncObjectStat, len(entries))
	for _, entry := range entries {
		name := entry.Name()
		if entry.IsDir() || name == "." || !fs.ValidPath(name) || strings.ContainsAny(name, "/\\") {
			return nil, false, 1
		}
		key := prefix + name
		if _, duplicate := stats[key]; duplicate {
			return nil, false, 1
		}
		stats[key] = webDAVObjectStat(entry)
	}
	return stats, true, 1
}

func (webdav *WebDAV) parseErr(err error) error {
	var status gowebdav.StatusError
	if errors.As(err, &status) {
		switch status.Status {
		case http.StatusNotFound:
			return ErrCloudObjectNotFound
		case 500, 502, 503:
			return ErrCloudServiceUnavailable
		case http.StatusOK:
			return ErrWebDAVInvalidResponse
		}
	}
	return err
}

func (webdav *WebDAV) mkdirAll(folder string) error {
	return webdav.ensureDir(path.Clean("/"+folder), true)
}

type webDAVDirectory struct {
	check func() error
	until time.Time
}

// 同一路径只让一个上传任务建目录，不同分片可以在原有上传并发额度内并行检查。
// 删除对象或写入失败后，旧请求只能更新已移出缓存的条目，不能使旧目录重新生效。
func (webdav *WebDAV) ensureDir(folder string, probe bool) error {
	webdav.lock.Lock()
	entry := webdav.dirs[folder]
	if entry == nil || (!entry.until.IsZero() && !time.Now().Before(entry.until)) {
		entry = &webDAVDirectory{}
		entry.check = sync.OnceValue(func() error {
			err := webdav.prepareDir(folder, probe)
			webdav.lock.Lock()
			defer webdav.lock.Unlock()
			if err == nil {
				entry.until = time.Now().Add(time.Minute)
			} else if webdav.dirs[folder] == entry {
				clear(webdav.dirs)
			}
			return err
		})
		webdav.dirs[folder] = entry
	}
	webdav.lock.Unlock()
	return entry.check()
}

func (webdav *WebDAV) prepareDir(folder string, probe bool) error {
	// 部分服务需要集合路径以斜杠结尾，否则重定向会将 PROPFIND 改为 GET。
	sub := folder + "/"
	if probe {
		info, err := webdav.Client.Stat(sub)
		if err == nil {
			return webDAVDirectoryError(info, sub)
		}
		if err = webdav.parseErr(err); !errors.Is(err, ErrCloudObjectNotFound) {
			return err
		}
	}

	if parent := path.Dir(folder); parent != "/" {
		if err := webdav.ensureDir(parent, false); err != nil {
			return err
		}
	}
	if err := webdav.parseErr(webdav.Client.Mkdir(sub, 0755)); err != nil {
		return err
	}
	// gowebdav 将 MKCOL 的 405 当作成功，必须确认目标确实为集合。
	info, err := webdav.Client.Stat(sub)
	if err != nil {
		if err = webdav.parseErr(err); errors.Is(err, ErrCloudObjectNotFound) {
			return fmt.Errorf("WebDAV collection not created: %w", ErrWebDAVInvalidResponse)
		}
		return err
	}
	return webDAVDirectoryError(info, sub)
}

func webDAVDirectoryError(info os.FileInfo, folder string) error {
	// 空的多状态响应可能得到装有 nil 指针的 FileInfo，不能直接调用其方法。
	file, ok := info.(*gowebdav.File)
	if !ok || file == nil {
		return ErrWebDAVInvalidResponse
	}
	if !file.IsDir() {
		return &fs.PathError{Op: "Mkdir", Path: folder, Err: fs.ErrExist}
	}
	return nil
}

func (webdav *WebDAV) clearDirs() {
	webdav.lock.Lock()
	defer webdav.lock.Unlock()
	clear(webdav.dirs)
}

// 只检查格式明确的明文元数据，不对加密对象按文本前缀进行判定。
func (webdav *WebDAV) readMetadata(key string) ([]byte, error) {
	data, err := webdav.Client.Read(key)
	if nil == err && webDAVHTML(data) {
		return nil, ErrWebDAVInvalidResponse
	}
	return data, err
}

func webDAVHTML(data []byte) bool {
	data = bytes.TrimSpace(bytes.TrimPrefix(data, []byte{0xef, 0xbb, 0xbf}))
	if len(data) > 32 {
		data = data[:32]
	}
	prefix := strings.ToLower(string(data))
	return strings.HasPrefix(prefix, "<!doctype html") || strings.HasPrefix(prefix, "<html")
}
