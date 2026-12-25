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
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/qiniu/go-sdk/v7/client"
	"github.com/qiniu/go-sdk/v7/storage"
	"github.com/siyuan-note/dejavu/entity"
	"github.com/siyuan-note/dejavu/util"
	"github.com/siyuan-note/httpclient"
	"github.com/siyuan-note/logging"
)

var clientInit = sync.Once{}

// SiYuan 描述了思源笔记官方云端存储服务实现。
type SiYuan struct {
	*BaseCloud
}

func NewSiYuan(baseCloud *BaseCloud) *SiYuan {
	clientInit.Do(func() {
		client.DefaultClient = client.Client{Client: httpclient.GetCloudFileClient2Min()}
		storage.DefaultClient = client.DefaultClient
	})
	return &SiYuan{BaseCloud: baseCloud}
}

func (siyuan *SiYuan) UploadObject(filePath string, overwrite bool) (int64, error) {
	name := filepath.Join(siyuan.Conf.RepoPath, filePath)
	info, err := os.Stat(name)
	if err != nil {
		return 0, err
	}
	n, _, err := siyuan.upload(filePath, info.Size(), overwrite, func(ctx context.Context, u *storage.FormUploader, ret *storage.PutRet, credential, key string) error {
		return u.PutFile(ctx, ret, credential, key, name, nil)
	})
	return n, err
}

func (siyuan *SiYuan) UploadBytes(filePath string, data []byte, overwrite bool) (int64, error) {
	n, _, err := siyuan.UploadBytesWithVersion(filePath, data, overwrite)
	return n, err
}

// UploadBytesWithVersion 将上传回执的版本作为条件回读的 ETag。未新建对象时没有可复用的版本。
func (siyuan *SiYuan) UploadBytesWithVersion(filePath string, data []byte, overwrite bool) (int64, string, error) {
	return siyuan.upload(filePath, int64(len(data)), overwrite, func(ctx context.Context, u *storage.FormUploader, ret *storage.PutRet, credential, key string) error {
		return u.Put(ctx, ret, credential, key, bytes.NewReader(data), int64(len(data)), &storage.PutExtra{})
	})
}

func (siyuan *SiYuan) upload(filePath string, size int64, overwrite bool, put func(context.Context, *storage.FormUploader, *storage.PutRet, string, string) error) (int64, string, error) {
	key := path.Join("siyuan", siyuan.Conf.UserID, "repo", siyuan.Conf.Dir, filePath)
	keyToken, scopeToken, err := siyuan.requestScopeKeyUploadToken(key, overwrite)
	if err != nil {
		return 0, "", err
	}
	credential := scopeToken
	if overwrite {
		credential = keyToken
	}
	uploader, trace := newSiYuanFormUploader(filePath)
	ctx := siyuan.Context()
	for attempt := 0; ; attempt++ {
		if ctx.Err() != nil {
			return 0, "", ctx.Err()
		}
		var ret storage.PutRet
		err = put(ctx, uploader, &ret, credential, key)
		trace.logResult(ret, overwrite, err)
		if err == nil {
			// 官方云使用七牛默认的上传回执。SDK 解码空 JSON 也可能成功，不能据此发布缺少对象的快照。
			if ret.Key != key || strings.TrimSpace(ret.Hash) == "" {
				return 0, "", fmt.Errorf("%w: invalid upload receipt", ErrCloudCheckFailed)
			}
			return size, "\"" + ret.Hash + "\"", nil
		}
		if isSiYuanFileExists(err) {
			if overwrite {
				return 0, "", err
			}
			// 只创建对象时遇到同名对象，返回零字节，由调用方核对远端内容。
			return 0, "", nil
		}
		if attempt > 0 {
			return 0, "", err
		}
		select {
		case <-ctx.Done():
			return 0, "", ctx.Err()
		case <-time.After(time.Second):
		}
	}
}

func isSiYuanFileExists(err error) bool {
	var sdkErr *client.ErrorInfo
	return errors.As(err, &sdkErr) && sdkErr.Code == 614
}

func (siyuan *SiYuan) DownloadObject(filePath string) (ret []byte, err error) {
	ret, _, _, err = siyuan.DownloadObjectIfChanged(filePath, "")
	return
}

func (siyuan *SiYuan) DownloadObjectIfChanged(filePath, etag string) ([]byte, string, bool, error) {
	return siyuan.downloadObjectIfChanged(siyuan.Context(), filePath, etag, false, false)
}

// DownloadObjectWithContext 在指定取消范围内执行一次下载。
func (siyuan *SiYuan) DownloadObjectWithContext(ctx context.Context, filePath string) ([]byte, error) {
	data, _, _, err := siyuan.downloadObjectIfChanged(ctx, filePath, "", false, true)
	return data, err
}

// DownloadPublishedSyncRef 回读已尝试发布的同步引用并记录下载链路的响应信息。
func (siyuan *SiYuan) DownloadPublishedSyncRef() ([]byte, error) {
	data, _, _, err := siyuan.downloadObjectIfChanged(siyuan.Context(), siyuanSyncLatestRef, "", true, false)
	return data, err
}

// DownloadPublishedSyncRefWithContext 在指定取消范围内执行一次发布回读。
func (siyuan *SiYuan) DownloadPublishedSyncRefWithContext(ctx context.Context) ([]byte, error) {
	data, _, _, err := siyuan.downloadObjectIfChanged(ctx, siyuanSyncLatestRef, "", true, true)
	return data, err
}

func (siyuan *SiYuan) downloadObjectIfChanged(ctx context.Context, filePath, etag string, traceReadback, singleAttempt bool) ([]byte, string, bool, error) {
	key := path.Join("siyuan", siyuan.Conf.UserID, "repo", siyuan.Conf.Dir, filePath)
	request := httpclient.NewCloudFileRequest2m().SetContext(ctx)
	if singleAttempt {
		// 重读阶段由调用方控制时限，底层重试间隔不会随上下文取消。
		request.SetRetryCount(0)
	}
	if etag != "" {
		request.SetHeader("If-None-Match", etag)
	}
	if filePath == siyuanSyncLatestRef || strings.HasPrefix(filePath, "refs/tags/") || etag != "" ||
		filePath == "lock-sync" || filePath == "indexes-v2.json" || filePath == "check/indexes-report" {
		request.SetHeader("Cache-Control", "no-cache")
	}
	started := time.Now()
	resp, err := request.Get(siyuan.Endpoint + key)
	if err != nil {
		return nil, "", false, fmt.Errorf("download object [%s] failed: %w", key, err)
	}
	if traceReadback {
		logging.LogInfof("SiYuan sync ref readback [status=%d, request_id=%q, age=%q, etag=%q, elapsed=%s]",
			resp.StatusCode, resp.Header.Get("X-Reqid"), resp.Header.Get("Age"), resp.Header.Get("ETag"), time.Since(started))
	}
	switch resp.StatusCode {
	case 304:
		if etag == "" {
			return nil, "", false, ErrCloudCheckFailed
		}
		if !matchesNotModified(etag, resp.Header.Get("ETag"), true) {
			return nil, "", false, ErrCloudObjectChanged
		}
		return nil, etag, true, nil
	case 404:
		return nil, "", false, ErrCloudObjectNotFound
	case 200:
		data, readErr := resp.ToBytes()
		return data, resp.Header.Get("ETag"), false, readErr
	default:
		return nil, "", false, fmt.Errorf("download object [%s] failed [%d]", key, resp.StatusCode)
	}
}

func (siyuan *SiYuan) RemoveObject(filePath string) (err error) {
	userId := siyuan.Conf.UserID
	dir := siyuan.Conf.Dir
	token := siyuan.Conf.Token
	server := siyuan.Conf.Server

	key := path.Join("siyuan", userId, "repo", dir, filePath)
	var result siYuanResult[struct{}]
	request := httpclient.NewCloudRequest30s().SetContext(siyuan.Context())
	resp, err := request.
		SetSuccessResult(&result).
		SetBody(map[string]string{"repo": dir, "token": token, "key": key}).
		Post(server + "/apis/siyuan/dejavu/removeRepoObject?uid=" + userId)
	if nil != err {
		return
	}

	if 200 != resp.StatusCode {
		if 401 == resp.StatusCode {
			err = ErrCloudAuthFailed
			return
		}
		err = fmt.Errorf("remove cloud repo object failed [%d]", resp.StatusCode)
		return
	}

	if result.Code == nil {
		return ErrCloudCheckFailed
	}
	if 0 != *result.Code {
		err = fmt.Errorf("remove cloud repo object failed: %s", result.Msg)
		return
	}

	//logging.LogInfof("removed object [%s]", key)
	return
}

// 云端清单参与去重和版本选择。缺字段、失败或空响应都不能退化为空清单。
type siYuanResult[T any] struct {
	Code *int   `json:"code"`
	Msg  string `json:"msg"`
	Data *T     `json:"data"`
}

func readSiYuanRepo[T any](s *SiYuan, action string, params map[string]any) (*T, error) {
	params["token"] = s.Conf.Token
	if action != "getRepos" {
		params["repo"] = s.Conf.Dir
	}
	newRequest := httpclient.NewCloudRequest30s
	if action == "getRepoRefsFiles" || action == "getRepoUploadChunks" {
		newRequest = httpclient.NewCloudFileRequest2m
	}
	request := newRequest()
	var result siYuanResult[T]
	resp, err := request.SetContext(s.Context()).SetSuccessResult(&result).SetBody(params).Post(s.Conf.Server + "/apis/siyuan/dejavu/" + action + "?uid=" + s.Conf.UserID)
	if err != nil {
		return nil, fmt.Errorf("%s failed: %w", action, err)
	}
	if resp.StatusCode == 401 {
		return nil, ErrCloudAuthFailed
	}
	if resp.StatusCode != 200 {
		return nil, fmt.Errorf("%s failed [%d]", action, resp.StatusCode)
	}
	if result.Code == nil {
		return nil, ErrCloudCheckFailed
	}
	if *result.Code != 0 {
		return nil, fmt.Errorf("%s failed: %s", action, result.Msg)
	}
	if result.Data == nil {
		return nil, ErrCloudCheckFailed
	}
	return result.Data, nil
}

func (siyuan *SiYuan) ListObjects(pathPrefix string) (map[string]*entity.ObjectInfo, error) {
	type listing struct {
		Objects []struct {
			Path         string
			Size         *int64
			ETag         string
			LastModified time.Time
		} `json:"objects"`
	}
	data, err := readSiYuanRepo[listing](siyuan, "listRepoObjects", map[string]any{"pathPrefix": pathPrefix})
	if err != nil {
		return nil, err
	}
	if data.Objects == nil {
		return nil, ErrCloudCheckFailed
	}
	result := make(map[string]*entity.ObjectInfo, len(data.Objects))
	for _, obj := range data.Objects {
		if obj.Path == "" || obj.Size == nil || *obj.Size < 0 || result[obj.Path] != nil {
			return nil, ErrCloudCheckFailed
		}
		result[obj.Path] = &entity.ObjectInfo{Path: obj.Path, Size: *obj.Size, ETag: obj.ETag, LastModified: obj.LastModified}
	}
	return result, nil
}

func validSiYuanRefs(refs []*Ref) bool {
	for _, ref := range refs {
		if ref == nil || ref.Name == "" || !util.IsValidID(ref.ID) {
			return false
		}
	}
	return true
}

func (siyuan *SiYuan) GetTags() ([]*Ref, error) {
	type listing struct {
		Tags []*Ref `json:"tags"`
	}
	data, err := readSiYuanRepo[listing](siyuan, "getRepoTags", map[string]any{})
	if err != nil {
		return nil, err
	}
	if data.Tags == nil || !validSiYuanRefs(data.Tags) {
		return nil, ErrCloudCheckFailed
	}
	return data.Tags, nil
}

func (siyuan *SiYuan) GetIndexes(page int) ([]*entity.Index, int, int, error) {
	type listing struct {
		Indexes    []*entity.Index `json:"indexes"`
		PageCount  *int            `json:"pageCount"`
		TotalCount *int            `json:"totalCount"`
	}
	data, err := readSiYuanRepo[listing](siyuan, "getRepoIndexes", map[string]any{"page": page})
	if err != nil {
		return nil, 0, 0, err
	}
	if data.Indexes == nil || data.PageCount == nil || data.TotalCount == nil {
		return nil, 0, 0, ErrCloudCheckFailed
	}
	pages, total, n := *data.PageCount, *data.TotalCount, len(data.Indexes)
	if pages < 0 || total < pages || n > total || (total == 0) != (pages == 0) || (max(1, page) <= pages) != (n > 0) || (pages == 1 && page <= 1 && n != total) {
		return nil, 0, 0, ErrCloudCheckFailed
	}
	for _, index := range data.Indexes {
		if index == nil || !util.IsValidID(index.ID) || index.Size < 0 || index.Count < 0 {
			return nil, 0, 0, ErrCloudCheckFailed
		}
	}
	return data.Indexes, pages, total, nil
}

func (siyuan *SiYuan) GetRefsFiles() ([]string, []*Ref, error) {
	type listing struct {
		Files []string        `json:"files"`
		Refs  json.RawMessage `json:"refs"`
	}
	data, err := readSiYuanRepo[listing](siyuan, "getRepoRefsFiles", map[string]any{})
	if err != nil {
		return nil, nil, err
	}
	// 旧版服务端的空仓库会返回 refs:null 和 files:[]，缺失 refs 字段仍视为响应不完整。
	var refs []*Ref
	if data.Files == nil || json.Unmarshal(data.Refs, &refs) != nil || !validSiYuanRefs(refs) || (len(refs) == 0) != (len(data.Files) == 0) {
		return nil, nil, ErrCloudCheckFailed
	}
	for _, id := range data.Files {
		if !util.IsValidID(id) {
			return nil, nil, ErrCloudCheckFailed
		}
	}
	return data.Files, refs, nil
}

func (siyuan *SiYuan) GetChunks(ids []string) ([]string, error) {
	missing, _, err := siyuan.getChunkStats(ids, false)
	return missing, err
}

// GetChunkStats 同时获取已存在对象的元数据。旧版服务端仅返回缺失 ID，这时 stats 为 nil。
func (siyuan *SiYuan) GetChunkStats(ids []string) (missing []string, stats map[string]SyncObjectStat, err error) {
	return siyuan.getChunkStats(ids, true)
}

func (siyuan *SiYuan) getChunkStats(ids []string, includeStats bool) ([]string, map[string]SyncObjectStat, error) {
	if len(ids) == 0 {
		return nil, nil, nil
	}
	type listing struct {
		Chunks []string `json:"chunks"`
		Stats  map[string]struct {
			Size int64  `json:"size"`
			MD5  string `json:"md5"`
		} `json:"stats"`
	}
	params := map[string]any{"chunks": ids}
	if includeStats {
		params["includeStats"] = true
	}
	data, err := readSiYuanRepo[listing](siyuan, "getRepoUploadChunks", params)
	if err != nil {
		return nil, nil, err
	}
	if data.Chunks == nil || len(data.Chunks)+len(data.Stats) > len(ids) {
		return nil, nil, ErrCloudCheckFailed
	}
	if len(data.Chunks) == 0 && data.Stats == nil {
		return data.Chunks, nil, nil
	}
	requested := make(map[string]bool, len(ids))
	for _, id := range ids {
		requested[id] = true
	}
	for _, id := range data.Chunks {
		if !requested[id] || !util.IsValidID(id) {
			return nil, nil, ErrCloudCheckFailed
		}
		delete(requested, id)
	}
	if data.Stats == nil {
		return data.Chunks, nil, nil
	}
	if len(requested) != len(data.Stats) {
		return nil, nil, ErrCloudCheckFailed
	}
	stats := make(map[string]SyncObjectStat, len(data.Stats))
	for id, info := range data.Stats {
		if !requested[id] || !util.IsValidID(id) || info.Size <= 0 {
			return nil, nil, ErrCloudCheckFailed
		}
		stat := SyncObjectStat{Size: info.Size}
		if len(info.MD5) == 32 {
			stat.ETag = "\"" + info.MD5 + "\""
		}
		stats[id] = stat
	}
	return data.Chunks, stats, nil
}

func (siyuan *SiYuan) GetStat() (*Stat, error) {
	stat, err := readSiYuanRepo[Stat](siyuan, "getRepoStat", map[string]any{})
	if err != nil {
		return nil, err
	}
	if stat.Sync == nil || stat.Backup == nil || stat.Sync.Size < 0 || stat.Sync.FileCount < 0 || stat.Backup.Size < 0 || stat.Backup.Count < 0 || stat.Backup.FileCount < 0 || stat.AssetSize < 0 || stat.RepoCount < 0 {
		return nil, ErrCloudCheckFailed
	}
	return stat, nil
}

func (siyuan *SiYuan) AddTraffic(traffic *Traffic) {
	if nil == traffic {
		return
	}

	if 0 == traffic.UploadBytes && 0 == traffic.DownloadBytes && 0 == traffic.APIGet && 0 == traffic.APIPut {
		return
	}

	token := siyuan.Conf.Token
	server := siyuan.Conf.Server

	request := httpclient.NewCloudRequest30s().SetContext(siyuan.Context())
	resp, err := request.
		SetBody(map[string]interface{}{
			"token":         token,
			"uploadBytes":   traffic.UploadBytes,
			"downloadBytes": traffic.DownloadBytes,
			"apiGet":        traffic.APIGet,
			"apiPut":        traffic.APIPut,
		}).
		Post(server + "/apis/siyuan/dejavu/addTraffic")
	if nil != err {
		logging.LogErrorf("add traffic failed: %s", err)
		return
	}

	if 200 != resp.StatusCode {
		logging.LogErrorf("add traffic failed: %d", resp.StatusCode)
		return
	}
	return
}

func (siyuan *SiYuan) RemoveRepo(name string) (err error) {
	return siyuan.RemoveRepoWithLease(name, "")
}

// RemoveRepoWithLease 允许服务端在长时间删除期间确认目标仓库仍由本次操作持锁。旧版服务端忽略新增字段。
func (siyuan *SiYuan) RemoveRepoWithLease(name, leaseID string) (err error) {
	token := siyuan.Conf.Token
	server := siyuan.Conf.Server

	request := httpclient.NewCloudFileRequest2m().SetContext(siyuan.Context())
	body := map[string]string{"name": name, "token": token}
	if leaseID != "" {
		body["leaseID"] = leaseID
	}
	resp, err := request.
		SetBody(body).
		Post(server + "/apis/siyuan/dejavu/removeRepo")
	if nil != err {
		err = fmt.Errorf("remove cloud repo failed: %s", err)
		return
	}

	if 200 != resp.StatusCode {
		if 401 == resp.StatusCode {
			err = ErrCloudAuthFailed
			return
		}
		err = fmt.Errorf("remove cloud repo failed [%d]", resp.StatusCode)
		return
	}
	return
}

func (siyuan *SiYuan) CreateRepo(name string) (err error) {
	token := siyuan.Conf.Token
	server := siyuan.Conf.Server

	var result siYuanResult[struct{}]
	request := httpclient.NewCloudRequest30s().SetContext(siyuan.Context())
	resp, err := request.
		SetSuccessResult(&result).
		SetBody(map[string]string{"name": name, "token": token}).
		Post(server + "/apis/siyuan/dejavu/createRepo")
	if nil != err {
		err = fmt.Errorf("create cloud repo failed: %s", err)
		return
	}

	if 200 != resp.StatusCode {
		if 401 == resp.StatusCode {
			err = ErrCloudAuthFailed
			return
		}
		err = fmt.Errorf("create cloud repo failed [%d]", resp.StatusCode)
		return
	}

	if result.Code == nil {
		return ErrCloudCheckFailed
	}
	if 0 != *result.Code {
		err = fmt.Errorf("create cloud repo failed: %s", result.Msg)
		return
	}
	return
}

func (siyuan *SiYuan) GetRepos() ([]*Repo, int64, error) {
	type listing struct {
		Repos []*Repo `json:"repos"`
		Size  *int64  `json:"size"`
	}
	data, err := readSiYuanRepo[listing](siyuan, "getRepos", map[string]any{})
	if err != nil {
		return nil, 0, err
	}
	if data.Repos == nil || data.Size == nil || *data.Size < 0 {
		return nil, 0, ErrCloudCheckFailed
	}
	remaining := *data.Size
	for _, repo := range data.Repos {
		if repo == nil || repo.Name == "" || repo.Size < 0 || repo.Size > remaining {
			return nil, 0, ErrCloudCheckFailed
		}
		remaining -= repo.Size
	}
	if remaining != 0 {
		return nil, 0, ErrCloudCheckFailed
	}
	sort.Slice(data.Repos, func(i, j int) bool { return data.Repos[i].Name < data.Repos[j].Name })
	return data.Repos, *data.Size, nil
}

type UploadToken struct {
	key, token string
	expired    int64
}

var (
	keyUploadTokenMap   = map[string]*UploadToken{}
	scopeUploadTokenMap = map[string]*UploadToken{}
	uploadTokenMapLock  = &sync.Mutex{}
)

func (siyuan *SiYuan) requestScopeKeyUploadToken(key string, overwrite bool) (keyToken, scopeToken string, err error) {
	userId := siyuan.Conf.UserID
	now := time.Now().UnixMilli()
	keyPrefix := path.Join("siyuan", userId)

	uploadTokenMapLock.Lock()
	cachedKeyToken := keyUploadTokenMap[key]
	if nil != cachedKeyToken {
		if now < cachedKeyToken.expired {
			keyToken = cachedKeyToken.token
		} else {
			delete(keyUploadTokenMap, key)
		}
	}
	if overwrite && "" != keyToken {
		uploadTokenMapLock.Unlock()
		return
	}

	cachedScopeToken := scopeUploadTokenMap[keyPrefix]
	if nil != cachedScopeToken {
		if now < cachedScopeToken.expired {
			scopeToken = cachedScopeToken.token
		} else {
			delete(scopeUploadTokenMap, keyPrefix)
		}
	}
	if !overwrite && "" != scopeToken {
		uploadTokenMapLock.Unlock()
		return
	}
	uploadTokenMapLock.Unlock()

	token := siyuan.Conf.Token
	server := siyuan.Conf.Server
	var result siYuanResult[struct {
		KeyToken   string `json:"keyToken"`
		ScopeToken string `json:"scopeToken"`
	}]
	req := httpclient.NewCloudRequest30s().SetContext(siyuan.Context()).SetSuccessResult(&result)
	req.SetBody(map[string]interface{}{
		"token":     token,
		"key":       key,
		"keyPrefix": keyPrefix,
		"time":      now, // 数据同步加入系统时间校验 https://github.com/siyuan-note/siyuan/issues/7669
	})
	resp, err := req.Post(server + "/apis/siyuan/dejavu/getRepoScopeKeyUploadToken?uid=" + userId)
	if nil != err {
		err = fmt.Errorf("request repo upload token failed: %s", err)
		return
	}

	if 200 != resp.StatusCode {
		if 401 == resp.StatusCode {
			err = ErrCloudAuthFailed
			return
		}
		err = fmt.Errorf("request repo upload token failed [%d]", resp.StatusCode)
		return
	}

	if result.Code == nil {
		return "", "", ErrCloudCheckFailed
	}
	code := *result.Code
	if 0 != code {
		msg := result.Msg
		err = fmt.Errorf("request repo upload token failed: %s", msg)
		switch code {
		case 1:
			err = ErrSystemTimeIncorrect
		case 2:
			err = ErrDeprecatedVersion
		case -1:
			err = ErrCloudCheckFailed
		}
		return
	}

	if result.Data == nil || result.Data.KeyToken == "" || result.Data.ScopeToken == "" {
		return "", "", ErrCloudCheckFailed
	}
	keyToken, scopeToken = result.Data.KeyToken, result.Data.ScopeToken
	expired := now + 1000*60*60*24 - 60*1000
	uploadTokenMapLock.Lock()
	keyUploadTokenMap[key] = &UploadToken{
		key:     key,
		token:   keyToken,
		expired: expired,
	}
	scopeUploadTokenMap[keyPrefix] = &UploadToken{
		key:     keyPrefix,
		token:   scopeToken,
		expired: expired,
	}
	uploadTokenMapLock.Unlock()
	return
}
