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
// MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE. See the
// GNU Affero General Public License for more details.
//
// You should have received a copy of the GNU Affero General Public License
// along with this program. If not, see <https://www.gnu.org/licenses/>.

package cloud

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"maps"
	"net/http"
	"os"
	"path"
	"path/filepath"
	"slices"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/88250/gulu"
	"github.com/aws/aws-sdk-go-v2/aws"
	awsmiddleware "github.com/aws/aws-sdk-go-v2/aws/middleware"
	asSigner "github.com/aws/aws-sdk-go-v2/aws/signer/v4"
	"github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/credentials"
	as3 "github.com/aws/aws-sdk-go-v2/service/s3"
	as3Types "github.com/aws/aws-sdk-go-v2/service/s3/types"
	"github.com/aws/smithy-go"
	"github.com/aws/smithy-go/middleware"
	smithyhttp "github.com/aws/smithy-go/transport/http"
	"github.com/siyuan-note/dejavu/entity"
	"github.com/siyuan-note/logging"
	"golang.org/x/sync/errgroup"
)

// S3 描述了 S3 协议兼容的对象存储服务实现。
type S3 struct {
	*BaseCloud
	HTTPClient *http.Client
	service    *as3.Client // 用于缓存 S3 客户端
	mux        sync.Mutex  // 用于保护 service 字段的并发访问
}

func NewS3(baseCloud *BaseCloud, httpClient *http.Client) *S3 {
	return &S3{BaseCloud: baseCloud, HTTPClient: httpClient}
}

func (s3 *S3) GetRepos() (repos []*Repo, size int64, err error) {
	repos, err = s3.listRepos()
	if nil != err {
		return
	}

	for _, repo := range repos {
		size += repo.Size
	}
	return
}

// UploadObject 和 UploadBytes 为兼容拒绝条件写入的 S3 服务，均直接使用 PUT。
// overwrite 由 Cloud 接口定义，即使传入 false，同名对象也可能被覆盖。
func (s3 *S3) UploadObject(filePath string, overwrite bool) (length int64, err error) {
	svc := s3.getService()
	ctx, cancelFn := context.WithTimeout(s3.Context(), time.Duration(s3.S3.Timeout)*time.Second)
	defer cancelFn()

	absFilePath := filepath.Join(s3.Conf.RepoPath, filePath)
	info, err := os.Stat(absFilePath)
	if nil != err {
		logging.LogErrorf("stat failed: %s", err)
		return
	}
	length = info.Size()

	file, err := os.Open(absFilePath)
	if nil != err {
		return
	}
	defer file.Close()
	key := path.Join("repo", filePath)
	_, err = svc.PutObject(ctx, &as3.PutObjectInput{
		Bucket:       aws.String(s3.Conf.S3.Bucket),
		Key:          aws.String(key),
		CacheControl: aws.String("no-cache"),
		Body:         file,
	})
	if nil != err {
		return
	}

	//logging.LogInfof("uploaded object [%s]", key)
	return
}

func (s3 *S3) UploadBytes(filePath string, data []byte, overwrite bool) (int64, error) {
	n, _, err := s3.UploadBytesWithVersion(filePath, data, overwrite)
	return n, err
}

// UploadBytesWithVersion 同时返回本次 PUT 的版本，用于发布引用前的条件回读。
func (s3 *S3) UploadBytesWithVersion(filePath string, data []byte, overwrite bool) (length int64, etag string, err error) {
	length = int64(len(data))
	svc := s3.getService()
	ctx, cancelFn := context.WithTimeout(s3.Context(), time.Duration(s3.S3.Timeout)*time.Second)
	defer cancelFn()

	key := path.Join("repo", filePath)
	result, err := svc.PutObject(ctx, &as3.PutObjectInput{
		Bucket:       aws.String(s3.Conf.S3.Bucket),
		Key:          aws.String(key),
		CacheControl: aws.String("no-cache"),
		Body:         bytes.NewReader(data),
	})
	if nil != err {
		return
	}

	return length, aws.ToString(result.ETag), nil
}

func (s3 *S3) DownloadObject(filePath string) (data []byte, err error) {
	data, _, err = s3.DownloadObjectWithVersion(filePath, nil)
	return
}

// DownloadObjectWithVersion 从同一次 GET 提取对象内容与版本，避免把另一次查询的版本关联到旧内容。
func (s3 *S3) DownloadObjectWithVersion(filePath string, listed *entity.ObjectInfo) (data []byte, version string, err error) {
	data, version, _, err = s3.DownloadFileRecord(filePath, listed)
	return
}

// DownloadFileRecord 将同一次 GET 的 ETag 和存储版本与文件记录一起返回。没有响应版本时不能用目录版本代替。
func (s3 *S3) DownloadFileRecord(filePath string, listed *entity.ObjectInfo) (data []byte, version, etag string, err error) {
	svc := s3.getService()
	ctx, cancelFn := context.WithTimeout(s3.Context(), time.Duration(s3.S3.Timeout)*time.Second)
	defer cancelFn()
	key := path.Join("repo", filePath)
	input := &as3.GetObjectInput{
		Bucket:               aws.String(s3.Conf.S3.Bucket),
		Key:                  aws.String(key),
		ResponseCacheControl: aws.String("no-cache"),
	}
	resp, err := svc.GetObject(ctx, input)
	if nil != err {
		if s3.isErrNotFound(err) {
			err = ErrCloudObjectNotFound
		}
		return
	}
	defer resp.Body.Close()
	data, err = io.ReadAll(resp.Body)
	if nil != err {
		return
	}

	// 清理时即使没有开启版本控制，也不能采用和目录记录冲突的旧文件分块列表。
	etag = aws.ToString(resp.ETag)
	if listed != nil {
		sizeChanged := listed.Size > 0 && listed.Size != int64(len(data))
		tagChanged := listed.ETag != "" && etag != "" && !strings.HasPrefix(listed.ETag, "W/") &&
			strings.Trim(listed.ETag, "\"") != strings.Trim(etag, "\"")
		if sizeChanged || tagChanged {
			return nil, "", "", ErrCloudObjectChanged
		}
		if listed.ETag != "" && listed.ETag == etag && listed.Size == int64(len(data)) {
			version = validS3Version(resp.VersionId)
		}
	}
	return
}

func (s3 *S3) RemoveObject(key string) (err error) {
	key = path.Join("repo", key)
	svc := s3.getService()
	ctx, cancelFn := context.WithTimeout(s3.Context(), time.Duration(s3.S3.Timeout)*time.Second)
	defer cancelFn()
	_, err = svc.DeleteObject(ctx, &as3.DeleteObjectInput{
		Bucket: aws.String(s3.Conf.S3.Bucket),
		Key:    aws.String(key),
	})
	if nil != err {
		return
	}

	//logging.LogInfof("removed object [%s]", key)
	return
}

func (s3 *S3) GetTags() (tags []*Ref, err error) {
	return readRepositoryRefs(s3, "refs/tags/")
}

func (s3 *S3) GetIndexes(page int) (ret []*entity.Index, pageCount, totalCount int, err error) {
	return readRepositoryPage(s3, page)
}

func (s3 *S3) GetRefsFiles() (fileIDs []string, refs []*Ref, err error) {
	return readReferencedFiles(s3)
}

func (s3 *S3) GetChunks(checkChunkIDs []string) ([]string, error) {
	sizes, _ := s3.GetSyncObjectSizes(checkChunkIDs)
	return gulu.Str.RemoveDuplicatedElem(missingSizedObjects(checkChunkIDs, sizes)), nil
}

func (s3 *S3) GetSyncObjectSizes(ids []string) (map[string]int64, int) {
	return syncObjectSizes(s3.GetSyncObjects(ids))
}

func (s3 *S3) GetSyncObjects(ids []string) (map[string]SyncObjectStat, int) {
	return s3.lookupSyncObjects(ids, nil)
}

// GetSyncObjectsChecked 核对同一轮中已观察到的旧记录。检查分块和上传回执时，列表也可能再次返回这些键。
// check 可能由多个分片并发调用，返回 false 表示观察到了冲突版本。
func (s3 *S3) GetSyncObjectsChecked(ids []string, check func(string, SyncObjectStat) bool) (map[string]SyncObjectStat, int, error) {
	if check == nil {
		stats, requests := s3.GetSyncObjects(ids)
		return stats, requests, nil
	}
	lookup := &s3VersionLookup{check: check}
	stats, requests := s3.lookupSyncObjects(ids, lookup)
	if lookup.changed.Load() {
		return nil, requests, ErrCloudObjectChanged
	}
	return stats, requests, nil
}

// ListSyncObjectVersions 只批量预取能确认的版本，未命中的键由调用方直接读取正文。
// 零散记录不逐一发送 HEAD，也不能把列表中缺少的键当成不存在。
func (s3 *S3) ListSyncObjectVersions(ids []string) (map[string]SyncObjectStat, int) {
	if len(ids) < minimumRootListKeys {
		return nil, 0
	}
	lookup := &s3VersionLookup{}
	stats, requests := s3.lookupSyncObjects(ids, lookup)
	if lookup.changed.Load() || lookup.noChecksum {
		return nil, requests
	}
	return stats, requests
}

type s3VersionLookup struct {
	root       map[string]SyncObjectStat
	check      func(string, SyncObjectStat) bool
	relatedMu  sync.Mutex
	related    map[string]SyncObjectStat
	noChecksum bool
	validators bool
	fillGaps   bool
	changed    atomic.Bool
}

// LookupLegacyObjectVersions 检查旧文件列表的一致性。仅核对整组摘要时为少数遗漏的键补查 HEAD。
// 只有已从同一来源校验过正文时，才允许用不透明的强 ETag 确认版本未变。
func (s3 *S3) LookupLegacyObjectVersions(ids []string, validators, fillGaps bool) (map[string]SyncObjectStat, int, error) {
	return s3.LookupLegacyObjectVersionsWithRelated(ids, validators, fillGaps, nil)
}

// LookupLegacyObjectVersionsWithRelated 在列举旧记录时顺带填充 related 中指定的对象版本。
// 只收集同页实际返回的条目，不改变分页或补查策略。未命中不能推断为缺失。
func (s3 *S3) LookupLegacyObjectVersionsWithRelated(ids []string, validators, fillGaps bool, related map[string]SyncObjectStat) (map[string]SyncObjectStat, int, error) {
	if len(ids) < minimumRootListKeys {
		return nil, 0, nil
	}
	lookup := &s3VersionLookup{validators: validators, fillGaps: fillGaps, related: related}
	stats, requests := s3.lookupSyncObjects(ids, lookup)
	if lookup.changed.Load() {
		return nil, requests, ErrCloudObjectChanged
	}
	// 列表仍有少量缺项时才补查。列举被拒绝或大量缺项时不批量追加 HEAD。
	if gap := len(ids) - len(stats); fillGaps && !lookup.noChecksum && gap > 0 && gap <= min(256, len(ids)/16) {
		missing := make([]string, 0, gap)
		for _, id := range ids {
			if _, ok := stats[id]; !ok {
				missing = append(missing, id)
			}
		}
		keys, byKey := objectKeysByID(missing, "repo/objects/")
		for key, stat := range s3.statObjects(keys) {
			if stat.Size > 0 {
				stats[byKey[key]] = stat
			}
		}
		requests += len(keys)
	}
	return stats, requests, nil
}

func (lookup *s3VersionLookup) observeRelated(key string, stat SyncObjectStat) {
	rel, ok := strings.CutPrefix(key, "repo/objects/")
	if !ok || len(rel) != 41 || rel[2] != '/' {
		return
	}
	id := rel[:2] + rel[3:]
	lookup.relatedMu.Lock()
	defer lookup.relatedMu.Unlock()
	if prior, wanted := lookup.related[id]; wanted {
		if prior.Size > 0 && (stat.Size == 0 || stat.ConflictsWith(prior)) {
			lookup.changed.Store(true)
			return
		}
		lookup.related[id] = stat
	}
}

const minimumRootListKeys = 16

func (s3 *S3) lookupSyncObjects(ids []string, lookup *s3VersionLookup) (map[string]SyncObjectStat, int) {
	const root = "repo/objects/"
	versionsOnly := lookup != nil && lookup.check == nil
	keys, idsByKey := objectKeysByID(ids, root)
	list := func(prefix string, count int) (map[string]SyncObjectStat, bool, int) {
		return s3.listSyncObjects(prefix, idsByKey, count, prefix == root, lookup)
	}
	found := make(map[string]SyncObjectStat)
	requests := 0
	if len(keys) >= minimumRootListKeys {
		var complete bool
		found, complete, requests = list(root, len(keys))
		// 预取失败直接由调用方读取记录，避免对不允许列举的服务再发起整批分片请求。
		if complete || (versionsOnly && (lookup.noChecksum || len(found) == 0)) {
			return statsByObjectID(found, idsByKey), requests
		}
		if versionsOnly {
			lookup.root = found
		}
		keys = slices.DeleteFunc(keys, func(key string) bool { return found[key].Size > 0 })
	}
	minimum := minimumListKeys
	if lookup != nil && lookup.fillGaps && len(keys) >= 256*minimumListKeys {
		// 大批量通常已覆盖所有分片。根目录分页恰好停在分片末尾时也列完该分片，避免漏掉尾部几个键。
		minimum = 1
	}
	listed, unchecked, lists := statsByObjectListing(keys, s3.GetConcurrentReqs(), minimum, list)
	maps.Copy(found, listed)
	if !versionsOnly && (lookup == nil || !lookup.changed.Load()) {
		maps.Copy(found, s3.statObjects(unchecked))
		requests += len(unchecked)
	}
	return statsByObjectID(found, idsByKey), requests + lists
}

func (s3 *S3) GetIndex(id string) (index *entity.Index, err error) {
	return readRepositoryIndex(s3, id)
}

func (s3 *S3) GetConcurrentReqs() (ret int) {
	ret = s3.S3.ConcurrentReqs
	if 1 > ret {
		ret = 8
	}
	if 16 < ret {
		ret = 16
	}
	return
}

func (s3 *S3) ListObjects(pathPrefix string) (ret map[string]*entity.ObjectInfo, err error) {
	ret = map[string]*entity.ObjectInfo{}
	svc := s3.getService()

	endWithSlash := strings.HasSuffix(pathPrefix, "/")
	pathPrefix = path.Join("repo", pathPrefix)
	if endWithSlash {
		pathPrefix += "/"
	}
	limit := int32(1000)
	ctx, cancelFn := context.WithTimeout(s3.Context(), time.Duration(s3.S3.Timeout)*time.Second)
	defer cancelFn()

	entries, err := listS3Objects(ctx, svc, &as3.ListObjectsInput{
		Bucket:  &s3.Conf.S3.Bucket,
		Prefix:  &pathPrefix,
		MaxKeys: &limit,
	})
	if nil != err {
		logging.LogErrorf("list objects failed: %s", err)
		return nil, err
	}

	for _, entry := range entries {
		if entry.Key == nil || entry.Size == nil || *entry.Size < 0 || !strings.HasPrefix(*entry.Key, pathPrefix) {
			return nil, fmt.Errorf("object not listed under requested prefix %q: %w", pathPrefix, ErrCloudCheckFailed)
		}
		filePath := strings.TrimPrefix(*entry.Key, pathPrefix)
		// S3 控制台创建的空目录占位对象不属于仓库数据。
		if strings.HasSuffix(*entry.Key, "/") && aws.ToInt64(entry.Size) == 0 {
			continue
		}
		if filePath == "" || ret[filePath] != nil {
			return nil, ErrCloudCheckFailed
		}

		size := *entry.Size
		ret[filePath] = &entity.ObjectInfo{
			Path: filePath,
			Size: size,
			ETag: aws.ToString(entry.ETag),
		}
		if entry.LastModified != nil {
			ret[filePath].LastModified = *entry.LastModified
		}
	}
	return
}

type listObjectsAPIClient interface {
	ListObjects(context.Context, *as3.ListObjectsInput, ...func(*as3.Options)) (*as3.ListObjectsOutput, error)
}

// 兼容不回显请求参数的服务；回显了不同范围的页面不能用于判断对象缺失。
func matchesS3ListPage(input *as3.ListObjectsInput, output *as3.ListObjectsOutput) bool {
	if output == nil || output.IsTruncated == nil || len(output.CommonPrefixes) != 0 {
		return false
	}
	if prefix := aws.ToString(output.Prefix); prefix != "" && prefix != aws.ToString(input.Prefix) {
		return false
	}
	marker := aws.ToString(output.Marker)
	return marker == "" || marker == aws.ToString(input.Marker)
}

func listS3Objects(ctx context.Context, svc listObjectsAPIClient, input *as3.ListObjectsInput) (ret []as3Types.Object, err error) {
	ret = []as3Types.Object{}
	marker := input.Marker
	for {
		pageInput := *input
		pageInput.Marker = marker
		output, listErr := svc.ListObjects(ctx, &pageInput)
		if nil != listErr {
			err = listErr
			return
		}
		if !matchesS3ListPage(&pageInput, output) {
			return nil, ErrCloudCheckFailed
		}
		for _, item := range output.Contents {
			if aws.ToString(item.Key) <= aws.ToString(marker) {
				return nil, ErrCloudCheckFailed
			}
		}

		ret = append(ret, output.Contents...)
		if !aws.ToBool(output.IsTruncated) {
			return
		}

		nextMarker := s3NextMarker(output)
		if nextMarker <= aws.ToString(marker) {
			err = errors.New("list objects marker did not advance")
			return
		}
		marker = aws.String(nextMarker)
	}
}

// 本仓库不传分隔符，后页从本页最后一个键之后开始。兼容服务若额外返回游标，不能让它跳过一段未列出的键。
func s3NextMarker(output *as3.ListObjectsOutput) string {
	if len(output.Contents) == 0 {
		return ""
	}
	last := aws.ToString(output.Contents[len(output.Contents)-1].Key)
	if next := aws.ToString(output.NextMarker); next != "" && next != last {
		return ""
	}
	return last
}

func (s3 *S3) listRepos() (ret []*Repo, err error) {
	svc := s3.getService()
	ctx, cancelFn := context.WithTimeout(s3.Context(), time.Duration(s3.S3.Timeout)*time.Second)
	defer cancelFn()

	output, err := svc.ListBuckets(ctx, &as3.ListBucketsInput{})
	if nil != err {
		return
	}

	ret = []*Repo{}
	for _, bucket := range output.Buckets {
		if *bucket.Name != s3.S3.Bucket {
			continue
		}

		ret = append(ret, &Repo{
			Name:    *bucket.Name,
			Size:    0,
			Updated: (*bucket.CreationDate).Format("2006-01-02 15:04:05"),
		})
	}
	sort.Slice(ret, func(i, j int) bool { return ret[i].Name < ret[j].Name })
	return
}

func (s3 *S3) statFile(key string) (info *objectInfo, err error) {
	svc := s3.getService()
	ctx, cancelFn := context.WithTimeout(s3.Context(), time.Duration(s3.S3.Timeout)*time.Second)
	defer cancelFn()

	header, err := svc.HeadObject(ctx, &as3.HeadObjectInput{
		Bucket: &s3.Conf.S3.Bucket,
		Key:    &key,
	})
	if nil != err {
		return
	}

	updated := time.Now().Format("2006-01-02 15:04:05")
	info = &objectInfo{Key: key, Updated: updated, Size: 0}
	if nil == header {
		logging.LogWarnf("stat file [%s] header is nil", key)
		return
	}
	info.Size = aws.ToInt64(header.ContentLength)
	info.ETag = aws.ToString(header.ETag)
	if 1 > info.Size {
		logging.LogWarnf("stat file [%s] size is [%d]", key, info.Size)
	}
	if nil == header.LastModified {
		logging.LogWarnf("stat file [%s] header last modified is nil", key)
	} else {
		updated = header.LastModified.Format("2006-01-02 15:04:05")
	}
	info.Updated = updated
	return
}

// 目标密集时顺序翻页，避免按分片重复列举。稀疏请求或分页失败时，只对未核实的对象继续查询。
func (s3 *S3) listSyncObjects(prefix string, idsByKey map[string]string, count int, root bool, lookup *s3VersionLookup) (stats map[string]SyncObjectStat, complete bool, requests int) {
	const pageSize = 1000
	versionsOnly := lookup != nil && lookup.check == nil
	limit := int32(pageSize)
	if root {
		limit = int32(min(pageSize, max(64, count*4)))
	}
	stats = make(map[string]SyncObjectStat)
	input := &as3.ListObjectsInput{Bucket: &s3.Conf.S3.Bucket, Prefix: &prefix, MaxKeys: &limit}
	svc := s3.getService()
	for {
		if lookup != nil && lookup.changed.Load() {
			return
		}
		ctx, cancel := context.WithTimeout(s3.Context(), time.Duration(s3.S3.Timeout)*time.Second)
		start := time.Now()
		out, err := svc.ListObjects(ctx, input)
		cancel()
		requests++
		if err != nil || !matchesS3ListPage(input, out) {
			return
		}
		before := len(stats)
		for _, item := range out.Contents {
			key := aws.ToString(item.Key)
			previous, duplicate := stats[key]
			stat := SyncObjectStat{Size: aws.ToInt64(item.Size), ETag: aws.ToString(item.ETag)}
			if lookup != nil && lookup.check != nil && item.Size != nil {
				rel, ok := strings.CutPrefix(key, "repo/objects/")
				if ok && len(rel) == 41 && rel[2] == '/' && !lookup.check(rel[:2]+rel[3:], stat) {
					lookup.changed.Store(true)
					return
				}
			}
			if versionsOnly && ((!root && stat.ConflictsWith(lookup.root[key])) || (duplicate && stat.ConflictsWith(previous))) {
				// 分片会重复列到根目录已经命中的键，出现冲突就不能再使用这一轮的任何版本。
				lookup.changed.Store(true)
				return
			}
			if duplicate {
				// 重复条目的版本可能不同，保留已确认的其他条目，对该键和未确认的键单独查询。
				delete(stats, key)
				return
			}
			if key <= aws.ToString(input.Marker) || !strings.HasPrefix(key, prefix) || item.Size == nil || *item.Size < 0 {
				return
			}
			if _, ok := idsByKey[key]; ok {
				stats[key] = stat
			} else if versionsOnly && lookup.related != nil {
				lookup.observeRelated(key, stat)
			}
		}
		// 分片内可能再次列到根目录已确认的键，不能仅凭命中数判断已收齐整组旧文件。
		if !*out.IsTruncated || (len(stats) == count && (root || !versionsOnly)) {
			return stats, !*out.IsTruncated, requests
		}
		if versionsOnly && !lookup.validators && root && requests == 1 {
			// 首屏没有可供核对的摘要时直接读正文，避免为不支持的服务额外扫描整个仓库。
			usable := false
			for _, stat := range stats {
				if MayHaveSyncChecksum(stat.ETag) {
					usable = true
					break
				}
			}
			if !usable {
				// 不再扫描后续页，但已观察到的版本仍需与 GET 以及后续列表交叉核对。
				lookup.noChecksum = true
				return stats, false, requests
			}
		}
		hits := len(stats) - before
		if root && count > pageSize*256/s3.GetConcurrentReqs() {
			return
		}
		// 部分兼容服务限制单页返回数量。分片内仍能批量命中时继续翻页，限制稀疏目录的额外请求。
		shortPage := versionsOnly && !root && hits >= minimumListKeys && requests < 32
		// 整组摘要必须收齐所有键。兼容服务可能限制每页条数，单页偶尔命中较少不能放弃整个分片。
		if versionsOnly && lookup.fillGaps && !root && requests < 32 && (len(stats) >= requests*2 || (requests == 1 && hits > 0)) {
			shortPage = true
		}
		if hits < pageSize/4 && !shortPage {
			received, _ := awsmiddleware.GetResponseAt(out.ResultMetadata)
			if !root || !listIncrementalS3Page(hits, requests, s3.GetConcurrentReqs(), received.Sub(start), time.Since(start)) {
				return
			}
		}
		next := s3NextMarker(out)
		if next <= aws.ToString(input.Marker) {
			return
		}
		input.Marker = &next
	}
}

// 增量对象分散在多个分片时，比较一页的总耗时与命中这些对象所需的并发 HEAD 轮次。
// 限制额外翻页次数和最低命中数。缺少响应时间时只按命中数判断，慢链路优先单键查询。
func listIncrementalS3Page(hits, pages, concurrent int, latency, elapsed time.Duration) bool {
	if hits < 16 || pages >= 32 {
		return false
	}
	rounds := (hits + concurrent - 1) / concurrent
	return latency <= 0 || elapsed <= time.Duration(rounds)*latency
}

func (s3 *S3) getNotFound(keys []string) ([]string, error) {
	sizes, _ := syncObjectSizes(s3.statObjects(keys), len(keys))
	return missingSizedObjects(keys, sizes), nil
}

func (s3 *S3) statObjects(keys []string) map[string]SyncObjectStat {
	found := make(map[string]SyncObjectStat)
	var heads errgroup.Group
	heads.SetLimit(s3.GetConcurrentReqs())
	var mu sync.Mutex
	for _, key := range keys {
		heads.Go(func() error {
			info, err := s3.statFile(key)
			if s3.isErrNotFound(err) {
				return nil
			}
			// HEAD 不可用时保留待核实项，不能据此覆盖已有对象。
			var stat SyncObjectStat
			if err == nil && info != nil {
				stat = SyncObjectStat{Size: info.Size, ETag: info.ETag}
			}
			mu.Lock()
			found[key] = stat
			mu.Unlock()
			return nil
		})
	}
	_ = heads.Wait()
	return found
}

func (s3 *S3) getService() *as3.Client {
	s3.mux.Lock()
	defer s3.mux.Unlock()

	if nil != s3.service {
		return s3.service
	}

	cfg, err := config.LoadDefaultConfig(context.TODO())
	if err != nil {
		logging.LogErrorf("load default config failed: %s", err)
	}

	s3.service = as3.NewFromConfig(cfg, func(o *as3.Options) {
		o.Credentials = aws.NewCredentialsCache(credentials.NewStaticCredentialsProvider(s3.Conf.S3.AccessKey, s3.Conf.S3.SecretKey, ""))
		o.BaseEndpoint = aws.String(s3.Conf.S3.Endpoint)
		o.Region = s3.Conf.S3.Region
		o.UsePathStyle = s3.Conf.S3.PathStyle
		o.HTTPClient = s3.HTTPClient
		o.RequestChecksumCalculation = aws.RequestChecksumCalculationWhenRequired
		o.ResponseChecksumValidation = aws.ResponseChecksumValidationWhenRequired

		// --- START: S3 Compatibility Fix for SigV4 (Cloudflare Tunnel/Proxies) ---
		// https://github.com/siyuan-note/siyuan/issues/16199
		// This fix addresses the 'SignatureDoesNotMatch' error encountered when using
		// S3-compatible endpoints proxied through services like Cloudflare Tunnel.
		// Proxies may modify headers (like Accept-Encoding), which invalidates the
		// AWS Signature Version 4 calculation.
		endpoint := strings.ToLower(s3.Conf.S3.Endpoint)

		// Only apply the compatibility middleware if the endpoint is NOT an official AWS S3 endpoint.
		if !strings.Contains(endpoint, "amazonaws.com") {
			// ignoreSigningHeaders and HeadersToIgnore are defined in s3_middleware.go (same package).
			ignoreSigningHeaders(o, HeadersToIgnore)
			// logging.LogDebugf("applied S3 compatibility fix for non-AWS endpoint: %s", s3.Conf.S3.Endpoint)
		}
		// --- END: S3 Compatibility Fix ---
	})
	return s3.service
}

// 错误文本可能包含对象路径、请求 ID 或耗时，只认服务端明确返回的缺失状态。
func (s3 *S3) isErrNotFound(err error) bool {
	if errors.Is(err, ErrCloudObjectNotFound) {
		return true
	}
	var response *smithyhttp.ResponseError
	hasStatus := errors.As(err, &response)
	if hasStatus && response.HTTPStatusCode() != http.StatusNotFound {
		return false
	}
	var apiErr smithy.APIError
	if errors.As(err, &apiErr) {
		switch apiErr.ErrorCode() {
		case "NoSuchKey", "NotFound", "404":
			return true
		case "NoSuchBucket":
			return false
		}
	}
	return hasStatus
}

// HeadersToIgnore lists headers that frequently cause SignatureDoesNotMatch errors
// when used with S3-compatible providers behind proxies (like Cloudflare Tunnel or GCS).
// These headers are temporarily removed before the SigV4 signing process and restored afterwards.
var HeadersToIgnore = []string{
	"Accept-Encoding", // The primary culprit, often modified by proxies.
	"Amz-Sdk-Invocation-Id",
	"Amz-Sdk-Request",
}

type ignoredHeadersKey struct{}

// ignoreSigningHeaders is a helper to inject middleware that excludes specified headers
// from the Signature Version 4 calculation by temporarily removing them.
// This function should be called only for non-AWS S3 endpoints.
func ignoreSigningHeaders(o *as3.Options, headers []string) {
	o.APIOptions = append(o.APIOptions, func(stack *middleware.Stack) error {
		// 1. Insert ignoreHeaders BEFORE the "Signing" middleware
		if err := stack.Finalize.Insert(ignoreHeaders(headers), "Signing", middleware.Before); err != nil {
			return fmt.Errorf("failed to insert S3CompatIgnoreHeaders: %w", err)
		}

		// 2. Insert restoreIgnored AFTER the "Signing" middleware
		if err := stack.Finalize.Insert(restoreIgnored(), "Signing", middleware.After); err != nil {
			return fmt.Errorf("failed to insert S3CompatRestoreHeaders: %w", err)
		}
		return nil
	})
}

// ignoreHeaders removes specified headers and stores them in context for later restoration.
func ignoreHeaders(headers []string) middleware.FinalizeMiddleware {
	return middleware.FinalizeMiddlewareFunc(
		"S3CompatIgnoreHeaders",
		func(ctx context.Context, in middleware.FinalizeInput, next middleware.FinalizeHandler) (out middleware.FinalizeOutput, metadata middleware.Metadata, err error) {
			req, ok := in.Request.(*smithyhttp.Request)
			if !ok {
				return out, metadata, &asSigner.SigningError{Err: errors.New("unexpected request middleware type for ignoreHeaders")}
			}

			// Store removed headers and their values
			ignored := make(map[string]string, len(headers))
			for _, h := range headers {
				// Use canonical form for map key (e.g., "Accept-Encoding")
				// strings.Title is necessary for older Go versions to ensure canonicalization.
				canonicalKey := strings.Title(strings.ToLower(h))
				ignored[canonicalKey] = req.Header.Get(h)
				req.Header.Del(h) // Remove header before signing
			}

			// Store the ignored headers in the context
			ctx = middleware.WithStackValue(ctx, ignoredHeadersKey{}, ignored)
			return next.HandleFinalize(ctx, in)
		},
	)
}

// restoreIgnored retrieves headers from context and restores them to the request
// after the signing (Finalize) and before sending.
func restoreIgnored() middleware.FinalizeMiddleware {
	return middleware.FinalizeMiddlewareFunc(
		"S3CompatRestoreHeaders",
		func(ctx context.Context, in middleware.FinalizeInput, next middleware.FinalizeHandler) (out middleware.FinalizeOutput, metadata middleware.Metadata, err error) {
			req, ok := in.Request.(*smithyhttp.Request)
			if !ok {
				return out, metadata, errors.New("unexpected request middleware type for restoreIgnored")
			}

			// Execute the next Handler (which includes signing and the actual network request)
			out, metadata, err = next.HandleFinalize(ctx, in)

			// Retrieve ignored headers from the context
			ignored, _ := middleware.GetStackValue(ctx, ignoredHeadersKey{}).(map[string]string)
			// Restore the headers to the request
			for k, v := range ignored {
				if v != "" {
					req.Header.Set(k, v)
				}
			}
			return out, metadata, err
		},
	)
}
