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
	"time"

	"github.com/88250/gulu"
	"github.com/aws/aws-sdk-go-v2/aws"
	asSigner "github.com/aws/aws-sdk-go-v2/aws/signer/v4"
	"github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/credentials"
	as3 "github.com/aws/aws-sdk-go-v2/service/s3"
	as3Types "github.com/aws/aws-sdk-go-v2/service/s3/types"
	"github.com/aws/smithy-go"
	"github.com/aws/smithy-go/middleware"
	smithyhttp "github.com/aws/smithy-go/transport/http"
	"github.com/siyuan-note/dejavu/entity"
	"github.com/siyuan-note/dejavu/util"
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

func (s3 *S3) UploadBytes(filePath string, data []byte, overwrite bool) (length int64, err error) {
	length = int64(len(data))
	svc := s3.getService()
	ctx, cancelFn := context.WithTimeout(s3.Context(), time.Duration(s3.S3.Timeout)*time.Second)
	defer cancelFn()

	key := path.Join("repo", filePath)
	_, err = svc.PutObject(ctx, &as3.PutObjectInput{
		Bucket:       aws.String(s3.Conf.S3.Bucket),
		Key:          aws.String(key),
		CacheControl: aws.String("no-cache"),
		Body:         bytes.NewReader(data),
	})
	if nil != err {
		return
	}

	//logging.LogInfof("uploaded object [%s]", key)
	return
}

func (s3 *S3) DownloadObject(filePath string) (data []byte, err error) {
	data, _, err = s3.DownloadObjectWithVersion(filePath, nil)
	return
}

// DownloadObjectWithVersion 从同一次 GET 提取对象内容与版本，避免把另一次查询的版本关联到旧内容。
func (s3 *S3) DownloadObjectWithVersion(filePath string, listed *entity.ObjectInfo) (data []byte, version string, err error) {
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

	if listed != nil && listed.ETag != "" && listed.ETag == aws.ToString(resp.ETag) && listed.Size == int64(len(data)) {
		version = validS3Version(resp.VersionId)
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
	tags, err = s3.listRepoRefs("tags")
	if nil != err {
		logging.LogErrorf("list repo tags failed: %s", err)
		return
	}
	if 1 > len(tags) {
		tags = []*Ref{}
	}
	return
}

func (s3 *S3) GetIndexes(page int) (ret []*entity.Index, pageCount, totalCount int, err error) {
	ret = []*entity.Index{}
	data, err := s3.DownloadObject("indexes-v2.json")
	if nil != err {
		if s3.isErrNotFound(err) {
			err = nil
		}
		return
	}

	data, err = util.DecodeCloudMetadata(data)
	if nil != err {
		return
	}

	indexesJSON := &Indexes{}
	if err = gulu.JSON.UnmarshalJSON(data, indexesJSON); nil != err {
		return
	}

	totalCount = len(indexesJSON.Indexes)
	entries, pageCount := indexesJSON.page(page)

	for _, entry := range entries {
		index, getErr := s3.repoIndex(entry.ID)
		if nil != getErr {
			logging.LogWarnf("get index [%s] failed: %s", entry.ID, getErr)
			continue
		}
		if nil == index {
			continue
		}

		index.Files = nil // Optimize the performance of obtaining cloud snapshots https://github.com/siyuan-note/siyuan/issues/8387
		ret = append(ret, index)
	}
	return
}

func (s3 *S3) GetRefsFiles() (fileIDs []string, refs []*Ref, err error) {
	refs, err = s3.listRepoRefs("")
	if nil != err {
		logging.LogErrorf("list repo refs failed: %s", err)
		return
	}

	var files []string
	for _, ref := range refs {
		index, getErr := s3.repoIndex(ref.ID)
		if nil != getErr {
			err = getErr
			return
		}
		if nil == index {
			continue
		}

		files = append(files, index.Files...)
	}
	fileIDs = gulu.Str.RemoveDuplicatedElem(files)
	if 1 > len(fileIDs) {
		fileIDs = []string{}
	}
	return
}

func (s3 *S3) GetChunks(checkChunkIDs []string) ([]string, error) {
	sizes, _ := s3.GetSyncObjectSizes(checkChunkIDs)
	return gulu.Str.RemoveDuplicatedElem(missingSizedObjects(checkChunkIDs, sizes)), nil
}

func (s3 *S3) GetSyncObjectSizes(ids []string) (map[string]int64, int) {
	const root = "repo/objects/"
	keys, idsByKey := objectKeysByID(ids, root)
	found := make(map[string]int64)
	requests := 0
	const minimumRootListKeys = 16
	if len(keys) >= minimumRootListKeys {
		// 首次上传和分散的小批重试可用一页列表确认，未覆盖的对象再按分片查找。
		existing, complete := s3.listObjectPage(root, int32(min(1000, max(64, len(keys)*4))))
		requests++
		keys = slices.DeleteFunc(keys, func(key string) bool {
			if size := existing[key]; size > 0 {
				found[key] = size
				return true
			}
			return false
		})
		if complete {
			return sizesByObjectID(found, idsByKey), requests
		}
	}
	listed, unchecked, lists := sizesByObjectListing(keys, s3.GetConcurrentReqs(), func(prefix string) (map[string]int64, bool) {
		return s3.listObjectPage(prefix, 1000)
	})
	maps.Copy(found, listed)
	maps.Copy(found, s3.statObjectSizes(unchecked))
	return sizesByObjectID(found, idsByKey), requests + lists + len(unchecked)
}

func (s3 *S3) GetIndex(id string) (index *entity.Index, err error) {
	index, err = s3.repoIndex(id)
	if nil != err {
		logging.LogErrorf("get index [%s] failed: %s", id, err)
		return
	}
	if nil == index {
		err = ErrCloudObjectNotFound
		return
	}
	return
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
		if entry.Key == nil || !strings.HasPrefix(*entry.Key, pathPrefix) {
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

		size := int64(0)
		if nil != entry.Size {
			size = *entry.Size
		}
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

func (s3 *S3) repoIndex(id string) (ret *entity.Index, err error) {
	indexPath := path.Join("repo", "indexes", id)
	info, err := s3.statFile(indexPath)
	if nil != err {
		if s3.isErrNotFound(err) {
			err = nil
		}
		return
	}
	if 1 > info.Size {
		return
	}

	data, err := s3.DownloadObject(path.Join("indexes", id))
	if nil != err {
		logging.LogErrorf("download index [%s] failed: %s", id, err)
		return
	}
	data, err = util.DecodeCloudMetadata(data)
	if nil != err {
		logging.LogErrorf("decompress index [%s] failed: %s", id, err)
		return
	}
	ret = &entity.Index{}
	err = gulu.JSON.UnmarshalJSON(data, ret)
	return
}

func (s3 *S3) listRepoRefs(refPrefix string) (ret []*Ref, err error) {
	svc := s3.getService()
	ctx, cancelFn := context.WithTimeout(s3.Context(), time.Duration(s3.S3.Timeout)*time.Second)
	defer cancelFn()

	prefix := path.Join("repo", "refs", refPrefix) + "/"
	limit := int32(32)
	entries, err := listS3Objects(ctx, svc, &as3.ListObjectsInput{
		Bucket:  &s3.Conf.S3.Bucket,
		Prefix:  &prefix,
		MaxKeys: &limit,
	})
	if nil != err {
		return
	}

	for _, entry := range entries {
		if nil == entry.Key {
			logging.LogWarnf("skip repo ref with nil key")
			continue
		}

		filePath := strings.TrimPrefix(*entry.Key, "repo/")
		data, getErr := s3.DownloadObject(filePath)
		if nil != getErr {
			err = getErr
			return
		}

		id := string(data)
		info, statErr := s3.statFile(path.Join("repo", "indexes", id))
		if nil != statErr {
			err = statErr
			return
		}
		if 1 > info.Size {
			continue
		}

		updated := ""
		if nil != entry.LastModified {
			updated = entry.LastModified.Format("2006-01-02 15:04:05")
		}
		ret = append(ret, &Ref{
			Name:    path.Base(*entry.Key),
			ID:      id,
			Updated: updated,
		})
	}
	return
}

type listObjectsAPIClient interface {
	ListObjects(context.Context, *as3.ListObjectsInput, ...func(*as3.Options)) (*as3.ListObjectsOutput, error)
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
		if nil == output {
			err = errors.New("list objects output is nil")
			return
		}

		ret = append(ret, output.Contents...)
		if !aws.ToBool(output.IsTruncated) {
			return
		}

		nextMarker := aws.ToString(output.NextMarker)
		if "" == nextMarker {
			for i := len(output.Contents) - 1; 0 <= i; i-- {
				if nil != output.Contents[i].Key && "" != *output.Contents[i].Key {
					nextMarker = *output.Contents[i].Key
					break
				}
			}
		}
		if "" == nextMarker || nextMarker == aws.ToString(marker) {
			err = errors.New("list objects marker did not advance")
			return
		}
		marker = aws.String(nextMarker)
	}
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

func (s3 *S3) listObjectPage(prefix string, limit int32) (map[string]int64, bool) {
	ctx, cancel := context.WithTimeout(s3.Context(), time.Duration(s3.S3.Timeout)*time.Second)
	defer cancel()
	out, err := s3.getService().ListObjects(ctx, &as3.ListObjectsInput{
		Bucket: &s3.Conf.S3.Bucket, Prefix: &prefix, MaxKeys: &limit,
	})
	if err != nil || out == nil {
		return nil, false
	}
	sizes := make(map[string]int64, len(out.Contents))
	for _, item := range out.Contents {
		if item.Key != nil && aws.ToInt64(item.Size) > 0 {
			sizes[*item.Key] = aws.ToInt64(item.Size)
		}
	}
	return sizes, !aws.ToBool(out.IsTruncated)
}

func (s3 *S3) getNotFound(keys []string) ([]string, error) {
	return missingSizedObjects(keys, s3.statObjectSizes(keys)), nil
}

func (s3 *S3) statObjectSizes(keys []string) map[string]int64 {
	found := make(map[string]int64)
	var heads errgroup.Group
	heads.SetLimit(s3.GetConcurrentReqs())
	var mu sync.Mutex
	for _, key := range keys {
		heads.Go(func() error {
			info, err := s3.statFile(key)
			if err == nil && info != nil && info.Size > 0 {
				mu.Lock()
				found[key] = info.Size
				mu.Unlock()
			}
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

var notFoundMsgs = []string{
	"not found",
	"404",
	"no such file or directory",
	"does not exist",
}

func containsStr(str string, strs []string) bool {
	for _, s := range strs {
		if strings.Contains(str, s) {
			return true
		}
	}
	return false
}

func (s3 *S3) isErrNotFound(err error) bool {
	if nil == err {
		return false
	}

	var nsk *as3Types.NoSuchKey
	if errors.As(err, &nsk) {
		return true
	}

	var nf *as3Types.NotFound
	if errors.As(err, &nf) {
		return true
	}

	var apiErr smithy.APIError
	if errors.As(err, &apiErr) {
		msg := strings.ToLower(apiErr.ErrorMessage())
		return containsStr(msg, notFoundMsgs)
	}

	msg := strings.ToLower(err.Error())
	return containsStr(msg, notFoundMsgs)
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
