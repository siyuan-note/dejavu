package cloud

import (
	"context"
	"crypto/md5"
	"encoding/base64"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	as3 "github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"
	"github.com/aws/smithy-go"
	"github.com/aws/smithy-go/middleware"
	smithyhttp "github.com/aws/smithy-go/transport/http"
	"github.com/siyuan-note/dejavu/entity"
)

func validS3Version(id *string) string {
	v := aws.ToString(id)
	if strings.EqualFold(v, "null") || strings.TrimSpace(v) != v {
		return ""
	}
	return v
}

// PurgeObjectVersions 只认当前版本。普通列表没有版本号，不能用 ETag 或时间戳推断旧文件的分块。
func (s3 *S3) PurgeObjectVersions(objects map[string]*entity.ObjectInfo) (map[string]string, error) {
	const prefix = "repo/objects/"
	ctx, cancel := context.WithTimeout(s3.Context(), time.Duration(s3.S3.Timeout)*time.Second)
	defer cancel()
	in := &as3.ListObjectVersionsInput{Bucket: &s3.Conf.S3.Bucket, Prefix: aws.String(prefix), MaxKeys: aws.Int32(1000)}
	versions := make(map[string]string, len(objects))
	// 版本历史可能远大于现存对象，限制额外列举开销。预算不足时放弃本轮缓存复用。
	for range 2*((len(objects)+999)/1000) + 1 {
		page, err := s3.getService().ListObjectVersions(ctx, in)
		if err != nil {
			return nil, err
		}
		if page.IsTruncated == nil || (len(page.Versions) == 0 && len(page.DeleteMarkers) == 0) {
			return nil, ErrCloudCheckFailed
		}
		for _, marker := range page.DeleteMarkers {
			if marker.Key == nil || !strings.HasPrefix(*marker.Key, prefix) || marker.IsLatest == nil {
				return nil, ErrCloudCheckFailed
			}
			if *marker.IsLatest && objects[strings.TrimPrefix(*marker.Key, prefix)] != nil {
				return nil, ErrCloudCheckFailed
			}
		}
		for _, v := range page.Versions {
			if v.IsLatest == nil || v.Key == nil || !strings.HasPrefix(*v.Key, prefix) {
				return nil, ErrCloudCheckFailed
			}
			if !*v.IsLatest {
				continue
			}
			key := strings.TrimPrefix(*v.Key, prefix)
			info := objects[key]
			if info == nil {
				if strings.HasSuffix(key, "/") && aws.ToInt64(v.Size) == 0 {
					continue
				}
				return nil, ErrCloudCheckFailed
			}
			if _, ok := versions[key]; ok || v.Size == nil || *v.Size != info.Size || aws.ToString(v.ETag) != info.ETag ||
				!aws.ToTime(v.LastModified).Equal(info.LastModified) {
				return nil, ErrCloudCheckFailed
			}
			versions[key] = validS3Version(v.VersionId)
		}
		if !*page.IsTruncated {
			if len(versions) != len(objects) {
				return nil, ErrCloudCheckFailed
			}
			return versions, nil
		}
		if aws.ToString(page.NextKeyMarker) == "" || (aws.ToString(page.NextKeyMarker) == aws.ToString(in.KeyMarker) &&
			aws.ToString(page.NextVersionIdMarker) == aws.ToString(in.VersionIdMarker)) {
			return nil, ErrCloudCheckFailed
		}
		in.KeyMarker, in.VersionIdMarker = page.NextKeyMarker, page.NextVersionIdMarker
	}
	return nil, ErrUnsupported
}

const S3DeleteLimit = 1000

// RemoveObjects 与单独删除保持一致，不指定历史版本。只有明确不支持批量请求才允许回退。
func (s3 *S3) RemoveObjects(keys []string) error {
	if len(keys) == 0 || len(keys) > S3DeleteLimit {
		return ErrCloudCheckFailed
	}
	pending := make(map[string]bool, len(keys))
	batch := make([]types.ObjectIdentifier, 0, len(keys))
	for _, key := range keys {
		full := "repo/" + key
		if pending[full] {
			return ErrCloudCheckFailed
		}
		pending[full] = true
		batch = append(batch, types.ObjectIdentifier{Key: aws.String(full)})
	}
	ctx, cancel := context.WithTimeout(s3.Context(), time.Duration(s3.S3.Timeout)*time.Second)
	defer cancel()
	out, err := s3.getService().DeleteObjects(ctx, &as3.DeleteObjectsInput{
		Bucket: &s3.Conf.S3.Bucket, Delete: &types.Delete{Objects: batch, Quiet: aws.Bool(false)},
	}, func(o *as3.Options) {
		o.RetryMaxAttempts = 1
		o.APIOptions = append(o.APIOptions, addDeleteContentMD5)
	})
	if err != nil {
		var response *smithyhttp.ResponseError
		var api smithy.APIError
		if errors.As(err, &response) {
			switch response.HTTPStatusCode() {
			case http.StatusMethodNotAllowed, http.StatusNotImplemented:
				return ErrUnsupported
			case http.StatusBadRequest:
				if errors.As(err, &api) {
					switch api.ErrorCode() {
					case "NotImplemented", "UnsupportedOperation", "MissingContentMD5":
						return ErrUnsupported
					}
				}
			}
		}
		return err
	}
	// 200 也可能只删除一部分。漏报、重复或返回批次外的键都不能算成功。
	if len(out.Errors) != 0 {
		return fmt.Errorf("%w: S3 delete failed for %q (%s)", ErrCloudCheckFailed, aws.ToString(out.Errors[0].Key), aws.ToString(out.Errors[0].Code))
	}
	for _, item := range out.Deleted {
		key := aws.ToString(item.Key)
		if !pending[key] {
			return ErrCloudCheckFailed
		}
		delete(pending, key)
	}
	if len(pending) != 0 {
		return ErrCloudCheckFailed
	}
	return nil
}

// SDK 默认附加 CRC32，一些兼容服务仍要求批量删除携带 XML 正文的 Content-MD5。
func addDeleteContentMD5(stack *middleware.Stack) error {
	return stack.Build.Add(middleware.BuildMiddlewareFunc("DeleteContentMD5", func(ctx context.Context, in middleware.BuildInput, next middleware.BuildHandler) (middleware.BuildOutput, middleware.Metadata, error) {
		req, ok := in.Request.(*smithyhttp.Request)
		if !ok || req.GetStream() == nil {
			return middleware.BuildOutput{}, middleware.Metadata{}, ErrCloudCheckFailed
		}
		digest := md5.New()
		if _, err := io.Copy(digest, req.GetStream()); err != nil {
			return middleware.BuildOutput{}, middleware.Metadata{}, err
		}
		if err := req.RewindStream(); err != nil {
			return middleware.BuildOutput{}, middleware.Metadata{}, err
		}
		req.Header.Set("Content-MD5", base64.StdEncoding.EncodeToString(digest.Sum(nil)))
		return next.HandleBuild(ctx, in)
	}), middleware.Before)
}
