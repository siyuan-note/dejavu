package cloud

import (
	"bytes"
	"context"
	"errors"
	"io"
	"net/http"
	"path"
	"strings"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	as3 "github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/smithy-go"
	smithyhttp "github.com/aws/smithy-go/transport/http"
)

var (
	ErrCloudObjectChanged               = errors.New("cloud object changed")
	ErrCloudConditionalWriteUnsupported = errors.New("cloud conditional write unsupported")
)

// UploadBytesIfUnchanged 仅在读取到的版本仍存在，或目标仍不存在时写入。
func (s3 *S3) UploadBytesIfUnchanged(filePath string, data []byte, etag string, exists bool) (int64, error) {
	if exists && etag == "" {
		return 0, ErrCloudConditionalWriteUnsupported
	}
	ctx, cancel := context.WithTimeout(s3.Context(), time.Duration(s3.S3.Timeout)*time.Second)
	defer cancel()
	input := &as3.PutObjectInput{
		Bucket: aws.String(s3.Conf.S3.Bucket), Key: aws.String(path.Join("repo", filePath)),
		CacheControl: aws.String("no-cache"), Body: bytes.NewReader(data),
	}
	if exists {
		input.IfMatch = aws.String(etag)
	} else {
		input.IfNoneMatch = aws.String("*")
	}
	_, err := s3.getService().PutObject(ctx, input)
	if err == nil {
		return int64(len(data)), nil
	}
	var responseErr *smithyhttp.ResponseError
	if errors.As(err, &responseErr) {
		switch responseErr.HTTPStatusCode() {
		case http.StatusConflict, http.StatusPreconditionFailed:
			return 0, ErrCloudObjectChanged
		case http.StatusNotFound:
			if exists && s3.isErrNotFound(err) {
				return 0, ErrCloudObjectChanged
			}
		case http.StatusNotImplemented:
			return 0, ErrCloudConditionalWriteUnsupported
		case http.StatusBadRequest:
			var apiErr smithy.APIError
			if errors.As(err, &apiErr) {
				switch apiErr.ErrorCode() {
				case "NotImplemented", "UnsupportedHeader":
					return 0, ErrCloudConditionalWriteUnsupported
				case "InvalidArgument", "InvalidRequest":
					message := strings.ToLower(apiErr.ErrorMessage())
					if (strings.Contains(message, "if-match") || strings.Contains(message, "if-none-match")) &&
						(strings.Contains(message, "not supported") || strings.Contains(message, "not implemented") || strings.Contains(message, "unsupported")) {
						return 0, ErrCloudConditionalWriteUnsupported
					}
				}
			}
		}
	}
	return 0, err
}

// DownloadObjectIfChanged 原样回传 ETag，304 返回 notModified，不把 ETag 当作内容校验和。
// 条件请求不兼容时去除条件头重试一次；鉴权、对象不存在和取消错误直接返回。
func (s3 *S3) DownloadObjectIfChanged(filePath, etag string) (data []byte, currentETag string, notModified bool, err error) {
	ctx, cancel := context.WithTimeout(s3.Context(), time.Duration(s3.S3.Timeout)*time.Second)
	defer cancel()
	input := &as3.GetObjectInput{
		Bucket: aws.String(s3.Conf.S3.Bucket), Key: aws.String(path.Join("repo", filePath)),
		ResponseCacheControl: aws.String("no-cache"),
	}
	if etag != "" {
		input.IfNoneMatch = aws.String(etag)
	}
	response, err := s3.getService().GetObject(ctx, input)
	if err != nil && etag != "" {
		var responseErr *smithyhttp.ResponseError
		if errors.As(err, &responseErr) {
			switch responseErr.HTTPStatusCode() {
			case http.StatusNotModified:
				return nil, etag, true, nil
			case http.StatusUnauthorized, http.StatusForbidden, http.StatusNotFound:
				return nil, "", false, s3.snapshotDownloadError(err)
			}
		}
		if ctx.Err() == nil && !errors.Is(err, context.Canceled) && !errors.Is(err, context.DeadlineExceeded) {
			input.IfNoneMatch = nil
			response, err = s3.getService().GetObject(ctx, input)
		}
	}
	if err != nil {
		return nil, "", false, s3.snapshotDownloadError(err)
	}
	defer response.Body.Close()
	data, err = io.ReadAll(response.Body)
	return data, aws.ToString(response.ETag), false, err
}

func (s3 *S3) snapshotDownloadError(err error) error {
	if s3.isErrNotFound(err) {
		return ErrCloudObjectNotFound
	}
	return err
}
