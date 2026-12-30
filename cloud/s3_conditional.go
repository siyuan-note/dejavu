package cloud

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"path"
	"strings"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	as3 "github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/smithy-go"
	smithyhttp "github.com/aws/smithy-go/transport/http"
	"github.com/siyuan-note/logging"
)

var (
	ErrCloudObjectChanged               = errors.New("cloud object changed")
	ErrCloudConditionalWriteUnsupported = errors.New("cloud conditional write unsupported")
	// ErrS3WriteRetryable 仅允许在重新校验同步基点和锁后按原条件重试。
	ErrS3WriteRetryable = fmt.Errorf("transient S3 conditional write conflict: %w", ErrCloudObjectChanged)
	// ErrS3UnquotedETagRejected 只表示 ZOS 明确拒绝了无引号条件，不能据此判定不支持条件写入。
	ErrS3UnquotedETagRejected = fmt.Errorf("ZOS rejected unquoted If-Match: %w", ErrCloudObjectChanged)
)

// S3UnquotedETagError 允许在重新核对云端版本和锁后，用同一 ETag 的无引号格式重试一次。
type S3UnquotedETagError struct {
	ETag string
}

func (e *S3UnquotedETagError) Error() string { return "S3 rejected quoted If-Match" }
func (e *S3UnquotedETagError) Unwrap() error { return ErrS3WriteRetryable }

// UploadBytesIfUnchanged 仅在读取到的版本仍存在，或目标仍不存在时写入。
func (s3 *S3) UploadBytesIfUnchanged(filePath string, data []byte, etag string, exists bool) (int64, error) {
	length, _, err := s3.UploadBytesIfUnchangedWithVersion(filePath, data, etag, exists)
	return length, err
}

// UploadBytesIfUnchangedWithVersion 返回本次条件写的版本，供调用方确认写入是否可见。
func (s3 *S3) UploadBytesIfUnchangedWithVersion(filePath string, data []byte, etag string, exists bool) (int64, string, error) {
	if exists && etag == "" {
		return 0, "", ErrCloudConditionalWriteUnsupported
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
	service := s3.getService()
	out, err := service.PutObject(ctx, input)
	if err == nil {
		return int64(len(data)), aws.ToString(out.ETag), nil
	}
	status := s3WriteStatus(err)
	spacesRetry := false
	if exists && status == http.StatusPreconditionFailed {
		if retryETag := unquotedWriteETag(s3.Conf.S3.Endpoint, etag, ".digitaloceanspaces.com"); retryETag != "" {
			input.IfMatch = aws.String(retryETag)
			input.Body = bytes.NewReader(data)
			spacesRetry = true
			out, err = service.PutObject(ctx, input)
			if err == nil {
				return int64(len(data)), aws.ToString(out.ETag), nil
			}
			status = s3WriteStatus(err)
		}
	}
	return 0, "", s3.conditionalWriteError(err, status, aws.ToString(input.IfMatch), exists, spacesRetry)
}

func s3WriteStatus(err error) int {
	var response *smithyhttp.ResponseError
	if errors.As(err, &response) {
		return response.HTTPStatusCode()
	}
	return 0
}

func (s3 *S3) conditionalWriteError(err error, status int, etag string, exists, spacesRetry bool) error {
	condition := "If-None-Match"
	if exists {
		condition = "If-Match"
	}
	var code, requestID string
	var apiErr smithy.APIError
	if errors.As(err, &apiErr) {
		code = apiErr.ErrorCode()
	}
	var s3Err as3.ResponseError
	if errors.As(err, &s3Err) {
		requestID = s3Err.ServiceRequestID()
	}
	// 错误正文和请求地址可能包含用户数据，只记录有长度限制的服务端标识。
	quoted := len(etag) >= 2 && etag[0] == '"' && etag[len(etag)-1] == '"'
	logging.LogWarnf("S3 conditional write failed [condition=%s, status=%d, code=%.128q, request_id=%.128q, path_style=%t, spaces_retry=%t, etag_quoted=%t]",
		condition, status, code, requestID, s3.Conf.S3.PathStyle, spacesRetry, quoted)

	switch status {
	case http.StatusConflict:
		switch code {
		case "InvalidBucketState", "InvalidObjectState", "InvalidBucketVersions":
			return fmt.Errorf("S3 conditional write failed: %s", code)
		case "OperationAborted", "ConditionalRequestConflict":
			if !spacesRetry {
				return ErrS3WriteRetryable
			}
		case "ObjectAlreadyExists":
			if !exists {
				return ErrS3WriteRetryable
			}
		}
		return ErrCloudObjectChanged
	case http.StatusPreconditionFailed:
		if code == "PreconditionFailed" {
			// 首次创建可能遇到短暂的可见性差异。重试仍必须使用 If-None-Match: *。
			if !exists {
				return ErrS3WriteRetryable
			}
			// 天翼云 ZOS 更新已有对象时可能不接受带引号的 If-Match。由发布方核对是否真的发生冲突。
			if tag := unquotedWriteETag(s3.Conf.S3.Endpoint, etag, zosHostSuffix); tag != "" {
				return &S3UnquotedETagError{ETag: tag}
			}
			if !quoted && isS3Endpoint(s3.Conf.S3.Endpoint, zosHostSuffix) {
				return ErrS3UnquotedETagRejected
			}
		}
		return ErrCloudObjectChanged
	case http.StatusNotFound:
		if exists && (code == "NoSuchKey" || s3.isErrNotFound(err)) {
			return ErrCloudObjectChanged
		}
	}
	// 已经收到过 412，不能因重试返回不支持就允许无条件覆盖。
	if spacesRetry {
		return err
	}
	switch status {
	case http.StatusNotImplemented:
		return ErrCloudConditionalWriteUnsupported
	case http.StatusBadRequest:
		switch code {
		case "NotImplemented", "UnsupportedHeader":
			return ErrCloudConditionalWriteUnsupported
		case "InvalidArgument", "InvalidRequest":
			message := strings.ToLower(apiErr.ErrorMessage())
			if (strings.Contains(message, "if-match") || strings.Contains(message, "if-none-match")) &&
				(strings.Contains(message, "not supported") || strings.Contains(message, "not implemented") || strings.Contains(message, "unsupported")) {
				return ErrCloudConditionalWriteUnsupported
			}
		}
	}
	return err
}

// 仅为指定服务转换单个强 ETag，避免去掉引号后变成通配符或多个版本。
func unquotedWriteETag(endpoint, etag, hostSuffix string) string {
	if !isS3Endpoint(endpoint, hostSuffix) {
		return ""
	}
	return unquoteSingleETag(etag)
}

func unquoteSingleETag(etag string) string {
	if len(etag) < 3 || etag[0] != '"' || etag[len(etag)-1] != '"' {
		return ""
	}
	unquoted := etag[1 : len(etag)-1]
	for i := range len(unquoted) {
		ch := unquoted[i]
		if ch <= ' ' || ch == 0x7f || ch == '*' || ch == ',' || ch == '"' {
			return ""
		}
	}
	return unquoted
}

func isS3Endpoint(endpoint, hostSuffix string) bool {
	parsed, err := url.Parse(endpoint)
	return err == nil && parsed.Scheme == "https" && strings.HasSuffix(strings.ToLower(parsed.Hostname()), hostSuffix)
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
				if !matchesNotModified(etag, responseErr.HTTPResponse().Header.Get("ETag"), false) {
					return nil, "", false, ErrCloudObjectChanged
				}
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
