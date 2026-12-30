package cloud

import (
	"bytes"
	"context"
	"crypto/rand"
	"errors"
	"io"
	"net/http"
	"path"
	"strings"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	as3 "github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/smithy-go"
	"github.com/siyuan-note/logging"
)

const zosHostSuffix = ".zos.ctyun.cn"

// ZOSFallback 仅供同一同步锁持有期间使用。每个真实对象仍需先尝试两种条件写法并重新核对版本。
type ZOSFallback struct {
	s3 *S3
}

type zosWriteProbe struct {
	svc         *as3.Client
	bucket, key string
	versions    []string
}

// ProbeZOSIfMatch 仅当独立对象的两种正确条件均被拒绝、普通覆盖生效且过期条件也被拒绝时允许兼容写入。
func (s3 *S3) ProbeZOSIfMatch() *ZOSFallback {
	if !isS3Endpoint(s3.Conf.S3.Endpoint, zosHostSuffix) {
		return nil
	}
	ctx, cancel := context.WithTimeout(s3.Context(), time.Duration(s3.S3.Timeout)*time.Second)
	defer cancel()
	// 复用云端清理可以识别的探针前缀。创建冲突时不覆盖也不删除原对象。
	probe := zosWriteProbe{svc: s3.getService(), bucket: s3.Conf.S3.Bucket, key: "repo/objects/.s/siyuan-probe-" + rand.Text()[:16] + "-probe"}
	result, rejected := probe.test(ctx)
	cleaned := probe.cleanup()
	logging.LogInfof("ZOS If-Match probe [result=%s, versioned=%t, cleaned=%t]", result, len(probe.versions) > 0 && probe.versions[0] != "", cleaned)
	if !rejected || !cleaned || ctx.Err() != nil {
		return nil
	}
	return &ZOSFallback{s3: s3}
}

func (probe *zosWriteProbe) test(ctx context.Context) (string, bool) {
	const first, second = "siyuan-a", "siyuan-b"
	original, err := probe.put(ctx, first, nil)
	if err != nil {
		return "create-failed", false
	}
	raw := unquoteSingleETag(original)
	if raw == "" || !probe.matches(ctx, first, original) {
		return "inconsistent-original", false
	}
	var updated string
	stale := original
	for _, tag := range []string{original, raw} {
		updated, err = probe.put(ctx, second, &tag)
		if err == nil {
			stale = tag
			break
		}
		if !isS3PreconditionFailed(err) || !probe.matches(ctx, first, original) {
			return "conditional-write-failed", false
		}
	}
	rejected := err != nil
	if rejected {
		updated, err = probe.put(ctx, second, nil)
		if err != nil {
			return "overwrite-failed", false
		}
	}
	if updated == original || unquoteSingleETag(updated) == "" || !probe.matches(ctx, second, updated) {
		return "inconsistent-update", false
	}

	// 如果服务接受了正确条件，也要区分真正支持与忽略条件。两者都不能解释原对象的两次 412。
	_, err = probe.put(ctx, "siyuan-c", &stale)
	if err == nil {
		return "stale-accepted", false
	}
	if !isS3PreconditionFailed(err) || !probe.matches(ctx, second, updated) {
		return "inconclusive", false
	}
	if !rejected {
		return "supported", false
	}
	return "current-rejected", true
}

func (probe *zosWriteProbe) put(ctx context.Context, body string, match *string) (string, error) {
	in := &as3.PutObjectInput{Bucket: &probe.bucket, Key: &probe.key, Body: strings.NewReader(body), CacheControl: aws.String("no-cache"), IfMatch: match}
	if len(probe.versions) == 0 {
		in.IfNoneMatch = aws.String("*")
	}
	out, err := probe.svc.PutObject(ctx, in, singleZOSWrite)
	if err != nil {
		return "", err
	}
	probe.versions = append(probe.versions, validS3Version(out.VersionId))
	tag := aws.ToString(out.ETag)
	if !strings.Contains(tag, "\"") {
		tag = "\"" + tag + "\""
	}
	return tag, nil
}

// PUT、GET 和列表必须指向同一版本，不能将缓存滞后、权限不足或超时当成不支持。
func (probe *zosWriteProbe) matches(ctx context.Context, body, tag string) bool {
	listed, err := listS3Objects(ctx, probe.svc, &as3.ListObjectsInput{Bucket: &probe.bucket, Prefix: &probe.key, MaxKeys: aws.Int32(1)})
	if err != nil || len(listed) != 1 || aws.ToString(listed[0].Key) != probe.key || aws.ToInt64(listed[0].Size) != int64(len(body)) {
		return false
	}
	if listedTag := aws.ToString(listed[0].ETag); listedTag != tag && listedTag != unquoteSingleETag(tag) {
		return false
	}
	out, err := probe.svc.GetObject(ctx, &as3.GetObjectInput{Bucket: &probe.bucket, Key: &probe.key, ResponseCacheControl: aws.String("no-cache")})
	if err != nil {
		return false
	}
	defer out.Body.Close()
	data, err := io.ReadAll(io.LimitReader(out.Body, int64(len(body)+1)))
	return err == nil && string(data) == body && aws.ToString(out.ETag) == tag
}

// 取消同步后也要清理。多版本桶只删除本次 PUT 返回的具体版本，避免普通删除留下历史探针。
func (probe *zosWriteProbe) cleanup() bool {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	for _, v := range probe.versions {
		in := &as3.DeleteObjectInput{Bucket: &probe.bucket, Key: &probe.key}
		if v != "" {
			in.VersionId = aws.String(v)
		}
		if _, err := probe.svc.DeleteObject(ctx, in); err != nil {
			return false
		}
		if v == "" {
			break
		}
	}
	return true
}

func isS3PreconditionFailed(err error) bool {
	api, ok := errors.AsType[smithy.APIError](err)
	return ok && s3WriteStatus(err) == http.StatusPreconditionFailed && api.ErrorCode() == "PreconditionFailed"
}

// 普通覆盖不能让 SDK 在同步锁或对象版本可能已经改变后自动重发。
func singleZOSWrite(o *as3.Options) { o.Retryer = aws.NopRetryer{} }

// UploadBytes 独立检查 HEAD 后由调用方复核同步基点和锁。写后仍需回读确认。
func (fallback *ZOSFallback) UploadBytes(filePath string, data []byte, etag string, check func() error) (int64, error) {
	s3 := fallback.s3
	ctx, cancel := context.WithTimeout(s3.Context(), time.Duration(s3.S3.Timeout)*time.Second)
	defer cancel()
	key := path.Join("repo", filePath)
	bucket := s3.Conf.S3.Bucket
	svc := s3.getService()
	head, err := svc.HeadObject(ctx, &as3.HeadObjectInput{Bucket: &bucket, Key: &key})
	if err != nil {
		if s3.isErrNotFound(err) {
			return 0, ErrCloudObjectChanged
		}
		return 0, err
	}
	if got := aws.ToString(head.ETag); got == "" || (got != etag && got != unquoteSingleETag(etag)) {
		return 0, ErrCloudObjectChanged
	}
	if err = check(); err != nil {
		return 0, err
	}
	_, err = svc.PutObject(ctx, &as3.PutObjectInput{Bucket: &bucket, Key: &key, CacheControl: aws.String("no-cache"), Body: bytes.NewReader(data)}, singleZOSWrite)
	if err != nil {
		return 0, err
	}
	return int64(len(data)), nil
}
