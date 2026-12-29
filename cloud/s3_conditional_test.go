package cloud

import (
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	as3 "github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/siyuan-note/logging"
)

type conditionalTransport func(*http.Request) (*http.Response, error)

func (transport conditionalTransport) RoundTrip(request *http.Request) (*http.Response, error) {
	return transport(request)
}

func TestS3UploadUsesUnconditionalPut(t *testing.T) {
	for _, tc := range []struct {
		name      string
		status    int
		overwrite bool
		wantBytes int64
		wantError bool
	}{
		{"create", http.StatusOK, false, 3, false},
		{"precondition error", http.StatusPreconditionFailed, false, 3, true},
		{"replace", http.StatusOK, true, 3, false},
		{"replace failed", http.StatusForbidden, true, 3, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			calls := 0
			client := &http.Client{Transport: conditionalTransport(func(r *http.Request) (*http.Response, error) {
				calls++
				if r.Method != http.MethodPut || r.Header.Get("If-None-Match") != "" {
					t.Fatalf("unexpected method or precondition: %s %q", r.Method, r.Header.Get("If-None-Match"))
				}
				return &http.Response{StatusCode: tc.status, Header: http.Header{},
					Body: io.NopCloser(strings.NewReader("")), Request: r}, nil
			})}
			dir := t.TempDir()
			if err := os.WriteFile(filepath.Join(dir, "object"), []byte("new"), 0644); err != nil {
				t.Fatal(err)
			}
			s3 := NewS3(&BaseCloud{Conf: &Conf{RepoPath: dir, S3: &ConfS3{Bucket: "bucket", Timeout: 5}}}, client)
			s3.service = as3.New(as3.Options{Region: "us-east-1", BaseEndpoint: aws.String("http://localhost"),
				UsePathStyle: true, Credentials: aws.AnonymousCredentials{}, HTTPClient: client, RetryMaxAttempts: 1})
			for _, upload := range []func() (int64, error){
				func() (int64, error) { return s3.UploadObject("object", tc.overwrite) },
				func() (int64, error) { return s3.UploadBytes("object", []byte("new"), tc.overwrite) },
			} {
				size, err := upload()
				if size != tc.wantBytes || (err != nil) != tc.wantError {
					t.Fatalf("upload returned %d bytes and error %v", size, err)
				}
			}
			if calls != 2 {
				t.Fatalf("got %d PUT requests, want 2", calls)
			}
		})
	}
}

func TestS3ConditionalDownload(t *testing.T) {
	for _, tc := range []struct {
		name            string
		status          int
		connectionError bool
		wantCalls       int
		wantUnchanged   bool
		wantError       bool
	}{
		{"not-modified", 304, false, 1, true, false},
		{"unsupported", 501, false, 2, false, false},
		{"connection-error", 0, true, 2, false, false},
		{"forbidden", 403, false, 1, false, true},
		{"unauthorized", 401, false, 1, false, true},
		{"missing", 404, false, 1, false, true},
		{"ignored", 200, false, 1, false, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			calls := 0
			etag := `W/"opaque-multipart-2"`
			client := &http.Client{Transport: conditionalTransport(func(r *http.Request) (*http.Response, error) {
				calls++
				status := http.StatusOK
				if calls == 1 {
					if r.Header.Get("If-None-Match") != etag {
						t.Fatalf("ETag changed: %q", r.Header.Get("If-None-Match"))
					}
					if tc.connectionError {
						return nil, errors.New("connection closed")
					}
					status = tc.status
				} else if r.Header.Get("If-None-Match") != "" {
					t.Fatal("fallback retained conditional header")
				}
				return &http.Response{StatusCode: status, Header: http.Header{"Etag": {etag}},
					Body: io.NopCloser(strings.NewReader("body")), Request: r}, nil
			})}
			s3 := NewS3(&BaseCloud{Conf: &Conf{S3: &ConfS3{Bucket: "bucket", Timeout: 5}}}, client)
			s3.service = as3.New(as3.Options{Region: "us-east-1", BaseEndpoint: aws.String("http://localhost"),
				UsePathStyle: true, Credentials: aws.AnonymousCredentials{}, HTTPClient: client, RetryMaxAttempts: 1})
			data, gotETag, unchanged, err := s3.DownloadObjectIfChanged("indexes-v2.json", etag)
			if (err != nil) != tc.wantError || unchanged != tc.wantUnchanged || calls != tc.wantCalls {
				t.Fatalf("calls=%d unchanged=%v err=%v", calls, unchanged, err)
			}
			if !tc.wantError && gotETag != etag {
				t.Fatalf("response ETag changed: %q", gotETag)
			}
			if unchanged && len(data) != 0 {
				t.Fatal("304 returned a body")
			}
			if tc.status == 404 && !errors.Is(err, ErrCloudObjectNotFound) {
				t.Fatalf("missing error: %v", err)
			}
		})
	}
}

func TestS3UploadBytesIfUnchanged(t *testing.T) {
	const zos = "https://nanchang5.zos.ctyun.cn"
	for _, tc := range []struct {
		name, etag, code string
		exists           bool
		status           int
		want             error
		endpoint         string
		retryETag        string
		retryStatus      int
		unquoted         string
	}{
		{name: "create", status: http.StatusOK},
		{name: "replace", exists: true, etag: `"old"`, status: http.StatusOK},
		{name: "missing validator", exists: true, want: ErrCloudConditionalWriteUnsupported},
		{name: "precondition failed", exists: true, etag: `"old"`, status: http.StatusPreconditionFailed, code: "PreconditionFailed", want: ErrCloudObjectChanged},
		{name: "conflict", status: http.StatusConflict, code: "ConditionalRequestConflict", want: ErrS3WriteRetryable},
		{name: "aborted update", exists: true, etag: `"old"`, status: http.StatusConflict, code: "OperationAborted", want: ErrS3WriteRetryable},
		{name: "create collision", status: http.StatusConflict, code: "ObjectAlreadyExists", want: ErrS3WriteRetryable},
		{name: "unknown conflict", status: http.StatusConflict, code: "Other", want: ErrCloudObjectChanged},
		{name: "bucket state", status: http.StatusConflict, code: "InvalidBucketState"},
		{name: "missing on replace", exists: true, etag: `"private-etag"`, status: http.StatusNotFound, code: "NoSuchKey", want: ErrCloudObjectChanged},
		{name: "not implemented", status: http.StatusBadRequest, code: "NotImplemented", want: ErrCloudConditionalWriteUnsupported},
		{name: "access denied", status: http.StatusForbidden, code: "AccessDenied"},
		{name: "Spaces accepts quoted ETag", exists: true, etag: `"previous"`, status: http.StatusOK, endpoint: "https://ric1.digitaloceanspaces.com"},
		{name: "Spaces requires unquoted ETag", exists: true, etag: `"previous-2"`, status: http.StatusPreconditionFailed,
			code: "PreconditionFailed", endpoint: "https://sfo3.digitaloceanspaces.com", retryETag: "previous-2", retryStatus: http.StatusOK},
		{name: "Spaces rejects stale ETag", exists: true, etag: `"previous"`, status: http.StatusPreconditionFailed, code: "PreconditionFailed",
			endpoint: "https://sfo3.digitaloceanspaces.com", retryETag: "previous", retryStatus: http.StatusPreconditionFailed, want: ErrCloudObjectChanged},
		{name: "Spaces retry does not authorize fallback", exists: true, etag: `"previous"`, status: http.StatusPreconditionFailed,
			code: "PreconditionFailed", endpoint: "https://sfo3.digitaloceanspaces.com", retryETag: "previous", retryStatus: http.StatusNotImplemented},
		{name: "Spaces preserves create precondition", status: http.StatusPreconditionFailed, code: "PreconditionFailed",
			endpoint: "https://sfo3.digitaloceanspaces.com", want: ErrCloudObjectChanged},
		{name: "Spaces does not use wildcard ETag", exists: true, etag: `"*"`, status: http.StatusPreconditionFailed, code: "PreconditionFailed",
			endpoint: "https://sfo3.digitaloceanspaces.com", want: ErrCloudObjectChanged},
		{name: "Spaces lookalike", exists: true, etag: `"previous"`, status: http.StatusPreconditionFailed, code: "PreconditionFailed",
			endpoint: "https://sfo3.digitaloceanspaces.com.example.org", want: ErrCloudObjectChanged},
		{name: "ZOS accepts quoted ETag", endpoint: zos, exists: true, etag: `"previous"`, status: http.StatusOK},
		{name: "ZOS requires readback before retry", endpoint: zos, exists: true, etag: `"private-etag-2"`,
			status: http.StatusPreconditionFailed, code: "PreconditionFailed", want: ErrS3WriteRetryable, unquoted: "private-etag-2"},
		{name: "ZOS preserves create precondition", endpoint: zos, status: http.StatusPreconditionFailed,
			code: "PreconditionFailed", want: ErrS3WriteRetryable},
		{name: "ZOS unrelated error", endpoint: zos, exists: true, etag: `"previous"`, status: http.StatusPreconditionFailed,
			code: "Other", want: ErrCloudObjectChanged},
		{name: "ZOS unquoted retry failed", endpoint: zos, exists: true, etag: "previous", status: http.StatusPreconditionFailed,
			code: "PreconditionFailed", want: ErrCloudObjectChanged},
		{name: "ZOS lookalike", endpoint: zos + ".example.org", exists: true, etag: `"previous"`, status: http.StatusPreconditionFailed,
			code: "PreconditionFailed", want: ErrCloudObjectChanged},
		{name: "ZOS insecure endpoint", endpoint: "http://nanchang5.zos.ctyun.cn", exists: true, etag: `"previous"`,
			status: http.StatusPreconditionFailed, code: "PreconditionFailed", want: ErrCloudObjectChanged},
	} {
		t.Run(tc.name, func(t *testing.T) {
			logPath := filepath.Join(t.TempDir(), "sync.log")
			previous := logging.LogPath
			logging.SetLogPath(logPath)
			t.Cleanup(func() { logging.SetLogPath(previous) })
			calls := 0
			client := &http.Client{Transport: conditionalTransport(func(r *http.Request) (*http.Response, error) {
				calls++
				wantETag, status := tc.etag, tc.status
				if calls == 2 {
					wantETag, status = tc.retryETag, tc.retryStatus
				}
				if r.Method != http.MethodPut || r.Header.Get("If-Match") != wantETag ||
					(r.Header.Get("If-None-Match") == "*") == tc.exists {
					t.Fatalf("unexpected conditional request: %s %v", r.Method, r.Header)
				}
				payload, err := io.ReadAll(r.Body)
				if err != nil || string(payload) != "new" {
					t.Fatalf("unexpected request body: %q (%v)", payload, err)
				}
				body := ""
				if status >= 400 && tc.code != "" {
					body = "<Error><Code>" + tc.code + "</Code><Message>private-message</Message></Error>"
				}
				header := http.Header{"Content-Type": {"application/xml"}, "X-Amz-Request-Id": {fmt.Sprintf("req-%d", calls)}}
				return &http.Response{StatusCode: status, Header: header,
					Body: io.NopCloser(strings.NewReader(body)), Request: r}, nil
			})}
			endpoint := tc.endpoint
			if endpoint == "" {
				endpoint = "http://localhost"
			}
			s3 := NewS3(&BaseCloud{Conf: &Conf{S3: &ConfS3{Bucket: "private-bucket", Endpoint: endpoint, PathStyle: true, Timeout: 5}}}, client)
			s3.service = as3.New(as3.Options{Region: "us-east-1", BaseEndpoint: aws.String(endpoint),
				UsePathStyle: true, Credentials: aws.AnonymousCredentials{}, HTTPClient: client, RetryMaxAttempts: 1})
			length, err := s3.UploadBytesIfUnchanged("refs/latest", []byte("new"), tc.etag, tc.exists)
			unquoted, ok := errors.AsType[*S3UnquotedETagError](err)
			if ok != (tc.unquoted != "") || (ok && (unquoted.ETag != tc.unquoted || strings.Contains(err.Error(), tc.unquoted))) {
				t.Fatalf("unexpected ETag retry: %v", err)
			}
			switch {
			case tc.want != nil:
				if !errors.Is(err, tc.want) || length != 0 {
					t.Fatalf("want %v, got (%d, %v)", tc.want, length, err)
				}
			case tc.status == http.StatusForbidden || tc.code == "InvalidBucketState":
				if err == nil || errors.Is(err, ErrCloudConditionalWriteUnsupported) || errors.Is(err, ErrCloudObjectChanged) {
					t.Fatalf("non-conflict error was classified as a retry: %v", err)
				}
			case tc.retryStatus == http.StatusNotImplemented:
				if err == nil || errors.Is(err, ErrCloudConditionalWriteUnsupported) || errors.Is(err, ErrCloudObjectChanged) {
					t.Fatalf("unexpected classification for failed conditional retry: %v", err)
				}
			default:
				if err != nil || length != 3 {
					t.Fatalf("unexpected upload result (%d, %v)", length, err)
				}
			}
			wantCalls := 1
			if tc.status == 0 {
				wantCalls = 0
			} else if tc.retryETag != "" {
				wantCalls = 2
			}
			if calls != wantCalls {
				t.Fatalf("got %d requests, want %d", calls, wantCalls)
			}
			data, readErr := os.ReadFile(logPath)
			if readErr != nil && !os.IsNotExist(readErr) {
				t.Fatal(readErr)
			}
			log := string(data)
			if err == nil || calls == 0 {
				if strings.Contains(log, "S3 conditional write failed") {
					t.Fatalf("unexpected failure log: %s", log)
				}
				return
			}
			condition, status := "If-None-Match", tc.status
			if tc.exists {
				condition = "If-Match"
			}
			if calls == 2 {
				status = tc.retryStatus
			}
			want := fmt.Sprintf("condition=%s, status=%d, code=%q, request_id=\"req-%d\", path_style=true, spaces_retry=%t, etag_quoted=%t",
				condition, status, tc.code, calls, calls == 2, calls == 1 && strings.HasPrefix(tc.etag, `"`))
			if strings.Count(log, "S3 conditional write failed") != 1 || !strings.Contains(log, want) ||
				strings.Contains(log, "private-") || strings.Contains(log, endpoint) {
				t.Fatalf("want one sanitized diagnostic with %s, got %s", want, log)
			}
		})
	}
}

func TestUnquotedWriteETagRejectsUnsafeValues(t *testing.T) {
	for _, tag := range []string{`""`, `"*"`, `"a,b"`, `"a", "b"`, `W/"a"`, `"a b"`, "\"a\tb\"", "\"a\rb\"", "\"a\x7fb\""} {
		if got := unquotedWriteETag("https://nanchang5.zos.ctyun.cn", tag, ".zos.ctyun.cn"); got != "" {
			t.Errorf("unexpected retry for %q", tag)
		}
	}
}
