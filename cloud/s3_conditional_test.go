package cloud

import (
	"errors"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	as3 "github.com/aws/aws-sdk-go-v2/service/s3"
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
	for _, tc := range []struct {
		name, etag, code string
		exists           bool
		status           int
		want             error
	}{
		{name: "create", status: http.StatusOK},
		{name: "replace", exists: true, etag: `"old"`, status: http.StatusOK},
		{name: "missing validator", exists: true, want: ErrCloudConditionalWriteUnsupported},
		{name: "precondition failed", exists: true, etag: `"old"`, status: http.StatusPreconditionFailed, code: "PreconditionFailed", want: ErrCloudObjectChanged},
		{name: "conflict", status: http.StatusConflict, code: "ConditionalRequestConflict", want: ErrCloudObjectChanged},
		{name: "not implemented", status: http.StatusBadRequest, code: "NotImplemented", want: ErrCloudConditionalWriteUnsupported},
		{name: "access denied", status: http.StatusForbidden, code: "AccessDenied"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			calls := 0
			client := &http.Client{Transport: conditionalTransport(func(r *http.Request) (*http.Response, error) {
				calls++
				if r.Method != http.MethodPut || r.Header.Get("If-Match") != tc.etag ||
					(r.Header.Get("If-None-Match") == "*") == tc.exists {
					t.Fatalf("unexpected conditional request: %s %v", r.Method, r.Header)
				}
				body := ""
				if tc.code != "" {
					body = "<Error><Code>" + tc.code + "</Code><Message>test</Message></Error>"
				}
				return &http.Response{StatusCode: tc.status, Header: http.Header{"Content-Type": {"application/xml"}},
					Body: io.NopCloser(strings.NewReader(body)), Request: r}, nil
			})}
			s3 := NewS3(&BaseCloud{Conf: &Conf{S3: &ConfS3{Bucket: "bucket", Timeout: 5}}}, client)
			s3.service = as3.New(as3.Options{Region: "us-east-1", BaseEndpoint: aws.String("http://localhost"),
				UsePathStyle: true, Credentials: aws.AnonymousCredentials{}, HTTPClient: client, RetryMaxAttempts: 1})
			length, err := s3.UploadBytesIfUnchanged("refs/latest", []byte("new"), tc.etag, tc.exists)
			switch {
			case tc.want != nil:
				if !errors.Is(err, tc.want) || length != 0 {
					t.Fatalf("want %v, got (%d, %v)", tc.want, length, err)
				}
			case tc.status == http.StatusForbidden:
				if err == nil || errors.Is(err, ErrCloudConditionalWriteUnsupported) || errors.Is(err, ErrCloudObjectChanged) {
					t.Fatalf("access denial was classified as a retry: %v", err)
				}
			default:
				if err != nil || length != 3 {
					t.Fatalf("unexpected upload result (%d, %v)", length, err)
				}
			}
			wantCalls := 1
			if tc.status == 0 {
				wantCalls = 0
			}
			if calls != wantCalls {
				t.Fatalf("got %d requests, want %d", calls, wantCalls)
			}
		})
	}
}
