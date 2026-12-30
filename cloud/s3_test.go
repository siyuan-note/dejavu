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
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"slices"
	"sort"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	as3 "github.com/aws/aws-sdk-go-v2/service/s3"
	as3Types "github.com/aws/aws-sdk-go-v2/service/s3/types"
	"github.com/siyuan-note/dejavu/entity"
)

func TestS3GetNotFoundConcurrentResults(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if strings.HasSuffix(r.URL.Path, "present") {
			w.Header().Set("Content-Length", "1")
			w.WriteHeader(http.StatusOK)
			return
		}
		w.WriteHeader(http.StatusNotFound)
	}))
	defer server.Close()
	s3 := NewS3(&BaseCloud{Conf: &Conf{S3: &ConfS3{Endpoint: server.URL, Bucket: "bucket",
		Region: "test", AccessKey: "test", SecretKey: "test", PathStyle: true, Timeout: 5, ConcurrentReqs: 16}}}, server.Client())
	keys := []string{"present"}
	for i := 0; i < 256; i++ {
		keys = append(keys, fmt.Sprintf("missing-%d", i))
	}
	for iteration := 0; iteration < 3; iteration++ {
		missing, err := s3.getNotFound(keys)
		if err != nil {
			t.Fatal(err)
		}
		found := map[string]bool{}
		for _, key := range missing {
			if key == "present" || found[key] {
				t.Fatalf("unexpected missing key: %s", key)
			}
			found[key] = true
		}
		if len(found) != len(keys)-1 {
			t.Fatalf("missing results: got %d, want %d", len(found), len(keys)-1)
		}
		for _, key := range keys[1:] {
			if !found[key] {
				t.Fatalf("lost missing key: %s", key)
			}
		}
	}
}

type listObjectsStub struct {
	pages   []*as3.ListObjectsOutput
	errAt   int
	pageErr error
	markers []string
	calls   int
}

func (stub *listObjectsStub) ListObjects(_ context.Context, input *as3.ListObjectsInput,
	_ ...func(*as3.Options)) (*as3.ListObjectsOutput, error) {
	marker := ""
	if nil != input.Marker {
		marker = *input.Marker
	}
	stub.markers = append(stub.markers, marker)
	call := stub.calls
	stub.calls++
	if call == stub.errAt {
		return nil, stub.pageErr
	}
	return stub.pages[call], nil
}

func TestListS3ObjectsPagination(t *testing.T) {
	firstPage := make([]as3Types.Object, 32)
	for i := range firstPage {
		firstPage[i].Key = aws.String(fmt.Sprintf("repo/refs/tags/%02d", i))
	}
	stub := &listObjectsStub{
		errAt: -1,
		pages: []*as3.ListObjectsOutput{
			{
				Contents:    firstPage,
				IsTruncated: aws.Bool(true),
				NextMarker:  aws.String("repo/refs/tags/31"),
			},
			{
				Contents:    []as3Types.Object{{Key: aws.String("repo/refs/tags/32")}},
				IsTruncated: aws.Bool(false),
			},
		},
	}
	limit := int32(32)
	objects, err := listS3Objects(context.Background(), stub, &as3.ListObjectsInput{
		Bucket:  aws.String("bucket"),
		Prefix:  aws.String("repo/refs/tags/"),
		MaxKeys: &limit,
	})
	if nil != err {
		t.Fatal(err)
	}
	if 33 != len(objects) {
		t.Fatalf("unexpected object count [%d]", len(objects))
	}
	if 2 != stub.calls || 2 != len(stub.markers) || "" != stub.markers[0] || "repo/refs/tags/31" != stub.markers[1] {
		t.Fatalf("unexpected pagination calls [%d] and markers [%v]", stub.calls, stub.markers)
	}
}

func TestListS3ObjectsReturnsPaginationError(t *testing.T) {
	wantErr := errors.New("list page failed")
	stub := &listObjectsStub{
		errAt:   1,
		pageErr: wantErr,
		pages: []*as3.ListObjectsOutput{
			{
				Contents:    []as3Types.Object{{Key: aws.String("repo/refs/tags/00")}},
				IsTruncated: aws.Bool(true),
				NextMarker:  aws.String("repo/refs/tags/00"),
			},
		},
	}
	_, err := listS3Objects(context.Background(), stub, &as3.ListObjectsInput{
		Bucket: aws.String("bucket"),
		Prefix: aws.String("repo/refs/tags/"),
	})
	if !errors.Is(err, wantErr) {
		t.Fatalf("unexpected pagination error [%v]", err)
	}
}

func TestListS3ObjectsUsesLastKeyAsMarker(t *testing.T) {
	stub := &listObjectsStub{
		errAt: -1,
		pages: []*as3.ListObjectsOutput{
			{
				Contents:    []as3Types.Object{{Key: aws.String("repo/refs/tags/00")}},
				IsTruncated: aws.Bool(true),
			},
			{
				Contents:    []as3Types.Object{{Key: aws.String("repo/refs/tags/01")}},
				IsTruncated: aws.Bool(false),
			},
		},
	}
	objects, err := listS3Objects(context.Background(), stub, &as3.ListObjectsInput{
		Bucket: aws.String("bucket"),
		Prefix: aws.String("repo/refs/tags/"),
	})
	if nil != err {
		t.Fatal(err)
	}
	if 2 != len(objects) || 2 != stub.calls || "repo/refs/tags/00" != stub.markers[1] {
		t.Fatalf("unexpected objects [%d], calls [%d], and markers [%v]", len(objects), stub.calls, stub.markers)
	}
}

func TestListS3ObjectsRejectsUnchangedMarker(t *testing.T) {
	stub := &listObjectsStub{
		errAt: -1,
		pages: []*as3.ListObjectsOutput{
			{
				IsTruncated: aws.Bool(true),
				NextMarker:  aws.String("marker"),
			},
		},
	}
	_, err := listS3Objects(context.Background(), stub, &as3.ListObjectsInput{
		Bucket: aws.String("bucket"),
		Marker: aws.String("marker"),
	})
	if nil == err || "list objects marker did not advance" != err.Error() {
		t.Fatalf("unexpected marker error [%v]", err)
	}
}

func TestListS3ObjectsReturnsEmptyList(t *testing.T) {
	stub := &listObjectsStub{
		errAt: -1,
		pages: []*as3.ListObjectsOutput{
			{IsTruncated: aws.Bool(false)},
		},
	}
	objects, err := listS3Objects(context.Background(), stub, &as3.ListObjectsInput{
		Bucket: aws.String("bucket"),
		Prefix: aws.String("repo/refs/tags/"),
	})
	if nil != err {
		t.Fatal(err)
	}
	if nil == objects || 0 != len(objects) {
		t.Fatalf("unexpected objects [%v]", objects)
	}
}

func TestListS3ObjectsRejectsMismatchedPage(t *testing.T) {
	for _, page := range []*as3.ListObjectsOutput{
		{Prefix: aws.String("repo/indexes/")},
		{Marker: aws.String("repo/refs/other")},
		{Contents: []as3Types.Object{{Key: aws.String("repo/refs/before")}}},
	} {
		page.IsTruncated = aws.Bool(false)
		stub := &listObjectsStub{errAt: -1, pages: []*as3.ListObjectsOutput{page}}
		entries, err := listS3Objects(context.Background(), stub, &as3.ListObjectsInput{
			Prefix: aws.String("repo/refs/"), Marker: aws.String("repo/refs/latest"),
		})
		if err == nil || len(entries) != 0 {
			t.Errorf("accepted a page from another range: %+v", page)
		}
	}
}

func TestS3GetChunksBatchesObjectChecks(t *testing.T) {
	keys := make([]string, 8)
	for i := range keys {
		keys[i] = fmt.Sprintf("ab%038x", i)
	}
	for _, tc := range []struct {
		name                                      string
		truncated, denied, duplicate, wrongPrefix bool
		wantHeads                                 int32
	}{
		{name: "complete"},
		{name: "truncated", truncated: true, wantHeads: 2},
		{name: "denied", denied: true, wantHeads: 8},
		{name: "duplicate", duplicate: true, wantHeads: 3},
		{name: "wrong prefix", wrongPrefix: true, wantHeads: 8},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var lists, heads atomic.Int32
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
				switch req.Method {
				case http.MethodGet:
					lists.Add(1)
					if got := req.URL.Query().Get("prefix"); got != "repo/objects/ab/" {
						t.Errorf("list used %q as prefix", got)
					}
					if tc.denied {
						w.WriteHeader(http.StatusForbidden)
						return
					}
					w.Header().Set("Content-Type", "application/xml")
					_, _ = fmt.Fprintf(w, "<ListBucketResult><IsTruncated>%t</IsTruncated>", tc.truncated)
					if tc.wrongPrefix {
						_, _ = fmt.Fprint(w, "<Prefix>repo/objects/cd/</Prefix>")
					}
					for _, id := range keys[:6] {
						_, _ = fmt.Fprintf(w, "<Contents><Key>repo/objects/ab/%s</Key><Size>1</Size></Contents>", id[2:])
					}
					if tc.duplicate {
						_, _ = fmt.Fprintf(w, "<Contents><Key>repo/objects/ab/%s</Key><Size>2</Size></Contents>", keys[5][2:])
					}
					_, _ = fmt.Fprintf(w, "<Contents><Key>repo/objects/ab/%s</Key><Size>0</Size></Contents>", keys[6][2:])
					_, _ = fmt.Fprint(w, "</ListBucketResult>")
				case http.MethodHead:
					heads.Add(1)
					if strings.HasSuffix(req.URL.Path, keys[7][2:]) {
						w.WriteHeader(http.StatusNotFound)
						return
					}
					size := "1"
					if strings.HasSuffix(req.URL.Path, keys[6][2:]) {
						size = "0"
					}
					w.Header().Set("Content-Length", size)
					w.WriteHeader(http.StatusOK)
				default:
					w.WriteHeader(http.StatusMethodNotAllowed)
				}
			}))
			t.Cleanup(server.Close)
			backend := NewS3(&BaseCloud{Conf: &Conf{S3: &ConfS3{
				Endpoint: server.URL, Region: "test", Bucket: "bucket", PathStyle: true,
				AccessKey: "test", SecretKey: "test", Timeout: 5,
			}}}, server.Client())
			missing, err := backend.GetChunks(keys)
			sort.Strings(missing)
			if err != nil || !slices.Equal(missing, keys[6:]) {
				t.Fatalf("missing=%v error=%v, want %v", missing, err, keys[6:])
			}
			if lists.Load() != 1 || heads.Load() != tc.wantHeads {
				t.Fatalf("lists=%d heads=%d, want 1 and %d", lists.Load(), heads.Load(), tc.wantHeads)
			}
		})
	}
}

func TestS3LegacyObjectVersionsShortPages(t *testing.T) {
	ids := make([]string, 24)
	for i := range ids {
		ids[i] = fmt.Sprintf("%040x", i)
	}
	var calls atomic.Int32
	var denied atomic.Bool
	var opaque atomic.Bool
	var inconsistent atomic.Bool
	var short atomic.Bool
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		calls.Add(1)
		if req.Method != http.MethodGet {
			t.Errorf("unexpected %s", req.Method)
		}
		if denied.Load() {
			w.WriteHeader(http.StatusForbidden)
			return
		}
		// 根目录和分片都限制每次最多返回 8 条。分片的第一页会再次包含根目录已返回的 8 条。
		start := 0
		for start < len(ids) && "repo/objects/00/"+ids[start][2:] <= req.URL.Query().Get("marker") {
			start++
		}
		end := min(len(ids), start+8)
		if short.Load() {
			end = min(len(ids), start+4)
		}
		w.Header().Set("Content-Type", "application/xml")
		fmt.Fprintf(w, "<ListBucketResult><IsTruncated>%t</IsTruncated>", end < len(ids))
		for _, id := range ids[start:end] {
			tag := id[8:]
			if inconsistent.Load() && id == ids[0] && req.URL.Query().Get("prefix") == "repo/objects/00/" {
				tag = strings.Repeat("f", 32)
			}
			if opaque.Load() {
				tag = "opaque"
			}
			fmt.Fprintf(w, `<Contents><Key>repo/objects/00/%s</Key><Size>100</Size><ETag>"%s"</ETag></Contents>`, id[2:], tag)
		}
		fmt.Fprint(w, "</ListBucketResult>")
	}))
	defer server.Close()
	s3 := NewS3(&BaseCloud{Conf: &Conf{S3: &ConfS3{
		Endpoint: server.URL, Region: "test", Bucket: "bucket", PathStyle: true,
		AccessKey: "test", SecretKey: "test", Timeout: 5,
	}}}, server.Client())
	if versions, requests := s3.ListSyncObjectVersions(ids[:3]); len(versions) != 0 || requests != 0 || calls.Load() != 0 {
		t.Fatal("prefetched sparse records")
	}
	if versions, requests := s3.ListSyncObjectVersions(ids); len(versions) != len(ids) || requests != 4 || calls.Load() != 4 {
		t.Fatalf("versions=%d requests=%d calls=%d", len(versions), requests, calls.Load())
	}
	inconsistent.Store(true)
	if versions, _, err := s3.LookupLegacyObjectVersions(ids, false, true); !errors.Is(err, ErrCloudObjectChanged) || len(versions) != 0 {
		t.Fatalf("accepted inconsistent root and shard: versions=%d err=%v", len(versions), err)
	}
	// 根目录和分片对同一分块返回了不同版本，即便旧文件本身全都一致也应拒绝。
	related := map[string]SyncObjectStat{ids[0]: {}}
	if _, _, err := s3.LookupLegacyObjectVersionsWithRelated(ids[1:], false, true, related); !errors.Is(err, ErrCloudObjectChanged) {
		t.Fatalf("accepted inconsistent related object: %v", err)
	}
	inconsistent.Store(false)
	related = map[string]SyncObjectStat{ids[0]: {}}
	if versions, requests, err := s3.LookupLegacyObjectVersionsWithRelated(ids[1:], false, true, related); err != nil || len(versions) != len(ids)-1 || requests != 4 || related[ids[0]].Size != 100 {
		t.Fatalf("related object changed pagination: %d requests=%d related=%v err=%v", len(versions), requests, related, err)
	}
	short.Store(true)
	if versions, requests, err := s3.LookupLegacyObjectVersions(ids, false, true); err != nil || len(versions) != len(ids) || requests != 7 {
		t.Fatalf("short page: %d/%d requests=%d err=%v", len(versions), len(ids), requests, err)
	}
	short.Store(false)
	opaque.Store(true)
	calls.Store(0)
	if versions, requests := s3.ListSyncObjectVersions(ids); len(versions) != 0 || requests != 1 || calls.Load() != 1 {
		t.Fatalf("scanned opaque versions: versions=%d requests=%d calls=%d", len(versions), requests, calls.Load())
	}
	denied.Store(true)
	calls.Store(0)
	if versions, requests := s3.ListSyncObjectVersions(ids); len(versions) != 0 || requests != 1 || calls.Load() != 1 {
		t.Fatalf("retried denied list: versions=%d requests=%d calls=%d", len(versions), requests, calls.Load())
	}
}

func TestS3SyncObjectPages(t *testing.T) {
	ids := make([]string, 1002)
	for i := range ids {
		ids[i] = fmt.Sprintf("%040x", i)
	}
	for _, fallback := range []bool{false, true} {
		t.Run(fmt.Sprintf("fallback=%t", fallback), func(t *testing.T) {
			var lists, heads atomic.Int32
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
				if req.Method == http.MethodHead {
					heads.Add(1)
					w.Header().Set("Content-Length", "31")
					w.Header().Set("ETag", `"head"`)
					return
				}
				lists.Add(1)
				if req.URL.Query().Get("prefix") != "repo/objects/" {
					t.Errorf("unexpected list prefix")
				}
				page := ids[:1000]
				marker := req.URL.Query().Get("marker")
				if marker != "" {
					if marker != "repo/objects/00/"+ids[999][2:] {
						t.Error("incorrect marker")
					}
					if fallback {
						w.WriteHeader(http.StatusForbidden)
						return
					}
					page = ids[1000:1001]
				}
				w.Header().Set("Content-Type", "application/xml")
				_, _ = fmt.Fprintf(w, "<ListBucketResult><IsTruncated>%t</IsTruncated>", marker == "")
				for _, id := range page {
					_, _ = fmt.Fprintf(w, `<Contents><Key>repo/objects/00/%s</Key><Size>30</Size><ETag>"list"</ETag></Contents>`, id[2:])
				}
				_, _ = fmt.Fprint(w, "</ListBucketResult>")
			}))
			t.Cleanup(server.Close)
			backend := NewS3(&BaseCloud{Conf: &Conf{S3: &ConfS3{
				Endpoint: server.URL, Region: "test", Bucket: "bucket", PathStyle: true,
				AccessKey: "test", SecretKey: "test", Timeout: 5,
			}}}, server.Client())
			found, requests := backend.GetSyncObjects(ids)
			want := SyncObjectStat{Size: 30, ETag: `"list"`}
			for _, id := range ids[:1000] {
				if found[id] != want {
					t.Fatalf("missing page metadata for %s", id)
				}
			}
			var wantHeads int32
			if fallback {
				wantHeads = 2
				want = SyncObjectStat{Size: 31, ETag: `"head"`}
			}
			_, last := found[ids[1001]]
			if found[ids[1000]] != want || last != fallback || lists.Load() != 2 || heads.Load() != wantHeads || requests != 2+int(wantHeads) {
				t.Fatalf("objects=%d lists=%d heads=%d requests=%d", len(found), lists.Load(), heads.Load(), requests)
			}
		})
	}
}

func TestS3GetChunksUsesSinglePageForSparseUploads(t *testing.T) {
	keys := make([]string, 32)
	var lists, heads atomic.Int32
	for i := range keys {
		keys[i] = fmt.Sprintf("%02x%038x", i, i)
	}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		if req.Method == http.MethodHead {
			heads.Add(1)
			w.WriteHeader(http.StatusNotFound)
			return
		}
		lists.Add(1)
		if req.Method != http.MethodGet || req.URL.Query().Get("prefix") != "repo/objects/" {
			t.Errorf("unexpected lookup: %s %s", req.Method, req.URL)
		}
		w.Header().Set("Content-Type", "application/xml")
		_, _ = fmt.Fprint(w, "<ListBucketResult><IsTruncated>false</IsTruncated>")
		for _, id := range keys[1:] {
			_, _ = fmt.Fprintf(w, "<Contents><Key>repo/objects/%s/%s</Key><Size>1</Size></Contents>", id[:2], id[2:])
		}
		_, _ = fmt.Fprint(w, "</ListBucketResult>")
	}))
	t.Cleanup(server.Close)
	backend := NewS3(&BaseCloud{Conf: &Conf{S3: &ConfS3{
		Endpoint: server.URL, Region: "test", Bucket: "bucket", PathStyle: true,
		AccessKey: "test", SecretKey: "test", Timeout: 5,
	}}}, server.Client())
	missing, err := backend.GetChunks(keys)
	if err != nil || !slices.Equal(missing, keys[:1]) {
		t.Fatalf("missing=%v error=%v, want %v", missing, err, keys[:1])
	}
	if lists.Load() != 1 || heads.Load() != 0 {
		t.Fatalf("lists=%d heads=%d, want one list and no individual checks", lists.Load(), heads.Load())
	}
}

func TestListS3ObjectsRejectsSkippedMarker(t *testing.T) {
	const key = "repo/refs/tags/a"
	stub := &listObjectsStub{errAt: -1, pages: []*as3.ListObjectsOutput{
		{IsTruncated: aws.Bool(true), Contents: []as3Types.Object{{Key: aws.String(key)}}, NextMarker: aws.String("repo/refs/tags/z")},
		{IsTruncated: aws.Bool(false)},
	}}
	if _, err := listS3Objects(context.Background(), stub, &as3.ListObjectsInput{Prefix: aws.String("repo/refs/")}); err == nil || stub.calls != 1 {
		t.Fatalf("accepted marker skipping unlisted tags: calls=%d err=%v", stub.calls, err)
	}
}

func TestS3IncrementalSyncPages(t *testing.T) {
	for _, tc := range []struct {
		name                    string
		hits, pages, concurrent int
		latency, elapsed        time.Duration
		want                    bool
	}{
		{"dispersed additions", 24, 1, 8, 30, 45, true},
		{"slow response", 24, 1, 8, 30, 350, false},
		{"few hits", 1, 1, 8, 30, 45, false},
		{"no timing", 24, 1, 8, 0, 50, true},
		{"last allowed page", 16, 31, 8, 30, 60, true},
		{"limited scan", 24, 32, 8, 30, 45, false},
		{"more parallel heads", 24, 1, 16, 30, 85, false},
	} {
		if got := listIncrementalS3Page(tc.hits, tc.pages, tc.concurrent, tc.latency*time.Millisecond, tc.elapsed*time.Millisecond); got != tc.want {
			t.Errorf("%s: got %t, want %t", tc.name, got, tc.want)
		}
	}
}

func TestS3PurgeRejectsInconsistentFileRead(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("ETag", "\"stored\"")
		w.Header().Set("x-amz-version-id", "version-2")
		_, _ = w.Write([]byte("data"))
	}))
	defer server.Close()
	s3 := NewS3(&BaseCloud{Conf: &Conf{S3: &ConfS3{Endpoint: server.URL, Bucket: "bucket",
		Region: "test", AccessKey: "test", SecretKey: "test", PathStyle: true, Timeout: 5, ConcurrentReqs: 4}}}, server.Client())
	for _, tt := range []struct {
		name    string
		tag     string
		size    int64
		changed bool
		version string
	}{
		{"changed", "\"current\"", 4, true, ""},
		{"different size", "\"stored\"", 5, true, ""},
		{"same", "\"stored\"", 4, false, "version-2"},
		{"unquoted", "stored", 4, false, ""},
		{"no tag", "", 4, false, ""},
		{"weak version", "W/\"changed\"", 4, false, ""},
	} {
		t.Run(tt.name, func(t *testing.T) {
			data, version, err := s3.DownloadObjectWithVersion("objects/ab/file", &entity.ObjectInfo{Size: tt.size, ETag: tt.tag})
			if tt.changed {
				if !errors.Is(err, ErrCloudObjectChanged) || data != nil || version != "" {
					t.Fatalf("accepted inconsistent file record: bytes=%d version=%q error=%v", len(data), version, err)
				}
				return
			}
			if err != nil || string(data) != "data" || version != tt.version {
				t.Fatalf("consistent file record: bytes=%d version=%q error=%v", len(data), version, err)
			}
		})
	}
}

func TestConditionalReadConfirmsReturnedVersion(t *testing.T) {
	const etag = "\"current\""
	for _, backend := range []string{"s3", "siyuan"} {
		for _, returned := range []string{"", etag, "W/" + etag, "\"current.gz\"", "\"different\""} {
			t.Run(backend+"/"+returned, func(t *testing.T) {
				srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					if r.Header.Get("If-None-Match") != etag {
						t.Error("missing conditional request")
					}
					if returned != "" {
						w.Header().Set("ETag", returned)
					}
					w.WriteHeader(http.StatusNotModified)
				}))
				defer srv.Close()
				var reader interface {
					DownloadObjectIfChanged(string, string) ([]byte, string, bool, error)
				}
				if backend == "siyuan" {
					reader = NewSiYuan(&BaseCloud{Conf: &Conf{Server: srv.URL, Endpoint: srv.URL + "/", Dir: "main", UserID: "test"}})
				} else {
					reader = NewS3(&BaseCloud{Conf: &Conf{S3: &ConfS3{Endpoint: srv.URL, Bucket: "bucket", Region: "test", AccessKey: "test", SecretKey: "test", PathStyle: true, Timeout: 5}}}, srv.Client())
				}
				data, tag, unchanged, err := reader.DownloadObjectIfChanged("indexes/example", etag)
				if returned == "\"different\"" || backend == "s3" && returned == "\"current.gz\"" {
					if !errors.Is(err, ErrCloudObjectChanged) || unchanged || data != nil {
						t.Fatalf("accepted conflicting 304: got=%q unchanged=%t error=%v", tag, unchanged, err)
					}
					return
				}
				if err != nil || !unchanged || tag != etag || data != nil {
					t.Fatalf("invalid 304 handling: got=%q unchanged=%t error=%v", tag, unchanged, err)
				}
			})
		}
	}
}
