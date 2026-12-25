package cloud

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/qiniu/go-sdk/v7/client"
	"github.com/qiniu/go-sdk/v7/storage"
)

func TestSiYuanCloudResponses(t *testing.T) {
	const good = "1111111111111111111111111111111111111111"
	const other = "2222222222222222222222222222222222222222"
	ref := fmt.Sprintf(`{"name":"main","id":%q}`, good)
	for _, tc := range []struct {
		name  string
		valid string
		bad   []string
		read  func(*SiYuan) error
	}{
		{"listRepoObjects", `{"objects":[{"Path":"latest","Size":40}]}`, []string{`{"objects":[null]}`, `{"objects":[{"Path":"a","Size":0},{"Path":"a","Size":1}]}`, `{"objects":[{"Path":"latest"}]}`}, func(s *SiYuan) error { _, err := s.ListObjects("refs/"); return err }},
		{"getRepoTags", `{"tags":[` + ref + `]}`, []string{`{"tags":null}`, `{"tags":[` + ref + `,null]}`, `{"tags":[{"name":"main","id":"bad"}]}`}, func(s *SiYuan) error { _, err := s.GetTags(); return err }},
		{"getRepoIndexes", `{"indexes":[` + ref + `],"pageCount":1,"totalCount":1}`, []string{`{"indexes":[],"pageCount":1,"totalCount":1}`, `{"indexes":[null],"pageCount":1,"totalCount":1}`, `{"indexes":[],"pageCount":0}`, `{"indexes":[` + ref + `],"pageCount":1,"totalCount":2}`}, func(s *SiYuan) error { _, _, _, err := s.GetIndexes(1); return err }},
		{"getRepoRefsFiles", `{"refs":[` + ref + `],"files":["` + good + `"]}`, []string{`{"refs":[` + ref + `],"files":["bad"]}`, `{"refs":[null],"files":[]}`, `{"refs":null,"files":["` + good + `"]}`, `{"files":[]}`}, func(s *SiYuan) error { _, _, err := s.GetRefsFiles(); return err }},
		{"getRepoUploadChunks", `{"chunks":["` + good + `"]}`, []string{`{"chunks":["` + other + `"]}`, `{"chunks":["` + good + `","` + good + `"]}`, `{"chunks":null}`}, func(s *SiYuan) error {
			ids, err := s.GetChunks([]string{good})
			if err == nil && !slices.Equal(ids, []string{good}) {
				t.Errorf("unexpected response %v", ids)
			}
			return err
		}},
		{"getRepoStat", `{"sync":{"size":1},"backup":{"count":1},"repoCount":1}`, []string{`{"sync":null,"backup":{}}`, `{"sync":{},"backup":{"count":-1}}`}, func(s *SiYuan) error { _, err := s.GetStat(); return err }},
		{"getRepos", `{"repos":[{"name":"main","size":3}],"size":3}`, []string{`{"repos":[null],"size":1}`, `{"repos":[],"size":-1}`, `{"repos":[]}`, `{"repos":[],"size":1}`}, func(s *SiYuan) error { _, _, err := s.GetRepos(); return err }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var status atomic.Int32
			var reply atomic.Value
			reply.Store("")
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if !strings.HasSuffix(r.URL.Path, "/"+tc.name) {
					t.Error("wrong route")
				}
				w.Header().Set("Content-Type", "application/json")
				w.WriteHeader(int(status.Load()))
				_, _ = io.WriteString(w, reply.Load().(string))
			}))
			defer srv.Close()
			s := NewSiYuan(&BaseCloud{Conf: &Conf{Server: srv.URL}})
			status.Store(http.StatusUnauthorized)
			if err := tc.read(s); !errors.Is(err, ErrCloudAuthFailed) {
				t.Fatalf("401: %v", err)
			}
			status.Store(http.StatusOK)
			for i, bad := range append(tc.bad, "null", "{}") {
				reply.Store(`{"code":0,"data":` + bad + `}`)
				if err := tc.read(s); err == nil {
					t.Errorf("accepted malformed response %d", i)
				}
			}
			reply.Store(`{"data":` + tc.valid + `}`)
			if err := tc.read(s); err == nil {
				t.Error("accepted missing result code")
			}
			reply.Store(`{"code":0,"data":` + tc.valid + `}`)
			if err := tc.read(s); err != nil {
				t.Fatalf("valid response after recovery: %v", err)
			}
			if tc.name == "getRepoRefsFiles" {
				reply.Store(`{"code":0,"data":{"refs":null,"files":[]}}`)
				if err := tc.read(s); err != nil {
					t.Errorf("legacy empty refs: %v", err)
				}
			}
		})
	}
}

func TestSiYuanImmutableUploadResult(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = io.WriteString(w, `{"code":0,"data":{"keyToken":"fake","scopeToken":"fake"}}`)
	}))
	defer srv.Close()
	s := NewSiYuan(&BaseCloud{Conf: &Conf{Server: srv.URL, UserID: t.Name(), Dir: "main"}})
	exists := &client.ErrorInfo{Code: 614}
	if isSiYuanFileExists(errors.New("file exists")) || isSiYuanFileExists(&client.ErrorInfo{Code: 503, Err: "file exists"}) || !isSiYuanFileExists(fmt.Errorf("wrapped: %w", exists)) {
		t.Fatal("wrong upload error classification")
	}
	for _, overwrite := range []bool{false, true} {
		calls := 0
		length, version, err := s.upload("lock-sync", 45, overwrite, func(context.Context, *storage.FormUploader, *storage.PutRet, string, string) error {
			calls++
			return exists
		})
		if length != 0 || version != "" || calls != 1 || overwrite != (err != nil) {
			t.Errorf("overwrite=%v length=%d calls=%d err=%v", overwrite, length, calls, err)
		}
	}
	for _, overwrite := range []bool{false, true} {
		for _, result := range []string{"ok", "empty", "wrong key", "no version"} {
			calls := 0
			length, version, err := s.upload("objects/sample", 4, overwrite, func(_ context.Context, _ *storage.FormUploader, ret *storage.PutRet, _, key string) error {
				calls++
				switch result {
				case "ok":
					ret.Key, ret.Hash = key, "version"
				case "wrong key":
					ret.Key, ret.Hash = "other", "version"
				case "no version":
					ret.Key = key
				}
				return nil
			})
			if result == "ok" {
				if err != nil || length != 4 || version != "\"version\"" || calls != 1 {
					t.Errorf("valid receipt: overwrite=%v n=%d calls=%d err=%v", overwrite, length, calls, err)
				}
			} else if length != 0 || version != "" || calls != 1 || !errors.Is(err, ErrCloudCheckFailed) {
				t.Errorf("receipt %q: overwrite=%v n=%d calls=%d err=%v", result, overwrite, length, calls, err)
			}
		}
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	s.SetContext(ctx)
	calls := 0
	_, _, err := s.upload("lock-sync", 45, true, func(context.Context, *storage.FormUploader, *storage.PutRet, string, string) error {
		calls++
		cancel()
		return errors.New("interrupted")
	})
	if calls != 1 || !errors.Is(err, context.Canceled) {
		t.Errorf("retry after cancellation: %v", err)
	}
}

func TestSiYuanChunkStats(t *testing.T) {
	const a = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
	const b = "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"
	const c = "cccccccccccccccccccccccccccccccccccccccc"
	const valid = `{"size":123,"md5":"0123456789abcdef0123456789abcdef"}`
	for _, tc := range []struct {
		name, stats string
		fail        bool
	}{
		{"valid", `{"` + a + `":` + valid + `}`, false},
		{"short", `{}`, true},
		{"foreign", `{"` + c + `":` + valid + `}`, true},
		{"missing and present", `{"` + b + `":` + valid + `}`, true},
		{"empty", `{"` + a + `":{"size":0}}`, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				var req struct{ IncludeStats bool }
				if json.NewDecoder(r.Body).Decode(&req) != nil || !req.IncludeStats {
					t.Error("missing stats request")
				}
				w.Header().Set("Content-Type", "application/json")
				_, _ = fmt.Fprintf(w, `{"code":0,"data":{"chunks":[%q],"stats":%s}}`, b, tc.stats)
			}))
			defer srv.Close()
			s := NewSiYuan(&BaseCloud{Conf: &Conf{Server: srv.URL}})
			missing, stats, err := s.GetChunkStats([]string{a, b})
			if tc.fail {
				if err == nil || stats != nil || missing != nil {
					t.Error("accepted partial object stats")
				}
			} else if err != nil || !slices.Equal(missing, []string{b}) || len(stats) != 1 || stats[a].ETag != `"0123456789abcdef0123456789abcdef"` || stats[a].Size != 123 {
				t.Errorf("invalid stats: %v", err)
			}
		})
	}
}
