package cloud

import (
	"net/http"
	"strings"
	"time"

	"github.com/qiniu/go-sdk/v7/client"
	"github.com/qiniu/go-sdk/v7/storage"
	"github.com/siyuan-note/logging"
)

const siyuanSyncLatestRef = "refs/latest"

type siyuanSyncRefUploadTrace struct {
	transport http.RoundTripper
	status    int
	requestID string
	elapsed   time.Duration
}

func newSiYuanFormUploader(filePath string) (*storage.FormUploader, *siyuanSyncRefUploadTrace) {
	config := &storage.Config{UseHTTPS: true}
	if filePath != siyuanSyncLatestRef {
		return storage.NewFormUploader(config), nil
	}
	httpClient := *client.DefaultClient.Client
	transport := httpClient.Transport
	if transport == nil {
		transport = http.DefaultTransport
	}
	trace := &siyuanSyncRefUploadTrace{transport: transport}
	httpClient.Transport = trace
	return storage.NewFormUploaderEx(config, &client.Client{Client: &httpClient}), trace
}

func (trace *siyuanSyncRefUploadTrace) RoundTrip(request *http.Request) (*http.Response, error) {
	if request.Method != http.MethodPost {
		return trace.transport.RoundTrip(request)
	}
	started := time.Now()
	response, err := trace.transport.RoundTrip(request)
	trace.status, trace.requestID, trace.elapsed = 0, "", time.Since(started)
	if response != nil {
		trace.status, trace.requestID = response.StatusCode, response.Header.Get("X-Reqid")
	}
	return response, err
}

// logResult 在上传调用归一化同名对象错误前记录七牛的原始结果。
func (trace *siyuanSyncRefUploadTrace) logResult(ret storage.PutRet, overwrite bool, err error) {
	if trace == nil {
		return
	}
	fileExists := err != nil && strings.Contains(err.Error(), "file exists")
	if uploadErr, ok := err.(*client.ErrorInfo); ok {
		fileExists = fileExists || uploadErr.Code == 614 || strings.Contains(uploadErr.Err, "file exists")
	}
	logging.LogInfof("SiYuan sync ref upload [overwrite=%t, status=%d, request_id=%q, hash=%q, elapsed=%s, sdk_error=%t, file_exists=%t]",
		overwrite, trace.status, trace.requestID, ret.Hash, trace.elapsed, err != nil, fileExists)
	trace.status, trace.requestID, trace.elapsed = 0, "", 0
}
