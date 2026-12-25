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
// MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.  See the
// GNU Affero General Public License for more details.
//
// You should have received a copy of the GNU Affero General Public License
// along with this program.  If not, see <https://www.gnu.org/licenses/>.

package cloud

import (
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"testing/iotest"
)

func TestLocalUploadBytesDoesNotReplaceConcurrentUpload(t *testing.T) {
	testLocalUploadBytesDoesNotReplaceConcurrentUpload(t, t.TempDir())
}

func testLocalUploadBytesDoesNotReplaceConcurrentUpload(t *testing.T, endpoint string) {
	t.Helper()
	local := NewLocal(&BaseCloud{Conf: &Conf{Dir: "main", Local: &ConfLocal{Endpoint: endpoint}}})
	const key = "objects/test"
	var started sync.WaitGroup
	start := make(chan struct{})
	written := make(chan int64, 2)
	for _, data := range []string{"first", "second"} {
		started.Add(1)
		go func() {
			started.Done()
			<-start
			length, err := local.UploadBytes(key, []byte(data), false)
			if err != nil {
				t.Error(err)
			}
			written <- length
		}()
	}
	started.Wait()
	close(start)
	first, second := <-written, <-written
	data, err := local.DownloadObject(key)
	if err != nil || (string(data) != "first" && string(data) != "second") || first+second != int64(len(data)) || (first != 0 && second != 0) {
		t.Fatalf("upload lengths %d, %d and stored object %q, error %v", first, second, data, err)
	}
}

func TestLocalUploadObject(t *testing.T) {
	tempDir := t.TempDir()
	repoPath := filepath.Join(tempDir, "repo")
	endpoint := filepath.Join(tempDir, "cloud")
	sourcePath := filepath.Join(repoPath, "objects", "test")
	if err := os.MkdirAll(filepath.Dir(sourcePath), 0755); nil != err {
		t.Fatal(err)
	}
	if err := os.WriteFile(sourcePath, []byte("first"), 0644); nil != err {
		t.Fatal(err)
	}

	local := NewLocal(&BaseCloud{Conf: &Conf{
		Dir:      "main",
		RepoPath: repoPath,
		Local:    &ConfLocal{Endpoint: endpoint},
	}})
	length, err := local.UploadObject("objects/test", false)
	if nil != err {
		t.Fatal(err)
	}
	if int64(len("first")) != length {
		t.Fatalf("unexpected upload length [%d]", length)
	}

	targetPath := filepath.Join(endpoint, "main", "objects", "test")
	data, err := os.ReadFile(targetPath)
	if nil != err {
		t.Fatal(err)
	}
	if "first" != string(data) {
		t.Fatalf("unexpected uploaded data [%s]", data)
	}

	if err = os.WriteFile(sourcePath, []byte("second"), 0644); nil != err {
		t.Fatal(err)
	}
	length, err = local.UploadObject("objects/test", false)
	if nil != err {
		t.Fatal(err)
	}
	if 0 != length {
		t.Fatalf("non-overwrite upload returned length [%d]", length)
	}
	data, err = os.ReadFile(targetPath)
	if nil != err {
		t.Fatal(err)
	}
	if "first" != string(data) {
		t.Fatalf("non-overwrite upload changed data [%s]", data)
	}

	length, err = local.UploadObject("objects/test", true)
	if nil != err {
		t.Fatal(err)
	}
	if int64(len("second")) != length {
		t.Fatalf("unexpected overwrite upload length [%d]", length)
	}
	data, err = os.ReadFile(targetPath)
	if nil != err {
		t.Fatal(err)
	}
	if "second" != string(data) {
		t.Fatalf("overwrite upload did not change data [%s]", data)
	}
}

func TestLocalUploadRejectsIncompleteSource(t *testing.T) {
	for _, overwrite := range []bool{false, true} {
		for _, cause := range []string{"short", "long", "read failure"} {
			t.Run(fmt.Sprintf("overwrite=%t/%s", overwrite, cause), func(t *testing.T) {
				dir := t.TempDir()
				local := NewLocal(&BaseCloud{Conf: &Conf{Dir: "main", Local: &ConfLocal{Endpoint: dir}}})
				const key = "refs/latest"
				item := filepath.Join(dir, "main", key)
				if overwrite {
					if err := os.MkdirAll(filepath.Dir(item), 0755); err != nil {
						t.Fatal(err)
					}
					if err := os.WriteFile(item, []byte("previous"), 0644); err != nil {
						t.Fatal(err)
					}
				}
				var body io.Reader = strings.NewReader("ab")
				switch cause {
				case "long":
					body = strings.NewReader("abcde")
				case "read failure":
					body = io.MultiReader(body, iotest.ErrReader(io.ErrUnexpectedEOF))
				}
				n, err := local.upload(key, body, 4, overwrite)
				if err == nil || n != 0 {
					t.Errorf("accepted source: n=%d err=%v", n, err)
				}
				data, err := os.ReadFile(item)
				if overwrite && (err != nil || string(data) != "previous") || !overwrite && !os.IsNotExist(err) {
					t.Errorf("destination changed: data=%q err=%v", data, err)
				}
				entries, err := os.ReadDir(filepath.Dir(item))
				if err != nil {
					t.Fatal(err)
				}
				for _, entry := range entries {
					if entry.Name() != "latest" {
						t.Fatal("temporary upload left behind")
					}
				}
			})
		}
	}
}

func TestLocalUploadCleansFailedReplacement(t *testing.T) {
	dir := t.TempDir()
	local := NewLocal(&BaseCloud{Conf: &Conf{Dir: "main", Local: &ConfLocal{Endpoint: dir}}})
	const key = "refs/latest"
	item := filepath.Join(dir, "main", key)
	if err := os.MkdirAll(item, 0755); err != nil {
		t.Fatal(err)
	}
	if _, err := local.UploadBytes(key, []byte("updated"), true); err == nil {
		t.Fatal("replaced a directory")
	}
	entries, err := os.ReadDir(filepath.Dir(item))
	if err != nil || len(entries) != 1 || !entries[0].IsDir() || entries[0].Name() != "latest" {
		t.Fatalf("unexpected files after failure: %d err=%v", len(entries), err)
	}
}
