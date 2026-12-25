package cloud

import (
	"context"
	"errors"
	"fmt"
	"math"
	"slices"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"
	"github.com/aws/smithy-go"
	"github.com/siyuan-note/dejavu/entity"
	"github.com/studio-b12/gowebdav"
)

func TestIndexesPage(t *testing.T) {
	entries := make([]*Index, pageSize+1)
	for i := range entries {
		entries[i] = &Index{}
	}
	indexes := Indexes{Indexes: entries}
	for _, tc := range []struct {
		name string
		page int
		want []*Index
	}{
		{"first", 1, entries[:pageSize]},
		{"last", 2, entries[pageSize:]},
		{"past last", 3, nil},
		{"zero", 0, nil},
		{"negative", -1, nil},
		{"largest", math.MaxInt, nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got, pages := indexes.page(tc.page)
			if pages != 2 || !slices.Equal(got, tc.want) {
				t.Fatalf("page %d: got %d entries across %d pages, want %d entries across 2 pages", tc.page, len(got), pages, len(tc.want))
			}
		})
	}
	if got, pages := (&Indexes{}).page(1); len(got) != 0 || pages != 0 {
		t.Fatalf("empty index: got %d entries across %d pages", len(got), pages)
	}
}

type metadataStore struct {
	*BaseCloud
	values map[string][]byte
	gets   atomic.Int32
}

func (s *metadataStore) GetConcurrentReqs() int { return 4 }
func (s *metadataStore) DownloadObject(key string) ([]byte, error) {
	if strings.HasPrefix(key, "indexes/") {
		s.gets.Add(1)
	}
	data, ok := s.values[key]
	if !ok {
		return nil, ErrCloudObjectNotFound
	}
	return data, nil
}
func (s *metadataStore) GetIndex(id string) (*entity.Index, error) { return readRepositoryIndex(s, id) }
func (s *metadataStore) ListObjects(prefix string) (map[string]*entity.ObjectInfo, error) {
	out := map[string]*entity.ObjectInfo{}
	for key, data := range s.values {
		if name, ok := strings.CutPrefix(key, prefix); ok {
			out[name] = &entity.ObjectInfo{Path: name, Size: int64(len(data))}
		}
	}
	return out, nil
}

func TestRepositoryMetadataReads(t *testing.T) {
	a, b, file := strings.Repeat("a", 40), strings.Repeat("b", 40), strings.Repeat("c", 40)
	store := &metadataStore{values: map[string][]byte{}}
	values := store.values
	values["indexes-v2.json"] = webDAVCompressed(t, fmt.Sprintf(`{"indexes":[{"id":%q},{"id":%q}]}`, b, a))
	for _, id := range []string{a, b} {
		values["indexes/"+id] = webDAVCompressed(t, fmt.Sprintf(`{"id":%q,"count":1,"files":[%q]}`, id, file))
	}
	indexes, pages, total, err := readRepositoryPage(store, 1)
	if err != nil || pages != 1 || total != 2 || len(indexes) != 2 || indexes[0].ID != b || indexes[1].ID != a || indexes[0].Files != nil || store.gets.Load() != 2 {
		t.Fatalf("index page incomplete or out of order: %v", err)
	}
	store.gets.Store(0)
	values["refs/latest"] = []byte(a)
	values["refs/tags/latest"] = []byte(a)
	values["refs/tags/other"] = []byte(b)
	files, refs, err := readReferencedFiles(store)
	if err != nil || len(refs) != 3 || !slices.Equal(files, []string{file}) || store.gets.Load() != 2 {
		t.Fatalf("unexpected file list: files=%d refs=%d reads=%d err=%v", len(files), len(refs), store.gets.Load(), err)
	}
	values["indexes/"+b] = values["indexes/"+a]
	if indexes, _, _, err := readRepositoryPage(store, 1); err == nil || len(indexes) != 0 {
		t.Error("accepted wrong index ID")
	}
	values["indexes/"+b] = webDAVCompressed(t, fmt.Sprintf(`{"id":%q,"count":2,"files":[%q,%q]}`, b, file, file))
	if indexes, _, _, err := readRepositoryPage(store, 1); err == nil || len(indexes) != 0 {
		t.Error("accepted duplicate file IDs")
	}
	values["indexes/"+b] = webDAVCompressed(t, fmt.Sprintf(`{"id":%q,"files":[%q]}`, b, file))
	if index, err := store.GetIndex(b); err != nil || index.Count != 1 {
		t.Errorf("legacy file count: %v", err)
	}
	delete(values, "indexes/"+b)
	if files, refs, err := readReferencedFiles(store); err == nil || files != nil || refs != nil {
		t.Error("accepted partial references")
	}
	if indexes, _, _, err := readRepositoryPage(store, 1); err == nil || len(indexes) != 0 {
		t.Error("accepted missing page entry")
	}
	for _, body := range []string{"null", "{}", `{"indexes":[null]}`, `{"indexes":[{"id":""}]}`} {
		if _, err := DecodeIndexes([]byte(body)); err == nil {
			t.Errorf("accepted %s", body)
		}
	}
	for _, body := range []string{`{"indexes":[]}`, `{"indexes":null}`} {
		if list, err := DecodeIndexes([]byte(body)); err != nil || len(list.Indexes) != 0 {
			t.Errorf("legacy empty list: %v", err)
		}
	}
}

func TestObjectErrorClassification(t *testing.T) {
	s, d := &S3{}, &WebDAV{}
	for _, err := range []error{
		errors.New("temporary error after 404 ms"),
		fmt.Errorf("list: %w", gowebdav.NewPathError("GET", "objects/40/404", 403)),
		&smithy.GenericAPIError{Code: "AccessDenied", Message: "not found"},
		&smithy.GenericAPIError{Code: "NoSuchBucket", Message: "bucket does not exist"},
	} {
		if s.isErrNotFound(err) || errors.Is(d.parseErr(err), ErrCloudObjectNotFound) {
			t.Error("misclassified error", err)
		}
	}
	if !s.isErrNotFound(fmt.Errorf("read: %w", &types.NoSuchKey{})) || !errors.Is(d.parseErr(fmt.Errorf("read: %w", gowebdav.NewPathError("GET", "latest", 404))), ErrCloudObjectNotFound) {
		t.Error("missed not-found status")
	}
}

func TestListS3ObjectsRejectsIncompletePages(t *testing.T) {
	for _, last := range []*s3.ListObjectsOutput{nil, {}, {IsTruncated: aws.Bool(true), NextMarker: aws.String("earlier")}} {
		stub := &listObjectsStub{errAt: -1, pages: []*s3.ListObjectsOutput{
			{IsTruncated: aws.Bool(true), NextMarker: aws.String("later")}, last,
		}}
		if _, err := listS3Objects(context.Background(), stub, &s3.ListObjectsInput{}); err == nil {
			t.Error("accepted incomplete listing")
		}
	}
}
