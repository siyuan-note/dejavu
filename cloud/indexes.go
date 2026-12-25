package cloud

import (
	"context"
	"encoding/json"
	"errors"
	"maps"
	"path"
	"slices"
	"strings"
	"time"

	"github.com/88250/gulu"
	"github.com/siyuan-note/dejavu/entity"
	"github.com/siyuan-note/dejavu/util"
	"golang.org/x/sync/errgroup"
)

// DecodeIndexes 校验已解压的历史清单。早期清理最后一条历史时可能写入 {"indexes":null}，
// 缺少 indexes 字段的对象则无法确定内容，不能作为空清单覆盖。
func DecodeIndexes(data []byte) (*Indexes, error) {
	var list Indexes
	if err := gulu.JSON.UnmarshalJSON(data, &list); err != nil {
		return nil, err
	}
	if list.Indexes == nil {
		var fields map[string]json.RawMessage
		if json.Unmarshal(data, &fields) != nil || string(fields["indexes"]) != "null" {
			return nil, ErrCloudCheckFailed
		}
		list.Indexes = []*Index{}
	}
	for _, index := range list.Indexes {
		if index == nil || !util.IsValidID(index.ID) {
			return nil, ErrCloudCheckFailed
		}
	}
	return &list, nil
}

func readRepositoryIndex(backend Cloud, id string) (*entity.Index, error) {
	if !util.IsValidID(id) {
		return nil, ErrCloudCheckFailed
	}
	raw, err := backend.DownloadObject("indexes/" + id)
	if err != nil {
		return nil, err
	}
	data, err := util.DecodeCloudMetadata(raw)
	if err != nil {
		return nil, err
	}
	index, err := DecodeIndex(id, data)
	if err == nil && index.Count == 0 {
		index.Count = len(index.Files)
	}
	return index, err
}

// DecodeIndex 在同步、恢复和历史浏览之前校验已解压的快照清单。
// 早期没有密钥校验值的快照可能没有总数，保留原值以便和本机的历史版本比较。
func DecodeIndex(id string, data []byte) (*entity.Index, error) {
	var index entity.Index
	if err := gulu.JSON.UnmarshalJSON(data, &index); err != nil {
		return nil, err
	}
	legacyCount := index.Count == 0 && index.AesKeyVerifyVal == ""
	if !util.IsValidID(id) || index.ID != id || index.Size < 0 || len(index.Files) == 0 || (!legacyCount && index.Count != len(index.Files)) {
		return nil, ErrCloudCheckFailed
	}
	seen := make(map[string]bool, len(index.Files))
	for _, fid := range index.Files {
		if !util.IsValidID(fid) || seen[fid] {
			return nil, ErrCloudCheckFailed
		}
		seen[fid] = true
	}
	return &index, nil
}

// 历史页只读取当前页。所有任务退出后才返回，任一索引不可读时不返回残缺的结果。
func readRepositoryPage(backend Cloud, page int) ([]*entity.Index, int, int, error) {
	raw, err := backend.DownloadObject("indexes-v2.json")
	if errors.Is(err, ErrCloudObjectNotFound) {
		return []*entity.Index{}, 0, 0, nil
	}
	if err != nil {
		return nil, 0, 0, err
	}
	data, err := util.DecodeCloudMetadata(raw)
	if err != nil {
		return nil, 0, 0, err
	}
	list, err := DecodeIndexes(data)
	if err != nil {
		return nil, 0, 0, err
	}
	entries, pages := list.page(page)
	total := len(list.Indexes)
	result := make([]*entity.Index, len(entries))
	err = ReadMetadataBatch(backend, len(entries), func(i int) error {
		index, err := backend.GetIndex(entries[i].ID)
		if err != nil {
			return err
		}
		index.Files = nil
		result[i] = index
		return nil
	})
	if err != nil {
		return nil, pages, total, err
	}
	return result, pages, total, nil
}

// ReadMetadataBatch 按后端配置并行读取相互独立的元数据，最多同时发起 4 个请求。出错后停止分发并等待已开始的读取结束。
func ReadMetadataBatch(backend Cloud, count int, read func(int) error) error {
	if count == 0 {
		return nil
	}
	if count == 1 {
		return read(0)
	}
	group, ctx := errgroup.WithContext(context.Background())
	group.SetLimit(max(1, min(4, backend.GetConcurrentReqs())))
	for i := range count {
		if ctx.Err() != nil {
			break
		}
		group.Go(func() error {
			if err := ctx.Err(); err != nil {
				return err
			}
			return read(i)
		})
	}
	return group.Wait()
}

func readRepositoryRefs(backend Cloud, prefix string) ([]*Ref, error) {
	objects, err := backend.ListObjects(prefix)
	if err != nil {
		return nil, err
	}
	names := slices.Sorted(maps.Keys(objects))
	refs := make([]*Ref, len(names))
	err = ReadMetadataBatch(backend, len(names), func(i int) error {
		name := names[i]
		info := objects[name]
		if info == nil || name == "" {
			return ErrCloudCheckFailed
		}
		data, err := backend.DownloadObject(prefix + name)
		if err != nil {
			return err
		}
		id := strings.TrimSpace(string(data))
		if !util.IsValidID(id) {
			return ErrCloudCheckFailed
		}
		updated := ""
		if !info.LastModified.IsZero() {
			updated = info.LastModified.Format(time.DateTime)
		}
		refs[i] = &Ref{Name: path.Base(name), ID: id, Updated: updated}
		return nil
	})
	if err != nil {
		return nil, err
	}
	return refs, nil
}

func readReferencedFiles(backend Cloud) ([]string, []*Ref, error) {
	refs, err := readRepositoryRefs(backend, "refs/")
	if err != nil {
		return nil, nil, err
	}
	ids := []string{}
	seenIndexes := map[string]bool{}
	seenFiles := map[string]bool{}
	for _, ref := range refs {
		if seenIndexes[ref.ID] {
			continue
		}
		index, err := backend.GetIndex(ref.ID)
		if err != nil {
			return nil, nil, err
		}
		seenIndexes[ref.ID] = true
		for _, file := range index.Files {
			if !seenFiles[file] {
				ids = append(ids, file)
				seenFiles[file] = true
			}
		}
	}
	return ids, refs, nil
}
