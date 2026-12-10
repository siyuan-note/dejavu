package cloud

import (
	"path"
	"sync"

	"golang.org/x/sync/errgroup"
)

// SyncObjectSizes 让同步读取对象大小，不改变备份使用的 Cloud 接口。
type SyncObjectSizes interface {
	GetSyncObjectSizes(ids []string) (sizes map[string]int64, requests int)
}

func objectKeysByID(ids []string, root string) (keys []string, idsByKey map[string]string) {
	keys = make([]string, 0, len(ids))
	idsByKey = make(map[string]string, len(ids))
	for _, id := range ids {
		key := path.Join(root, id[:2], id[2:])
		keys = append(keys, key)
		idsByKey[key] = id
	}
	return
}

func sizesByObjectID(sizes map[string]int64, idsByKey map[string]string) map[string]int64 {
	ret := make(map[string]int64, len(sizes))
	for key, size := range sizes {
		ret[idsByKey[key]] = size
	}
	return ret
}

// 一次检查同一分片下的多个对象；列表不完整时只逐个查询未确认的键。
func sizesByObjectListing(keys []string, concurrent int, list func(string) (map[string]int64, bool)) (sizes map[string]int64, unchecked []string, requests int) {
	sizes = make(map[string]int64)
	const minimumListKeys = 8
	if len(keys) < minimumListKeys {
		return sizes, keys, 0
	}
	shards := make(map[string][]string)
	for _, key := range keys {
		prefix := path.Dir(key) + "/"
		shards[prefix] = append(shards[prefix], key)
	}

	var individual []string
	var mu sync.Mutex
	var lists errgroup.Group
	lists.SetLimit(concurrent)
	for prefix, group := range shards {
		if len(group) < minimumListKeys {
			individual = append(individual, group...)
			continue
		}
		requests++
		lists.Go(func() error {
			found, complete := list(prefix)
			mu.Lock()
			defer mu.Unlock()
			for _, key := range group {
				if size := found[key]; size > 0 {
					sizes[key] = size
				} else if !complete {
					unchecked = append(unchecked, key)
				}
			}
			return nil
		})
	}
	_ = lists.Wait()
	return sizes, append(individual, unchecked...), requests
}

func missingSizedObjects(ids []string, sizes map[string]int64) (ret []string) {
	for _, id := range ids {
		if sizes[id] <= 0 {
			ret = append(ret, id)
		}
	}
	return ret
}
