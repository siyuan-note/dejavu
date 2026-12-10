package cloud

import (
	"path"
	"sync"

	"golang.org/x/sync/errgroup"
)

// 一次检查同一分片下的多个对象；列表不完整时只逐个查询未确认的键。
func missingByObjectListing(keys []string, concurrent int, list func(string) (map[string]bool, bool)) (missing, unchecked []string) {
	const minimumListKeys = 8
	if len(keys) < minimumListKeys {
		return nil, keys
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
		lists.Go(func() error {
			exists, complete := list(prefix)
			mu.Lock()
			defer mu.Unlock()
			for _, key := range group {
				if !exists[key] {
					if complete {
						missing = append(missing, key)
					} else {
						unchecked = append(unchecked, key)
					}
				}
			}
			return nil
		})
	}
	_ = lists.Wait()
	return missing, append(individual, unchecked...)
}
