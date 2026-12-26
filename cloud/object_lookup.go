package cloud

import (
	"crypto/md5"
	"crypto/sha256"
	"path"
	"strings"
	"sync"

	"golang.org/x/sync/errgroup"
)

// SyncObjectStat 保留同次列表或单对象查询得到的大小和 ETag。大小为零时需要直接读取对象确认。
type SyncObjectStat struct {
	Size int64
	ETag string
}

// ConflictsWith 比较同一对象两次查询得到的长度和强版本。缺少信息和弱标记不能证明对象已改变。
func (s SyncObjectStat) ConflictsWith(other SyncObjectStat) bool {
	if s.Size > 0 && other.Size > 0 && s.Size != other.Size {
		return true
	}
	strong := func(tag string) bool {
		return len(tag) > 2 && tag[0] == '"' && tag[len(tag)-1] == '"'
	}
	return s.ETag != other.ETag && strong(s.ETag) && strong(other.ETag)
}

// MayHaveSyncChecksum 只用于筛选可能携带摘要的 ETag，不能代替密文校验。
func MayHaveSyncChecksum(tag string) bool {
	return (len(tag) == md5.Size*2+2 || len(tag) == sha256.Size*2+2) && tag[0] == '"' && tag[len(tag)-1] == '"'
}

// SyncObjectLookup 可选地提供批量查询。仅在确定对象不存在时才从结果中省略该项。
type SyncObjectLookup interface {
	GetSyncObjects(ids []string) (map[string]SyncObjectStat, int)
}

func syncObjectSizes(found map[string]SyncObjectStat, requests int) (map[string]int64, int) {
	sizes := make(map[string]int64, len(found))
	for id, info := range found {
		if info.Size > 0 {
			sizes[id] = info.Size
		}
	}
	return sizes, requests
}

// SyncObjectSizes 兼容只提供大小查询的存储服务。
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

func statsByObjectID(found map[string]SyncObjectStat, idsByKey map[string]string) map[string]SyncObjectStat {
	ret := make(map[string]SyncObjectStat, len(found))
	for key, info := range found {
		ret[idsByKey[key]] = info
	}
	return ret
}

const minimumListKeys = 8

// 一次检查同一分片下的多个对象；列表不完整时只逐个查询未确认的键。
func statsByObjectListing(keys []string, concurrent, minimum int, list func(string, int) (map[string]SyncObjectStat, bool, int)) (stats map[string]SyncObjectStat, unchecked []string, requests int) {
	stats = make(map[string]SyncObjectStat)
	if len(keys) < minimum {
		return stats, keys, 0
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
		if len(group) < minimum {
			individual = append(individual, group...)
			continue
		}
		lists.Go(func() error {
			found, complete, count := list(prefix, len(group))
			mu.Lock()
			defer mu.Unlock()
			requests += count
			for _, key := range group {
				if info, ok := found[key]; ok && (info.Size > 0 || complete) {
					stats[key] = info
				} else if !complete {
					unchecked = append(unchecked, key)
				}
			}
			return nil
		})
	}
	_ = lists.Wait()
	return stats, append(individual, unchecked...), requests
}

func missingSizedObjects(ids []string, sizes map[string]int64) (ret []string) {
	for _, id := range ids {
		if sizes[id] <= 0 {
			ret = append(ret, id)
		}
	}
	return ret
}

// If-None-Match 允许弱比较。部分服务的 304 不附带 ETag，有明确响应版本时不能忽略其中的矛盾。
func matchesNotModified(requested, returned string, siyuan bool) bool {
	if returned == "" {
		return true
	}
	value := func(tag string) string {
		tag = strings.Trim(strings.TrimPrefix(tag, "W/"), "\"")
		if siyuan {
			tag = strings.TrimSuffix(tag, ".gz")
		}
		return tag
	}
	return value(requested) == value(returned)
}
