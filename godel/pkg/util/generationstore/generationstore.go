// Package generationstore mirrors a versioned cache into independent snapshots.
// Callers serialize access and provide a clone function for mutable objects.
package generationstore

import (
	"fmt"
	"sort"

	"k8s.io/apimachinery/pkg/util/sets"
)

type StoredObj interface {
	GetGeneration() int64
	SetGeneration(int64)
}

type (
	StoreRangeFunc          func(string, StoredObj)
	StoreConditionRangeFunc func(string, StoredObj) bool
	CloneFunc               func(string, StoredObj)
	CleanFunc               func()
	HashStore               map[string]StoredObj
)

type Store interface {
	Get(string) StoredObj
	Set(string, StoredObj)
	Delete(string)
	Len() int
	Keys() []string
	String() string
	Range(StoreRangeFunc)
	// ConditionRange returns true if the callback stopped iteration.
	ConditionRange(StoreConditionRangeFunc) bool
	GetGeneration() int64
}

type ListStore interface {
	Store
	Front() *ListItem
	UpdateRawStore(RawStore, CloneFunc, CleanFunc)
}

type RawStore interface {
	Store
	SetGeneration(int64)
	UpdatedSet() sets.String
	ResetUpdatedSet()
}

// DefaultCleanFunc removes keys absent from the source after synchronization.
// Check membership because caller-supplied clone callbacks can change contents.
func DefaultCleanFunc(cache ListStore, snapshot RawStore) CleanFunc {
	return func() {
		if cache == nil || snapshot == nil {
			return
		}
		snapshot.Range(func(key string, _ StoredObj) {
			if cache.Get(key) == nil {
				snapshot.Delete(key)
			}
		})
	}
}

func storeString(store Store) string {
	items := make([]string, 0, store.Len())
	store.Range(func(key string, obj StoredObj) {
		items = append(items, fmt.Sprintf("{%v:%v}", key, obj))
	})
	sort.Strings(items)
	return fmt.Sprintf("{Store items: %v}", items)
}
