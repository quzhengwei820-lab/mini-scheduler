package generationstore

import "k8s.io/apimachinery/pkg/util/sets"

type RawStoreImpl struct {
	items      HashStore
	generation int64
	updated    sets.String
}

var _ RawStore = (*RawStoreImpl)(nil)

func NewRawStore() RawStore {
	return &RawStoreImpl{items: make(HashStore), updated: sets.NewString()}
}

func (s *RawStoreImpl) Get(key string) StoredObj {
	if s == nil {
		return nil
	}
	return s.items[key]
}

func (s *RawStoreImpl) Set(key string, obj StoredObj) {
	if s == nil {
		return
	}
	s.items[key] = obj
	s.updated.Insert(key)
}

func (s *RawStoreImpl) Delete(key string) {
	if s == nil {
		return
	}
	delete(s.items, key)
	s.updated.Insert(key)
}

func (s *RawStoreImpl) Len() int {
	if s == nil {
		return 0
	}
	return len(s.items)
}

func (s *RawStoreImpl) Keys() []string {
	if s == nil {
		return nil
	}
	keys := make([]string, 0, s.Len())
	for key := range s.items {
		keys = append(keys, key)
	}
	return keys
}

func (s *RawStoreImpl) String() string {
	if s == nil {
		return ""
	}
	return storeString(s)
}

func (s *RawStoreImpl) Range(visit StoreRangeFunc) {
	s.ConditionRange(func(key string, obj StoredObj) bool {
		visit(key, obj)
		return true
	})
}

func (s *RawStoreImpl) ConditionRange(visit StoreConditionRangeFunc) bool {
	if s == nil {
		return false
	}
	for key, obj := range s.items {
		if !visit(key, obj) {
			return true
		}
	}
	return false
}

func (s *RawStoreImpl) GetGeneration() int64 {
	if s == nil {
		return 0
	}
	return s.generation
}

func (s *RawStoreImpl) SetGeneration(generation int64) {
	if s != nil {
		s.generation = generation
	}
}

func (s *RawStoreImpl) UpdatedSet() sets.String {
	if s == nil {
		return sets.NewString()
	}
	return s.updated
}

func (s *RawStoreImpl) ResetUpdatedSet() {
	if s != nil {
		s.updated = sets.NewString()
	}
}
