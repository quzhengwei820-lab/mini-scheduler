package generationstore

// ListItem exposes the newest-first version list through Front and Next.
type ListItem struct {
	StoredObj
	key        string
	prev, next *ListItem
}

func (item *ListItem) Obj() StoredObj {
	if item == nil {
		return nil
	}
	return item.StoredObj
}

func (item *ListItem) Next() *ListItem {
	if item == nil {
		return nil
	}
	return item.next
}

type ListStoreImpl struct {
	items      map[string]*ListItem
	head       *ListItem
	generation int64
}

var _ ListStore = (*ListStoreImpl)(nil)

func NewListStore() ListStore {
	return NewListStoreWithGeneration(0)
}

func NewListStoreWithGeneration(generation int64) ListStore {
	return &ListStoreImpl{items: make(map[string]*ListItem), generation: generation}
}

func (s *ListStoreImpl) Get(key string) StoredObj {
	if s == nil {
		return nil
	}
	return s.items[key].Obj()
}

func (s *ListStoreImpl) Set(key string, obj StoredObj) {
	if s == nil {
		return
	}
	item := s.items[key]
	if item == nil {
		item = &ListItem{key: key}
		s.items[key] = item
	} else {
		s.unlink(item)
	}

	s.generation++
	obj.SetGeneration(s.generation)
	item.StoredObj = obj
	item.prev, item.next = nil, s.head
	if s.head != nil {
		s.head.prev = item
	}
	s.head = item
}

func (s *ListStoreImpl) Delete(key string) {
	if s == nil {
		return
	}
	if item := s.items[key]; item != nil {
		s.unlink(item)
		delete(s.items, key)
	}
}

func (s *ListStoreImpl) unlink(item *ListItem) {
	if item.prev == nil {
		s.head = item.next
	} else {
		item.prev.next = item.next
	}
	if item.next != nil {
		item.next.prev = item.prev
	}
	item.prev, item.next = nil, nil
}

func (s *ListStoreImpl) Front() *ListItem {
	if s == nil {
		return nil
	}
	return s.head
}

func (s *ListStoreImpl) Len() int {
	if s == nil {
		return 0
	}
	return len(s.items)
}

func (s *ListStoreImpl) Keys() []string {
	if s == nil {
		return nil
	}
	keys := make([]string, 0, s.Len())
	for key := range s.items {
		keys = append(keys, key)
	}
	return keys
}

func (s *ListStoreImpl) String() string {
	if s == nil {
		return ""
	}
	return storeString(s)
}

func (s *ListStoreImpl) Range(visit StoreRangeFunc) {
	s.ConditionRange(func(key string, obj StoredObj) bool {
		visit(key, obj)
		return true
	})
}

func (s *ListStoreImpl) ConditionRange(visit StoreConditionRangeFunc) bool {
	if s == nil {
		return false
	}
	for key, item := range s.items {
		if !visit(key, item.StoredObj) {
			return true
		}
	}
	return false
}

func (s *ListStoreImpl) GetGeneration() int64 {
	if s == nil {
		return 0
	}
	return s.generation
}

// UpdateRawStore clones changed source objects, then restores snapshot-local
// updates or deletes. Cleanup handles keys that no longer exist in the source.
func (s *ListStoreImpl) UpdateRawStore(snapshot RawStore, clone CloneFunc, clean CleanFunc) {
	if s == nil || snapshot == nil {
		return
	}
	watermark := snapshot.GetGeneration()
	dirty := snapshot.UpdatedSet()
	for item := s.Front(); item != nil && item.GetGeneration() > watermark; item = item.Next() {
		clone(item.key, item.Obj())
		dirty.Delete(item.key)
	}
	for key := range dirty {
		if obj := s.Get(key); obj != nil {
			clone(key, obj)
		}
	}
	snapshot.ResetUpdatedSet()
	snapshot.SetGeneration(s.GetGeneration())
	if clean != nil {
		clean()
	}
}
