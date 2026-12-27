package generationstore_test

import (
	"slices"
	"testing"

	"mini-scheduler/godel/pkg/util/generationstore"
)

type record struct {
	gen   int64
	value string
}

func (r *record) GetGeneration() int64    { return r.gen }
func (r *record) SetGeneration(gen int64) { r.gen = gen }

func TestListStoreSyncsEachSnapshotAndRestoresLocalEdits(t *testing.T) {
	cache := generationstore.NewListStoreWithGeneration(10)
	first, second := generationstore.NewRawStore(), generationstore.NewRawStore()
	sync := func(snapshot generationstore.RawStore) []string {
		var cloned []string
		cache.UpdateRawStore(snapshot, func(key string, object generationstore.StoredObj) {
			clone := *object.(*record)
			snapshot.Set(key, &clone)
			cloned = append(cloned, key)
		}, generationstore.DefaultCleanFunc(cache, snapshot))
		return cloned
	}

	cache.Set("a", &record{value: "a1"})
	cache.Set("b", &record{value: "b1"})
	if keys := sync(first); !slices.Equal(keys, []string{"b", "a"}) || first.GetGeneration() != 12 {
		t.Fatalf("first sync: keys=%v watermark=%d", keys, first.GetGeneration())
	}
	if keys := sync(second); len(keys) != 2 {
		t.Fatalf("second snapshot missed initial keys: %v", keys)
	}
	first.Set("a", &record{value: "local"})
	first.Delete("b")
	first.Set("local-only", &record{value: "local"})
	if !first.UpdatedSet().HasAll("a", "b", "local-only") {
		t.Fatal("Set/Delete did not track local edits")
	}
	cache.Set("a", &record{value: "a2"})
	cache.Set("a", &record{value: "a3"})
	if keys := sync(first); !slices.Equal(keys, []string{"a", "b"}) {
		t.Fatalf("expected one delta clone and one restored local deletion: %v", keys)
	}
	if first.Get("a").(*record).value != "a3" || first.Get("b") == nil || first.Get("local-only") != nil {
		t.Fatalf("local edits leaked through sync: %v", first)
	}
	if keys := sync(second); !slices.Equal(keys, []string{"a"}) {
		t.Fatalf("second snapshot did not advance independently: %v", keys)
	}
	if first.Get("a") == cache.Get("a") || first.Get("a") == second.Get("a") {
		t.Fatal("clone callback should isolate each snapshot")
	}
	if keys := sync(first); len(keys) != 0 {
		t.Fatalf("no-op sync copied keys: %v", keys)
	}
}

func TestStoreTraversalAndDelete(t *testing.T) {
	cache := generationstore.NewListStore()
	cache.Set("a", &record{value: "x"})
	cache.Set("b", &record{value: "y"})
	cache.Set("a", &record{value: "z"})
	head := cache.Front()
	if head.Obj() != cache.Get("a") || head.GetGeneration() != 3 || head.Next().Obj() != cache.Get("b") {
		t.Fatal("updates must move the object to the front")
	}

	for _, store := range []generationstore.Store{cache, generationstore.NewRawStore()} {
		if store.Len() == 0 {
			store.Set("a", &record{value: "x"})
			store.Set("b", &record{value: "y"})
		}
		seen := make(map[string]bool)
		store.Range(func(key string, _ generationstore.StoredObj) { seen[key] = true })
		if len(seen) != 2 || len(store.Keys()) != 2 || !store.ConditionRange(func(string, generationstore.StoredObj) bool { return false }) {
			t.Fatal("expected both items and an early-stop signal")
		}
		store.Delete("a")
		if store.Get("a") != nil || store.Len() != 1 || store.ConditionRange(func(string, generationstore.StoredObj) bool { return true }) {
			t.Fatal("expected one remaining item and no early stop")
		}
	}
	if cache.Front().Obj() != cache.Get("b") || cache.GetGeneration() != 3 {
		t.Fatal("ListStore Delete must unlink the head and preserve the generation")
	}
}

func TestDefaultCleanRemovesStaleKeysAtSameLength(t *testing.T) {
	cache, snapshot := generationstore.NewListStore(), generationstore.NewRawStore()
	cache.Set("live", &record{})
	snapshot.Set("stale", &record{})
	generationstore.DefaultCleanFunc(cache, snapshot)()
	if snapshot.Get("stale") != nil {
		t.Fatal("equal lengths can hide stale keys")
	}
}
