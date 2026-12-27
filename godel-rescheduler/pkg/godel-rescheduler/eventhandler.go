package rescheduler

import (
	"mini-scheduler/godel-rescheduler/pkg/godel-rescheduler/cache"

	"k8s.io/client-go/informers"
	kcache "k8s.io/client-go/tools/cache"
)

// Wait for handlers as well as informer stores. HasSynced on a store alone
// doesn't mean the cache received every object in the initial list.
// https://pkg.go.dev/k8s.io/client-go@v0.35.4/tools/cache#ResourceEventHandlerRegistration
func addAllEventHandlers(f informers.SharedInformerFactory, c *cache.ReschedulerCache) ([]kcache.InformerSynced, error) {
	core := f.Core().V1()
	var synced []kcache.InformerSynced
	handler := kcache.ResourceEventHandlerFuncs{
		AddFunc: c.Upsert, UpdateFunc: func(_, obj any) { c.Upsert(obj) },
		DeleteFunc: func(obj any) {
			if tombstone, ok := obj.(kcache.DeletedFinalStateUnknown); ok {
				obj = tombstone.Obj
			}
			c.Delete(obj)
		},
	}
	for _, informer := range []kcache.SharedIndexInformer{core.Nodes().Informer(), core.Pods().Informer()} {
		reg, err := informer.AddEventHandler(handler)
		if err != nil {
			return nil, err
		}
		synced = append(synced, reg.HasSynced)
	}
	return synced, nil
}
