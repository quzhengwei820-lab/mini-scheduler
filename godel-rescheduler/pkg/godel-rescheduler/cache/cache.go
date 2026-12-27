package cache

import (
	"maps"
	"runtime"
	"sync"

	framework "mini-scheduler/godel/pkg/framework/api"
	frameworkruntime "mini-scheduler/godel/pkg/godel-scheduler/framework/runtime"
	"mini-scheduler/godel/pkg/metrics"
	podutil "mini-scheduler/godel/pkg/util/pod"

	v1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/types"
)

// ReschedulerCache owns the indexes and the last observed usage, never the
// informer objects. An event invalidates at most two nodes, including when
// a Pod is replaced under the same namespace/name.
type ReschedulerCache struct {
	mu       sync.Mutex
	workers  int
	nodes    map[string]*v1.Node
	pods     map[types.NamespacedName]*v1.Pod
	byNode   map[string]map[types.NamespacedName]member
	dirty    map[string]bool
	infos    map[string]framework.NodeInfo
	requests map[types.UID]framework.Resources
	gpu      v1.ResourceName
}

type member struct {
	pod     *v1.Pod
	request framework.Resources
}

func New(gpu v1.ResourceName) *ReschedulerCache {
	return NewWithParallelism(gpu, 0)
}

func NewWithParallelism(gpu v1.ResourceName, workers int) *ReschedulerCache {
	return &ReschedulerCache{
		workers: workers,
		gpu:     gpu, nodes: make(map[string]*v1.Node), pods: make(map[types.NamespacedName]*v1.Pod),
		byNode: make(map[string]map[types.NamespacedName]member), dirty: make(map[string]bool),
		infos: make(map[string]framework.NodeInfo), requests: make(map[types.UID]framework.Resources),
	}
}

func (c *ReschedulerCache) Upsert(obj any) {
	c.mu.Lock()
	defer c.mu.Unlock()
	switch o := obj.(type) {
	case *v1.Node:
		if c.nodes[o.Name] != o {
			c.nodes[o.Name] = o
			c.dirty[o.Name] = true
		}
	case *v1.Pod:
		key := types.NamespacedName{Namespace: o.Namespace, Name: o.Name}
		if previous := c.pods[key]; previous != nil {
			if previous == o {
				return
			}
			c.removePod(key, previous)
		}
		node := o.Spec.NodeName
		if node == "" || !podutil.Active(o) {
			return
		}
		r, _ := podutil.PodRequests(o, c.gpu)
		if c.byNode[node] == nil {
			c.byNode[node] = make(map[types.NamespacedName]member)
		}
		c.pods[key] = o
		c.byNode[node][key] = member{o, r}
		c.dirty[node] = true
	}
}

func (c *ReschedulerCache) removePod(key types.NamespacedName, p *v1.Pod) {
	name := p.Spec.NodeName
	delete(c.pods, key)
	delete(c.requests, p.UID)
	delete(c.byNode[name], key)
	if len(c.byNode[name]) == 0 {
		delete(c.byNode, name)
	}
	c.dirty[name] = true
}

func (c *ReschedulerCache) Delete(obj any) {
	c.mu.Lock()
	defer c.mu.Unlock()
	switch o := obj.(type) {
	case *v1.Node:
		if n := c.nodes[o.Name]; n != nil && n.UID == o.UID {
			delete(c.nodes, o.Name)
			c.dirty[o.Name] = true
		}
	case *v1.Pod:
		key := types.NamespacedName{Namespace: o.Namespace, Name: o.Name}
		if p := c.pods[key]; p != nil && p.UID == o.UID {
			c.removePod(key, p)
		}
	}
}

// Replaying a dirty node's members from the immutable inventory is necessary:
// removal of a Pod with an unknown card may make that node usable again.
func (c *ReschedulerCache) rebuild(name string) framework.NodeInfo {
	n := c.nodes[name]
	if n == nil || !podutil.NodeReady(n) {
		return framework.NodeInfo{}
	}
	info := framework.NodeInfo{Node: framework.Node{Name: name, Cards: podutil.Cards(n), Capacity: podutil.ResourceValues(n.Status.Allocatable, c.gpu)}}
	for _, m := range c.byNode[name] {
		info.Used = info.Used.Add(m.request)
		info.Node.Cards = podutil.AccountCard(info.Node.Cards, m.pod, m.request)
	}
	info.Node.ObservedUsage = info.Used
	return info
}

func (c *ReschedulerCache) publish(name string, info framework.NodeInfo) {
	if info.Node.Name == "" {
		delete(c.infos, name)
		for _, m := range c.byNode[name] {
			delete(c.requests, m.pod.UID)
		}
		return
	}
	c.infos[name] = info
	for _, m := range c.byNode[name] {
		c.requests[m.pod.UID] = m.request
	}
}

// On initial sync and large bursts, parallelize only independent reads. One
// owner publishes all results under the same lock, before admitting new events.
func (c *ReschedulerCache) refresh() {
	workers := min(c.workers, len(c.dirty))
	if c.workers == 0 {
		workers = min(4, runtime.GOMAXPROCS(0), len(c.dirty)/32)
	}
	if workers < 2 {
		for name := range c.dirty {
			c.publish(name, c.rebuild(name))
		}
	} else {
		names := make([]string, 0, len(c.dirty))
		for name := range c.dirty {
			names = append(names, name)
		}
		infos := make([]framework.NodeInfo, len(names))
		frameworkruntime.ForChunks(len(names), workers, func(_ int, start, end int) {
			for i := start; i < end; i++ {
				infos[i] = c.rebuild(names[i])
			}
		})
		for i, name := range names {
			c.publish(name, infos[i])
		}
	}
	clear(c.dirty)
}

func (c *ReschedulerCache) UpdateSnapshot() *ReschedulingSnapshot {
	defer metrics.Track("snapshot")()
	c.mu.Lock()
	defer c.mu.Unlock()
	c.refresh()
	return &ReschedulingSnapshot{
		Nodes: maps.Clone(c.nodes), Pods: maps.Clone(c.pods), Infos: maps.Clone(c.infos), Requests: maps.Clone(c.requests),
	}
}
