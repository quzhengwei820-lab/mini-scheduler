package scheduler

import (
	"context"

	"mini-scheduler/godel/pkg/common"
	"mini-scheduler/godel/pkg/framework/api"
	"mini-scheduler/godel/pkg/metrics"
	podutil "mini-scheduler/godel/pkg/util/pod"

	v1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/types"
)

// All live occupants (also terminating or foreign Pods) and outstanding
// assumptions count once. Rebuild device placement from the node's original
// inventory on any change to its consumers, including a failed reservation.
func (d *ScheduleDataSet) updateCacheAndQueue(ctx context.Context, view common.Snapshot) (map[string]*v1.Node, bool, error) {
	defer metrics.Track("cache_queue")()
	dirty := d.syncPods(view.Pods, view.Now)
	x := d.observed
	var retry bool
	if len(d.evictions) > 0 {
		seen := make(map[types.UID]*v1.Pod, len(d.evictions))
		for uid := range d.evictions {
			if item := x.byUID[uid]; item != nil {
				seen[uid] = item.pod
			}
		}
		retry = d.reconcileEvictions(ctx, seen)
	}
	ready := make(map[string]*v1.Node, len(view.Nodes))
	released := false
	for _, n := range view.Nodes {
		if !podutil.NodeReady(n) {
			continue
		}
		ready[n.Name] = n
		old := d.nodes[n.Name]
		current := old
		if x.nodes[n.Name] != n || dirty[n.Name] || old.Name == "" {
			current = api.Node{Name: n.Name, TopologyDomain: n.Labels[d.topologyKey], Cards: podutil.Cards(n), Capacity: podutil.ResourceValues(n.Status.Allocatable, d.gpu)}
			for _, consumer := range x.consumers[n.Name] {
				current.ObservedUsage = current.ObservedUsage.Add(consumer.request)
				current.Cards = podutil.AccountCard(current.Cards, consumer.pod, consumer.request)
			}
			if !current.Capacity.Fits(old.Capacity) || !old.ObservedUsage.Fits(current.ObservedUsage) || (old.Cards != nil || current.Cards != nil) && !current.Equal(old) {
				released = true
			}
			d.nodes[n.Name] = current
		}
		// Always reconcile local AssumePod writes, including a rejection that
		// arrived before this owner ever saw the intermediate assumption.
		if err := d.engine.UpsertNode(current); err != nil {
			// Pod deltas were consumed already. Force a full node refresh
			// on retry, including any nodes skipped after this error.
			clear(x.nodes)
			return nil, true, err
		}
	}
	x.nodes = ready
	for name := range d.nodes {
		if ready[name] == nil {
			delete(d.nodes, name)
			d.engine.DeleteNode(name)
			released = true
		}
	}
	if released {
		d.queue.Activate(view.Now)
	}
	return ready, retry, nil
}
