package binder

import (
	"cmp"
	"context"
	"log/slog"
	"maps"
	"slices"
	"time"

	"mini-scheduler/godel/pkg/communicator"
	"mini-scheduler/godel/pkg/framework/api"
	"mini-scheduler/godel/pkg/godel-scheduler/queue"
	podutil "mini-scheduler/godel/pkg/util/pod"

	v1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/component-helpers/scheduling/corev1/nodeaffinity"
)

type bindingUnit struct {
	key       string
	minMember int
	invalid   bool
	bound     []*v1.Pod
	tasks     []*v1.Pod
	inFlight  int
}

type bindingCycle struct {
	now       time.Time
	nodes     map[string]*v1.Node
	used      map[string]api.Resources
	cards     map[string]*api.CardSet
	saturated bool
}

func (a bindingAttempt) matches(pod *v1.Pod) bool {
	name, uid := communicator.Target(pod)
	return a.version == pod.ResourceVersion && a.node == name && a.nodeUID == uid &&
		a.card == pod.Annotations[podutil.EGPUCardAnnotation]
}

// finish returns false only if we know no write can have committed. A conflict
// on retry cannot rule out an earlier write that timed out after committing.
func (a *bindingAttempt) finish(err error, now time.Time) bool {
	a.pending = nil
	if err == nil {
		a.confirmed = true
		return true
	}
	if a.failures == 0 && !outcomeUnknown(err) {
		return false
	}
	a.failures++
	a.retryAt = now.Add(queue.RetryDelay(a.failures))
	return true
}

func (c *bindingCycle) charge(pod *v1.Pod, node string, gpu v1.ResourceName) {
	requests, _ := podutil.PodRequests(pod, gpu)
	c.used[node] = c.used[node].Add(requests)
	c.cards[node] = podutil.AccountCard(c.cards[node], pod, requests)
}

// CheckAndBindUnits constructs a fresh binding view, independent of the
// scheduler snapshot. Confirmed and uncertain API writes count exactly once.
func (b *Binder) CheckAndBindUnits(ctx context.Context, pods []*v1.Pod, nodes []*v1.Node, now time.Time) (bool, error) {
	cycle, units := b.snapshot(pods, nodes, now)
	retry := false
	live := make(map[types.UID]bindingAttempt, len(b.attempts))
	for _, pod := range pods {
		if len(units) == 0 || pod.Spec.SchedulerName != b.name || !podutil.Active(pod) || pod.DeletionTimestamp != nil {
			continue
		}
		unit := units[queue.GroupKey(pod)]
		if unit == nil {
			continue
		}
		assumed := communicator.Assumed(pod, b.name)
		attempt, exists := b.attempts[pod.UID]
		if assumed && exists && attempt.matches(pod) {
			if call := attempt.pending; call != nil {
				select {
				case err := <-call.reply:
					if !attempt.finish(err, now) {
						// The current snapshot predates the rejection. Never
						// resubmit from that snapshot, even if RejectPod failed.
						b.returnPod(ctx, pod)
						retry = true
						continue
					}
				default:
				}
			}
			live[pod.UID] = attempt
			cycle.charge(pod, attempt.node, b.gpu)
		}
		minMember, valid := queue.MinMember(pod)
		unit.invalid = unit.invalid || !valid || minMember != unit.minMember
		if pod.Spec.NodeName != "" || live[pod.UID].confirmed {
			unit.bound = append(unit.bound, pod)
		} else if assumed {
			unit.tasks = append(unit.tasks, pod)
			if live[pod.UID].pending != nil {
				unit.inFlight++
			}
		}
	}
	// Jobs no longer represented by the current assumption cannot mutate a
	// newer attempt. Cancellation also skips queued calls on superseded Pods.
	for uid, old := range b.attempts {
		if old.pending != nil && old.pending != live[uid].pending {
			old.pending.cancel()
		}
	}
	b.attempts = live
	b.recheckQueued(cycle)
	for key := range b.waitingSince {
		if units[key] == nil || len(units[key].tasks) == 0 {
			delete(b.waitingSince, key)
		}
	}

	for _, key := range slices.Sorted(maps.Keys(units)) {
		if err := ctx.Err(); err != nil {
			return false, err
		}
		if unit := units[key]; len(unit.tasks) > unit.inFlight {
			retry = b.CheckAndBindUnit(ctx, unit, cycle) || retry
			if cycle.saturated {
				// Continue on the next worker wake. The scheduler still sees
				// every deferred member as assumed, including its card.
				return true, ctx.Err()
			}
		}
	}
	return retry, ctx.Err()
}

// Recheck the queue after charging all occupants, including other gangs and
// reservations. Cancelling an HTTP request already on the wire creates an
// ambiguous outcome, so let a claimed request finish within its own deadline.
func (b *Binder) recheckQueued(cycle *bindingCycle) {
	for _, a := range b.attempts {
		call := a.pending
		if call == nil || call.claimed.Load() {
			continue
		}
		if cycle.nodes[a.node] == call.target && cycle.used[a.node].Fits(call.capacity) &&
			(a.card == "" || cycle.cards[a.node] != nil) {
			continue
		}
		if !b.checkConflicts(call.pod, cycle, map[string]api.Resources{}, map[string]*api.CardSet{}) &&
			call.claimed.CompareAndSwap(false, true) {
			call.cancel()
		}
	}
}

// CheckAndBindUnit validates the whole minimum before the first irreversible
// Binding. The API commits one Pod at a time, so successes survive peer failures.
func (b *Binder) CheckAndBindUnit(ctx context.Context, unit *bindingUnit, cycle *bindingCycle) bool {
	tree, err := unit.buildTree()
	if err != nil {
		slog.Debug("invalid binding hierarchy", "unit", unit.key, "err", err)
		unit.invalid = true
	}
	// Separate processes observe one AssumePod patch at a time. Even if the
	// root is satisfied, a partially received optional subtree needs time to
	// finish its handoff before any of its Pods can be committed.
	complete := len(unit.bound)+len(unit.tasks) >= unit.minMember
	if tree != nil {
		complete = len(tree.selectTasks(nil)) == len(unit.tasks)
	}
	if !unit.invalid && !complete {
		since, waiting := b.waitingSince[unit.key]
		if !waiting {
			b.waitingSince[unit.key] = cycle.now
			return true
		}
		if cycle.now.Sub(since) < 5*time.Second {
			return true
		}
		unit.invalid = true
	}
	delete(b.waitingSince, unit.key)
	if unit.invalid {
		b.reject(ctx, unit.tasks)
		return true
	}

	ready, rejected := b.validateTasks(unit, tree, cycle)
	b.reject(ctx, rejected)

	for i, pod := range ready {
		attempt, retrying := b.attempts[pod.UID]
		if attempt.pending != nil {
			continue
		}
		if ctx.Err() != nil || cycle.now.Before(attempt.retryAt) {
			return true
		}
		node, uid := communicator.Target(pod)
		if !retrying {
			attempt = bindingAttempt{node: node, nodeUID: uid, version: pod.ResourceVersion, card: pod.Annotations[podutil.EGPUCardAnnotation]}
		}
		if b.pool != nil {
			attempt.pending = b.pool.submit(pod, cycle.nodes[node], b.gpu)
			if attempt.pending == nil {
				cycle.saturated = true
				return true
			}
		} else if !attempt.finish(b.BindPhase(ctx, pod, node), cycle.now) {
			b.reject(ctx, ready[i:])
			return true
		}
		if !retrying {
			cycle.charge(pod, node, b.gpu)
		}
		b.attempts[pod.UID] = attempt
		if attempt.pending == nil && !attempt.confirmed {
			return true
		}
	}
	return len(rejected) > 0
}

func (b *Binder) validateTasks(unit *bindingUnit, tree *bindingTree, cycle *bindingCycle) (ready, rejected []*v1.Pod) {
	slices.SortFunc(unit.tasks, func(a, b *v1.Pod) int { return cmp.Compare(a.UID, b.UID) })
	if tree != nil {
		ready = tree.selectTasks(func(p *v1.Pod, reserved map[string]api.Resources, cards map[string]*api.CardSet) bool {
			return b.checkConflicts(p, cycle, reserved, cards)
		})
		if len(ready) != len(unit.tasks) {
			for _, p := range ready {
				delete(tree.tasks, string(p.UID))
			}
			for _, p := range unit.tasks {
				if tree.tasks[string(p.UID)] != nil {
					rejected = append(rejected, p)
				}
			}
		}
		return ready, rejected
	}

	reserved := make(map[string]api.Resources)
	cards := map[string]*api.CardSet{}
	for _, pod := range unit.tasks {
		if b.checkConflicts(pod, cycle, reserved, cards) {
			ready = append(ready, pod)
		} else {
			rejected = append(rejected, pod)
		}
	}
	if len(unit.bound)+len(ready) < unit.minMember {
		return nil, unit.tasks
	}
	return ready, rejected
}

func (b *Binder) checkConflicts(pod *v1.Pod, cycle *bindingCycle, reserved map[string]api.Resources, cards map[string]*api.CardSet) bool {
	name, uid := communicator.Target(pod)
	node := cycle.nodes[name]
	if node == nil || node.UID != uid || len(pod.Spec.SchedulingGates) > 0 || !podutil.ToleratesNode(pod, node) {
		return false
	}
	matches, err := nodeaffinity.GetRequiredNodeAffinity(pod).Match(node)
	if err != nil || !matches {
		return false
	}
	requests, list := podutil.PodRequests(pod, b.gpu)
	if podutil.UnsupportedPod(pod, list, b.gpu) != nil {
		return false
	}
	next := reserved[name]
	if attempt, retrying := b.attempts[pod.UID]; !retrying {
		next = next.Add(requests)
	} else if attempt.node != name {
		return false
	}
	capacity := podutil.ResourceValues(node.Status.Allocatable, b.gpu)
	if (requests.GPU > 0 && capacity.IsEGPU()) || !cycle.used[name].Add(next).Fits(capacity) {
		return false
	}
	id := pod.Annotations[podutil.EGPUCardAnnotation]
	if requests.IsEGPU() != (id != "") {
		return false
	}
	if requests.IsEGPU() {
		current, seen := cards[name]
		if !seen {
			current = cycle.cards[name]
		}
		if current == nil {
			return false
		}
		if _, retrying := b.attempts[pod.UID]; !retrying {
			updated, ok := current.WithUsage(id, requests)
			if !ok {
				return false
			}
			cards[name] = updated
		}
	}
	reserved[name] = next
	return true
}

func (b *Binder) reject(ctx context.Context, pods []*v1.Pod) {
	for _, pod := range pods {
		if _, uncertain := b.attempts[pod.UID]; uncertain {
			continue
		}
		b.returnPod(ctx, pod)
	}
}

func (b *Binder) returnPod(ctx context.Context, pod *v1.Pod) {
	slog.Debug("returning assumption to scheduler", "pod", pod.Namespace+"/"+pod.Name)
	if err := b.comm.RejectPod(ctx, pod); err != nil {
		slog.Warn("cannot reject assumption", "pod", pod.Namespace+"/"+pod.Name, "err", err)
	}
}
