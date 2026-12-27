package queue

import (
	"log/slog"
	"reflect"
	"sort"
	"time"
)

type queueState string

const (
	queueReady           queueState = "ready"
	queueWaiting         queueState = "waiting"
	queueBackoff         queueState = "backoff"
	queueUnschedulable   queueState = "unschedulable"
	unschedulableTimeout            = 60 * time.Second
)

type queuedUnit struct {
	group    *Unit
	state    queueState
	queuedAt time.Time
	priority int32
	attempts int
	retryAt  time.Time
	failedAt time.Time
}

// SchedulingQueue persists scheduling-unit state across informer reconciles.
// A single scheduler worker owns it. Informer callbacks only signal changes.
// Ready units are sorted on demand, keeping this small scheduler heap-free.
type SchedulingQueue struct{ units map[string]*queuedUnit }

func NewSchedulingQueue() *SchedulingQueue {
	return &SchedulingQueue{units: make(map[string]*queuedUnit)}
}

func groupWaiting(g *Unit) bool {
	if g.invalid || g.unresolved {
		return true
	}
	if g.Tree == nil {
		return len(g.Pending)+g.Bound < g.MinMember
	}
	selected := make(map[string]bool, len(g.Pending))
	for uid := range g.Pending {
		selected[uid] = true
	}
	return !g.Tree.Satisfied(selected)
}

// Sync updates membership without discarding failure history or backoff.
func (q *SchedulingQueue) Sync(groups []*Unit, now time.Time) {
	seen := make(map[string]bool, len(groups))
	for _, g := range groups {
		seen[g.Key] = true
		q.syncUnit(g, now, false)
	}
	for key := range q.units {
		if !seen[key] {
			delete(q.units, key)
		}
	}
}

// SyncChanged rebuilds only affected root groups. A group with no eligible
// pending members disappears, without disturbing any unrelated backoff.
func (q *SchedulingQueue) SyncChanged(dirty map[string]bool, groups []*Unit, now time.Time) {
	for _, g := range groups {
		q.syncUnit(g, now, true)
		delete(dirty, g.Key)
	}
	for key := range dirty {
		delete(q.units, key)
	}
}

func (q *SchedulingQueue) syncUnit(g *Unit, now time.Time, dirty bool) {
	u := q.units[g.Key]
	if u == nil || !sharesPendingPod(u.group, g) {
		u = &queuedUnit{queuedAt: g.created, state: queueReady}
		if u.queuedAt.IsZero() {
			u.queuedAt = now
		}
		q.units[g.Key] = u
	}
	changed := dirty || !reflect.DeepEqual(u.group, g)
	u.priority, _ = PreemptorPriority(g)
	u.group = g
	if groupWaiting(g) {
		u.state = queueWaiting
		slog.Debug("group waiting", "group", g.Key, "pending", len(g.Pending), "bound", g.Bound, "minMember", g.MinMember, "unresolved", g.unresolved, "invalid", g.invalid)
	} else if changed || u.state == queueWaiting {
		q.activateUnit(u, now)
	}
}

// A recreated Pod with the same namespace/name is a new scheduling unit.
func sharesPendingPod(a, b *Unit) bool {
	if a == nil {
		return false
	}
	for uid := range a.Pending {
		if _, ok := b.Pending[uid]; ok {
			return true
		}
	}
	return false
}

func (q *SchedulingQueue) activateUnit(u *queuedUnit, now time.Time) {
	if groupWaiting(u.group) {
		u.state = queueWaiting
		return
	}
	if now.Before(u.retryAt) {
		u.state = queueBackoff
	} else {
		u.state = queueReady
	}
}

// Activate is called by the worker after an informer event, never by callbacks.
// An event makes parked work eligible again but cannot bypass its backoff.
func (q *SchedulingQueue) Activate(now time.Time) {
	for _, u := range q.units {
		if u.state == queueUnschedulable {
			q.activateUnit(u, now)
		}
	}
}

func unitDue(u *queuedUnit, now time.Time) bool {
	switch u.state {
	case queueReady:
		return true
	case queueBackoff:
		return !now.Before(u.retryAt)
	case queueUnschedulable:
		return !now.Before(u.failedAt.Add(unschedulableTimeout))
	default:
		return false
	}
}

func (q *SchedulingQueue) Due(now time.Time) bool {
	for _, u := range q.units {
		if unitDue(u, now) {
			return true
		}
	}
	return false
}

// Ready takes a batch snapshot: a failure cannot retry in the same pass.
// Higher unit priority wins, then the oldest member creation time (arrival time
// when unset), then the stable unit key. Existing units retain their timestamp.
func (q *SchedulingQueue) Ready(now time.Time) []*Unit {
	var units []*queuedUnit
	for _, u := range q.units {
		if unitDue(u, now) {
			u.state = queueReady
			units = append(units, u)
		}
	}
	sort.Slice(units, func(i, j int) bool {
		a, b := units[i], units[j]
		ap, bp := a.priority, b.priority
		if ap != bp {
			return ap > bp
		}
		if !a.queuedAt.Equal(b.queuedAt) {
			return a.queuedAt.Before(b.queuedAt)
		}
		return a.group.Key < b.group.Key
	})
	groups := make([]*Unit, 0, len(units))
	for _, u := range units {
		groups = append(groups, u.group)
	}
	return groups
}

// Fail applies backoff. A transient failure retries after the delay, while
// an unschedulable unit additionally needs an event or the parking timeout.
func (q *SchedulingQueue) Fail(key string, now time.Time, transient bool) {
	u := q.units[key]
	u.attempts++
	u.failedAt, u.retryAt = now, now.Add(RetryDelay(u.attempts))
	u.state = queueUnschedulable
	if transient {
		u.state = queueBackoff
	}
}

func RetryDelay(attempts int) time.Duration {
	delay := time.Second
	for i := 1; i < attempts && delay < 10*time.Second; i++ {
		delay = min(2*delay, 10*time.Second)
	}
	return delay
}

func (q *SchedulingQueue) Done(key string) { delete(q.units, key) }
