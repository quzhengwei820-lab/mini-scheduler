package policycontroller

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"
	"testing/synctest"

	"mini-scheduler/godel-rescheduler/pkg/godel-rescheduler/apis/config"
	"mini-scheduler/godel-rescheduler/pkg/godel-rescheduler/framework/api"
	"mini-scheduler/godel-rescheduler/pkg/godel-rescheduler/framework/plugins/balancesche"
	"mini-scheduler/godel-rescheduler/pkg/godel-rescheduler/policyconfig"

	appsv1 "k8s.io/api/apps/v1"
	v1 "k8s.io/api/core/v1"
	policyv1 "k8s.io/api/policy/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/kubernetes"
	apps "k8s.io/client-go/kubernetes/typed/apps/v1"
	core "k8s.io/client-go/kubernetes/typed/core/v1"
)

// client-go's fake client serializes reactors. Block each typed call on its
// own channel instead, so tests can choose the order in which requests finish.
type request struct {
	name  string
	reply chan error
}

type blockedClient struct {
	kubernetes.Interface
	calls  chan request
	done   chan error
	cancel context.CancelFunc
}

func (c *blockedClient) block(ctx context.Context, name string) error {
	q := request{name, make(chan error, 1)}
	c.calls <- q
	select {
	case <-ctx.Done():
		return ctx.Err()
	case err := <-q.reply:
		return err
	}
}

type sets struct {
	apps.AppsV1Interface
	apps.ReplicaSetInterface
	c *blockedClient
}

func (c *blockedClient) AppsV1() apps.AppsV1Interface       { return &sets{c: c} }
func (s *sets) ReplicaSets(string) apps.ReplicaSetInterface { return s }
func (s *sets) Get(ctx context.Context, name string, _ metav1.GetOptions) (*appsv1.ReplicaSet, error) {
	err := s.c.block(ctx, "get-"+name)
	return &appsv1.ReplicaSet{ObjectMeta: metav1.ObjectMeta{Name: name, UID: types.UID(name)}, Status: appsv1.ReplicaSetStatus{AvailableReplicas: 8}}, err
}

type pods struct {
	core.CoreV1Interface
	core.PodInterface
	c *blockedClient
}

func (c *blockedClient) CoreV1() core.CoreV1Interface { return &pods{c: c} }
func (p *pods) Pods(string) core.PodInterface         { return p }
func (p *pods) EvictV1(ctx context.Context, e *policyv1.Eviction) error {
	if e.Namespace != "ns" || *e.DeleteOptions.Preconditions.UID != types.UID(e.Name) || *e.DeleteOptions.Preconditions.ResourceVersion != "1" {
		return fmt.Errorf("lost eviction preconditions on %s", e.Name)
	}
	return p.c.block(ctx, e.Name)
}

func startBatch(t *testing.T, workers int, dryRun bool, owners ...string) *blockedClient {
	ctx, cancel := context.WithCancel(t.Context())
	t.Cleanup(cancel)
	c := &blockedClient{calls: make(chan request, 20), done: make(chan error, 1), cancel: cancel}
	pc := New(nil, nil, &policyconfig.PolicyConfig{Algorithm: &balancesche.LoadBalance{}, EvictionWorkers: workers}, c, dryRun)
	var moves []api.PodMovement
	controller := true
	for i, owner := range owners {
		name := fmt.Sprintf("p%d", i)
		p := &v1.Pod{ObjectMeta: metav1.ObjectMeta{
			Namespace: "ns", Name: name, UID: types.UID(name), ResourceVersion: "1",
			OwnerReferences: []metav1.OwnerReference{{APIVersion: "apps/v1", Kind: "ReplicaSet", Name: owner, UID: types.UID(owner), Controller: &controller}},
		}}
		moves = append(moves, api.PodMovement{Pod: p})
	}
	go func() { c.done <- pc.makeMovements(ctx, moves) }()
	return c
}

// Once all requests are blocked, exactly the specified calls must be in flight.
func (c *blockedClient) next(t *testing.T, names ...string) map[string]chan error {
	t.Helper()
	synctest.Wait()
	if len(c.calls) != len(names) || len(c.done) != 0 {
		t.Fatalf("expected %v, got %d new calls and %d results", names, len(c.calls), len(c.done))
	}
	replies := map[string]chan error{}
	for range names {
		q := <-c.calls
		replies[q.name] = q.reply
	}
	for _, name := range names {
		if replies[name] == nil {
			t.Fatalf("missing %s in %v", name, replies)
		}
	}
	return replies
}

func (c *blockedClient) result(t *testing.T) error {
	t.Helper()
	synctest.Wait()
	if len(c.calls) != 0 || len(c.done) != 1 {
		t.Fatalf("expected completion, got %d more calls and %d results", len(c.calls), len(c.done))
	}
	return <-c.done
}

func TestParallelEvictionBatches(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := startBatch(t, 2, false, "a", "a", "b", "c", "d")
		first := c.next(t, "get-a", "get-b")
		first["get-b"] <- nil
		c.next(t)
		first["get-a"] <- nil
		checks := c.next(t, "get-c", "get-d")
		checks["get-c"] <- nil
		c.next(t)
		checks["get-d"] <- nil
		// p0 and p1 have the same owner and cannot overlap.
		c.next(t, "p0")["p0"] <- nil
		batch := c.next(t, "p1", "p2")
		batch["p2"] <- nil
		c.next(t)
		batch["p1"] <- nil
		last := c.next(t, "p3", "p4")
		last["p3"] <- nil
		last["p4"] <- nil
		if err := c.result(t); err != nil {
			t.Fatal(err)
		}
	})
}

func TestParallelFailureOrderAndStop(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := startBatch(t, 3, false, "a", "b", "c", "a")
		for _, reply := range c.next(t, "get-a", "get-b", "get-c") {
			reply <- nil
		}
		batch := c.next(t, "p0", "p1", "p2")
		late := errors.New("refused")
		batch["p2"] <- late
		c.next(t)
		batch["p1"] <- nil
		batch["p0"] <- apierrors.NewTooManyRequests("PDB", 0)
		err := c.result(t)
		if !apierrors.IsTooManyRequests(err) || !errors.Is(err, late) {
			t.Fatalf("lost errors: %v", err)
		}
		msg := err.Error()
		if !strings.Contains(msg, "1 accepted eviction") || strings.Index(msg, "ns/p0") < 0 || strings.Index(msg, "ns/p2") <= strings.Index(msg, "ns/p0") {
			t.Fatalf("incorrect failure order or accepted count: %s", msg)
		}
	})
}

func TestPreflightRefusalAndCancellation(t *testing.T) {
	for _, stage := range []string{"preflight failure", "cancel preflight", "cancel evictions"} {
		t.Run(stage, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				c := startBatch(t, 2, false, "a", "b", "a")
				checks := c.next(t, "get-a", "get-b")
				want := context.Canceled
				switch stage {
				case "preflight failure":
					want = errors.New("denied")
					checks["get-b"] <- want
					c.next(t)
					checks["get-a"] <- nil
				case "cancel preflight":
					c.cancel()
				case "cancel evictions":
					checks["get-a"] <- nil
					checks["get-b"] <- nil
					c.next(t, "p0", "p1")
					c.cancel()
				}
				if err := c.result(t); !errors.Is(err, want) {
					t.Fatalf("got %v, want %v", err, want)
				}
			})
		})
	}
}

func TestDryRunAndSerialDefault(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		if err := startBatch(t, 8, true, "a", "b").result(t); err != nil {
			t.Fatal(err)
		}
		workers := config.Default().Policy.EvictionWorkers
		c := startBatch(t, workers, false, "a", "b")
		c.next(t, "get-a")["get-a"] <- nil
		c.next(t, "get-b")["get-b"] <- nil
		c.next(t, "p0")["p0"] <- apierrors.NewTooManyRequests("PDB", 0)
		if err := c.result(t); !apierrors.IsTooManyRequests(err) {
			t.Fatal(err)
		}
	})
}
