package policycontroller

import (
	"context"
	"log/slog"
	"time"

	"mini-scheduler/godel-rescheduler/pkg/godel-rescheduler/cache"
	"mini-scheduler/godel-rescheduler/pkg/godel-rescheduler/framework/api"
	"mini-scheduler/godel-rescheduler/pkg/godel-rescheduler/policyconfig"

	"k8s.io/client-go/kubernetes"
)

type PolicyController struct {
	cache  *cache.ReschedulerCache
	handle api.ReschedulerFrameworkHandle
	policy *policyconfig.PolicyConfig
	client kubernetes.Interface
	dryRun bool
}

func New(c *cache.ReschedulerCache, h api.ReschedulerFrameworkHandle, p *policyconfig.PolicyConfig, client kubernetes.Interface, dryRun bool) *PolicyController {
	return &PolicyController{cache: c, handle: h, policy: p, client: client, dryRun: dryRun}
}

func (pc *PolicyController) Run(ctx context.Context, once bool) error {
	ticker := time.NewTicker(pc.policy.Period)
	defer ticker.Stop()
	for {
		m, err := pc.RunBatch(ctx)
		if err == nil && len(m) == 0 {
			slog.Info("no movement", "policy", pc.policy.Algorithm.Name())
		}
		if once || !pc.dryRun {
			return err
		}
		if err != nil {
			slog.Warn("rescheduling round failed", "err", err)
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-ticker.C:
		}
	}
}
