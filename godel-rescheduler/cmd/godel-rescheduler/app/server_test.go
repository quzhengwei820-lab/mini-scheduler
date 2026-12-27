package app

import (
	"context"
	"testing"
	"time"
)

func TestCommand(t *testing.T) {
	for _, tt := range []struct {
		flags   []string
		wantErr bool
	}{
		{[]string{"--demo"}, false},
		{[]string{"--demo", "--eviction-workers=128"}, false},
		{[]string{"--demo", "--eviction-workers=0"}, true},
		{[]string{"--demo", "--eviction-workers=129"}, true},
		{[]string{"--demo", "--node-parallelism=4"}, false},
		{[]string{"--demo", "--node-parallelism=-1"}, true},
		{[]string{"--demo", "--node-parallelism=129"}, true},
		{[]string{"--demo", "--diagnostics-address=0.0.0.0:6060"}, true},
		{[]string{"--demo", "--policy=TopologyBinPacking", "--topology-key=example.org/rack", "--gang-cards=8", "--gang-pod-cards=4"}, false},
		{[]string{"--demo", "--policy=EGPUBinPacking"}, false},
		{[]string{"--demo", "--policy=GPUBinPacking", "--gpu-resource=example.org/gpu"}, false},
		{[]string{"--demo", "--policy=Unknown"}, true},
		{[]string{"--demo", "--policy=TopologyBinPacking", "--topology-key="}, true},
		{[]string{"--demo", "--policy=TopologyBinPacking", "--gang-cards=7", "--gang-pod-cards=4"}, true},
		{[]string{"--demo", "--policy=GPUBinPacking", "--gang-cards=8"}, true},
		{[]string{"--demo", "--max-movements=0"}, true},
		{[]string{"--demo", "--dry-run=false"}, true},
		{[]string{"--demo", "--period=0s"}, true},
		{[]string{"--demo", "--threshold=101"}, true},
		{[]string{"--once", "--dry-run=false"}, true},
		{[]string{"--namespace=work", "--dry-run=false"}, true},
	} {
		ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
		cmd := NewGodelReschedulerCmd()
		cmd.SetArgs(tt.flags)
		err := cmd.ExecuteContext(ctx)
		cancel()
		if (err != nil) != tt.wantErr {
			t.Errorf("flags %v: got %v, wantErr=%v", tt.flags, err, tt.wantErr)
		}
	}
}
