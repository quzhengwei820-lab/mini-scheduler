package options

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/spf13/pflag"
	"k8s.io/client-go/rest"
)

func parseOptions(t *testing.T, args ...string) *Options {
	t.Helper()
	opts := NewOptions()
	flags := pflag.NewFlagSet("godel-aio", pflag.ContinueOnError)
	opts.AddFlags(flags, "godel-aio")
	if err := flags.Parse(args); err != nil {
		t.Fatal(err)
	}
	return opts
}

func TestAPILimits(t *testing.T) {
	// Construct a real client without ever making an API call.
	path := filepath.Join(t.TempDir(), "config")
	err := os.WriteFile(path, []byte(`apiVersion: v1
kind: Config
clusters:
- name: local
  cluster:
    server: https://127.0.0.1:6443
contexts:
- name: local
  context:
    cluster: local
current-context: local
`), 0600)
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		name  string
		flags []string
		qps   float32
		burst int
	}{
		{"default", nil, rest.DefaultQPS, rest.DefaultBurst},
		{"custom", []string{"--kube-api-qps=0.25", "--kube-api-burst=3"}, 0.25, 3},
	} {
		t.Run(tc.name, func(t *testing.T) {
			o := parseOptions(t, tc.flags...)
			o.Kubeconfig = path
			c, err := o.Config()
			if err != nil {
				t.Fatal(err)
			}
			limiter := c.Client.CoreV1().RESTClient().GetRateLimiter()
			if got := limiter.QPS(); got != tc.qps {
				t.Fatalf("QPS=%v, want %v", got, tc.qps)
			}
			for range tc.burst {
				if !limiter.TryAccept() {
					t.Fatalf("fewer than %d initial requests admitted", tc.burst)
				}
			}
			if limiter.TryAccept() {
				t.Fatalf("expected burst %d", tc.burst)
			}
		})
	}
}

func TestRejectInvalidAPILimits(t *testing.T) {
	for _, args := range [][]string{
		{"--kube-api-qps=100"},
		{"--kube-api-burst=200"},
		{"--kube-api-qps=0", "--kube-api-burst=0"},
		{"--kube-api-qps=-1", "--kube-api-burst=5"},
		{"--kube-api-qps=10", "--kube-api-burst=-1"},
		{"--kube-api-qps=NaN", "--kube-api-burst=5"},
		{"--kube-api-qps=Inf", "--kube-api-burst=5"},
	} {
		opts := parseOptions(t, args...)
		opts.Demo = true
		if _, err := opts.Config(); err == nil {
			t.Errorf("accepted invalid limits %v", args)
		}
	}
}
func TestConcurrencySettings(t *testing.T) {
	opts := parseOptions(t, "--demo", "--bind-workers=4", "--node-parallelism=1")
	c, err := opts.Config()
	if err != nil || c.BindWorkers != 4 || c.NodeParallelism != 1 {
		t.Fatal(c, err)
	}
	for _, flag := range []string{"--bind-workers=0", "--bind-workers=129", "--node-parallelism=-1", "--node-parallelism=129"} {
		if _, err := parseOptions(t, "--demo", flag).Config(); err == nil {
			t.Errorf("accepted %s", flag)
		}
	}
}
