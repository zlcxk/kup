package health

import (
	"context"
	"strings"
	"testing"

	"k8s-upgrade/internal/cluster"
	"k8s-upgrade/internal/config"
	"k8s-upgrade/internal/fake"
	"k8s-upgrade/internal/version"
)

func recoveryEngine(pods []cluster.Pod) *Engine {
	host := fake.NewHost("cp-1", "10.0.0.11", "first-control-plane", "1.33.13")
	env := fake.NewEnv(host)
	env.PodsByNS["monitoring"] = pods
	cfg := &config.Config{}
	cfg.Exec.HealthNamespaces = []string{"monitoring"}
	return New(env.Cluster(), cfg, version.MustParse("1.34.13"), nil)
}

func TestWorkloadRecoveryIgnoresTerminatingOldPodWithReadyReplacement(t *testing.T) {
	engine := recoveryEngine([]cluster.Pod{
		{Name: "api-old", Phase: "Running", Deleting: true, Ready: false},
		{Name: "api-new", Phase: "Running", Ready: true},
	})
	results := engine.WorkloadRecoveryChecks(context.Background())
	if len(results) != 1 || results[0].Status != PASS || results[0].Blocking() {
		t.Fatalf("ready replacement should satisfy workload recovery: %+v", results)
	}
}

func TestWorkloadRecoveryBlocksWhenOnlyPodsAreTerminating(t *testing.T) {
	engine := recoveryEngine([]cluster.Pod{
		{Name: "api-old", Phase: "Running", Deleting: true, Ready: false},
	})
	results := engine.WorkloadRecoveryChecks(context.Background())
	if len(results) != 1 || results[0].Status != FAIL || !results[0].Blocking() ||
		!strings.Contains(results[0].Detail, "no active replacement") {
		t.Fatalf("namespace without active replacement must block: %+v", results)
	}
}

func TestWorkloadRecoveryBlocksPendingReplacement(t *testing.T) {
	engine := recoveryEngine([]cluster.Pod{
		{Name: "api-old", Phase: "Running", Deleting: true, Ready: false},
		{Name: "api-new", Phase: "Pending", Ready: false},
	})
	results := engine.WorkloadRecoveryChecks(context.Background())
	if len(results) != 1 || results[0].Status != FAIL || !results[0].Blocking() {
		t.Fatalf("pending replacement must block next node: %+v", results)
	}
}
