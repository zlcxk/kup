package health

import (
	"context"
	"testing"

	"k8s-upgrade/internal/cluster"
	"k8s-upgrade/internal/config"
	"k8s-upgrade/internal/fake"
	"k8s-upgrade/internal/version"
)

func TestCNIChecksUseCalicoWhenInstalled(t *testing.T) {
	host := fake.NewHost("cp-1", "10.0.0.1", "control-plane", "1.33.13")
	env := fake.NewEnv(host)
	env.Cilium = false
	env.Calico = true

	engine := New(env.Cluster(), &config.Config{}, version.MustParse("1.34.0"), nil)
	results := engine.CNIChecks(context.Background())

	statuses := make(map[string]Status, len(results))
	for _, result := range results {
		statuses[result.ID] = result.Status
	}
	if statuses["cni/provider"] != PASS {
		t.Fatalf("CNI provider status = %s, want PASS; results: %#v", statuses["cni/provider"], results)
	}
	if statuses["cilium/agent"] != SKIPPED {
		t.Fatalf("Cilium agent status = %s, want SKIPPED; results: %#v", statuses["cilium/agent"], results)
	}
	if statuses["calico/agent"] != PASS {
		t.Fatalf("Calico agent status = %s, want PASS; results: %#v", statuses["calico/agent"], results)
	}
}

func TestCNIChecksFailClosedForUnknownProvider(t *testing.T) {
	host := fake.NewHost("cp-1", "10.0.0.1", "control-plane", "1.33.13")
	env := fake.NewEnv(host)
	env.Cilium = false
	env.Calico = false

	engine := New(env.Cluster(), &config.Config{}, version.MustParse("1.34.0"), nil)
	results := engine.CNIChecks(context.Background())
	if len(results) != 1 || results[0].ID != "cni/provider" || results[0].Status != MANUAL || !results[0].Blocking() {
		t.Fatalf("unknown CNI must require manual verification and block: %#v", results)
	}
}

func TestCheckCalicoAgentsRequiresCoverageOfReadyNodes(t *testing.T) {
	nodes := []cluster.Node{
		{Name: "cp-1", Ready: true},
		{Name: "worker-1", Ready: true},
	}
	agents := []cluster.Pod{
		{Name: "calico-node-cp-1", Namespace: "calico-system", NodeName: "cp-1", Ready: true},
	}
	result := checkCalicoAgents(agents, nodes)
	if result.Status != FAIL || !result.Blocking() {
		t.Fatalf("missing node agent must block: %#v", result)
	}
}
