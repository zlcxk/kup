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

func TestCNIChecksUseCalicoWhenInstalled(t *testing.T) {
	host := fake.NewHost("cp-1", "10.0.0.1", "control-plane", "1.33.13")
	env := fake.NewEnv(host)
	env.Cilium = false
	env.Calico = true

	engine := New(env.Cluster(), &config.Config{}, version.MustParse("1.34.0"), nil)
	results := engine.CNIChecks(context.Background())

	if len(results) != 1 {
		t.Fatalf("expected only the active Calico check, got %#v", results)
	}
	if results[0].ID != "calico/agent" || results[0].Status != PASS {
		t.Fatalf("expected Calico agents PASS with no irrelevant CNI rows, got %#v", results)
	}
}

func TestCNIChecksUseCiliumWhenInstalled(t *testing.T) {
	host := fake.NewHost("cp-1", "10.0.0.1", "control-plane", "1.33.13")
	env := fake.NewEnv(host)
	env.Cilium = true
	env.Calico = false

	engine := New(env.Cluster(), &config.Config{}, version.MustParse("1.34.0"), nil)
	results := engine.CNIChecks(context.Background())
	for _, result := range results {
		if result.ID == "calico/agent" {
			t.Fatalf("Calico must not be reported when Cilium is active: %#v", results)
		}
	}
	if len(results) == 0 || results[0].ID != "cilium/agent" || results[0].Status != PASS {
		t.Fatalf("expected Cilium checks only, got %#v", results)
	}
}

func TestCNIChecksRejectMultipleDetectedProviders(t *testing.T) {
	host := fake.NewHost("cp-1", "10.0.0.1", "control-plane", "1.33.13")
	env := fake.NewEnv(host)
	env.Cilium = true
	env.Calico = true

	engine := New(env.Cluster(), &config.Config{}, version.MustParse("1.34.0"), nil)
	results := engine.CNIChecks(context.Background())
	if len(results) != 1 || results[0].ID != "cni/provider" ||
		results[0].Status != MANUAL || !results[0].Blocking() {
		t.Fatalf("multiple detected CNI providers must require manual verification: %#v", results)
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


func TestCheckCalicoAgentsIgnoresTerminatingOldPodWhenReplacementIsReady(t *testing.T) {
	nodes := []cluster.Node{
		{Name: "cp-1", Ready: true},
		{Name: "worker-1", Ready: true},
	}
	agents := []cluster.Pod{
		{Name: "calico-node-cp-1", Namespace: "calico-system", NodeName: "cp-1", Phase: "Running", Ready: true},
		{Name: "calico-node-old", Namespace: "calico-system", NodeName: "worker-1", Phase: "Running", Deleting: true, Ready: false},
		{Name: "calico-node-new", Namespace: "calico-system", NodeName: "worker-1", Phase: "Running", Ready: true},
	}
	result := checkCalicoAgents(agents, nodes)
	if result.Status != PASS || result.Blocking() {
		t.Fatalf("terminating old agent must not block a healthy replacement: %+v", result)
	}
	if !strings.Contains(result.Detail, "terminating") || !strings.Contains(result.Detail, "2/2") {
		t.Fatalf("expected replacement coverage and ignored terminating pod in evidence: %+v", result)
	}
}

func TestCheckCalicoAgentsStillBlocksWhenOnlyAgentIsTerminating(t *testing.T) {
	nodes := []cluster.Node{
		{Name: "cp-1", Ready: true},
		{Name: "worker-1", Ready: true},
	}
	agents := []cluster.Pod{
		{Name: "calico-node-cp-1", Namespace: "calico-system", NodeName: "cp-1", Phase: "Running", Ready: true},
		{Name: "calico-node-old", Namespace: "calico-system", NodeName: "worker-1", Phase: "Running", Deleting: true, Ready: false},
	}
	result := checkCalicoAgents(agents, nodes)
	if result.Status != FAIL || !result.Blocking() || !strings.Contains(result.Detail, "worker-1") {
		t.Fatalf("missing active replacement must block and name the uncovered node: %+v", result)
	}
}

func TestCheckCalicoAgentsReportsNodeAndContainerFailure(t *testing.T) {
	nodes := []cluster.Node{{Name: "worker-1", Ready: true}}
	agents := []cluster.Pod{{
		Name: "calico-node-z8pd5", Namespace: "calico-system", NodeName: "worker-1",
		Phase: "Running", Ready: false, ContainerIssues: []string{"calico-node: waiting: CrashLoopBackOff: back-off restarting failed container"},
	}}
	result := checkCalicoAgents(agents, nodes)
	if result.Status != FAIL || !strings.Contains(result.Detail, "worker-1") ||
		!strings.Contains(result.Detail, "calico-node-z8pd5") || !strings.Contains(result.Detail, "CrashLoopBackOff") {
		t.Fatalf("expected actionable node/container evidence: %+v", result)
	}
}
