package upgrade

import (
	"context"
	"log/slog"
	"strings"
	"testing"
	"time"

	"k8s-upgrade/internal/config"
	"k8s-upgrade/internal/etcd"
	"k8s-upgrade/internal/executor"
	"k8s-upgrade/internal/fake"
)

func TestGateForNodeBlocksUnhealthyTargetMemberWhenAllHealthyDisabled(t *testing.T) {
	hosts := []*fake.Host{
		fake.NewHost("cp-1", "10.0.0.11", "first-control-plane", "1.33.13"),
		fake.NewHost("cp-2", "10.0.0.12", "control-plane", "1.33.13"),
		fake.NewHost("cp-3", "10.0.0.13", "control-plane", "1.33.13"),
	}
	execs := make(map[string]executor.Executor, len(hosts))
	names := make([]string, 0, len(hosts))
	for _, host := range hosts {
		host.EtcdMember = true
		host.EtcdHealthy = true
		names = append(names, host.Name)
	}
	hosts[1].EtcdHealthy = false

	env := fake.NewEnv(hosts...)
	for _, host := range hosts {
		execs[host.Name] = env.Executor(host.Name)
	}
	rt := &config.Runtime{
		Config: &config.Config{
			Etcd: config.EtcdConfig{
				Type: config.EtcdStacked, HealthcheckRequired: true,
			},
		},
		Nodes: []config.Node{
			{Name: "cp-1", Address: "10.0.0.11", Role: config.RoleFirstControlPlane},
			{Name: "cp-2", Address: "10.0.0.12", Role: config.RoleControlPlane},
			{Name: "cp-3", Address: "10.0.0.13", Role: config.RoleControlPlane},
		},
	}
	client := env.Cluster()
	checker := etcd.NewStacked(client, execs, names, false, "auto", time.Minute, slog.Default())
	orch := &Orchestrator{RT: rt, Client: client, Etcd: checker}

	err := orch.gateForNode(context.Background(), "cp-2")
	if err == nil {
		t.Fatal("unhealthy target etcd member must block even when ETCD_REQUIRE_ALL_HEALTHY=false")
	}
	if !strings.Contains(err.Error(), "cp-2") || !strings.Contains(strings.ToLower(err.Error()), "unhealthy") {
		t.Fatalf("unexpected gate error: %v", err)
	}
}
