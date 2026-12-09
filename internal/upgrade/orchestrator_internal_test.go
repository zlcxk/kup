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
	"k8s-upgrade/internal/version"
)


func TestNodeExecutionLoggerBindsNodeExactlyOnce(t *testing.T) {
	node := config.Node{Name: "master01", Role: config.RoleFirstControlPlane}

	t.Run("per-node logger already binds node", func(t *testing.T) {
		var output strings.Builder
		handler := slog.NewTextHandler(&output, nil)
		global := slog.New(handler)
		nodeLog := func(name string) *slog.Logger {
			return slog.New(handler).With("node", name)
		}

		nodeExecutionLogger(global, node, nodeLog).Info("step completed")
		got := output.String()
		if count := strings.Count(got, "node=master01"); count != 1 {
			t.Fatalf("node field count=%d, want 1; output=%s", count, got)
		}
		if !strings.Contains(got, "role=first-control-plane") {
			t.Fatalf("role context missing: %s", got)
		}
	})

	t.Run("global logger needs node context", func(t *testing.T) {
		var output strings.Builder
		global := slog.New(slog.NewTextHandler(&output, nil))

		nodeExecutionLogger(global, node, nil).Info("step completed")
		got := output.String()
		if count := strings.Count(got, "node=master01"); count != 1 {
			t.Fatalf("node field count=%d, want 1; output=%s", count, got)
		}
		if !strings.Contains(got, "role=first-control-plane") {
			t.Fatalf("role context missing: %s", got)
		}
	})
}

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


func TestWaitForNodeRecoveryRequiresContinuousHealthyCooldown(t *testing.T) {
	host := fake.NewHost("cp-1", "10.0.0.11", "first-control-plane", "1.33.13")
	env := fake.NewEnv(host)
	env.FailReadyZ = true

	rt := &config.Runtime{Config: &config.Config{
		Cooldown: config.CooldownConfig{
			Worker: 30 * time.Second, RecoveryTimeout: 2 * time.Minute, CheckInterval: 15 * time.Second,
		},
		Exec: config.ExecConfig{HealthNamespaces: []string{"monitoring"}},
	}}
	start := time.Date(2026, 12, 7, 0, 0, 0, 0, time.UTC)
	clock := start
	var waited time.Duration
	orch := &Orchestrator{
		RT: rt, Client: env.Cluster(), Plan: &Plan{Target: version.MustParse("1.34.13")},
		Now: func() time.Time { return clock },
		Wait: func(ctx context.Context, d time.Duration) error {
			waited += d
			clock = clock.Add(d)
			if waited >= 30*time.Second {
				env.FailReadyZ = false
			}
			return ctx.Err()
		},
	}

	if err := orch.waitForNodeRecovery(context.Background(), "cp-1", "test worker eviction", 30*time.Second); err != nil {
		t.Fatalf("waitForNodeRecovery: %v", err)
	}
	if waited != 60*time.Second {
		t.Fatalf("waited %s; want 30s recovery + 30s continuous healthy cooldown", waited)
	}
}

func TestWaitForNodeRecoveryStopsWhenRecoveryTimeoutExpires(t *testing.T) {
	host := fake.NewHost("cp-1", "10.0.0.11", "first-control-plane", "1.33.13")
	env := fake.NewEnv(host)
	env.FailReadyZ = true

	rt := &config.Runtime{Config: &config.Config{
		Cooldown: config.CooldownConfig{
			Worker: 30 * time.Second, RecoveryTimeout: 30 * time.Second, CheckInterval: 15 * time.Second,
		},
		Exec: config.ExecConfig{HealthNamespaces: []string{"monitoring"}},
	}}
	clock := time.Date(2026, 12, 7, 0, 0, 0, 0, time.UTC)
	orch := &Orchestrator{
		RT: rt, Client: env.Cluster(), Plan: &Plan{Target: version.MustParse("1.34.13")},
		Now: func() time.Time { return clock },
		Wait: func(ctx context.Context, d time.Duration) error {
			clock = clock.Add(d)
			return ctx.Err()
		},
	}
	err := orch.waitForNodeRecovery(context.Background(), "cp-1", "test worker eviction", 30*time.Second)
	if err == nil || !strings.Contains(err.Error(), "did not recover within") {
		t.Fatalf("expected bounded recovery timeout, got %v", err)
	}
}
