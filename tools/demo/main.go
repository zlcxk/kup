// Command demo runs the full upgrade orchestrator against an in-memory
// simulated cluster and writes example reports. The output is explicitly
// marked as a simulation; it is not evidence of a real upgrade.
package main

import (
	"context"
	"fmt"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"time"

	"k8s-upgrade/internal/config"
	"k8s-upgrade/internal/etcd"
	"k8s-upgrade/internal/executor"
	"k8s-upgrade/internal/fake"
	"k8s-upgrade/internal/logger"
	"k8s-upgrade/internal/report"
	"k8s-upgrade/internal/state"
	"k8s-upgrade/internal/upgrade"
	"k8s-upgrade/internal/version"
)

const (
	fromVersion = "1.33.13"
	toVersion   = "1.34.13"
)

func main() {
	if err := run(); err != nil {
		fmt.Fprintln(os.Stderr, "demo failed:", err)
		os.Exit(1)
	}
}

func run() error {
	base := filepath.Join("examples", "demo")
	if err := runScenario("success", filepath.Join(base, "success"), false); err != nil {
		return fmt.Errorf("success scenario: %w", err)
	}
	if err := runScenario("resume", filepath.Join(base, "resume"), true); err != nil {
		return fmt.Errorf("resume scenario: %w", err)
	}
	fmt.Println("\nDemo reports written under", base)
	return nil
}

func runScenario(name, outDir string, injectFailure bool) error {
	if err := os.MkdirAll(outDir, 0o750); err != nil {
		return err
	}
	// Regenerate from a clean slate so repeated runs are deterministic.
	for _, sub := range []string{"state", "logs", "backups", "failure"} {
		if err := os.RemoveAll(filepath.Join(outDir, sub)); err != nil {
			return err
		}
	}

	hosts, env, rt, err := buildSimulation(outDir)
	if err != nil {
		return err
	}
	if injectFailure {
		hosts["rtd-project-04"].FailOps[executor.OpSystemctl] = "Job for kubelet.service failed."
	}

	lg, err := logger.New(filepath.Join(outDir, "logs"), io.Discard, slog.LevelDebug)
	if err != nil {
		return err
	}
	defer lg.Close()
	log := lg.Global()

	execs := map[string]executor.Executor{}
	for n, h := range hosts {
		execs[n] = &fake.Executor{Host: h}
	}
	clusterClient := env.Cluster()
	cps := rt.ControlPlanes()
	cpNames := make([]string, len(cps))
	for i, n := range cps {
		cpNames[i] = n.Name
	}
	checker := etcd.NewStacked(clusterClient, execs, cpNames, true, "auto", 2*time.Minute, log)
	target := version.MustParse(toVersion)

	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
	defer cancel()

	fmt.Printf("=== scenario %s: %s -> %s ===\n", name, fromVersion, toVersion)
	obs, err := upgrade.Collect(ctx, rt, target, clusterClient, execs, checker, log, upgrade.CollectOptions{Strict: true})
	if err != nil {
		return err
	}
	for _, c := range obs.Checks {
		fmt.Printf("[%-11s] %s\n", c.Status, c.Title)
	}
	if bad := obs.Blocking(); len(bad) > 0 {
		return fmt.Errorf("preflight blocked: %v", bad)
	}

	plan, err := upgrade.BuildPlan(rt, target, obs.Packages, obs.Risks)
	if err != nil {
		return err
	}
	st := newStage(rt, plan, obs, filepath.Join(outDir, "logs"))
	store := state.NewStore(rt.Config.Paths.StateDir)
	if err := store.Save(st); err != nil {
		return err
	}
	mgr := state.NewManager(store, st)
	orch := &upgrade.Orchestrator{
		RT:      rt,
		Client:  clusterClient,
		Etcd:    checker,
		Execs:   execs,
		Log:     log,
		Mgr:     mgr,
		Plan:    plan,
		NodeLog: lg.Node,
	}
	orch.RecordChecks(obs.Checks)
	runErr := orch.Run(ctx)

	if injectFailure {
		if runErr == nil {
			return fmt.Errorf("expected the injected kubelet restart failure")
		}
		fmt.Printf("injected failure stopped the stage: %v\n", runErr)
		if err := writeReport(mgr.Stage(), filepath.Join(outDir, "failure"), "after failure"); err != nil {
			return err
		}
		fmt.Println("clearing the fault and resuming...")
		delete(hosts["rtd-project-04"].FailOps, executor.OpSystemctl)
		runErr = orch.Run(ctx)
	}
	if runErr != nil {
		return runErr
	}

	if err := writeReport(mgr.Stage(), outDir, "final"); err != nil {
		return err
	}
	copyState(store.StagePath(rt.Config.Cluster.Name, toVersion), filepath.Join(outDir, "state", "stage.json"))
	return nil
}

func writeReport(st *state.StageState, dir, label string) error {
	r := report.Build(st)
	r.Simulation = true
	md, js, err := report.Write(r, dir)
	if err != nil {
		return err
	}
	fmt.Printf("%s report: %s, %s\n", label, md, js)
	return nil
}

func copyState(src, dst string) {
	data, err := os.ReadFile(src)
	if err != nil {
		return
	}
	if err := os.MkdirAll(filepath.Dir(dst), 0o750); err != nil {
		return
	}
	_ = os.WriteFile(dst, data, 0o640)
}

func buildSimulation(outDir string) (map[string]*fake.Host, *fake.Env, *config.Runtime, error) {
	type spec struct{ name, addr, role string }
	specs := []spec{
		{"rtd-project-01", "10.10.111.214", "first-control-plane"},
		{"rtd-project-02", "10.10.111.215", "control-plane"},
		{"rtd-project-03", "10.10.111.216", "control-plane"},
		{"rtd-project-04", "10.10.111.217", "worker"},
		{"rtd-project-05", "10.10.111.218", "worker"},
	}
	hosts := map[string]*fake.Host{}
	var ordered []*fake.Host
	for _, s := range specs {
		h := fake.NewHost(s.name, s.addr, s.role, fromVersion)
		fake.AvailableTargets(h, toVersion)
		if s.role != "worker" {
			h.EtcdMember = true
			h.EtcdHealthy = true
		}
		hosts[s.name] = h
		ordered = append(ordered, h)
	}
	env := fake.NewEnv(ordered...)
	env.CiliumVersion = "v1.18.2"

	inv := &config.Inventory{}
	inv.Cluster.Name = "rtd-k8s"
	for _, s := range specs {
		n := config.InventoryNode{Name: s.name, Address: s.addr, Role: s.role}
		if s.role == "worker" {
			n.Role = ""
			inv.Cluster.Workers = append(inv.Cluster.Workers, n)
		} else {
			inv.Cluster.ControlPlane = append(inv.Cluster.ControlPlane, n)
		}
	}
	envMap := map[string]string{
		"CLUSTER_NAME":             "rtd-k8s",
		"EXPECTED_CURRENT_VERSION": fromVersion,
		"UPGRADE_VERSIONS":         toVersion,
		"K8S_REPO_BASE":            "https://mirrors.aliyun.com/kubernetes-new/core/stable",
		"KUBEADM_SKIP_PHASES":      "addon/kube-proxy",
		"HEALTH_NAMESPACES":        "monitoring",
		"STATE_DIR":                filepath.Join(outDir, "state"),
		"LOG_DIR":                  filepath.Join(outDir, "logs"),
		"ETCD_SNAPSHOT_DIR":        filepath.Join(outDir, "backups"),
		"SSH_PRIVATE_KEY":          filepath.Join(outDir, "id_ed25519"),
		"SSH_KNOWN_HOSTS":          filepath.Join(outDir, "known_hosts"),
		"EXECUTION_MODE":           "run",
		"REQUIRE_STAGE_APPROVAL":   "false",
	}
	rt, err := config.FromEnvMap(envMap, inv)
	if err != nil {
		return nil, nil, nil, err
	}
	return hosts, env, rt, nil
}

func newStage(rt *config.Runtime, plan *upgrade.Plan, obs *upgrade.Observation, runDir string) *state.StageState {
	nodes := make([]state.NodeState, 0, len(rt.Nodes))
	for _, n := range rt.Nodes {
		ns := state.NewNodeState(n.Name, string(n.Role), n.Address, fromVersion, toVersion)
		if cn, ok := obs.NodeByName(n.Name); ok {
			ns.OriginallyUnschedulable = cn.Unschedulable
		}
		ns.Packages = plan.NodePackages(n.Name)
		nodes = append(nodes, ns)
	}
	st := state.NewStage(rt.Config.Cluster.Name, fromVersion, toVersion, nodes, "0.1.0", "demo-host", "")
	st.PlanHash = plan.Hash
	st.RunDir = runDir
	now := time.Now().UTC()
	st.ApprovedAt = &now
	st.Status = state.StatusApproved
	return st
}
