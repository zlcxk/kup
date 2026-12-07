package upgrade_test

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"k8s-upgrade/internal/config"
	"k8s-upgrade/internal/etcd"
	"k8s-upgrade/internal/executor"
	"k8s-upgrade/internal/fake"
	"k8s-upgrade/internal/logger"
	"k8s-upgrade/internal/state"
	"k8s-upgrade/internal/upgrade"
	"k8s-upgrade/internal/version"
)

const (
	currentVersion = "1.33.13"
	targetVersion  = "1.34.13"
)

type harness struct {
	t     *testing.T
	rt    *config.Runtime
	env   *fake.Env
	hosts map[string]*fake.Host
	execs map[string]executor.Executor
	log   *slog.Logger
	lg    *logger.Logger
	tgt   version.Version
}

func newHarness(t *testing.T, mutate func(*fake.Env)) *harness {
	return newHarnessChain(t, currentVersion, currentVersion, targetVersion, targetVersion, mutate)
}

func newHarnessChain(t *testing.T, baseline, expectedCurrent, chain, target string, mutate func(*fake.Env)) *harness {
	t.Helper()
	type spec struct{ name, addr, role string }
	specs := []spec{
		{"cp-1", "10.0.0.11", "first-control-plane"},
		{"cp-2", "10.0.0.12", "control-plane"},
		{"cp-3", "10.0.0.13", "control-plane"},
		{"worker-1", "10.0.0.21", "worker"},
		{"worker-2", "10.0.0.22", "worker"},
	}
	hosts := map[string]*fake.Host{}
	var ordered []*fake.Host
	for _, s := range specs {
		h := fake.NewHost(s.name, s.addr, s.role, baseline)
		fake.AvailableTargets(h, target)
		if s.role != "worker" {
			h.EtcdMember = true
			h.EtcdHealthy = true
		}
		hosts[s.name] = h
		ordered = append(ordered, h)
	}
	env := fake.NewEnv(ordered...)
	if mutate != nil {
		mutate(env)
	}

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
		"EXPECTED_CURRENT_VERSION": expectedCurrent,
		"UPGRADE_VERSIONS":         chain,
		"K8S_REPO_BASE":            "https://mirror.example/kubernetes",
		"KUBEADM_SKIP_PHASES":      "addon/kube-proxy",
		"HEALTH_NAMESPACES":        "monitoring",
		"CONTROL_PLANE_COOLDOWN":   "0s",
		"WORKER_COOLDOWN":          "0s",
		"NODE_RECOVERY_TIMEOUT":    "1m",
		"NODE_RECOVERY_CHECK_INTERVAL": "1s",
		"STATE_DIR":                t.TempDir(),
		"LOG_DIR":                  t.TempDir(),
		"ETCD_SNAPSHOT_DIR":        filepath.Join(t.TempDir(), "backups"),
		"SSH_PRIVATE_KEY":          filepath.Join(t.TempDir(), "missing-key"),
		"SSH_KNOWN_HOSTS":          filepath.Join(t.TempDir(), "missing-known-hosts"),
		"EXECUTION_MODE":           "run",
		"REQUIRE_STAGE_APPROVAL":   "false",
	}
	rt, err := config.FromEnvMap(envMap, inv)
	if err != nil {
		t.Fatalf("config: %v", err)
	}
	lg, err := logger.New(t.TempDir(), io.Discard, slog.LevelDebug)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = lg.Close() })

	execs := map[string]executor.Executor{}
	for name, h := range hosts {
		execs[name] = &fake.Executor{Host: h}
	}
	return &harness{t: t, rt: rt, env: env, hosts: hosts, execs: execs, log: lg.Global(), lg: lg, tgt: version.MustParse(target)}
}

func (h *harness) checker() etcd.Checker {
	cps := h.rt.ControlPlanes()
	names := make([]string, len(cps))
	for i, n := range cps {
		names[i] = n.Name
	}
	return etcd.NewStacked(h.env.Cluster(), h.execs, names, true, "auto", 2*time.Minute, h.log)
}

func (h *harness) preflight() *upgrade.Observation {
	h.t.Helper()
	obs, err := upgrade.Collect(context.Background(), h.rt, h.tgt, h.env.Cluster(), h.execs, h.checker(), h.log,
		upgrade.CollectOptions{Strict: true})
	if err != nil {
		h.t.Fatalf("preflight: %v", err)
	}
	if bad := obs.Blocking(); len(bad) > 0 {
		var msgs []string
		for _, b := range bad {
			msgs = append(msgs, b.Title+": "+b.Detail)
		}
		h.t.Fatalf("preflight blocked: %v", msgs)
	}
	return obs
}

func (h *harness) plan(obs *upgrade.Observation) *upgrade.Plan {
	h.t.Helper()
	plan, err := upgrade.BuildPlan(h.rt, h.tgt, obs.Packages, obs.Risks)
	if err != nil {
		h.t.Fatalf("plan: %v", err)
	}
	return plan
}

func (h *harness) newStage(plan *upgrade.Plan, obs *upgrade.Observation) *state.StageState {
	nodes := make([]state.NodeState, 0, len(h.rt.Nodes))
	for _, n := range h.rt.Nodes {
		ns := state.NewNodeState(n.Name, string(n.Role), n.Address, obs.ExpectedStart.String(), h.tgt.String())
		if cn, ok := obs.NodeByName(n.Name); ok {
			ns.OriginallyUnschedulable = cn.Unschedulable
		}
		ns.Packages = plan.NodePackages(n.Name)
		nodes = append(nodes, ns)
	}
	st := state.NewStage("rtd-k8s", obs.ExpectedStart.String(), h.tgt.String(), nodes, "test", "test-host", "")
	st.PlanHash = plan.Hash
	st.RunDir = h.t.TempDir()
	return st
}

func (h *harness) run(plan *upgrade.Plan, st *state.StageState) (*state.Manager, error) {
	store := state.NewStore(h.rt.Config.Paths.StateDir)
	if err := store.Save(st); err != nil {
		h.t.Fatalf("save state: %v", err)
	}
	mgr := state.NewManager(store, st)
	orch := &upgrade.Orchestrator{
		RT:     h.rt,
		Client: h.env.Cluster(),
		Etcd:   h.checker(),
		Execs:  h.execs,
		Log:    h.log,
		Mgr:    mgr,
		Plan:   plan,
	}
	return mgr, orch.Run(context.Background())
}

func before(a, b *time.Time) bool { return a != nil && b != nil && a.Before(*b) }

func countOps(h *fake.Host, op executor.Op) int {
	n := 0
	for _, c := range h.CallLog {
		if c.Op == op {
			n++
		}
	}
	return n
}

func TestHappyPath(t *testing.T) {
	h := newHarness(t, nil)
	obs := h.preflight()
	plan := h.plan(obs)
	st := h.newStage(plan, obs)
	mgr, err := h.run(plan, st)
	if err != nil {
		t.Fatalf("run: %v", err)
	}
	final := mgr.Stage()
	if final.Status != state.StatusCompleted {
		t.Fatalf("status = %s, last error: %s", final.Status, final.LastError)
	}
	for name, host := range h.hosts {
		if host.KubeletRunningVersion != targetVersion {
			t.Errorf("%s kubelet = %s, want %s", name, host.KubeletRunningVersion, targetVersion)
		}
		if host.Installed["kubelet"] != targetVersion+"-1.1" {
			t.Errorf("%s kubelet package = %s", name, host.Installed["kubelet"])
		}
		if host.Unschedulable {
			t.Errorf("%s left cordoned", name)
		}
		if !host.Holds["kubelet"] {
			t.Errorf("%s kubelet should be held after install", name)
		}
	}

	if got := countOps(h.hosts["cp-1"], executor.OpKubeadmApply); got != 1 {
		t.Errorf("cp-1 apply count = %d, want 1", got)
	}
	for _, name := range []string{"cp-2", "cp-3"} {
		if got := countOps(h.hosts[name], executor.OpKubeadmApply); got != 0 {
			t.Errorf("%s ran apply %d times", name, got)
		}
		if got := countOps(h.hosts[name], executor.OpKubeadmNode); got != 1 {
			t.Errorf("%s node count = %d, want 1", name, got)
		}
	}
	for _, name := range []string{"worker-1", "worker-2"} {
		if got := countOps(h.hosts[name], executor.OpKubeadmNode); got != 1 {
			t.Errorf("%s node count = %d, want 1", name, got)
		}
	}

	if final.EtcdBackup == nil || !final.EtcdBackup.Verified {
		t.Fatalf("missing verified etcd backup: %+v", final.EtcdBackup)
	}
	if _, err := os.Stat(final.EtcdBackup.Path); err != nil {
		t.Fatalf("snapshot file missing: %v", err)
	}

	w1 := final.Node("worker-1")
	w2 := final.Node("worker-2")
	if w1 == nil || w2 == nil {
		t.Fatal("missing worker state")
	}
	if !before(w1.Steps[state.StepNodeReady].EndedAt, w2.Steps[state.StepKubeadmInstalled].StartedAt) {
		t.Error("worker-1 did not finish before worker-2 started")
	}
}

func TestSecondMinorStageUsesChainStart(t *testing.T) {
	h := newHarnessChain(t, "1.34.13", currentVersion, "1.34.13,1.35.11", "1.35.11", nil)
	obs := h.preflight()
	if obs.ExpectedStart.String() != "1.34.13" {
		t.Fatalf("ExpectedStart = %s", obs.ExpectedStart)
	}
	plan := h.plan(obs)
	if plan.From.String() != "1.34.13" || plan.Target.String() != "1.35.11" {
		t.Fatalf("plan %s -> %s", plan.From, plan.Target)
	}
	mgr, err := h.run(plan, h.newStage(plan, obs))
	if err != nil {
		t.Fatalf("run: %v", err)
	}
	if mgr.Stage().Status != state.StatusCompleted {
		t.Fatalf("status = %s: %s", mgr.Stage().Status, mgr.Stage().LastError)
	}
	for name, host := range h.hosts {
		if host.KubeletRunningVersion != "1.35.11" {
			t.Errorf("%s kubelet = %s", name, host.KubeletRunningVersion)
		}
	}
}

func TestDrainFailureStopsAndDoesNotUncordon(t *testing.T) {
	h := newHarness(t, func(env *fake.Env) { env.FailDrain = true })
	obs := h.preflight()
	plan := h.plan(obs)
	mgr, err := h.run(plan, h.newStage(plan, obs))
	if err == nil {
		t.Fatal("expected drain failure")
	}
	st := mgr.Stage()
	if st.Status != state.StatusFailed {
		t.Fatalf("status = %s", st.Status)
	}
	cp1 := st.Node("cp-1")
	if cp1.Steps[state.StepDrained].Status != state.StepFailed {
		t.Errorf("drain step status = %s", cp1.Steps[state.StepDrained].Status)
	}
	if cp1.Steps[state.StepUncordoned].Status == state.StepSucceeded {
		t.Error("node must not be uncordoned after a failed drain")
	}
	if !cp1.CordonedByTool {
		t.Error("state must record that the tool cordoned the node")
	}
	if got := h.hosts["cp-2"].KubeletRunningVersion; got != currentVersion {
		t.Errorf("cp-2 kubelet was upgraded despite failure: %s", got)
	}
}

func TestResumeAfterKubeletRestartFailure(t *testing.T) {
	h := newHarness(t, func(env *fake.Env) {
		env.Hosts["worker-1"].FailActions["restart"] = "Job for kubelet.service failed"
	})
	obs := h.preflight()
	plan := h.plan(obs)
	st := h.newStage(plan, obs)
	mgr, err := h.run(plan, st)
	if err == nil {
		t.Fatal("expected kubelet restart failure")
	}
	if mgr.Stage().Status != state.StatusFailed {
		t.Fatalf("status = %s", mgr.Stage().Status)
	}
	if got := countOps(h.hosts["cp-1"], executor.OpKubeadmApply); got != 1 {
		t.Fatalf("apply count before resume = %d", got)
	}

	delete(h.hosts["worker-1"].FailActions, "restart")
	mgr2, err := h.run(plan, mgr.Stage())
	if err != nil {
		t.Fatalf("resume: %v", err)
	}
	if mgr2.Stage().Status != state.StatusCompleted {
		t.Fatalf("resume status = %s: %s", mgr2.Stage().Status, mgr2.Stage().LastError)
	}
	if got := countOps(h.hosts["cp-1"], executor.OpKubeadmApply); got != 1 {
		t.Errorf("apply ran again on resume (count=%d)", got)
	}
	for _, name := range []string{"worker-1", "worker-2"} {
		if h.hosts[name].KubeletRunningVersion != targetVersion {
			t.Errorf("%s kubelet = %s", name, h.hosts[name].KubeletRunningVersion)
		}
		if h.hosts[name].Unschedulable {
			t.Errorf("%s left cordoned", name)
		}
	}
}

func TestOriginallyCordonedNodeStaysCordoned(t *testing.T) {
	h := newHarness(t, func(env *fake.Env) { env.Hosts["worker-2"].Unschedulable = true })
	obs := h.preflight()
	plan := h.plan(obs)
	st := h.newStage(plan, obs)
	mgr, err := h.run(plan, st)
	if err != nil {
		t.Fatalf("run: %v", err)
	}
	n := mgr.Stage().Node("worker-2")
	if !n.OriginallyUnschedulable {
		t.Fatal("original cordon state was not recorded")
	}
	if n.Steps[state.StepUncordoned].Status != state.StepSkipped {
		t.Errorf("uncordon step = %s, want Skipped", n.Steps[state.StepUncordoned].Status)
	}
	if !h.hosts["worker-2"].Unschedulable {
		t.Error("worker-2 was uncordoned despite being cordoned before the upgrade")
	}
	if h.hosts["worker-2"].KubeletRunningVersion != targetVersion {
		t.Error("worker-2 was not upgraded")
	}
}

func TestUnknownDrainStateHalts(t *testing.T) {
	h := newHarness(t, func(env *fake.Env) { env.Hosts["worker-2"].Unschedulable = true })
	obs := h.preflight()
	plan := h.plan(obs)
	st := h.newStage(plan, obs)
	// Simulate a mismatch: the node is cordoned but the state does not know
	// who did it.
	if n := st.Node("worker-2"); n != nil {
		n.OriginallyUnschedulable = false
	}
	mgr, err := h.run(plan, st)
	if err == nil {
		t.Fatal("expected a needs-attention stop")
	}
	var na *upgrade.NeedsAttentionError
	if !errors.As(err, &na) {
		t.Fatalf("expected NeedsAttentionError, got %T: %v", err, err)
	}
	if mgr.Stage().Status != state.StatusAttention {
		t.Fatalf("status = %s", mgr.Stage().Status)
	}
	if h.hosts["worker-2"].Installed["kubelet"] != currentVersion+"-1.1" {
		t.Error("kubelet must not be upgraded when the drain state is unknown")
	}
}

func TestSnapshotFailureBlocksBeforeChanges(t *testing.T) {
	h := newHarness(t, func(env *fake.Env) { env.Hosts["cp-1"].FailEtcdSnapshot = true })
	obs := h.preflight()
	plan := h.plan(obs)
	mgr, err := h.run(plan, h.newStage(plan, obs))
	if err == nil {
		t.Fatal("expected snapshot failure")
	}
	if mgr.Stage().Status != state.StatusFailed {
		t.Fatalf("status = %s", mgr.Stage().Status)
	}
	for name, host := range h.hosts {
		if host.RepoLine != "" {
			t.Errorf("%s repository was modified after a failed snapshot", name)
		}
		if host.Installed["kubeadm"] != currentVersion+"-1.1" {
			t.Errorf("%s package was modified after a failed snapshot", name)
		}
	}
}

func TestPreflightBlocksOnUnhealthyEtcd(t *testing.T) {
	h := newHarness(t, func(env *fake.Env) { env.Hosts["cp-2"].EtcdHealthy = false })
	obs, err := upgrade.Collect(context.Background(), h.rt, h.tgt, h.env.Cluster(), h.execs, h.checker(), h.log,
		upgrade.CollectOptions{Strict: true})
	if err != nil {
		t.Fatalf("collect: %v", err)
	}
	bad := obs.Blocking()
	if len(bad) == 0 {
		t.Fatal("expected blocking check for unhealthy etcd member")
	}
	found := false
	for _, b := range bad {
		if strings.Contains(b.Title, "etcd") {
			found = true
		}
	}
	if !found {
		t.Fatalf("etcd was not among blocking failures: %v", bad)
	}
}

func TestRepositoryDriftAfterApprovalBlocks(t *testing.T) {
	h := newHarness(t, nil)
	obs := h.preflight()
	plan := h.plan(obs)
	st := h.newStage(plan, obs)
	// The mirror loses the approved patch version after the plan was approved.
	for _, host := range h.hosts {
		delete(host.RepoVersions, targetVersion)
	}
	mgr, err := h.run(plan, st)
	if err == nil {
		t.Fatal("expected repository drift to block")
	}
	if mgr.Stage().Status != state.StatusFailed {
		t.Fatalf("status = %s", mgr.Stage().Status)
	}
	for name, host := range h.hosts {
		if host.Installed["kubeadm"] != currentVersion+"-1.1" {
			t.Errorf("%s installed kubeadm despite drift", name)
		}
	}
}

type uncertainOnceExecutor struct {
	executor.Executor
	op executor.Op
	fired bool
	attempts int
}

func (e *uncertainOnceExecutor) FetchFile(ctx context.Context, remotePath, localPath string) error {
	fetcher, ok := e.Executor.(executor.FileFetcher)
	if !ok {
		return fmt.Errorf("wrapped executor does not support file fetching")
	}
	return fetcher.FetchFile(ctx, remotePath, localPath)
}

func (e *uncertainOnceExecutor) Run(ctx context.Context, cmd executor.Command) (*executor.Result, error) {
	if cmd.Op == e.op {
		e.attempts++
		if !e.fired {
			e.fired = true
			// Simulate the remote command completing successfully while the
			// SSH response is lost. The postcondition will now look satisfied.
			res, err := e.Executor.Run(ctx, cmd)
			if err != nil { return res, err }
			return res, &executor.RemoteExecutionUncertainError{Cause: errors.New("simulated SSH disconnect")}
		}
	}
	return e.Executor.Run(ctx, cmd)
}

func TestResumeDoesNotReplayUncertainKubeadmApply(t *testing.T) {
	h := newHarness(t, nil)
	obs := h.preflight()
	plan := h.plan(obs)
	st := h.newStage(plan, obs)

	wrapped := &uncertainOnceExecutor{Executor: h.execs["cp-1"], op: executor.OpKubeadmApply}
	h.execs["cp-1"] = wrapped

	mgr, err := h.run(plan, st)
	if err == nil {
		t.Fatal("expected an uncertain remote execution to require attention")
	}
	var attention *upgrade.NeedsAttentionError
	if !errors.As(err, &attention) {
		t.Fatalf("expected NeedsAttentionError, got %T: %v", err, err)
	}
	if mgr.Stage().Status != state.StatusAttention {
		t.Fatalf("stage status=%s, want NeedsAttention", mgr.Stage().Status)
	}
	if wrapped.attempts != 1 {
		t.Fatalf("kubeadm apply attempts=%d, want 1", wrapped.attempts)
	}

	_, err = h.run(plan, mgr.Stage())
	if err == nil || !errors.As(err, &attention) {
		t.Fatalf("resume should remain blocked for manual reconciliation, got %v", err)
	}
	if wrapped.attempts != 1 {
		t.Fatalf("resume replayed kubeadm apply; attempts=%d", wrapped.attempts)
	}
	if got := countOps(h.hosts["cp-1"], executor.OpKubeadmApply); got != 1 {
		t.Fatalf("uncertain apply should have executed exactly once (count=%d)", got)
	}
}

func TestResumeBlocksMutationLeftRunningByPreviousProcess(t *testing.T) {
	h := newHarness(t, nil)
	obs := h.preflight()
	plan := h.plan(obs)
	st := h.newStage(plan, obs)
	store := state.NewStore(h.rt.Config.Paths.StateDir)
	if err := store.Save(st); err != nil {
		t.Fatal(err)
	}
	mgr := state.NewManager(store, st)
	if err := mgr.BeginStep("cp-1", state.StepKubeadmInstalled); err != nil {
		t.Fatal(err)
	}

	orch := &upgrade.Orchestrator{
		RT: h.rt, Client: h.env.Cluster(), Etcd: h.checker(), Execs: h.execs,
		Log: h.log, Mgr: mgr, Plan: plan,
	}
	err := orch.Run(context.Background())
	var attention *upgrade.NeedsAttentionError
	if !errors.As(err, &attention) {
		t.Fatalf("expected NeedsAttentionError, got %T: %v", err, err)
	}
	if mgr.Stage().Status != state.StatusAttention {
		t.Fatalf("stage status=%s, want NeedsAttention", mgr.Stage().Status)
	}
	step := mgr.Stage().Node("cp-1").Steps[state.StepKubeadmInstalled]
	if step.Status != state.StepFailed || !strings.Contains(step.Error, executor.RemoteExecutionUncertainPrefix) {
		t.Fatalf("running mutation was not marked uncertain: %+v", step)
	}
	if got := countOps(h.hosts["cp-1"], executor.OpAptInstall); got != 0 {
		t.Fatalf("kup replayed apt install after stale Running state; calls=%d", got)
	}
}

