package upgrade

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"time"

	"k8s-upgrade/internal/cluster"
	"k8s-upgrade/internal/config"
	"k8s-upgrade/internal/etcd"
	"k8s-upgrade/internal/executor"
	"k8s-upgrade/internal/health"
	"k8s-upgrade/internal/repository"
	"k8s-upgrade/internal/state"
	"k8s-upgrade/internal/version"
)

// NeedsAttentionError means real state cannot be determined safely.
type NeedsAttentionError struct {
	Message string
}

func (e *NeedsAttentionError) Error() string { return "needs attention: " + e.Message }

type Orchestrator struct {
	RT     *config.Runtime
	Client cluster.Client
	Etcd   etcd.Checker
	Execs  map[string]executor.Executor
	Log    *slog.Logger
	Mgr    *state.Manager
	Plan   *Plan
	// NodeLog returns a logger that mirrors output into a per-node file.
	NodeLog func(string) *slog.Logger

	// Now and Wait are injectable to make recovery-window tests deterministic.
	Now  func() time.Time
	Wait func(context.Context, time.Duration) error
}

func (o *Orchestrator) Run(ctx context.Context) error {
	st := o.Mgr.Stage()
	if st.Status == state.StatusCompleted {
		return fmt.Errorf("stage %s is already completed", st.Stage)
	}
	if st.PlanHash != "" && o.Plan != nil && st.PlanHash != o.Plan.Hash {
		return fmt.Errorf("state plan hash %s does not match the rebuilt plan %s; refusing to continue", st.PlanHash, o.Plan.Hash)
	}

	err := o.execute(ctx)
	switch {
	case err == nil:
		_ = o.Mgr.Update(func(s *state.StageState) {
			s.Status = state.StatusCompleted
			s.Phase = "Report"
			s.LastError = "" // the stage recovered; keep failure detail in the logs only
		})
		o.Log.Info("stage completed", "stage", st.Stage)
		return nil
	case errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded):
		_ = o.Mgr.SetStageError(state.StatusInterrupted, err.Error())
		o.Log.Error("stage interrupted", "error", err)
		return err
	case errors.As(err, new(*NeedsAttentionError)), errors.As(err, new(*etcd.UncertainSnapshotError)):
		_ = o.Mgr.SetStageError(state.StatusAttention, err.Error())
		o.Log.Error("stage needs attention", "error", err)
		return err
	default:
		_ = o.Mgr.SetStageError(state.StatusFailed, err.Error())
		o.Log.Error("stage failed", "error", err)
		return err
	}
}

func (o *Orchestrator) execute(ctx context.Context) error {
	target := o.Plan.Target
	if err := o.assertControlPlaneCount(); err != nil {
		return err
	}

	if err := o.ensureSnapshot(ctx); err != nil {
		return fmt.Errorf("etcd snapshot: %w", err)
	}

	_ = o.Mgr.SetStage(state.StatusRunning, "RepoConfigured")
	for _, n := range o.RT.Nodes {
		if err := o.runNode(ctx, n, RepoSteps()); err != nil {
			return err
		}
	}
	if err := o.verifyEtcdAndAPI(ctx, "", "after repository configuration"); err != nil {
		return err
	}

	_ = o.Mgr.SetStage(state.StatusRunning, "ControlPlaneApiserver")
	if err := o.runControlPlanePhaseA(ctx); err != nil {
		return err
	}
	if err := o.assertAPIServers(ctx); err != nil {
		return err
	}

	_ = o.Mgr.SetStage(state.StatusRunning, "ControlPlaneKubelet")
	if err := o.runControlPlanePhaseB(ctx); err != nil {
		return err
	}

	_ = o.Mgr.SetStage(state.StatusRunning, "Workers")
	if err := o.runWorkers(ctx); err != nil {
		return err
	}

	_ = o.Mgr.SetStage(state.StatusRunning, "Verify")
	return o.finalVerify(ctx, target)
}

// --- snapshot ---------------------------------------------------------------

func (o *Orchestrator) ensureSnapshot(ctx context.Context) error {
	st := o.Mgr.Stage()
	if n := st.Nodes; len(n) == 0 {
		return fmt.Errorf("state has no nodes")
	}
	if !o.RT.Config.Etcd.SnapshotRequired {
		o.Log.Warn("etcd snapshots are disabled by configuration (ETCD_SNAPSHOT_REQUIRED=false)")
		return nil
	}
	if st.EtcdBackup != nil && st.EtcdBackup.Verified {
		if err := verifyBackupFile(st.EtcdBackup); err == nil {
			o.Log.Info("reusing verified etcd snapshot", "path", st.EtcdBackup.Path, "sha256", st.EtcdBackup.SHA256)
			return nil
		} else {
			o.Log.Warn("recorded etcd snapshot is no longer valid; taking a new one", "error", err)
		}
	}
	if o.Etcd == nil {
		return fmt.Errorf("no etcd checker is configured; cannot take the required snapshot")
	}
	_ = o.Mgr.SetStage(state.StatusBackingUp, "EtcdSnapshot")
	dest := filepath.Join(o.RT.Config.Etcd.SnapshotDir, o.RT.Config.Cluster.Name, o.Plan.Target.String())
	snap, err := o.Etcd.Snapshot(ctx, dest, o.Plan.Stage)
	if err != nil {
		return err
	}
	rec := &state.BackupRecord{
		Path:     snap.Path,
		SHA256:   snap.SHA256,
		Size:     snap.Size,
		TakenAt:  snap.TakenAt,
		Node:     snap.Node,
		Verified: snap.Verified,
		Tool:     snap.Tool,
	}
	if err := o.Mgr.Update(func(s *state.StageState) { s.EtcdBackup = rec }); err != nil {
		return err
	}
	o.Log.Info("etcd snapshot taken", "path", snap.Path, "sha256", snap.SHA256, "node", snap.Node)
	return nil
}

func verifyBackupFile(rec *state.BackupRecord) error {
	f, err := os.Open(rec.Path)
	if err != nil {
		return err
	}
	defer f.Close()
	h := sha256.New()
	n, err := io.Copy(h, f)
	if err != nil {
		return err
	}
	if n != rec.Size {
		return fmt.Errorf("size changed: expected %d, got %d", rec.Size, n)
	}
	got := hex.EncodeToString(h.Sum(nil))
	if got != rec.SHA256 {
		return fmt.Errorf("sha256 changed: expected %s, got %s", rec.SHA256, got)
	}
	return nil
}

// --- node execution ---------------------------------------------------------

func (o *Orchestrator) runNode(ctx context.Context, node config.Node, steps []Step) error {
	ex, ok := o.Execs[node.Name]
	if !ok {
		return fmt.Errorf("no executor for node %s", node.Name)
	}
	ns := o.Mgr.Stage().Node(node.Name)
	if ns == nil {
		return fmt.Errorf("state has no entry for node %s", node.Name)
	}
	// A node that completed every step already reached the target version.
	// Re-verifying transient steps (Drained/Uncordoned) would otherwise cordon
	// it again on resume.
	if state.DeriveNodeStatus(ns) == state.NodeSucceeded {
		o.Log.Info("node already completed; skipping", "node", node.Name)
		return nil
	}
	log := nodeExecutionLogger(o.Log, node, o.NodeLog)
	nctx := &NodeContext{
		Ctx:      ctx,
		Node:     node,
		From:     o.Plan.From,
		Target:   o.Plan.Target,
		Exec:     ex,
		Cluster:  o.Client,
		Repo:     o.repoFor(ex, node),
		Cfg:      o.RT.Config,
		Log:      log,
		Packages: o.Plan.NodePackages(node.Name),
		State:    ns,
		Mgr:      o.Mgr,
		Gate: func(c *NodeContext) error {
			return o.gateForNode(c.Ctx, c.Node.Name)
		},
	}

	for _, step := range steps {
		if err := ctx.Err(); err != nil {
			_ = o.Mgr.InterruptStep(node.Name, step.ID, "interrupted before step start")
			return err
		}
		if step.Applies != nil && !step.Applies(nctx) {
			log.Info("step not applicable", "step", step.ID)
			if err := o.Mgr.SkipStep(node.Name, step.ID, "not applicable"); err != nil {
				return err
			}
			continue
		}

		// If kup itself exited while a mutating step was Running, the remote
		// process may still be active. Do not infer completion from a matching
		// postcondition or replay the mutation until an operator reconciles it.
		if prev := nctx.State.Steps[step.ID]; step.Mutation && prev != nil && prev.Status == state.StepRunning {
			msg := executor.RemoteExecutionUncertainPrefix + fmt.Sprintf(" previous kup process exited while mutating step %s on %s was still marked Running; inspect the remote process and actual node state, then use the reconcile command with explicit acknowledgement", step.ID, node.Name)
			_ = o.Mgr.FailStep(node.Name, step.ID, msg)
			return &NeedsAttentionError{Message: msg}
		}

		verdict, evidence := step.Verify(nctx)

		// An SSH timeout/disconnect cannot prove that the remote process ended.
		// A matching postcondition is insufficient: apt/dpkg or kubeadm may
		// still be running after the observed package/image state changed.
		// Always stop for explicit operator reconciliation before advancing.
		if prev := nctx.State.Steps[step.ID]; prev != nil &&
			(prev.Status == state.StepFailed || prev.Status == state.StepInterrupted) &&
			strings.Contains(strings.ToLower(prev.Error), strings.ToLower(executor.RemoteExecutionUncertainPrefix)) {
			msg := fmt.Sprintf("%s on %s previously ended with an uncertain remote outcome; current verification is %s (%s). Confirm the remote process has exited and reconcile this step in the saved state before resuming", step.ID, node.Name, verdict, evidence)
			return &NeedsAttentionError{Message: msg}
		}

		switch verdict {
		case state.Satisfied:
			log.Info("step already satisfied", "step", step.ID, "evidence", evidence)
			if err := o.Mgr.MarkStepVerified(node.Name, step.ID, evidence); err != nil {
				return err
			}
			continue
		case state.Unknown:
			msg := fmt.Sprintf("%s on %s: %s", step.ID, node.Name, evidence)
			_ = o.Mgr.FailStep(node.Name, step.ID, "needs attention: "+msg)
			return &NeedsAttentionError{Message: msg}
		}

		// NotSatisfied: if a previous run recorded success, invalidate this and
		// all later steps before re-running.
		if prev := nctx.State.Steps[step.ID]; prev != nil && prev.Status == state.StepSucceeded {
			log.Warn("recorded success no longer holds; re-running", "step", step.ID, "evidence", evidence)
			if err := o.Mgr.ResetStep(node.Name, step.ID, evidence); err != nil {
				return err
			}
		}

		if err := o.Mgr.BeginStep(node.Name, step.ID); err != nil {
			return err
		}
		start := time.Now()
		log.Info("step starting", "step", step.ID, "evidence", evidence)
		err := step.Execute(nctx)
		if err != nil {
			var uncertain *executor.RemoteExecutionUncertainError
			if errors.As(err, &uncertain) {
				msg := err.Error()
				_ = o.Mgr.FailStep(node.Name, step.ID, msg)
				return &NeedsAttentionError{Message: fmt.Sprintf("%s on %s: %s; inspect the remote process and node state before resuming", step.ID, node.Name, msg)}
			}
			if ctx.Err() != nil {
				_ = o.Mgr.InterruptStep(node.Name, step.ID, err.Error())
				return ctx.Err()
			}
			_ = o.Mgr.FailStep(node.Name, step.ID, err.Error())
			return fmt.Errorf("node %s step %s: %w", node.Name, step.ID, err)
		}
		if err := o.Mgr.CompleteStep(node.Name, step.ID, ""); err != nil {
			return err
		}
		if step.ID == state.StepNodeReady {
			if cn, cerr := o.Client.Node(ctx, node.Name); cerr == nil {
				_ = o.Mgr.Update(func(st *state.StageState) {
					if n := st.Node(node.Name); n != nil {
						n.KubeletVersion = cn.KubeletVersion
					}
				})
			}
		}
		log.Info("step completed", "step", step.ID, "duration", time.Since(start).Round(time.Millisecond))
	}
	return nil
}

func nodeExecutionLogger(base *slog.Logger, node config.Node, nodeLog func(string) *slog.Logger) *slog.Logger {
	if base == nil {
		base = slog.Default()
	}
	if nodeLog != nil {
		// Logger.Node already binds node=<name>; add only the role here.
		return nodeLog(node.Name).With("role", string(node.Role))
	}
	return base.With("node", node.Name, "role", string(node.Role))
}

func (o *Orchestrator) repoFor(ex executor.Executor, node config.Node) *repository.Manager {
	return repository.New(ex, node.Name, repository.Options{
		RepoBase:           o.RT.Config.Repo.BaseURL,
		KeyringPath:        o.RT.Config.Repo.KeyringPath,
		SourceFilePath:     o.RT.Config.Repo.SourceFilePath,
		APTUpdateRetries:   o.RT.Config.Repo.APTUpdateRetries,
		APTTimeout:         o.RT.Config.Repo.APTCommandTimeout,
		LockTimeoutSeconds: o.RT.Config.Repo.LockTimeoutSeconds,
	}, o.Log)
}

// --- gates and verification -------------------------------------------------

func (o *Orchestrator) gateForNode(ctx context.Context, node string) error {
	if o.RT.Config.Etcd.HealthcheckRequired {
		if o.Etcd == nil {
			return fmt.Errorf("etcd health is required but no etcd checker is configured")
		}
		h, err := o.Etcd.Health(ctx)
		if err != nil {
			return fmt.Errorf("etcd health: %w", err)
		}
		if h == nil {
			return fmt.Errorf("etcd health checker returned no observation")
		}
		if err := h.Ready(); err != nil {
			return err
		}
		if o.RT.Config.Etcd.Type == config.EtcdStacked && node != "" {
			n, ok := o.RT.NodeByName(node)
			if !ok {
				return fmt.Errorf("node %s is not present in the upgrade inventory; cannot determine whether it has a stacked etcd member", node)
			}
			if n.IsControlPlane() {
				m, found := h.MemberOnNode(node)
				if !found {
					return fmt.Errorf("etcd member for control-plane node %s was not found; refusing to continue", node)
				}
				if !m.Healthy {
					return fmt.Errorf("etcd member on %s is unhealthy: %s", node, m.Error)
				}
			}
		}
	}
	checks, err := o.Client.ReadyZ(ctx)
	if err != nil {
		return fmt.Errorf("API server readyz: %w", err)
	}
	if len(checks) == 0 {
		return fmt.Errorf("API server readyz returned no checks")
	}
	var bad []string
	for _, c := range checks {
		if strings.TrimSpace(c.Name) == "" {
			return fmt.Errorf("API server readyz returned a check with no name")
		}
		if !c.OK {
			bad = append(bad, c.Name)
		}
	}
	if len(bad) > 0 {
		return fmt.Errorf("API server readyz failing: %s", strings.Join(bad, ", "))
	}
	return nil
}

func (o *Orchestrator) verifyEtcdAndAPI(ctx context.Context, node, when string) error {
	if err := o.gateForNode(ctx, node); err != nil {
		return fmt.Errorf("cluster verification %s: %w", when, err)
	}
	return nil
}

func (o *Orchestrator) assertAPIServers(ctx context.Context) error {
	nodes, err := o.Client.Nodes(ctx)
	if err != nil {
		return fmt.Errorf("list nodes while verifying API servers: %w", err)
	}
	observed := 0
	for _, n := range nodes {
		if n.IsControlPlane { observed++ }
	}
	expected := len(o.RT.ControlPlanes())
	if expected == 0 || observed != expected {
		return fmt.Errorf("API server verification incomplete: observed %d control-plane nodes, inventory expects %d", observed, expected)
	}
	engine := health.New(o.Client, o.RT.Config, o.Plan.Target, o.Log)
	results := engine.ControlPlaneVersionChecks(ctx)
	o.recordChecks(results)
	for _, r := range results {
		if r.Blocking() {
			return fmt.Errorf("API server version check failed or could not be verified: %s: %s", r.Title, r.Detail)
		}
	}
	return nil
}

func (o *Orchestrator) now() time.Time {
	if o.Now != nil {
		return o.Now()
	}
	return time.Now()
}

func (o *Orchestrator) sleep(ctx context.Context, d time.Duration) error {
	if d <= 0 {
		return nil
	}
	if o.Wait != nil {
		return o.Wait(ctx, d)
	}
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}

// waitForNodeRecovery waits for a continuous healthy window before the next
// node is touched. Any blocking regression resets the window. It stops rather
// than proceeding when recovery cannot be observed within the configured limit.
func (o *Orchestrator) waitForNodeRecovery(ctx context.Context, node, phase string, cooldown time.Duration) error {
	cfg := o.RT.Config.Cooldown
	if cooldown < 0 || cfg.RecoveryTimeout <= 0 || cfg.CheckInterval <= 0 {
		return fmt.Errorf("invalid node recovery policy: cooldown=%s timeout=%s check_interval=%s",
			cooldown, cfg.RecoveryTimeout, cfg.CheckInterval)
	}
	if cooldown > cfg.RecoveryTimeout {
		return fmt.Errorf("node cooldown %s exceeds recovery timeout %s", cooldown, cfg.RecoveryTimeout)
	}

	log := o.Log
	if log == nil {
		log = slog.Default()
	}
	started := o.now()
	deadline := started.Add(cfg.RecoveryTimeout)
	var healthySince time.Time
	lastFailure := "no successful recovery observation"

	log.Info("post-upgrade recovery window started", "node", node, "phase", phase,
		"cooldown", cooldown, "recovery_timeout", cfg.RecoveryTimeout, "check_interval", cfg.CheckInterval)
	for {
		if err := ctx.Err(); err != nil {
			return err
		}

		var failures []string
		if err := o.verifyEtcdAndAPI(ctx, node, "during recovery after "+phase); err != nil {
			failures = append(failures, "etcd/API gate: "+err.Error())
		}
		engine := health.New(o.Client, o.RT.Config, o.Plan.Target, log)
		checks := engine.NodeRecoveryChecks(ctx)
		if o.Mgr != nil {
			o.recordChecks(checks)
		}
		for _, result := range health.BlockingFailures(checks) {
			failures = append(failures, result.Title+": "+result.Detail)
		}
		if err := ctx.Err(); err != nil {
			return err
		}

		now := o.now()
		if len(failures) == 0 {
			if healthySince.IsZero() {
				healthySince = now
				log.Info("post-upgrade health recovered; starting stable cooldown",
					"node", node, "phase", phase, "cooldown", cooldown)
			}
			stableFor := now.Sub(healthySince)
			if stableFor >= cooldown {
				log.Info("post-upgrade stable cooldown completed", "node", node, "phase", phase,
					"stable_for", stableFor, "elapsed", now.Sub(started))
				return nil
			}
			lastFailure = ""
		} else {
			healthySince = time.Time{}
			lastFailure = strings.Join(failures, " | ")
			log.Warn("post-upgrade health is not yet stable; recovery window will restart",
				"node", node, "phase", phase, "failures", lastFailure)
		}

		if !now.Before(deadline) {
			return fmt.Errorf("node %s did not recover within %s after %s: %s",
				node, cfg.RecoveryTimeout, phase, lastFailure)
		}

		delay := cfg.CheckInterval
		if !healthySince.IsZero() {
			remainingStable := cooldown - now.Sub(healthySince)
			if remainingStable > 0 && remainingStable < delay {
				delay = remainingStable
			}
		}
		if remaining := deadline.Sub(now); remaining < delay {
			delay = remaining
		}
		if err := o.sleep(ctx, delay); err != nil {
			return err
		}
	}
}

func (o *Orchestrator) finalVerify(ctx context.Context, target version.Version) error {
	engine := health.New(o.Client, o.RT.Config, target, o.Log)
	results := engine.Postflight(ctx)
	o.recordChecks(results)
	var blocking []string
	for _, r := range results {
		if r.Blocking() {
			blocking = append(blocking, fmt.Sprintf("%s: %s", r.Title, r.Detail))
		}
	}
	if len(blocking) > 0 {
		return fmt.Errorf("post-upgrade verification failed:\n  - %s", strings.Join(blocking, "\n  - "))
	}
	return nil
}

func (o *Orchestrator) recordChecks(results []health.Result) {
	now := time.Now().UTC()
	_ = o.Mgr.Update(func(st *state.StageState) {
		for _, r := range results {
			st.Checks = append(st.Checks, state.CheckRecord{
				ID:        r.ID,
				Title:     r.Title,
				Status:    string(r.Status),
				Severity:  string(r.Severity),
				Detail:    r.Detail,
				Evidence:  r.Evidence,
				CheckedAt: now,
			})
		}
	})
}

// RecordChecks is exported so the CLI can persist preflight results.
func (o *Orchestrator) RecordChecks(results []health.Result) { o.recordChecks(results) }
