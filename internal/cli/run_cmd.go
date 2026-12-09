package cli

import (
	"errors"
	"fmt"
	"os"
	"time"

	"github.com/spf13/cobra"

	"k8s-upgrade/internal/cluster"
	"k8s-upgrade/internal/config"
	"k8s-upgrade/internal/executor"
	"k8s-upgrade/internal/report"
	"k8s-upgrade/internal/state"
	"k8s-upgrade/internal/upgrade"
	"k8s-upgrade/internal/version"
)

func (a *App) runCmd() *cobra.Command {
	var target string
	var dryRun, execute bool
	cmd := &cobra.Command{
		Use:   "run",
		Short: "Plan and execute one upgrade stage",
		Args:  cobra.NoArgs,
		RunE: func(cmd *cobra.Command, args []string) error {
			return a.doRun(target, dryRun, execute)
		},
	}
	cmd.Flags().StringVar(&target, "version", "", "target Kubernetes version (e.g. 1.34.13)")
	cmd.Flags().BoolVar(&dryRun, "dry-run", false, "plan and verify without changing anything")
	cmd.Flags().BoolVar(&execute, "execute", false, "force execution even if EXECUTION_MODE is not run")
	return cmd
}

func (a *App) doRun(target string, dryRun, execute bool) error {
	if target == "" {
		return withCode(ExitUsage, fmt.Errorf("--version is required"))
	}
	tv, err := version.Parse(target)
	if err != nil {
		return withCode(ExitUsage, err)
	}
	rt, err := a.loadConfig()
	if err != nil {
		return err
	}
	mode := rt.Config.Exec.Mode
	switch {
	case dryRun:
		mode = config.ModeDryRun
	case execute:
		mode = config.ModeRun
	case mode == config.ModePreflight:
		fmt.Println("EXECUTION_MODE=preflight: running preflight and plan only. Pass --execute to upgrade.")
		mode = config.ModeDryRun
	}

	store := a.store(rt)
	if mode == config.ModeRun {
		lock, lerr := state.AcquireLock(store.LockPath(rt.Config.Cluster.Name))
		if lerr != nil {
			return lerr
		}
		defer lock.Release()

		if existing, _, lerr := store.Load(rt.Config.Cluster.Name, tv.String()); lerr == nil {
			if existing.Status == state.StatusCompleted {
				return withCode(ExitConflict, fmt.Errorf("stage %s is already completed", tv))
			}
			return withCode(ExitConflict, fmt.Errorf("stage %s already exists in state %s; use `k8s-upgrade resume --version %s`", tv, existing.Status, tv))
		} else if !errors.Is(lerr, state.ErrNotFound) {
			return withCode(ExitConflict, lerr)
		}
	}

	lg, runDir, err := a.newLogger(rt, time.Now().Format("2006-01-02")+"-"+tv.String())
	if err != nil {
		return err
	}
	defer lg.Close()
	log := lg.Global()

	ctx, cancel := a.signalContext()
	defer cancel()

	local := executor.NewLocal()
	client := cluster.NewKubectl(local, rt.Config.Cluster.Kubeconfig, rt.Config.Cluster.KubeContext, log)
	execs := a.buildExecutors(rt)
	etcdChecker, err := a.buildEtcd(rt, client, execs, local, log)
	if err != nil {
		return withCode(ExitUsage, err)
	}

	fmt.Printf("Preflight for %s -> %s\n\n", rt.Config.Cluster.ExpectedCurrent, tv)
	obs, err := upgrade.Collect(ctx, rt, tv, client, execs, etcdChecker, log, upgrade.CollectOptions{Strict: true})
	if err != nil {
		return withCode(ExitBlocked, err)
	}
	printChecks(obs.Checks)
	summarizeChecks(obs.Checks)
	printExecutionRecommendations(obs.ExecutionRecommendations)
	if err := checkBlocking(obs.Checks); err != nil {
		return err
	}

	plan, err := upgrade.BuildPlan(rt, tv, obs.Packages, obs.Risks)
	if err != nil {
		return withCode(ExitUsage, err)
	}
	fmt.Printf("\n%s", plan.Render())

	if mode != config.ModeRun {
		fmt.Println("\nDry-run: no changes were made. Re-run with --execute (and EXECUTION_MODE=run) to upgrade.")
		return nil
	}

	if err := a.approve(rt.Config.Exec.RequireApproval, tv.String()); err != nil {
		return withCode(ExitUsage, err)
	}

	st := a.newStage(rt, tv, plan, obs, runDir)
	if err := store.Save(st); err != nil {
		return err
	}
	mgr := state.NewManager(store, st)

	orch := &upgrade.Orchestrator{
		RT:      rt,
		Client:  client,
		Etcd:    etcdChecker,
		Execs:   execs,
		Log:     log,
		Mgr:     mgr,
		Plan:    plan,
		NodeLog: lg.Node,
	}
	orch.RecordChecks(obs.Checks)

	runErr := orch.Run(ctx)
	a.writeReport(mgr.Stage(), runDir)
	if runErr != nil {
		fmt.Fprintln(os.Stderr, "\nUpgrade stopped. State has been saved; cordoned nodes are intentionally left cordoned.")
		fmt.Fprintf(os.Stderr, "After reviewing the failure, continue with:\n  k8s-upgrade resume --version %s\n", tv)
	}
	return runErr
}

func (a *App) resumeCmd() *cobra.Command {
	var target string
	cmd := &cobra.Command{
		Use:   "resume",
		Short: "Resume an interrupted or failed stage after reconciling real state",
		Args:  cobra.NoArgs,
		RunE: func(cmd *cobra.Command, args []string) error {
			if target == "" {
				return withCode(ExitUsage, fmt.Errorf("--version is required"))
			}
			tv, err := version.Parse(target)
			if err != nil {
				return withCode(ExitUsage, err)
			}
			rt, err := a.loadConfig()
			if err != nil {
				return err
			}

			store := a.store(rt)
			lock, err := state.AcquireLock(store.LockPath(rt.Config.Cluster.Name))
			if err != nil {
				return err
			}
			defer lock.Release()

			st, recovered, err := store.Load(rt.Config.Cluster.Name, tv.String())
			if err != nil {
				return withCode(ExitUsage, fmt.Errorf("no resumable state for %s: %w", tv, err))
			}
			if recovered {
				fmt.Fprintln(os.Stderr, "warning: primary state file was corrupt; recovered from .bak")
			}
			if st.Status == state.StatusCompleted {
				return withCode(ExitUsage, fmt.Errorf("stage %s is already completed", tv))
			}
			if st.TargetVersion != tv.String() {
				return withCode(ExitUsage, fmt.Errorf("state target %s does not match requested %s", st.TargetVersion, tv))
			}

			packages := packagesFromState(st)
			if len(packages) == 0 {
				return withCode(ExitUsage, fmt.Errorf("state has no approved package versions; cannot resume safely"))
			}
			plan, err := upgrade.BuildPlan(rt, tv, packages, nil)
			if err != nil {
				return withCode(ExitUsage, err)
			}
			if st.PlanHash != "" && plan.Hash != st.PlanHash {
				return withCode(ExitConflict, fmt.Errorf("configuration or inventory changed since approval (state hash %s, rebuilt %s); create a new plan instead of resuming", st.PlanHash, plan.Hash))
			}

			runDir := st.RunDir
			if runDir == "" {
				runDir = a.runDir(rt, tv.String())
			}
			lg, err := a.newLoggerAt(runDir)
			if err != nil {
				return err
			}
			defer lg.Close()
			log := lg.Global()

			ctx, cancel := a.signalContext()
			defer cancel()

			local := executor.NewLocal()
			client := cluster.NewKubectl(local, rt.Config.Cluster.Kubeconfig, rt.Config.Cluster.KubeContext, log)
			execs := a.buildExecutors(rt)
			etcdChecker, err := a.buildEtcd(rt, client, execs, local, log)
			if err != nil {
				return withCode(ExitUsage, err)
			}

			fmt.Printf("Reconciling state for %s (previous status: %s, resume #%d)\n\n", st.Stage, st.Status, st.ResumeCount+1)
			obs, err := upgrade.Observe(ctx, rt, tv, client, etcdChecker, log)
			if err != nil {
				return withCode(ExitBlocked, err)
			}
			printChecks(obs.Checks)
			summarizeChecks(obs.Checks)
			printExecutionRecommendations(obs.ExecutionRecommendations)
			if err := checkBlocking(obs.Checks); err != nil {
				return err
			}

			if err := mgrIncrementResume(store, st); err != nil {
				return err
			}
			mgr := state.NewManager(store, st)
			orch := &upgrade.Orchestrator{
				RT:     rt,
				Client: client,
				Etcd:   etcdChecker,
				Execs:  execs,
				Log:    log,
				Mgr:    mgr,
				Plan:   plan,
			}
			orch.RecordChecks(obs.Checks)

			runErr := orch.Run(ctx)
			a.writeReport(mgr.Stage(), runDir)
			if runErr != nil {
				fmt.Fprintln(os.Stderr, "\nUpgrade stopped. State has been saved; cordoned nodes are intentionally left cordoned.")
				fmt.Fprintf(os.Stderr, "After reviewing the failure, retry with:\n  k8s-upgrade resume --version %s\n", tv)
			}
			return runErr
		},
	}
	cmd.Flags().StringVar(&target, "version", "", "target version of the interrupted stage")
	return cmd
}

func mgrIncrementResume(store *state.Store, st *state.StageState) error {
	st.ResumeCount++
	return store.Save(st)
}

func (a *App) newStage(rt *config.Runtime, target version.Version, plan *upgrade.Plan, obs *upgrade.Observation, runDir string) *state.StageState {
	start := obs.ExpectedStart
	if start.IsZero() {
		start = rt.Config.Cluster.ExpectedCurrent
	}
	nodes := make([]state.NodeState, 0, len(rt.Nodes))
	for _, n := range rt.Nodes {
		ns := state.NewNodeState(n.Name, string(n.Role), n.Address, start.String(), target.String())
		if cn, ok := obs.NodeByName(n.Name); ok {
			ns.OriginallyUnschedulable = cn.Unschedulable
		}
		ns.Packages = plan.NodePackages(n.Name)
		nodes = append(nodes, ns)
	}
	st := state.NewStage(rt.Config.Cluster.Name, start.String(), target.String(),
		nodes, a.ToolVersion, executionHost(), rt.Config.Cluster.KubeContext)
	st.PlanHash = plan.Hash
	st.RunDir = runDir
	now := time.Now().UTC()
	st.ApprovedAt = &now
	st.Status = state.StatusApproved
	return st
}

func executionHost() string {
	h, err := os.Hostname()
	if err != nil {
		return "unknown"
	}
	return h
}

func (a *App) writeReport(st *state.StageState, dir string) {
	if st == nil {
		return
	}
	r := report.Build(st)
	mdPath, jsonPath, err := report.Write(r, dir)
	if err != nil {
		fmt.Fprintf(os.Stderr, "warning: failed to write report: %v\n", err)
		return
	}
	fmt.Printf("\nStage status: %s\nReport: %s\n        %s\n", st.Status, mdPath, jsonPath)
}
