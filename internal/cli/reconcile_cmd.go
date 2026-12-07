package cli

import (
	"fmt"
	"os"

	"github.com/spf13/cobra"

	"k8s-upgrade/internal/state"
	"k8s-upgrade/internal/version"
)

func (a *App) reconcileCmd() *cobra.Command {
	var target, node, step, note string
	var confirmed bool
	cmd := &cobra.Command{
		Use:   "reconcile",
		Short: "Acknowledge an uncertain operation after manual remote-state inspection",
		Long: "Use only after independently confirming the remote command has exited and inspecting the actual node/package state. This does not mark the step successful; the next resume re-verifies its postcondition.",
		Args: cobra.NoArgs,
		RunE: func(cmd *cobra.Command, args []string) error {
			if target == "" || node == "" || step == "" {
				return withCode(ExitUsage, fmt.Errorf("--version, --node and --step are required"))
			}
			if !confirmed {
				return withCode(ExitUsage, fmt.Errorf("--confirm-remote-complete is required; do not acknowledge an operation until its remote process has exited"))
			}
			if note == "" {
				return withCode(ExitUsage, fmt.Errorf("--note is required to record what was inspected"))
			}
			tv, err := version.Parse(target)
			if err != nil {
				return withCode(ExitUsage, err)
			}
			var stepID state.StepID
			for _, candidate := range state.AllSteps {
				if string(candidate) == step {
					stepID = candidate
					break
				}
			}
			if stepID == "" {
				return withCode(ExitUsage, fmt.Errorf("unknown step %q (allowed: %v)", step, state.AllSteps))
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
				return withCode(ExitUsage, fmt.Errorf("load stage state: %w", err))
			}
			if recovered {
				fmt.Fprintln(os.Stderr, "warning: primary state file was corrupt; recovered from .bak")
			}
			if st.Status == state.StatusCompleted {
				return withCode(ExitConflict, fmt.Errorf("stage %s is already completed", tv))
			}
			mgr := state.NewManager(store, st)
			if err := mgr.ReconcileStep(node, stepID, note); err != nil {
				return withCode(ExitConflict, err)
			}
			fmt.Printf("Reconciliation recorded for %s on %s. The step remains pending; resume will verify its postcondition before taking further action.\n", stepID, node)
			fmt.Printf("Continue with: k8s-upgrade resume --version %s\n", tv)
			return nil
		},
	}
	cmd.Flags().StringVar(&target, "version", "", "target version of the interrupted stage")
	cmd.Flags().StringVar(&node, "node", "", "node whose operation was reconciled")
	cmd.Flags().StringVar(&step, "step", "", "uncertain step ID")
	cmd.Flags().BoolVar(&confirmed, "confirm-remote-complete", false, "confirm the remote process has exited and actual state was inspected")
	cmd.Flags().StringVar(&note, "note", "", "operator inspection and reconciliation notes")
	return cmd
}
