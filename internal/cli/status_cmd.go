package cli

import (
	"errors"
	"fmt"
	"sort"

	"github.com/spf13/cobra"

	"k8s-upgrade/internal/state"
)

func (a *App) statusCmd() *cobra.Command {
	return &cobra.Command{
		Use:   "status",
		Short: "Show the current stage and per-node step status",
		Args:  cobra.NoArgs,
		RunE: func(cmd *cobra.Command, args []string) error {
			rt, err := a.loadConfig()
			if err != nil {
				return err
			}
			store := a.store(rt)
			cur, err := store.LoadCurrent(rt.Config.Cluster.Name)
			if err != nil {
				if errors.Is(err, state.ErrNotFound) {
					fmt.Println("No upgrade state found.")
					return nil
				}
				return err
			}
			st, recovered, err := store.Load(rt.Config.Cluster.Name, cur.TargetVersion)
			if err != nil {
				return err
			}
			if recovered {
				fmt.Println("warning: recovered state from .bak")
			}

			fmt.Printf("Cluster:      %s\n", st.Cluster)
			fmt.Printf("Stage:        %s\n", st.Stage)
			fmt.Printf("Status:       %s\n", st.Status)
			fmt.Printf("Phase:        %s\n", st.Phase)
			fmt.Printf("Started:      %s\n", st.StartedAt.Format("2006-01-02 15:04:05 MST"))
			fmt.Printf("Updated:      %s\n", st.UpdatedAt.Format("2006-01-02 15:04:05 MST"))
			if st.ResumeCount > 0 {
				fmt.Printf("Resumes:      %d\n", st.ResumeCount)
			}
			if st.EtcdBackup != nil {
				fmt.Printf("etcd backup:  %s (verified=%t, sha256=%s)\n", st.EtcdBackup.Path, st.EtcdBackup.Verified, st.EtcdBackup.SHA256)
			}
			if st.LastError != "" {
				fmt.Printf("Last error:   %s\n", st.LastError)
			}

			fmt.Printf("\nNodes:\n")
			for _, n := range st.Nodes {
				fmt.Printf("  %-28s %-14s %-10s %s\n", n.Name, n.Role, n.Status, n.CurrentStep)
				for _, id := range state.AllSteps {
					s := n.Steps[id]
					if s == nil || s.Status == state.StepPending {
						continue
					}
					line := fmt.Sprintf("      %-20s %s", id, s.Status)
					if s.Evidence != "" {
						line += "  " + s.Evidence
					}
					if s.Error != "" {
						line += "  error: " + s.Error
					}
					if s.ReconciledAt != nil {
						line += "  reconciled_at: " + s.ReconciledAt.Format("2006-01-02T15:04:05Z07:00")
						if s.ReconciliationNote != "" {
							line += "  reconciliation: " + s.ReconciliationNote
						}
					}
					fmt.Println(line)
				}
			}
			return nil
		},
	}
}

func (a *App) historyCmd() *cobra.Command {
	return &cobra.Command{
		Use:   "history",
		Short: "List recorded upgrade stages",
		Args:  cobra.NoArgs,
		RunE: func(cmd *cobra.Command, args []string) error {
			rt, err := a.loadConfig()
			if err != nil {
				return err
			}
			store := a.store(rt)
			stages, errs := store.ListStages(rt.Config.Cluster.Name)
			for _, e := range errs {
				fmt.Printf("warning: %v\n", e)
			}
			if len(stages) == 0 {
				fmt.Println("No stage history found.")
				return nil
			}
			sort.Slice(stages, func(i, j int) bool { return stages[i].StartedAt.Before(stages[j].StartedAt) })
			fmt.Printf("%-24s %-28s %-16s %-20s %s\n", "TARGET", "STAGE", "STATUS", "UPDATED", "ERROR")
			for _, st := range stages {
				errText := st.LastError
				if len(errText) > 40 {
					errText = errText[:40] + "..."
				}
				fmt.Printf("%-24s %-28s %-16s %-20s %s\n", st.TargetVersion, st.Stage, st.Status,
					st.UpdatedAt.Format("2006-01-02 15:04:05"), errText)
			}
			return nil
		},
	}
}
