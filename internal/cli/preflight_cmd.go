package cli

import (
	"context"
	"fmt"
	"time"

	"github.com/spf13/cobra"

	"k8s-upgrade/internal/cluster"
	"k8s-upgrade/internal/config"
	"k8s-upgrade/internal/executor"
	"k8s-upgrade/internal/state"
	"k8s-upgrade/internal/upgrade"
	"k8s-upgrade/internal/version"
)

// nextPreflightTarget picks the stage a preflight should target: the
// in-progress stage if one exists, otherwise the entry after the last
// completed stage, otherwise the first chain entry.
func nextPreflightTarget(rt *config.Runtime) version.Version {
	chain := rt.Config.Cluster.UpgradeVersions
	target := chain[0]
	store := state.NewStore(rt.Config.Paths.StateDir)
	cur, err := store.LoadCurrent(rt.Config.Cluster.Name)
	if err != nil {
		return target
	}
	st, _, err := store.Load(rt.Config.Cluster.Name, cur.TargetVersion)
	if err != nil {
		return target
	}
	last, perr := version.Parse(cur.TargetVersion)
	if perr != nil {
		return target
	}
	if st.Status != state.StatusCompleted {
		return last
	}
	for i, v := range chain {
		if v.Equal(last) && i+1 < len(chain) {
			return chain[i+1]
		}
	}
	return last
}

func (a *App) preflightCmd() *cobra.Command {
	return &cobra.Command{
		Use:   "preflight",
		Short: "Run read-only preflight checks for the next upgrade stage",
		Args:  cobra.NoArgs,
		RunE: func(cmd *cobra.Command, args []string) error {
			rt, err := a.loadConfig()
			if err != nil {
				return err
			}
			target := nextPreflightTarget(rt)

			lg, _, err := a.newLogger(rt, time.Now().Format("2006-01-02")+"-preflight")
			if err != nil {
				return err
			}
			defer lg.Close()
			log := lg.Global()

			ctx, cancel := context.WithTimeout(context.Background(), 30*time.Minute)
			defer cancel()

			local := executor.NewLocal()
			client := cluster.NewKubectl(local, rt.Config.Cluster.Kubeconfig, rt.Config.Cluster.KubeContext, log)
			execs := a.buildExecutors(rt)
			etcdChecker, err := a.buildEtcd(rt, client, execs, local, log)
			if err != nil {
				return withCode(ExitUsage, err)
			}

			fmt.Printf("Preflight for %s -> %s\n\n", rt.Config.Cluster.ExpectedCurrent, target)
			obs, err := upgrade.Collect(ctx, rt, target, client, execs, etcdChecker, log, upgrade.CollectOptions{Strict: true})
			if err != nil {
				return withCode(ExitBlocked, err)
			}
			printChecks(obs.Checks)
			summarizeChecks(obs.Checks)
			printExecutionRecommendations(obs.ExecutionRecommendations)
			if err := checkBlocking(obs.Checks); err != nil {
				return err
			}
			fmt.Println("\nPreflight passed.")
			return nil
		},
	}
}
