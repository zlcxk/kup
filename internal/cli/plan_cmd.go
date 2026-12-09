package cli

import (
	"context"
	"fmt"
	"time"

	"github.com/spf13/cobra"

	"k8s-upgrade/internal/cluster"
	"k8s-upgrade/internal/executor"
	"k8s-upgrade/internal/upgrade"
	"k8s-upgrade/internal/version"
)

func (a *App) planCmd() *cobra.Command {
	var target string
	cmd := &cobra.Command{
		Use:   "plan",
		Short: "Generate the upgrade plan for one target version",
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
			lg, _, err := a.newLogger(rt, time.Now().Format("2006-01-02")+"-plan")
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
			return nil
		},
	}
	cmd.Flags().StringVar(&target, "version", "", "target Kubernetes version (e.g. 1.34.13)")
	return cmd
}
