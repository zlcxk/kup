package cli

import (
	"context"
	"fmt"
	"os"
	"time"

	"github.com/spf13/cobra"

	"k8s-upgrade/internal/cluster"
	"k8s-upgrade/internal/executor"
	"k8s-upgrade/internal/health"
)

func (a *App) clusterCmd() *cobra.Command {
	cmd := &cobra.Command{
		Use:   "cluster",
		Short: "Cluster information",
	}
	cmd.AddCommand(&cobra.Command{
		Use:   "info",
		Short: "Show cluster and node information (read-only)",
		Args:  cobra.NoArgs,
		RunE: func(cmd *cobra.Command, args []string) error {
			rt, err := a.loadConfig()
			if err != nil {
				return err
			}
			lg, _, err := a.newLogger(rt, time.Now().Format("2006-01-02")+"-cluster-info")
			if err != nil {
				return err
			}
			defer lg.Close()
			log := lg.Global()

			ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
			defer cancel()

			local := executor.NewLocal()
			client := cluster.NewKubectl(local, rt.Config.Cluster.Kubeconfig, rt.Config.Cluster.KubeContext, log)

			sv, err := client.ServerVersion(ctx)
			if err != nil {
				return fmt.Errorf("API server unreachable: %w", err)
			}
			nodes, err := client.Nodes(ctx)
			if err != nil {
				return err
			}
			cp, workers := 0, 0
			for _, n := range nodes {
				if n.IsControlPlane {
					cp++
				} else {
					workers++
				}
			}
			fmt.Printf("Cluster:      %s\n", rt.Config.Cluster.Name)
			fmt.Printf("API server:   %s\n", sv)
			fmt.Printf("Kubeconfig:   %s\n", rt.Config.Cluster.Kubeconfig)
			fmt.Printf("Nodes:        %d (control plane %d, worker %d)\n", len(nodes), cp, workers)
			fmt.Printf("etcd type:    %s\n", rt.Config.Etcd.Type)
			fmt.Printf("Inventory:    %d nodes (%s)\n\n", len(rt.Nodes), a.InventoryPath)

			fmt.Printf("%-28s %-14s %-16s %-7s %-12s %s\n", "NODE", "ROLE", "ADDRESS", "READY", "KUBELET", "STATUS")
			for _, n := range nodes {
				role := "worker"
				if n.IsControlPlane {
					role = "control-plane"
				}
				status := ""
				if n.Unschedulable {
					status = "SchedulingDisabled"
				}
				fmt.Printf("%-28s %-14s %-16s %-7t %-12s %s\n", n.Name, role, n.InternalIP, n.Ready, n.KubeletVersion, status)
			}

			engine := health.New(client, rt.Config, rt.Config.Cluster.UpgradeVersions[0], log)
			fmt.Printf("\nCilium:\n")
			for _, r := range engine.CiliumChecks(ctx) {
				fmt.Printf("  [%s] %s: %s\n", r.Status, r.Title, r.Detail)
			}
			if len(rt.Warnings) > 0 {
				fmt.Fprintf(os.Stderr, "\nWarnings: %v\n", rt.Warnings)
			}
			return nil
		},
	})
	return cmd
}
