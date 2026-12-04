package cli

import (
	"fmt"
	"sort"

	"github.com/spf13/cobra"
)

func (a *App) configCmd() *cobra.Command {
	cmd := &cobra.Command{
		Use:   "config",
		Short: "Configuration commands",
	}
	cmd.AddCommand(&cobra.Command{
		Use:   "validate",
		Short: "Validate .env and inventory.yaml without touching the cluster",
		Args:  cobra.NoArgs,
		RunE: func(cmd *cobra.Command, args []string) error {
			rt, err := a.loadConfig()
			if err != nil {
				return err
			}
			cfg := rt.Config
			fmt.Printf("Configuration OK\n\n")
			fmt.Printf("Cluster:        %s\n", cfg.Cluster.Name)
			fmt.Printf("Current:        %s\n", cfg.Cluster.ExpectedCurrent)
			fmt.Printf("Targets:        %s\n", cfg.Cluster.UpgradeVersions.String())
			fmt.Printf("Kubeconfig:     %s (context %q)\n", cfg.Cluster.Kubeconfig, cfg.Cluster.KubeContext)
			fmt.Printf("Repository:     %s\n", cfg.Repo.BaseURL)
			fmt.Printf("Keyring:        %s\n", cfg.Repo.KeyringPath)
			fmt.Printf("Source file:    %s\n", cfg.Repo.SourceFilePath)
			fmt.Printf("SSH user/port:  %s/%d\n", cfg.SSH.User, cfg.SSH.Port)
			fmt.Printf("SSH key:        %s\n", cfg.SSH.PrivateKey)
			fmt.Printf("etcd type:      %s\n", cfg.Etcd.Type)
			fmt.Printf("Snapshot dir:   %s\n", cfg.Etcd.SnapshotDir)
			fmt.Printf("Execution mode: %s (approval required: %t)\n", cfg.Exec.Mode, cfg.Exec.RequireApproval)
			fmt.Printf("Hold mode:      %s\n", cfg.Exec.HoldMode)
			fmt.Printf("State/log dir:  %s / %s\n", cfg.Paths.StateDir, cfg.Paths.LogDir)

			fmt.Printf("\nNodes (%d):\n", len(rt.Nodes))
			for _, n := range rt.Nodes {
				first := ""
				if n.IsFirstControlPlane() {
					first = " (first)"
				}
				fmt.Printf("  %-28s %-20s %-24s%s\n", n.Name, n.Role, n.Address, first)
			}

			if len(rt.Warnings) > 0 {
				warnings := append([]string(nil), rt.Warnings...)
				sort.Strings(warnings)
				fmt.Printf("\nWarnings:\n")
				for _, w := range warnings {
					fmt.Printf("  - %s\n", w)
				}
			}
			return nil
		},
	})
	return cmd
}
