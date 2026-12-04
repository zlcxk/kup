package cli

import (
	"fmt"

	"github.com/spf13/cobra"

	"k8s-upgrade/internal/report"
	"k8s-upgrade/internal/version"
)

func (a *App) reportCmd() *cobra.Command {
	var target, out string
	cmd := &cobra.Command{
		Use:   "report",
		Short: "Render the Markdown and JSON report for a stage",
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
			st, recovered, err := store.Load(rt.Config.Cluster.Name, tv.String())
			if err != nil {
				return withCode(ExitUsage, err)
			}
			if recovered {
				fmt.Println("warning: recovered state from .bak")
			}
			dir := out
			if dir == "" {
				dir = st.RunDir
			}
			if dir == "" {
				dir = a.runDir(rt, tv.String())
			}
			r := report.Build(st)
			mdPath, jsonPath, err := report.Write(r, dir)
			if err != nil {
				return err
			}
			fmt.Printf("Report written:\n  %s\n  %s\n", mdPath, jsonPath)
			return nil
		},
	}
	cmd.Flags().StringVar(&target, "version", "", "stage target version")
	cmd.Flags().StringVar(&out, "out", "", "output directory (defaults to the stage run directory)")
	return cmd
}
