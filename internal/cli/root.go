// Package cli wires the Cobra commands to the upgrade orchestration.
package cli

import (
	"bufio"
	"context"
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"path/filepath"
	"strings"
	"syscall"
	"time"

	"github.com/spf13/cobra"

	"k8s-upgrade/internal/cluster"
	"k8s-upgrade/internal/config"
	"k8s-upgrade/internal/etcd"
	"k8s-upgrade/internal/executor"
	"k8s-upgrade/internal/logger"
	"k8s-upgrade/internal/state"
)

type App struct {
	ToolVersion string

	EnvFile       string
	InventoryPath string
	StateDir      string
	LogDir        string
	Kubeconfig    string
	KubeContext   string
	Yes           bool
	Verbose       bool
}

func Execute(toolVersion string) int {
	app := &App{ToolVersion: toolVersion}
	root := app.rootCmd()
	root.SetOut(os.Stdout)
	root.SetErr(os.Stderr)
	if err := root.Execute(); err != nil {
		fmt.Fprintln(os.Stderr, "error:", err)
		return codeOf(err)
	}
	return ExitOK
}

func (a *App) rootCmd() *cobra.Command {
	root := &cobra.Command{
		Use:           "k8s-upgrade",
		Short:         "Kubernetes kubeadm upgrade orchestrator",
		Long:          "k8s-upgrade performs configuration-driven, resumable Kubernetes minor/patch upgrades using kubeadm over SSH.",
		SilenceUsage:  true,
		SilenceErrors: true,
		Version:       a.ToolVersion,
	}
	pf := root.PersistentFlags()
	pf.StringVar(&a.EnvFile, "env-file", ".env", "path to the .env configuration file")
	pf.StringVar(&a.InventoryPath, "inventory", "configs/inventory.yaml", "path to inventory.yaml")
	pf.StringVar(&a.StateDir, "state-dir", "", "override STATE_DIR")
	pf.StringVar(&a.LogDir, "log-dir", "", "override LOG_DIR")
	pf.StringVar(&a.Kubeconfig, "kubeconfig", "", "override KUBECONFIG")
	pf.StringVar(&a.KubeContext, "context", "", "override KUBE_CONTEXT")
	pf.BoolVar(&a.Yes, "yes", false, "skip the interactive stage approval")
	pf.BoolVarP(&a.Verbose, "verbose", "v", false, "enable debug logging")

	root.AddCommand(
		a.configCmd(),
		a.clusterCmd(),
		a.preflightCmd(),
		a.planCmd(),
		a.runCmd(),
		a.resumeCmd(),
		a.reconcileCmd(),
		a.statusCmd(),
		a.historyCmd(),
		a.reportCmd(),
	)
	return root
}

// --- shared helpers ---------------------------------------------------------

func (a *App) loadConfig() (*config.Runtime, error) {
	rt, err := config.Load(a.EnvFile, a.InventoryPath)
	if err != nil {
		return nil, withCode(ExitUsage, err)
	}
	if a.Kubeconfig != "" {
		rt.Config.Cluster.Kubeconfig = a.Kubeconfig
	}
	if a.KubeContext != "" {
		rt.Config.Cluster.KubeContext = a.KubeContext
	}
	if a.StateDir != "" {
		rt.Config.Paths.StateDir = a.StateDir
	}
	if a.LogDir != "" {
		rt.Config.Paths.LogDir = a.LogDir
	}
	return rt, nil
}

func (a *App) newLogger(rt *config.Runtime, runName string) (*logger.Logger, string, error) {
	dir := filepath.Join(rt.Config.Paths.LogDir, rt.Config.Cluster.Name, runName)
	lg, err := a.newLoggerAt(dir)
	return lg, dir, err
}

func (a *App) newLoggerAt(dir string) (*logger.Logger, error) {
	level := slog.LevelInfo
	if a.Verbose {
		level = slog.LevelDebug
	}
	return logger.New(dir, os.Stdout, level)
}

func (a *App) buildExecutors(rt *config.Runtime) map[string]executor.Executor {
	out := make(map[string]executor.Executor, len(rt.Nodes))
	for _, n := range rt.Nodes {
		controlDir := ""
		if rt.Config.SSH.Multiplex {
			controlDir = filepath.Join(rt.Config.Paths.StateDir, rt.Config.Cluster.Name, "ssh")
			_ = os.MkdirAll(controlDir, 0o700)
		}
		out[n.Name] = executor.NewSSH(n.Address, executor.SSHConfig{
			User:           n.SSHUser,
			Port:           n.SSHPort,
			KeyPath:        n.SSHKey,
			KnownHostsFile: n.SSHKnownHosts,
			ConnectTimeout: rt.Config.SSH.ConnectTimeout,
			CommandTimeout: rt.Config.SSH.CommandTimeout,
			Multiplex:      rt.Config.SSH.Multiplex,
			ControlDir:     controlDir,
		})
	}
	return out
}

func (a *App) buildEtcd(rt *config.Runtime, cl cluster.Client, execs map[string]executor.Executor,
	local executor.Executor, log *slog.Logger) (etcd.Checker, error) {

	switch rt.Config.Etcd.Type {
	case config.EtcdStacked:
		cps := rt.ControlPlanes()
		names := make([]string, len(cps))
		for i, n := range cps {
			names[i] = n.Name
		}
		return etcd.NewStacked(cl, execs, names, rt.Config.Etcd.RequireAllHealthy,
			string(rt.Config.Etcd.SnapshotMethod), rt.Config.Etcd.SnapshotTimeout, log), nil
	case config.EtcdExternal:
		return etcd.NewExternal(local, etcd.ExternalOptions{
			EtcdctlBin: rt.Config.Etcd.EtcdctlBin,
			Endpoints:  rt.Config.Etcd.External.Endpoints,
			CAFile:     rt.Config.Etcd.External.CAFile,
			CertFile:   rt.Config.Etcd.External.CertFile,
			KeyFile:    rt.Config.Etcd.External.KeyFile,
			RequireAll: rt.Config.Etcd.RequireAllHealthy,
			Timeout:    rt.Config.Etcd.SnapshotTimeout,
		}, log)
	default:
		return nil, fmt.Errorf("unsupported ETCD_TYPE %q", rt.Config.Etcd.Type)
	}
}

func (a *App) signalContext() (context.Context, context.CancelFunc) {
	return signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
}

func (a *App) approve(required bool, target string) error {
	if !required || a.Yes {
		fmt.Println("\nApproval skipped (REQUIRE_STAGE_APPROVAL=false or --yes).")
		return nil
	}
	fmt.Printf("\nType the stage target (%s) to start the upgrade, or press Ctrl+C to abort: ", target)
	reader := bufio.NewReader(os.Stdin)
	line, err := reader.ReadString('\n')
	if err != nil {
		return fmt.Errorf("approval aborted: %w", err)
	}
	if strings.TrimSpace(line) != target {
		return fmt.Errorf("approval rejected: expected %q", target)
	}
	return nil
}

func (a *App) runDir(rt *config.Runtime, target string) string {
	return filepath.Join(rt.Config.Paths.LogDir, rt.Config.Cluster.Name, time.Now().Format("2006-01-02")+"-"+target)
}

func (a *App) store(rt *config.Runtime) *state.Store {
	return state.NewStore(rt.Config.Paths.StateDir)
}
