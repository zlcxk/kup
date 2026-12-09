// Package upgrade implements planning, preflight collection and the upgrade
// state machine.
package upgrade

import (
	"context"
	"fmt"
	"log/slog"
	"strings"
	"time"

	"k8s-upgrade/internal/cluster"
	"k8s-upgrade/internal/config"
	"k8s-upgrade/internal/executor"
	"k8s-upgrade/internal/repository"
	"k8s-upgrade/internal/retry"
	"k8s-upgrade/internal/state"
	"k8s-upgrade/internal/version"
)

type NodeContext struct {
	Ctx      context.Context
	Node     config.Node
	From     version.Version
	Target   version.Version
	Exec     executor.Executor
	Cluster  cluster.Client
	Repo     *repository.Manager
	Cfg      *config.Config
	Log      *slog.Logger
	Packages map[string]string
	State    *state.NodeState
	Mgr      *state.Manager
	// Gate re-checks etcd and API server health before a node is uncordoned.
	Gate func(*NodeContext) error
}

// captureOriginalPackageHolds persists the pre-upgrade hold baseline before
// any package installation. HoldMode=restore must never infer that baseline
// from a node after a previous install may already have changed it.
func (c *NodeContext) captureOriginalPackageHolds() error {
	if c.State.PackageHolds != nil {
		return nil
	}
	packages := c.managedPackages()
	if c.Cfg.Exec.HoldMode == config.HoldRestore {
		for _, pkg := range packages {
			installed, err := c.Repo.PackageVersion(c.Ctx, pkg)
			if err != nil {
				return fmt.Errorf("cannot establish pre-upgrade hold baseline: query %s: %w", pkg, err)
			}
			if installed != "" && installed == c.Packages[pkg] {
				return fmt.Errorf("cannot reconstruct original hold state for %s because it is already at target version %s and no baseline was saved; refusing HoldMode=restore", pkg, installed)
			}
		}
	}
	holds, err := c.Repo.HoldState(c.Ctx, packages)
	if err != nil {
		return fmt.Errorf("capture original package holds: %w", err)
	}
	if err := c.updateNode(func(n *state.NodeState) {
		if n.PackageHolds == nil {
			n.PackageHolds = make(map[string]bool, len(holds))
			for pkg, held := range holds {
				n.PackageHolds[pkg] = held
			}
		}
	}); err != nil {
		return fmt.Errorf("persist original package holds: %w", err)
	}
	c.State.PackageHolds = holds
	return nil
}

func (c *NodeContext) updateNode(fn func(*state.NodeState)) error {
	return c.Mgr.Update(func(st *state.StageState) {
		if n := st.Node(c.Node.Name); n != nil {
			fn(n)
		}
	})
}

func (c *NodeContext) run(op executor.Op, path string, args []string, timeout time.Duration, killRemote bool, meta map[string]string) (*executor.Result, error) {
	return c.runContext(c.Ctx, op, path, args, timeout, killRemote, meta)
}

func (c *NodeContext) runContext(ctx context.Context, op executor.Op, path string, args []string, timeout time.Duration, killRemote bool, meta map[string]string) (*executor.Result, error) {
	cmd := executor.Command{
		Op:         op,
		Path:       path,
		Args:       args,
		Timeout:    timeout,
		KillRemote: killRemote,
		Meta:       meta,
		Desc:       path + " " + strings.Join(args, " "),
	}
	limit := c.Cfg.Exec.LogMaxOutputBytes
	if limit <= 0 || limit > 64*1024 {
		limit = 2000
	}
	res, err := c.Exec.Run(ctx, cmd)
	if res != nil {
		c.Log.Debug("command",
			"op", string(op),
			"command", res.Display,
			"exit", res.ExitCode,
			"duration", res.Duration.Round(time.Millisecond).String(),
			"stdout", tail(res.Stdout, limit),
			"stderr", tail(res.Stderr, limit),
		)
	}
	if err != nil {
		c.Log.Error("command failed", "op", string(op), "error", err)
	}
	return res, err
}

func (c *NodeContext) mustRun(op executor.Op, path string, args []string, timeout time.Duration, meta map[string]string) (string, error) {
	res, err := c.run(op, path, args, timeout, false, meta)
	if err != nil {
		return "", fmt.Errorf("run %s %s on %s: %w", path, strings.Join(args, " "), c.Node.Name, err)
	}
	if !res.OK() {
		return "", fmt.Errorf("%s %s on %s failed (exit %d): %s", path, strings.Join(args, " "), c.Node.Name, res.ExitCode, tail(res.Stderr, 500))
	}
	return res.Stdout, nil
}

func tail(s string, n int) string {
	s = strings.TrimSpace(s)
	if len(s) <= n {
		return s
	}
	return "..." + s[len(s)-n:]
}

func (c *NodeContext) isFirstControlPlane() bool { return c.Node.IsFirstControlPlane() }

func (c *NodeContext) serviceActive(ctx context.Context) (bool, error) {
	command := "systemctl is-active kubelet"
	var active bool
	outcome, err := retry.Do(ctx, retry.PolicyForTimeout(retry.ObservationPolicy, 30*time.Second), command, func(ctx context.Context) error {
		res, runErr := c.runContext(ctx, executor.OpSystemctl, "systemctl", []string{"is-active", "kubelet"}, 30*time.Second, true,
			map[string]string{"service": "kubelet", "action": "is-active"})
		if runErr != nil {
			return runErr
		}
		if res == nil {
			return fmt.Errorf("%s returned no command result", command)
		}
		state := strings.TrimSpace(res.Stdout)
		switch res.ExitCode {
		case 0:
			if state != "active" {
				return fmt.Errorf("%s exited 0 with unexpected state %q", command, state)
			}
			active = true
			return nil
		case 3:
			// systemctl uses exit code 3 for a known unit that is not active.
			active = false
			return nil
		default:
			return fmt.Errorf("%s failed (exit %d): %s", command, res.ExitCode, strings.TrimSpace(res.Stderr))
		}
	}, retry.IsTransientObservation, func(event retry.Event) {
		c.Log.Warn("transient read-only service observation failure; retrying",
			"node", c.Node.Name, "command", command, "attempt", event.Attempt,
			"next_attempt", event.Attempt+1, "delay", event.Delay, "error", event.Err)
	})
	if err != nil {
		return false, err
	}
	if outcome.Attempts > 1 {
		c.Log.Info("read-only service observation recovered", "node", c.Node.Name,
			"command", command, "attempts", outcome.Attempts,
			"duration", outcome.Elapsed.Round(time.Millisecond))
	}
	return active, nil
}

// waitAPIServer waits until the node's kube-apiserver static pod runs the
// target image.
func (c *NodeContext) waitAPIServer(timeout time.Duration) error {
	pod := "kube-apiserver-" + c.Node.Name
	want := c.Target.Short()
	deadline := time.Now().Add(timeout)
	var last string
	for {
		probeCtx, cancel := context.WithDeadline(c.Ctx, deadline)
		image, err := c.Cluster.PodImage(probeCtx, "kube-system", pod)
		cancel()
		if err == nil {
			tag := cluster.ImageTag(image)
			last = tag
			if tag == want {
				return nil
			}
		} else if !retry.IsTransientObservation(err) && !isResourceNotFound(err) {
			return fmt.Errorf("cannot observe %s while waiting for API server image %s: %w", pod, want, err)
		}
		if !time.Now().Before(deadline) {
			if last == "" {
				return fmt.Errorf("timed out waiting for %s to report %s (last observation error: %v)", pod, want, err)
			}
			return fmt.Errorf("timed out waiting for %s: image tag is %q, expected %q", pod, last, want)
		}
		select {
		case <-c.Ctx.Done():
			return c.Ctx.Err()
		case <-time.After(minDuration(5*time.Second, time.Until(deadline))):
		}
	}
}

func (c *NodeContext) waitNodeReady(timeout time.Duration) (string, error) {
	deadline := time.Now().Add(timeout)
	var last string
	for {
		probeCtx, cancel := context.WithDeadline(c.Ctx, deadline)
		node, err := c.Cluster.Node(probeCtx, c.Node.Name)
		cancel()
		if err == nil {
			last = fmt.Sprintf("ready=%t kubelet=%s", node.Ready, node.KubeletVersion)
			if node.Ready {
				v, perr := version.Parse(node.KubeletVersion)
				if perr == nil && v.Equal(c.Target) {
					return last, nil
				}
			}
		} else {
			last = "observation error: " + err.Error()
			if !retry.IsTransientObservation(err) {
				return last, fmt.Errorf("cannot observe node %s while waiting for Ready: %w", c.Node.Name, err)
			}
		}
		if !time.Now().Before(deadline) {
			return last, fmt.Errorf("node %s did not become Ready at %s within %s (%s)", c.Node.Name, c.Target, timeout, last)
		}
		select {
		case <-c.Ctx.Done():
			return last, c.Ctx.Err()
		case <-time.After(minDuration(5*time.Second, time.Until(deadline))):
		}
	}
}

func isResourceNotFound(err error) bool {
	if err == nil {
		return false
	}
	msg := strings.ToLower(err.Error())
	return strings.Contains(msg, "notfound") || strings.Contains(msg, "not found")
}

func minDuration(a, b time.Duration) time.Duration {
	if a < b {
		return a
	}
	if b < 0 {
		return 0
	}
	return b
}

func (c *NodeContext) kubeadmUpgradeArgs() []string {
	skip := c.Cfg.Exec.KubeadmSkipPhases
	if len(skip) == 0 {
		return nil
	}
	return []string{"--skip-phases=" + strings.Join(skip, ",")}
}
