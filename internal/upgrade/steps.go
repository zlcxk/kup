package upgrade

import (
	"context"
	"errors"
	"fmt"
	"sort"
	"strings"
	"time"

	"k8s-upgrade/internal/cluster"
	"k8s-upgrade/internal/executor"
	"k8s-upgrade/internal/repository"
	"k8s-upgrade/internal/retry"
	"k8s-upgrade/internal/state"
)

// Step couples a read-only verification with an idempotent execution.
type Step struct {
	ID       state.StepID
	Mutation bool // true when Execute may change remote cluster or package state
	Applies  func(*NodeContext) bool
	Verify  func(*NodeContext) (state.Verdict, string)
	Execute func(*NodeContext) error
}

func verifiable(v state.Verdict, evidence string) (state.Verdict, string) { return v, evidence }

// --- generic steps ----------------------------------------------------------

func repoConfiguredStep() Step {
	return Step{
		ID: state.StepRepoConfigured, Mutation: true,
		Verify: func(c *NodeContext) (state.Verdict, string) {
			want := c.Repo.SourceLine(c.Target)
			actual, err := c.Repo.ReadSource(c.Ctx)
			if err != nil {
				if strings.Contains(strings.ToLower(err.Error()), "no such file or directory") {
					return verifiable(state.NotSatisfied, "source file does not exist")
				}
				return verifiable(state.Unknown, "cannot determine repository source: "+err.Error())
			}
			if strings.TrimSpace(actual) != strings.TrimSpace(want) {
				return verifiable(state.NotSatisfied, "source file content differs from target minor repository")
			}
			return verifiable(state.Satisfied, c.Repo.RepoURL(c.Target))
		},
		Execute: func(c *NodeContext) error {
			return c.Repo.EnsureRepo(c.Ctx, c.Target)
		},
	}
}

func packagesVerifiedStep() Step {
	return Step{
		ID: state.StepPackagesVerified, Mutation: true,
		Verify: func(c *NodeContext) (state.Verdict, string) {
			if err := c.captureOriginalPackageHolds(); err != nil {
				return verifiable(state.Unknown, "cannot establish original package hold state: "+err.Error())
			}
			resolved, err := c.resolvePackages()
			if err != nil {
				var unavailable *repository.VersionUnavailableError
				if errors.As(err, &unavailable) {
					return verifiable(state.NotSatisfied, "approved package version is no longer available: "+err.Error())
				}
				return verifiable(state.Unknown, "cannot verify approved package availability: "+err.Error())
			}
			if diff := comparePackages(resolved, c.Packages); diff != "" {
				return verifiable(state.NotSatisfied, diff)
			}
			if err := c.Repo.SimulateInstall(c.Ctx, c.packageMap()); err != nil {
				return verifiable(state.Unknown, "cannot verify simulated package installation: "+err.Error())
			}
			return verifiable(state.Satisfied, formatPackages(c.Packages))
		},
		Execute: func(c *NodeContext) error {
			resolved, err := c.resolvePackages()
			if err != nil {
				// Package lists may simply be stale; refresh once.
				if uerr := c.Repo.AptUpdate(c.Ctx); uerr != nil {
					return fmt.Errorf("resolve packages: %v (apt-get update also failed: %v)", err, uerr)
				}
				resolved, err = c.resolvePackages()
				if err != nil {
					return fmt.Errorf("resolve packages: %w", err)
				}
			}
			if diff := comparePackages(resolved, c.Packages); diff != "" {
				return fmt.Errorf("repository no longer provides the approved versions: %s (refusing to change versions after approval)", diff)
			}
			if err := c.Repo.SimulateInstall(c.Ctx, c.packageMap()); err != nil {
				return fmt.Errorf("simulated install failed: %w", err)
			}
			return nil
		},
	}
}

func kubeadmInstalledStep() Step {
	return Step{
		ID: state.StepKubeadmInstalled, Mutation: true,
		Verify: func(c *NodeContext) (state.Verdict, string) {
			got, err := c.Repo.PackageVersion(c.Ctx, "kubeadm")
			if err != nil {
				return verifiable(state.Unknown, "cannot query kubeadm package version: "+err.Error())
			}
			want := c.Packages["kubeadm"]
			if got != want {
				return verifiable(state.NotSatisfied, fmt.Sprintf("kubeadm installed=%q target=%q", got, want))
			}
			return verifyPackageHolds(c, []string{"kubeadm"})
		},
		Execute: func(c *NodeContext) error {
			return c.Repo.Install(c.Ctx, map[string]string{"kubeadm": c.Packages["kubeadm"]}, repository.HoldMode(c.Cfg.Exec.HoldMode), c.State.PackageHolds)
		},
	}
}

func kubeadmUpgradedStep() Step {
	return Step{
		ID: state.StepKubeadmUpgraded, Mutation: true,
		Verify: func(c *NodeContext) (state.Verdict, string) {
			if c.Node.IsWorker() {
				// kubeadm upgrade node leaves no versioned artifact; reaching
				// the target kubelet package implies it already ran.
				got, err := c.Repo.PackageVersion(c.Ctx, "kubelet")
				if err != nil {
					return verifiable(state.Unknown, "cannot query kubelet package version: "+err.Error())
				}
				if got == c.Packages["kubelet"] {
					return verifiable(state.Satisfied, "kubelet already at target, kubeadm upgrade node considered done")
				}
				return verifiable(state.NotSatisfied, "kubelet not yet at target")
			}
			image, err := c.Cluster.PodImage(c.Ctx, "kube-system", "kube-apiserver-"+c.Node.Name)
			if err != nil {
				return verifiable(state.Unknown, "cannot read kube-apiserver pod: "+err.Error())
			}
			if strings.TrimSpace(image) == "" {
				return verifiable(state.Unknown, "kube-apiserver image is empty")
			}
			tag := imageTag(image)
			if tag == "" {
				return verifiable(state.Unknown, "cannot determine kube-apiserver image version from "+image)
			}
			if tag == c.Target.Short() {
				return verifiable(state.Satisfied, image)
			}
			return verifiable(state.NotSatisfied, fmt.Sprintf("kube-apiserver image tag %q, target %q", tag, c.Target.Short()))
		},
		Execute: func(c *NodeContext) error {
			if c.Node.IsWorker() {
				_, err := c.mustRun(executor.OpKubeadmNode, "kubeadm", append([]string{"upgrade", "node"}, c.kubeadmUpgradeArgs()...),
					c.Cfg.Exec.KubeadmUpgradeTimeout, nil)
				return err
			}
			if c.isFirstControlPlane() {
				planOut, err := c.mustRun(executor.OpKubeadmPlan, "kubeadm", []string{"upgrade", "plan"}, 10*time.Minute, nil)
				if err != nil {
					return err
				}
				c.Log.Info("kubeadm upgrade plan", "output", tail(planOut, 4000))
				args := append([]string{"upgrade", "apply", c.Target.Short(), "--yes"}, c.kubeadmUpgradeArgs()...)
				out, err := c.mustRun(executor.OpKubeadmApply, "kubeadm", args, c.Cfg.Exec.KubeadmUpgradeTimeout, nil)
				if err != nil {
					return err
				}
				c.Log.Info("kubeadm upgrade apply completed", "output", tail(out, 4000))
			} else {
				out, err := c.mustRun(executor.OpKubeadmNode, "kubeadm", append([]string{"upgrade", "node"}, c.kubeadmUpgradeArgs()...),
					c.Cfg.Exec.KubeadmUpgradeTimeout, nil)
				if err != nil {
					return err
				}
				c.Log.Info("kubeadm upgrade node completed", "output", tail(out, 4000))
			}
			if err := c.waitAPIServer(10 * time.Minute); err != nil {
				return err
			}
			return nil
		},
	}
}

func drainedStep() Step {
	return Step{
		ID: state.StepDrained, Mutation: true,
		Verify: func(c *NodeContext) (state.Verdict, string) {
			node, err := c.Cluster.Node(c.Ctx, c.Node.Name)
			if err != nil {
				return verifiable(state.Unknown, "cannot read node state: "+err.Error())
			}
			if !node.Unschedulable {
				return verifiable(state.NotSatisfied, "node is schedulable")
			}
			switch {
			case c.State.DrainedByTool:
				return verifiable(state.Satisfied, "drained by this tool")
			case c.State.CordonedByTool:
				return verifiable(state.NotSatisfied, "previous drain did not complete")
			case c.State.OriginallyUnschedulable:
				return verifiable(state.NotSatisfied, "node was cordoned before the upgrade; pods still need to be evicted")
			default:
				return verifiable(state.Unknown, "node is SchedulingDisabled but this tool did not cordon it; refusing to guess")
			}
		},
		Execute: func(c *NodeContext) error {
			if err := c.updateNode(func(n *state.NodeState) { n.CordonedByTool = true }); err != nil {
				return err
			}
			opts := clusterDrainOptions(c)
			if err := c.Cluster.Drain(c.Ctx, c.Node.Name, opts); err != nil {
				return fmt.Errorf("drain %s: %w", c.Node.Name, err)
			}
			return c.updateNode(func(n *state.NodeState) { n.DrainedByTool = true })
		},
	}
}

func kubeletInstalledStep() Step {
	return Step{
		ID: state.StepKubeletInstalled, Mutation: true,
		Verify: func(c *NodeContext) (state.Verdict, string) {
			packages := c.kubeletPackages()
			for _, pkg := range packages {
				got, err := c.Repo.PackageVersion(c.Ctx, pkg)
				if err != nil {
					return verifiable(state.Unknown, "cannot query "+pkg+" package version: "+err.Error())
				}
				if got != c.Packages[pkg] {
					return verifiable(state.NotSatisfied, fmt.Sprintf("%s installed=%q target=%q", pkg, got, c.Packages[pkg]))
				}
			}
			return verifyPackageHolds(c, packages)
		},
		Execute: func(c *NodeContext) error {
			return c.Repo.Install(c.Ctx, c.kubeletPackageMap(), repository.HoldMode(c.Cfg.Exec.HoldMode), c.State.PackageHolds)
		},
	}
}

func verifyPackageHolds(c *NodeContext, packages []string) (state.Verdict, string) {
	actual, err := c.Repo.HoldState(c.Ctx, packages)
	if err != nil {
		return verifiable(state.Unknown, "cannot verify package hold state: "+err.Error())
	}
	var mismatches []string
	for _, pkg := range packages {
		var expected bool
		switch repository.HoldMode(c.Cfg.Exec.HoldMode) {
		case repository.HoldEnforce:
			expected = true
		case repository.HoldRestore:
			var ok bool
			expected, ok = c.State.PackageHolds[pkg]
			if !ok {
				return verifiable(state.Unknown, "original hold state for "+pkg+" was not recorded")
			}
		default:
			return verifiable(state.Unknown, "unsupported package hold mode "+string(c.Cfg.Exec.HoldMode))
		}
		if actual[pkg] != expected {
			mismatches = append(mismatches, fmt.Sprintf("%s held=%t expected=%t", pkg, actual[pkg], expected))
		}
	}
	if len(mismatches) > 0 {
		return verifiable(state.NotSatisfied, "package hold policy is not satisfied: "+strings.Join(mismatches, ", "))
	}
	return verifiable(state.Satisfied, "package hold policy satisfied")
}

func kubeletRestartedStep() Step {
	return Step{
		ID: state.StepKubeletRestarted, Mutation: true,
		Verify: func(c *NodeContext) (state.Verdict, string) {
			active, err := c.serviceActive(c.Ctx)
			if err != nil {
				return verifiable(state.Unknown, "cannot determine kubelet service state: "+err.Error())
			}
			if !active {
				return verifiable(state.NotSatisfied, "kubelet is not active")
			}
			node, err := c.Cluster.Node(c.Ctx, c.Node.Name)
			if err != nil {
				return verifiable(state.Unknown, "cannot read node state: "+err.Error())
			}
			if node.KubeletVersion == c.Target.Short() || strings.TrimPrefix(node.KubeletVersion, "v") == c.Target.String() {
				return verifiable(state.Satisfied, "kubelet active at "+node.KubeletVersion)
			}
			return verifiable(state.NotSatisfied, "kubelet reports "+node.KubeletVersion)
		},
		Execute: func(c *NodeContext) error {
			if _, err := c.mustRun(executor.OpSystemctl, "systemctl", []string{"daemon-reload"}, 2*time.Minute,
				map[string]string{"action": "daemon-reload"}); err != nil {
				return err
			}
			if _, err := c.mustRun(executor.OpSystemctl, "systemctl", []string{"restart", "kubelet"}, 2*time.Minute,
				map[string]string{"action": "restart", "service": "kubelet"}); err != nil {
				return err
			}
			// Give kubelet a moment, then require it to be active.
			deadline := time.Now().Add(60 * time.Second)
			for {
				probeCtx, cancel := context.WithDeadline(c.Ctx, deadline)
				active, err := c.serviceActive(probeCtx)
				cancel()
				if err == nil && active {
					return nil
				}
				if err != nil && !retry.IsTransientObservation(err) &&
					!errors.Is(err, context.DeadlineExceeded) && !errors.Is(err, context.Canceled) {
					return fmt.Errorf("cannot determine kubelet state after restart: %w", err)
				}
				if time.Now().After(deadline) {
					return fmt.Errorf("kubelet did not become active after restart (last observation error: %v)", err)
				}
				select {
				case <-c.Ctx.Done():
					return c.Ctx.Err()
				case <-time.After(2 * time.Second):
				}
			}
		},
	}
}

func nodeReadyStep() Step {
	return Step{
		ID: state.StepNodeReady,
		Verify: func(c *NodeContext) (state.Verdict, string) {
			node, err := c.Cluster.Node(c.Ctx, c.Node.Name)
			if err != nil {
				return verifiable(state.Unknown, "cannot read node state: "+err.Error())
			}
			if !node.Ready {
				return verifiable(state.NotSatisfied, "node is NotReady")
			}
			if node.KubeletVersion != c.Target.Short() && strings.TrimPrefix(node.KubeletVersion, "v") != c.Target.String() {
				return verifiable(state.NotSatisfied, "node kubelet is "+node.KubeletVersion)
			}
			return verifiable(state.Satisfied, "Ready at "+node.KubeletVersion)
		},
		Execute: func(c *NodeContext) error {
			_, err := c.waitNodeReady(c.Cfg.Drain.NodeReadyTimeout)
			return err
		},
	}
}

func verifiedStep() Step {
	return Step{
		ID: state.StepVerified,
		Verify: func(c *NodeContext) (state.Verdict, string) {
			if c.Gate == nil {
				return verifiable(state.Unknown, "no cluster gate configured; cannot verify safety gates")
			}
			if err := c.Gate(c); err != nil {
				return verifiable(state.Unknown, "cluster health gate could not be verified: "+err.Error())
			}
			return verifiable(state.Satisfied, "etcd and API server healthy")
		},
		Execute: func(c *NodeContext) error {
			if c.Gate == nil {
				return fmt.Errorf("no cluster gate configured")
			}
			return c.Gate(c)
		},
	}
}

func uncordonedStep() Step {
	return Step{
		ID: state.StepUncordoned, Mutation: true,
		Applies: func(c *NodeContext) bool {
			return !c.State.OriginallyUnschedulable
		},
		Verify: func(c *NodeContext) (state.Verdict, string) {
			node, err := c.Cluster.Node(c.Ctx, c.Node.Name)
			if err != nil {
				return verifiable(state.Unknown, "cannot read node state: "+err.Error())
			}
			if node.Unschedulable {
				return verifiable(state.NotSatisfied, "node is still cordoned")
			}
			return verifiable(state.Satisfied, "node is schedulable")
		},
		Execute: func(c *NodeContext) error {
			return c.Cluster.Uncordon(c.Ctx, c.Node.Name)
		},
	}
}

// --- step sequences ---------------------------------------------------------

func RepoSteps() []Step { return []Step{repoConfiguredStep(), packagesVerifiedStep()} }

func ControlPlaneSteps() []Step { return []Step{kubeadmInstalledStep(), kubeadmUpgradedStep()} }

func KubeletSteps() []Step {
	return []Step{drainedStep(), kubeletInstalledStep(), kubeletRestartedStep(), nodeReadyStep(), verifiedStep(), uncordonedStep()}
}

func WorkerSteps() []Step {
	steps := []Step{repoConfiguredStep(), packagesVerifiedStep(), kubeadmInstalledStep(), kubeadmUpgradedStep()}
	return append(steps, KubeletSteps()...)
}

// --- node helpers -----------------------------------------------------------

func (c *NodeContext) managedPackages() []string {
	pkgs := []string{"kubeadm", "kubelet"}
	if !c.Node.IsWorker() || c.Cfg.Worker.InstallKubectl {
		pkgs = append(pkgs, "kubectl")
	}
	sort.Strings(pkgs)
	return pkgs
}

func (c *NodeContext) kubeletPackages() []string {
	packages := []string{"kubelet"}
	if !c.Node.IsWorker() || c.Cfg.Worker.InstallKubectl {
		packages = append(packages, "kubectl")
	}
	sort.Strings(packages)
	return packages
}

func (c *NodeContext) kubeletPackageMap() map[string]string {
	out := make(map[string]string)
	for _, pkg := range c.kubeletPackages() {
		if version, ok := c.Packages[pkg]; ok {
			out[pkg] = version
		}
	}
	return out
}

func (c *NodeContext) packageMap() map[string]string {
	out := map[string]string{}
	for _, p := range c.managedPackages() {
		if v, ok := c.Packages[p]; ok {
			out[p] = v
		}
	}
	return out
}

func imageTag(image string) string { return cluster.ImageTag(image) }

func clusterDrainOptions(c *NodeContext) cluster.DrainOptions {
	return cluster.DrainOptions{
		IgnoreDaemonSets:   c.Node.DrainIgnoreDaemonSets,
		DeleteEmptyDirData: c.Node.DrainDeleteEmptyDirData,
		Force:              c.Node.DrainForce,
		Timeout:            c.Node.DrainTimeout,
	}
}

func (c *NodeContext) resolvePackages() (map[string]string, error) {
	pkgs := c.managedPackages()
	policies, err := c.Repo.Resolve(c.Ctx, c.Target, pkgs)
	if err != nil {
		return nil, err
	}
	out := map[string]string{}
	for _, p := range pkgs {
		pol, ok := policies[p]
		if !ok {
			return nil, fmt.Errorf("no APT policy for %s", p)
		}
		exact, err := repository.SelectExact(pol, c.Target)
		if err != nil {
			return nil, fmt.Errorf("package %s: %w", p, err)
		}
		out[p] = exact
	}
	return out, nil
}

func comparePackages(got, want map[string]string) string {
	var diffs []string
	for pkg, w := range want {
		if g, ok := got[pkg]; !ok || g != w {
			diffs = append(diffs, fmt.Sprintf("%s: repo=%q approved=%q", pkg, g, w))
		}
	}
	sort.Strings(diffs)
	return strings.Join(diffs, "; ")
}

func formatPackages(m map[string]string) string {
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	parts := make([]string, len(keys))
	for i, k := range keys {
		parts[i] = k + "=" + m[k]
	}
	return strings.Join(parts, ", ")
}
