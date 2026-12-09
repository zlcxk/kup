package repository

import (
	"context"
	"errors"
	"fmt"
	"regexp"
	"sort"
	"strings"
	"time"

	"k8s-upgrade/internal/executor"
)

// HoldMode controls the state of apt-mark holds after an install.
type HoldMode string

const (
	// HoldEnforce holds kubeadm/kubelet/kubectl after installation.
	HoldEnforce HoldMode = "enforce"
	// HoldRestore restores the hold state observed before the upgrade.
	HoldRestore HoldMode = "restore"
)

var aptVersionRe = regexp.MustCompile(`^[0-9][A-Za-z0-9.+~:_-]*$`)

// PackageVersion returns the installed package version, or "" if the package
// is not installed.
func (m *Manager) PackageVersion(ctx context.Context, pkg string) (string, error) {
	if !managedPackages[pkg] {
		return "", fmt.Errorf("refusing to query package %q", pkg)
	}
	cmd := executor.Command{
		Op:      executor.OpDpkgQuery,
		Path:    "dpkg-query",
		Args:    []string{"-W", "-f=${Version}", pkg},
		Timeout: 30 * time.Second,
		Env:     []string{"LC_ALL=C"},
		Meta:    map[string]string{"package": pkg},
	}
	res, err := m.runReadOnly(ctx, cmd.Op, cmd.Timeout, cmd.Path, cmd.Args, cmd.Meta)
	if err != nil {
		return "", err
	}
	if !res.OK() {
		if strings.Contains(strings.ToLower(res.Stderr), "no packages found") {
			return "", nil
		}
		return "", fmt.Errorf("dpkg-query %s failed: %s", pkg, strings.TrimSpace(res.Stderr))
	}
	return strings.TrimSpace(res.Stdout), nil
}

// HoldState reports which of the requested packages are held.
func (m *Manager) allHolds(ctx context.Context) (map[string]bool, error) {
	cmd := executor.Command{
		Op:      executor.OpAptShowHold,
		Path:    "apt-mark",
		Args:    []string{"showhold"},
		Timeout: 30 * time.Second,
		Env:     []string{"LC_ALL=C"},
	}
	res, err := m.runReadOnly(ctx, cmd.Op, cmd.Timeout, cmd.Path, cmd.Args, cmd.Meta)
	if err != nil {
		return nil, err
	}
	return ParseShowHold(res.Stdout), nil
}

// HoldState reports which of the requested managed packages are held.
func (m *Manager) HoldState(ctx context.Context, pkgs []string) (map[string]bool, error) {
	if err := validatePackages(pkgs); err != nil {
		return nil, err
	}
	held, err := m.allHolds(ctx)
	if err != nil {
		return nil, err
	}
	out := make(map[string]bool, len(pkgs))
	for _, p := range pkgs {
		out[p] = isPackageHeld(held, p)
	}
	return out, nil
}

// SetHolds marks packages as held or unheld.
func (m *Manager) SetHolds(ctx context.Context, pkgs []string, hold bool) error {
	if len(pkgs) == 0 {
		return nil
	}
	if err := validatePackages(pkgs); err != nil {
		return err
	}
	action := "unhold"
	if hold {
		action = "hold"
	}
	args := append([]string{action}, pkgs...)
	_, err := m.run(ctx, executor.OpAptMark, 2*time.Minute, "apt-mark", args, map[string]string{
		"hold":     fmt.Sprintf("%t", hold),
		"packages": strings.Join(pkgs, ","),
	})
	return err
}

// SimulateInstall runs `apt-get -s install` for the exact versions so
// dependency problems surface before the first package is touched. If one of
// the requested packages is held, the simulation explicitly permits changing
// only the named target packages; it does not modify dpkg's hold database.
func (m *Manager) SimulateInstall(ctx context.Context, exact map[string]string) error {
	if len(exact) == 0 {
		return nil
	}
	pkgs := make([]string, 0, len(exact))
	for p, v := range exact {
		if !managedPackages[p] {
			return fmt.Errorf("refusing to simulate package %q", p)
		}
		if !aptVersionRe.MatchString(v) {
			return fmt.Errorf("invalid version %q for %s", v, p)
		}
		pkgs = append(pkgs, p)
	}
	sort.Strings(pkgs)

	holds, err := m.allHolds(ctx)
	if err != nil {
		return fmt.Errorf("inspect package holds before simulation: %w", err)
	}
	hasHeldTarget := false
	for _, p := range pkgs {
		if isPackageHeld(holds, p) {
			hasHeldTarget = true
			break
		}
	}

	specs := make([]string, len(pkgs))
	for i, p := range pkgs {
		specs[i] = p + "=" + exact[p]
	}
	args := []string{
		"-o", fmt.Sprintf("DPkg::Lock::Timeout=%d", m.opts.LockTimeoutSeconds),
		"-s",
	}
	if hasHeldTarget {
		args = append(args, "--allow-change-held-packages")
	}
	args = append(args, "install", "-y", "--no-install-recommends")
	args = append(args, specs...)
	res, err := m.runReadOnly(ctx, executor.OpAptSimulate, m.opts.APTTimeout, "apt-get", args, map[string]string{
		"packages": strings.Join(specs, ","),
		"held":     fmt.Sprintf("%t", hasHeldTarget),
	})
	if err != nil {
		return err
	}
	approved := make(map[string]bool, len(pkgs))
	for _, pkg := range pkgs {
		approved[pkg] = true
	}
	for _, changed := range parseSimulationChanges(res.Stdout) {
		if isPackageHeld(holds, changed) && !isApprovedPackage(approved, changed) {
			return fmt.Errorf("APT simulation would change held dependency %s outside the explicitly approved target packages (%s); refusing to continue",
				changed, strings.Join(pkgs, ","))
		}
	}
	return nil
}

var aptSimulationChangeRE = regexp.MustCompile(`(?m)^[[:space:]]*(?:Inst|Remv|Conf)[[:space:]]+([^[:space:]]+)`)

func parseSimulationChanges(output string) []string {
	matches := aptSimulationChangeRE.FindAllStringSubmatch(output, -1)
	out := make([]string, 0, len(matches))
	seen := make(map[string]bool, len(matches))
	for _, match := range matches {
		if len(match) < 2 {
			continue
		}
		pkg := strings.TrimSpace(match[1])
		if pkg == "" || seen[pkg] {
			continue
		}
		seen[pkg] = true
		out = append(out, pkg)
	}
	return out
}

func isPackageHeld(holds map[string]bool, pkg string) bool {
	if holds[pkg] {
		return true
	}
	base := strings.SplitN(pkg, ":", 2)[0]
	if holds[base] {
		return true
	}
	for held := range holds {
		if strings.SplitN(held, ":", 2)[0] == base {
			return true
		}
	}
	return false
}

func isApprovedPackage(approved map[string]bool, pkg string) bool {
	if approved[pkg] {
		return true
	}
	base := strings.SplitN(pkg, ":", 2)[0]
	return approved[base]
}

// Install installs the exact package versions. The package hold state is
// treated as part of the transaction: target packages are temporarily
// unheld only when necessary, then the requested final policy is applied and
// verified. A remote uncertain outcome deliberately skips hold restoration;
// issuing another apt-mark command while apt-get may still be running is unsafe.
func (m *Manager) Install(ctx context.Context, exact map[string]string, mode HoldMode, originalHolds map[string]bool) error {
	if len(exact) == 0 {
		return fmt.Errorf("no packages to install")
	}
	if mode != HoldEnforce && mode != HoldRestore {
		return fmt.Errorf("unsupported package hold mode %q", mode)
	}

	pkgs := make([]string, 0, len(exact))
	for pkg, ver := range exact {
		if !managedPackages[pkg] {
			return fmt.Errorf("refusing to install package %q", pkg)
		}
		if !aptVersionRe.MatchString(ver) {
			return fmt.Errorf("refusing to install %s with invalid version %q", pkg, ver)
		}
		pkgs = append(pkgs, pkg)
	}
	sort.Strings(pkgs)

	currentHolds, err := m.HoldState(ctx, pkgs)
	if err != nil {
		return fmt.Errorf("inspect package holds before installation: %w", err)
	}
	finalHolds := make(map[string]bool, len(pkgs))
	for _, p := range pkgs {
		switch mode {
		case HoldEnforce:
			finalHolds[p] = true
		case HoldRestore:
			v, ok := originalHolds[p]
			if originalHolds == nil || !ok {
				return fmt.Errorf("original hold state for %s was not recorded; refusing HoldMode=restore without a trustworthy baseline", p)
			}
			finalHolds[p] = v
		}
	}

	// Never touch packages that are not in the approved installation set.
	// Also avoid issuing apt-mark unhold for packages that are not currently held.
	toUnhold := make([]string, 0, len(pkgs))
	for _, p := range pkgs {
		if currentHolds[p] {
			toUnhold = append(toUnhold, p)
		}
	}
	if len(toUnhold) > 0 {
		if err := m.SetHolds(ctx, toUnhold, false); err != nil {
			if isRemoteOutcomeUncertain(err) {
				return fmt.Errorf("package hold change outcome is uncertain; do not retry installation until remote apt-mark has exited and holds have been inspected (original holds: %s): %w",
					holdSummary(pkgs, currentHolds), err)
			}
			restoreErr := m.restoreHoldState(context.WithoutCancel(ctx), pkgs, currentHolds)
			if restoreErr != nil {
				return fmt.Errorf("unhold target packages failed: %v; restoring the original hold state also failed: %w", err, restoreErr)
			}
			return fmt.Errorf("unhold target packages before install: %w", err)
		}
	}

	specs := make([]string, len(pkgs))
	for i, p := range pkgs {
		specs[i] = p + "=" + exact[p]
	}
	args := []string{
		"-o", fmt.Sprintf("DPkg::Lock::Timeout=%d", m.opts.LockTimeoutSeconds),
		"install", "-y", "--no-install-recommends",
	}
	args = append(args, specs...)
	_, installErr := m.run(ctx, executor.OpAptInstall, m.opts.APTTimeout, "apt-get", args, map[string]string{
		"packages": strings.Join(specs, ","),
		"holdMode": string(mode),
	})
	if isRemoteOutcomeUncertain(installErr) {
		return fmt.Errorf("apt-get install outcome is uncertain; kup intentionally did not issue apt-mark while installation may still be running. Inspect the remote apt/dpkg process and reconcile package holds (target packages: %s; final policy: %s): %w",
			strings.Join(pkgs, ","), holdSummary(pkgs, finalHolds), installErr)
	}

	// The install command has definitely exited (successfully or not), so it is
	// now safe to reconcile the final hold policy.
	restoreErr := m.restoreHoldState(context.WithoutCancel(ctx), pkgs, finalHolds)
	if installErr != nil {
		if restoreErr != nil {
			return fmt.Errorf("apt-get install failed: %v; package hold reconciliation failed: %w", installErr, restoreErr)
		}
		return installErr
	}
	if restoreErr != nil {
		return fmt.Errorf("package installation succeeded but hold reconciliation failed: %w", restoreErr)
	}

	for _, p := range pkgs {
		got, verr := m.PackageVersion(ctx, p)
		if verr != nil {
			return verr
		}
		if got != exact[p] {
			return fmt.Errorf("package %s is at version %q after install, expected %q", p, got, exact[p])
		}
	}
	return nil
}

// restoreHoldState reads current state first and changes only target packages
// whose state differs from the requested state. It then verifies the result.
func (m *Manager) restoreHoldState(ctx context.Context, pkgs []string, expected map[string]bool) error {
	current, err := m.HoldState(ctx, pkgs)
	if err != nil {
		return fmt.Errorf("cannot inspect current holds: %w", err)
	}
	var toHold, toUnhold []string
	for _, p := range pkgs {
		if current[p] == expected[p] {
			continue
		}
		if expected[p] {
			toHold = append(toHold, p)
		} else {
			toUnhold = append(toUnhold, p)
		}
	}
	if len(toHold) > 0 {
		if err := m.SetHolds(ctx, toHold, true); err != nil {
			return fmt.Errorf("apt-mark hold %s: %w", strings.Join(toHold, ","), err)
		}
	}
	if len(toUnhold) > 0 {
		if err := m.SetHolds(ctx, toUnhold, false); err != nil {
			return fmt.Errorf("apt-mark unhold %s: %w", strings.Join(toUnhold, ","), err)
		}
	}
	verified, err := m.HoldState(ctx, pkgs)
	if err != nil {
		return fmt.Errorf("verify final package holds: %w", err)
	}
	for _, p := range pkgs {
		if verified[p] != expected[p] {
			return fmt.Errorf("package %s hold state is %t after reconciliation, expected %t", p, verified[p], expected[p])
		}
	}
	return nil
}

func isRemoteOutcomeUncertain(err error) bool {
	var uncertain *executor.RemoteExecutionUncertainError
	return errors.As(err, &uncertain)
}

func holdSummary(pkgs []string, holds map[string]bool) string {
	parts := make([]string, 0, len(pkgs))
	for _, p := range pkgs {
		state := "unheld"
		if holds[p] {
			state = "held"
		}
		parts = append(parts, p+"="+state)
	}
	return strings.Join(parts, ",")
}
