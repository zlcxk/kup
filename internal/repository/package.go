package repository

import (
	"context"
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
	res, err := m.exec.Run(ctx, cmd)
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
func (m *Manager) HoldState(ctx context.Context, pkgs []string) (map[string]bool, error) {
	if err := validatePackages(pkgs); err != nil {
		return nil, err
	}
	cmd := executor.Command{
		Op:      executor.OpAptShowHold,
		Path:    "apt-mark",
		Args:    []string{"showhold"},
		Timeout: 30 * time.Second,
		Env:     []string{"LC_ALL=C"},
	}
	res, err := m.exec.Run(ctx, cmd)
	if err != nil {
		return nil, err
	}
	if !res.OK() {
		return nil, fmt.Errorf("apt-mark showhold failed: %s", strings.TrimSpace(res.Stderr))
	}
	held := ParseShowHold(res.Stdout)
	out := make(map[string]bool, len(pkgs))
	for _, p := range pkgs {
		out[p] = held[p]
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
// dependency problems surface before the first package is touched.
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
		pkgs = append(pkgs, p+"="+v)
	}
	sort.Strings(pkgs)
	args := []string{
		"-o", fmt.Sprintf("DPkg::Lock::Timeout=%d", m.opts.LockTimeoutSeconds),
		"-s", "install", "-y", "--no-install-recommends",
	}
	args = append(args, pkgs...)
	_, err := m.run(ctx, executor.OpAptSimulate, m.opts.APTTimeout, "apt-get", args, map[string]string{
		"packages": strings.Join(pkgs, ","),
	})
	return err
}

// Install installs the exact package versions. It always restores the desired
// hold state, including when the install fails.
func (m *Manager) Install(ctx context.Context, exact map[string]string, mode HoldMode) (err error) {
	if len(exact) == 0 {
		return fmt.Errorf("no packages to install")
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

	before, err := m.HoldState(ctx, pkgs)
	if err != nil {
		return err
	}
	finalHold := make(map[string]bool, len(pkgs))
	for _, p := range pkgs {
		switch mode {
		case HoldRestore:
			finalHold[p] = before[p]
		default:
			finalHold[p] = true
		}
	}
	held := make([]string, 0, len(pkgs))
	for _, p := range pkgs {
		if finalHold[p] {
			held = append(held, p)
		}
	}
	unheld := make([]string, 0, len(pkgs))
	for _, p := range pkgs {
		if !finalHold[p] {
			unheld = append(unheld, p)
		}
	}

	// Restore the intended hold state no matter how this function exits.
	defer func() {
		if len(held) > 0 {
			if herr := m.SetHolds(context.WithoutCancel(ctx), held, true); herr != nil && err == nil {
				err = fmt.Errorf("restore holds (%s): %w", strings.Join(held, ","), herr)
			}
		}
		if len(unheld) > 0 {
			if uerr := m.SetHolds(context.WithoutCancel(ctx), unheld, false); uerr != nil && err == nil {
				err = fmt.Errorf("restore unholds (%s): %w", strings.Join(unheld, ","), uerr)
			}
		}
	}()

	if err := m.SetHolds(ctx, pkgs, false); err != nil {
		return err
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
	if _, err := m.run(ctx, executor.OpAptInstall, m.opts.APTTimeout, "apt-get", args, map[string]string{
		"packages": strings.Join(specs, ","),
		"holdMode": string(mode),
	}); err != nil {
		return err
	}

	// Verify the exact versions landed.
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
