package repository

import (
	"context"
	"fmt"
	"log/slog"
	"strings"
	"time"

	"k8s-upgrade/internal/executor"
	"k8s-upgrade/internal/retry"
	"k8s-upgrade/internal/version"
)

var managedPackages = map[string]bool{
	"kubeadm": true,
	"kubelet": true,
	"kubectl": true,
}

// Options is the repository manager configuration for one node.
type Options struct {
	RepoBase           string
	KeyringPath        string
	SourceFilePath     string
	APTUpdateRetries   int
	APTTimeout         time.Duration
	LockTimeoutSeconds int
}

type Manager struct {
	exec executor.Executor
	node string
	opts Options
	log         *slog.Logger
	retryPolicy retry.Policy
}

func New(ex executor.Executor, node string, opts Options, log *slog.Logger) *Manager {
	if log == nil {
		log = slog.Default()
	}
	return &Manager{exec: ex, node: node, opts: opts, log: log, retryPolicy: retry.ObservationPolicy}
}

// RepoURL renders the per-minor repository for a target version, e.g.
// https://mirrors.aliyun.com/kubernetes-new/core/stable/v1.34/deb/
func (m *Manager) RepoURL(target version.Version) string {
	return strings.TrimRight(m.opts.RepoBase, "/") + "/v" + target.MinorString() + "/deb/"
}

// SourceLine renders the desired sources.list entry.
func (m *Manager) SourceLine(target version.Version) string {
	return fmt.Sprintf("deb [signed-by=%s] %s /", m.opts.KeyringPath, m.RepoURL(target))
}

func (m *Manager) run(ctx context.Context, op executor.Op, timeout time.Duration, path string, args []string, meta map[string]string) (*executor.Result, error) {
	cmd := executor.Command{
		Op:      op,
		Path:    path,
		Args:    args,
		Timeout: timeout,
		Env:     []string{"DEBIAN_FRONTEND=noninteractive", "LC_ALL=C"},
		Meta:    meta,
	}
	res, err := m.exec.Run(ctx, cmd)
	if res != nil {
		m.log.Debug("command",
			"node", m.node,
			"op", string(op),
			"command", res.Display,
			"exit", res.ExitCode,
			"duration", res.Duration.Round(time.Millisecond).String(),
			"stdout", tailStr(res.Stdout, 1500),
			"stderr", tailStr(res.Stderr, 1500),
		)
	}
	if err != nil {
		return res, err
	}
	if !res.OK() {
		return res, fmt.Errorf("%s failed (exit %d): %s", op, res.ExitCode, firstLines(res.Stderr))
	}
	return res, nil
}

// runReadOnly retries only idempotent observations. Callers must never use
// this helper for operations that mutate repository, package or service state.
func (m *Manager) runReadOnly(ctx context.Context, op executor.Op, timeout time.Duration, path string, args []string, meta map[string]string) (*executor.Result, error) {
	command := path + " " + strings.Join(args, " ")
	var result *executor.Result
	outcome, err := retry.Do(ctx, retry.PolicyForTimeout(m.retryPolicy, timeout), command, func(attemptCtx context.Context) error {
		var runErr error
		result, runErr = m.run(attemptCtx, op, timeout, path, args, meta)
		return runErr
	}, retry.IsTransientObservation, func(event retry.Event) {
		m.log.Warn("transient read-only package observation failure; retrying",
			"node", m.node, "command", command, "attempt", event.Attempt,
			"next_attempt", event.Attempt+1, "delay", event.Delay, "error", event.Err)
	})
	if err != nil {
		return result, err
	}
	if outcome.Attempts > 1 {
		m.log.Info("read-only package observation recovered", "node", m.node,
			"command", command, "attempts", outcome.Attempts,
			"duration", outcome.Elapsed.Round(time.Millisecond))
	}
	return result, nil
}

func tailStr(s string, n int) string {
	s = strings.TrimSpace(s)
	if len(s) <= n {
		return s
	}
	return "..." + s[len(s)-n:]
}

func firstLines(s string) string {
	lines := strings.Split(strings.TrimSpace(s), "\n")
	if len(lines) > 4 {
		lines = lines[:4]
	}
	return strings.Join(lines, " | ")
}

// CheckKeyring verifies that the APT keyring exists and returns its SHA256.
func (m *Manager) CheckKeyring(ctx context.Context) (string, error) {
	script := fmt.Sprintf("test -f %s && sha256sum %s", executor.QuotePOSIX(m.opts.KeyringPath), executor.QuotePOSIX(m.opts.KeyringPath))
	cmd := executor.Command{
		Op:      executor.OpKeyringCheck,
		Path:    "/bin/sh",
		Args:    []string{"-c", script},
		Timeout: 30 * time.Second,
		Meta:    map[string]string{"path": m.opts.KeyringPath},
	}
	res, err := m.runReadOnly(ctx, cmd.Op, cmd.Timeout, cmd.Path, cmd.Args, cmd.Meta)
	if err != nil {
		return "", fmt.Errorf("APT keyring %s is missing or unreadable on %s: %w", m.opts.KeyringPath, m.node, err)
	}
	fields := strings.Fields(res.Stdout)
	if len(fields) == 0 {
		return "", fmt.Errorf("sha256sum produced no output for %s", m.opts.KeyringPath)
	}
	return fields[0], nil
}

// KeyringFingerprints returns the fingerprints of the keys in the keyring.
// It requires gpg on the node; callers treat failure as a warning.
func (m *Manager) KeyringFingerprints(ctx context.Context) ([]string, error) {
	cmd := executor.Command{
		Op:      executor.OpKeyringCheck,
		Path:    "gpg",
		Args:    []string{"--show-keys", "--with-colons", m.opts.KeyringPath},
		Timeout: 30 * time.Second,
	}
	res, err := m.runReadOnly(ctx, cmd.Op, cmd.Timeout, cmd.Path, cmd.Args, cmd.Meta)
	if err != nil {
		return nil, fmt.Errorf("gpg --show-keys failed: %w", err)
	}
	var out []string
	for _, line := range strings.Split(res.Stdout, "\n") {
		if strings.HasPrefix(line, "fpr:::::::::") {
			out = append(out, strings.TrimPrefix(line, "fpr:::::::::"))
		}
	}
	return out, nil
}

// ReadSource returns the current contents of the Kubernetes sources file.
func (m *Manager) ReadSource(ctx context.Context) (string, error) {
	cmd := executor.Command{
		Op:      executor.OpReadFile,
		Path:    "cat",
		Args:    []string{m.opts.SourceFilePath},
		Timeout: 30 * time.Second,
		Meta:    map[string]string{"path": m.opts.SourceFilePath},
	}
	res, err := m.runReadOnly(ctx, cmd.Op, cmd.Timeout, cmd.Path, cmd.Args, cmd.Meta)
	if err != nil {
		return "", fmt.Errorf("read %s: %w", m.opts.SourceFilePath, err)
	}
	return res.Stdout, nil
}

// EnsureRepo atomically writes the target-minor source line and runs
// apt-get update.
func (m *Manager) EnsureRepo(ctx context.Context, target version.Version) error {
	line := m.SourceLine(target)
	script := fmt.Sprintf(`set -euo pipefail
dst=%s
install -d -m 0755 "$(dirname "$dst")"
tmp=$(mktemp "$dst.XXXXXX")
trap 'rm -f "$tmp"' EXIT
cat > "$tmp"
chmod 0644 "$tmp"
mv -f "$tmp" "$dst"
`, executor.QuotePOSIX(m.opts.SourceFilePath))
	cmd := executor.Command{
		Op:      executor.OpWriteFile,
		Path:    "/bin/bash",
		Args:    []string{"-c", script},
		Stdin:   []byte(line + "\n"),
		Timeout: 60 * time.Second,
		Meta:    map[string]string{"path": m.opts.SourceFilePath, "line": line},
	}
	res, err := m.exec.Run(ctx, cmd)
	if err != nil {
		return err
	}
	if !res.OK() {
		return fmt.Errorf("write %s: %s", m.opts.SourceFilePath, strings.TrimSpace(res.Stderr))
	}
	return m.AptUpdate(ctx)
}

// AptUpdate refreshes the package lists.
func (m *Manager) AptUpdate(ctx context.Context) error {
	args := []string{
		"-o", fmt.Sprintf("DPkg::Lock::Timeout=%d", m.opts.LockTimeoutSeconds),
		"-o", fmt.Sprintf("Acquire::Retries=%d", m.opts.APTUpdateRetries),
		"update", "-q",
	}
	_, err := m.run(ctx, executor.OpAptUpdate, m.opts.APTTimeout, "apt-get", args, nil)
	return err
}

// ResolveIsolated resolves target package versions using a throwaway APT state
// directory, so preflight does not modify the node's persistent repository
// configuration or package lists.
func (m *Manager) ResolveIsolated(ctx context.Context, target version.Version, pkgs []string) (map[string]Policy, error) {
	if err := validatePackages(pkgs); err != nil {
		return nil, err
	}
	line := m.SourceLine(target)
	quotedPkgs := make([]string, len(pkgs))
	for i, p := range pkgs {
		quotedPkgs[i] = executor.QuotePOSIX(p)
	}
	script := fmt.Sprintf(`set -euo pipefail
tmp=$(mktemp -d)
trap 'rm -rf "$tmp"' EXIT
mkdir -p "$tmp/lists/partial" "$tmp/parts"
printf '%%s\n' %s > "$tmp/sources.list"
apt-get -o Dir::Etc::sourcelist="$tmp/sources.list" \
  -o Dir::Etc::sourceparts="$tmp/parts" \
  -o Dir::State::Lists="$tmp/lists" \
  -o APT::Sandbox::User=root \
  -o DPkg::Lock::Timeout=%d \
  -o Acquire::Retries=%d update -q
apt-cache -o Dir::Etc::sourcelist="$tmp/sources.list" \
  -o Dir::Etc::sourceparts="$tmp/parts" \
  -o Dir::State::Lists="$tmp/lists" \
  policy %s
`, executor.QuotePOSIX(line), m.opts.LockTimeoutSeconds, m.opts.APTUpdateRetries, strings.Join(quotedPkgs, " "))
	cmd := executor.Command{
		Op:      executor.OpAptResolve,
		Path:    "/bin/bash",
		Args:    []string{"-c", script},
		Timeout: 5 * time.Minute,
		Env:     []string{"DEBIAN_FRONTEND=noninteractive", "LC_ALL=C"},
		Meta: map[string]string{
			"target":   target.String(),
			"packages": strings.Join(pkgs, ","),
			"isolated": "true",
		},
	}
	res, err := m.exec.Run(ctx, cmd)
	if err != nil {
		return nil, err
	}
	if !res.OK() {
		return nil, fmt.Errorf("isolated apt resolution failed on %s: %s", m.node, firstLines(res.Stderr))
	}
	return ParsePolicy(res.Stdout), nil
}

// Resolve uses the node's current package lists.
func (m *Manager) Resolve(ctx context.Context, target version.Version, pkgs []string) (map[string]Policy, error) {
	if err := validatePackages(pkgs); err != nil {
		return nil, err
	}
	args := append([]string{"policy"}, pkgs...)
	res, err := m.runReadOnly(ctx, executor.OpAptResolve, 2*time.Minute, "apt-cache", args, map[string]string{
		"packages": strings.Join(pkgs, ","),
		"target":   target.String(),
	})
	if err != nil {
		return nil, err
	}
	return ParsePolicy(res.Stdout), nil
}

func validatePackages(pkgs []string) error {
	if len(pkgs) == 0 {
		return fmt.Errorf("no packages requested")
	}
	for _, p := range pkgs {
		if !managedPackages[p] {
			return fmt.Errorf("refusing to manage package %q (allowed: kubeadm, kubelet, kubectl)", p)
		}
	}
	return nil
}
