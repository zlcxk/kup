package etcd

import (
	"context"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"time"

	"k8s-upgrade/internal/executor"
	"k8s-upgrade/internal/retry"
)

// ExternalOptions describes an externally managed etcd cluster. All paths are
// on the operator host; the tool refuses to continue if they are missing.
type ExternalOptions struct {
	EtcdctlBin string
	Endpoints  []string
	CAFile     string
	CertFile   string
	KeyFile    string
	RequireAll bool
	Timeout    time.Duration
}

type External struct {
	exec executor.Executor
	opts ExternalOptions
	log  *slog.Logger
}

func NewExternal(ex executor.Executor, opts ExternalOptions, log *slog.Logger) (*External, error) {
	if len(opts.Endpoints) == 0 {
		return nil, fmt.Errorf("external etcd: no endpoints configured")
	}
	if opts.CAFile == "" || opts.CertFile == "" || opts.KeyFile == "" {
		return nil, fmt.Errorf("external etcd: CA/cert/key paths are required")
	}
	for _, p := range []string{opts.CAFile, opts.CertFile, opts.KeyFile} {
		if _, err := os.Stat(p); err != nil {
			return nil, fmt.Errorf("external etcd: certificate file %s is not readable from the operator host: %w", p, err)
		}
	}
	if log == nil {
		log = slog.Default()
	}
	if opts.EtcdctlBin == "" {
		opts.EtcdctlBin = "etcdctl"
	}
	if opts.Timeout <= 0 {
		opts.Timeout = 2 * time.Minute
	}
	return &External{exec: ex, opts: opts, log: log}, nil
}

func (e *External) Type() Type { return TypeExternal }

func (e *External) baseArgs() []string {
	return []string{
		"--endpoints=" + strings.Join(e.opts.Endpoints, ","),
		"--cacert=" + e.opts.CAFile,
		"--cert=" + e.opts.CertFile,
		"--key=" + e.opts.KeyFile,
	}
}

func (e *External) run(ctx context.Context, timeout time.Duration, args []string) (*executor.Result, error) {
	cmd := executor.Command{
		Op:      executor.OpEtcdctl,
		Path:    e.opts.EtcdctlBin,
		Args:    args,
		Timeout: timeout,
		Env:     []string{"ETCDCTL_API=3"},
	}
	res, err := e.exec.Run(ctx, cmd)
	if err != nil {
		return res, err
	}
	if !res.OK() {
		return res, fmt.Errorf("etcdctl %s failed (exit %d): %s", strings.Join(args, " "), res.ExitCode, strings.TrimSpace(res.Stderr))
	}
	return res, nil
}

func (e *External) runReadOnly(ctx context.Context, timeout time.Duration, args []string) (*executor.Result, error) {
	command := "etcdctl " + strings.Join(args, " ")
	var result *executor.Result
	outcome, err := retry.Do(ctx, retry.PolicyForTimeout(retry.ObservationPolicy, timeout), command, func(attemptCtx context.Context) error {
		var runErr error
		result, runErr = e.run(attemptCtx, timeout, args)
		return runErr
	}, retry.IsTransientObservation, func(event retry.Event) {
		e.log.Warn("transient read-only etcd observation failure; retrying",
			"command", command, "attempt", event.Attempt, "next_attempt", event.Attempt+1,
			"delay", event.Delay, "error", event.Err)
	})
	if err != nil {
		return result, err
	}
	if outcome.Attempts > 1 {
		e.log.Info("external etcd observation recovered", "command", command,
			"attempts", outcome.Attempts, "duration", outcome.Elapsed.Round(time.Millisecond))
	}
	return result, nil
}

func (e *External) Health(ctx context.Context) (*Health, error) {
	args := append(e.baseArgs(), "endpoint", "status", "--cluster", "-w", "json")
	res, err := e.runReadOnly(ctx, e.opts.Timeout, args)
	if err != nil {
		return nil, err
	}
	members, err := parseEtcdStatus(res.Stdout)
	if err != nil {
		return nil, fmt.Errorf("parse external etcd status: %w", err)
	}
	listArgs := append(e.baseArgs(), "member", "list", "-w", "json")
	if listRes, lerr := e.runReadOnly(ctx, e.opts.Timeout, listArgs); lerr == nil {
		applyMemberNames(members, listRes.Stdout)
	}
	h := NewHealth(members, e.opts.RequireAll)
	for _, m := range members {
		if m.IsLeader {
			h.LeaderID = m.ID
		}
	}
	return h, nil
}

func (e *External) Snapshot(ctx context.Context, destDir, stage string) (*Snapshot, error) {
	if err := os.MkdirAll(destDir, 0o700); err != nil {
		return nil, err
	}
	ts := time.Now().UTC()
	path := filepath.Join(destDir, fmt.Sprintf("etcd-%s-%s.db", sanitizeStage(stage), ts.Format("20060102T150405Z")))

	saveArgs := append(e.baseArgs(), "snapshot", "save", path)
	if _, err := e.run(ctx, e.opts.Timeout, saveArgs); err != nil {
		return nil, err
	}

	utl := strings.TrimSuffix(e.opts.EtcdctlBin, "ctl") + "utl"
	if utl == e.opts.EtcdctlBin {
		utl = "etcdutl"
	}
	statusCmd := executor.Command{
		Op:      executor.OpEtcdctl,
		Path:    utl,
		Args:    []string{"snapshot", "status", path},
		Timeout: e.opts.Timeout,
		Env:     []string{"ETCDCTL_API=3"},
	}
	statusRes, err := e.exec.Run(ctx, statusCmd)
	if err != nil {
		return nil, fmt.Errorf("verify external etcd snapshot: %w", err)
	}
	if !statusRes.OK() {
		return nil, fmt.Errorf("etcdutl snapshot status failed: %s", strings.TrimSpace(statusRes.Stderr))
	}

	sha, size, err := localFileInfo(path)
	if err != nil {
		return nil, err
	}
	return &Snapshot{
		Path:     path,
		SHA256:   sha,
		Size:     size,
		TakenAt:  ts,
		Node:     "external",
		Verified: true,
		Tool:     "etcdutl",
	}, nil
}
