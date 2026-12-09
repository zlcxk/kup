package executor

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"time"
)

// SSHConfig controls the system ssh client.
type SSHConfig struct {
	User           string
	Port           int
	KeyPath        string
	KnownHostsFile string
	ConnectTimeout time.Duration
	CommandTimeout time.Duration
	Multiplex      bool
	ControlDir     string
}

// SSH executes commands on a remote node through the system ssh client.
type SSH struct {
	Addr string
	Cfg  SSHConfig
}

func NewSSH(addr string, cfg SSHConfig) *SSH {
	if cfg.Port == 0 {
		cfg.Port = 22
	}
	if cfg.ConnectTimeout <= 0 {
		cfg.ConnectTimeout = 10 * time.Second
	}
	if cfg.CommandTimeout <= 0 {
		cfg.CommandTimeout = 30 * time.Minute
	}
	return &SSH{Addr: addr, Cfg: cfg}
}

func (s *SSH) Describe() string {
	return fmt.Sprintf("ssh://%s@%s:%d", s.Cfg.User, s.Addr, s.Cfg.Port)
}

// BuildSSHArgs constructs the ssh argv. The remote command is a single,
// already POSIX-quoted string. Strict host key checking is always enabled.
func BuildSSHArgs(cfg SSHConfig, addr, remoteCmd string) []string {
	connectSec := int(cfg.ConnectTimeout / time.Second)
	if connectSec < 1 {
		connectSec = 1
	}
	args := []string{
		"-p", strconv.Itoa(cfg.Port),
		"-o", "BatchMode=yes",
		"-o", "StrictHostKeyChecking=yes",
		"-o", "UserKnownHostsFile=" + cfg.KnownHostsFile,
		"-o", "ConnectTimeout=" + strconv.Itoa(connectSec),
		"-o", "ServerAliveInterval=15",
		"-o", "ServerAliveCountMax=3",
	}
	if cfg.KeyPath != "" {
		args = append(args, "-i", cfg.KeyPath)
	}
	if cfg.Multiplex {
		control := filepath.Join(cfg.ControlDir, "ssh-%C")
		args = append(args,
			"-o", "ControlMaster=auto",
			"-o", "ControlPath="+control,
			"-o", "ControlPersist=60",
		)
	}
	args = append(args, "--", cfg.User+"@"+addr, remoteCmd)
	return args
}

// SSHHostKeyError indicates that OpenSSH refused the connection because the
// host identity is missing from, or conflicts with, the configured known_hosts
// file. No remote command was started in this case.
type SSHHostKeyError struct {
	Address        string
	KnownHostsFile string
	Port           int
	Changed        bool
	Detail         string
}

func (e *SSHHostKeyError) Error() string {
	file := e.KnownHostsFile
	if file == "" {
		file = "~/.ssh/known_hosts"
	}
	port := e.Port
	if port <= 0 {
		port = 22
	}
	fingerprintCmd := sshKeyscanFingerprintCommand(e.Address, port)
	base := fmt.Sprintf("SSH host key for %s:%d is not trusted in %s", e.Address, port, file)
	if e.Changed {
		return fmt.Sprintf("SSH host key mismatch for %s:%d (known_hosts: %s): %s\nFingerprint diagnostic only (does not trust or save the key):\n  %s\nDo not remove or replace the existing known_hosts entry until the new fingerprint is confirmed through a trusted out-of-band source.",
			e.Address, port, file, e.Detail, fingerprintCmd)
	}

	scanArgs := []string{"ssh-keyscan"}
	if port != 22 {
		scanArgs = append(scanArgs, "-p", strconv.Itoa(port))
	}
	scanArgs = append(scanArgs, "-t", "ed25519", e.Address)
	captureCmd := "candidate=$(mktemp) && " + JoinPOSIX(scanArgs) + " 2>/dev/null > \"$candidate\" && ssh-keygen -lf \"$candidate\""
	appendCmd := "cat \"$candidate\" >> " + QuotePOSIX(file) +
		" && chmod 600 " + QuotePOSIX(file) + " && rm -f -- \"$candidate\""
	return fmt.Sprintf("%s: %s\nFingerprint diagnostic only (does not trust or save the key):\n  %s\nTo preserve the exact candidate key while checking it, run:\n  %s\nCompare that fingerprint with a trusted console/CMDB source. Only after it matches, add the inspected key to the configured known_hosts file:\n  %s\nStrictHostKeyChecking remains enabled.",
		base, e.Detail, fingerprintCmd, captureCmd, appendCmd)
}

func sshKeyscanFingerprintCommand(addr string, port int) string {
	args := []string{"ssh-keyscan"}
	if port > 0 && port != 22 {
		args = append(args, "-p", strconv.Itoa(port))
	}
	args = append(args, "-t", "ed25519", addr)
	return JoinPOSIX(args) + " 2>/dev/null | ssh-keygen -lf -"
}

func classifyHostKeyError(addr string, cfg SSHConfig, stderr string) error {
	msg := strings.TrimSpace(stderr)
	lower := strings.ToLower(msg)
	changed := strings.Contains(lower, "remote host identification has changed") ||
		strings.Contains(lower, "host key verification failed") && strings.Contains(lower, "offending")
	unknown := strings.Contains(lower, "no ed25519 host key is known") ||
		strings.Contains(lower, "no ecdsa host key is known") ||
		strings.Contains(lower, "no rsa host key is known") ||
		strings.Contains(lower, "host key verification failed")
	if !changed && !unknown {
		return nil
	}
	return &SSHHostKeyError{
		Address: addr, KnownHostsFile: cfg.KnownHostsFile, Port: cfg.Port,
		Changed: changed, Detail: msg,
	}
}

func (s *SSH) remoteCommand(cmd Command, timeout time.Duration) string {
	argv := make([]string, 0, len(cmd.Args)+1)
	argv = append(argv, cmd.Path)
	argv = append(argv, cmd.Args...)
	remote := JoinPOSIX(argv)
	if len(cmd.Env) > 0 {
		envArgs := make([]string, len(cmd.Env))
		for i, kv := range cmd.Env {
			envArgs[i] = QuotePOSIX(kv)
		}
		remote = "env " + strings.Join(envArgs, " ") + " " + remote
	}
	if cmd.KillRemote {
		secs := int(timeout / time.Second)
		if secs < 1 {
			secs = 1
		}
		remote = fmt.Sprintf("timeout -k 5 %d %s", secs, remote)
	}
	return remote
}

func (s *SSH) Run(ctx context.Context, cmd Command) (*Result, error) {
	if cmd.Path == "" {
		return nil, errors.New("executor: empty command path")
	}
	timeout := cmd.Timeout
	if timeout <= 0 {
		timeout = s.Cfg.CommandTimeout
	}
	runCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()

	remote := s.remoteCommand(cmd, timeout)
	args := BuildSSHArgs(s.Cfg, s.Addr, remote)

	start := time.Now()
	c := exec.CommandContext(runCtx, "ssh", args...)
	if len(cmd.Stdin) > 0 {
		c.Stdin = bytes.NewReader(cmd.Stdin)
	}
	var stdout, stderr bytes.Buffer
	c.Stdout = &stdout
	c.Stderr = &stderr

	res := &Result{
		Op:      cmd.Op,
		Display: fmt.Sprintf("%s: %s", s.Describe(), remote),
	}
	err := c.Run()
	res.Duration = time.Since(start)
	res.Stdout = stdout.String()
	res.Stderr = stderr.String()

	if err != nil {
		switch {
		case errors.Is(runCtx.Err(), context.DeadlineExceeded):
			res.TimedOut = true
			res.ExitCode = -1
			return res, &RemoteExecutionUncertainError{Cause: &TimeoutError{Result: res}}
		case errors.Is(runCtx.Err(), context.Canceled):
			res.ExitCode = -1
			return res, &RemoteExecutionUncertainError{Cause: runCtx.Err()}
		}
		var exitErr *exec.ExitError
		switch {
		case errors.As(err, &exitErr):
			res.ExitCode = exitErr.ExitCode()
			if res.ExitCode == 255 {
				if hostKeyErr := classifyHostKeyError(s.Addr, s.Cfg, res.Stderr); hostKeyErr != nil {
					// Host-key rejection happens before the remote command starts.
					// It is a trust/configuration failure, not an uncertain execution.
					return res, hostKeyErr
				}
				return res, &RemoteExecutionUncertainError{
					Cause: fmt.Errorf("ssh transport exited with status 255: %s", strings.TrimSpace(res.Stderr)),
				}
			}
			return res, nil
		default:
			res.ExitCode = -1
			return res, fmt.Errorf("start ssh: %w", err)
		}
	}
	res.ExitCode = 0
	return res, nil
}

// FetchFile streams a remote file to a local path using `cat`.
func (s *SSH) FetchFile(ctx context.Context, remotePath, localPath string) error {
	if err := os.MkdirAll(filepath.Dir(localPath), 0o750); err != nil {
		return err
	}
	out, err := os.OpenFile(localPath, os.O_CREATE|os.O_TRUNC|os.O_WRONLY, 0o600)
	if err != nil {
		return fmt.Errorf("create %s: %w", localPath, err)
	}
	defer out.Close()

	timeout := s.Cfg.CommandTimeout
	runCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()

	remote := JoinPOSIX([]string{"cat", "--", remotePath})
	args := BuildSSHArgs(s.Cfg, s.Addr, remote)
	c := exec.CommandContext(runCtx, "ssh", args...)
	c.Stdout = out
	var stderr bytes.Buffer
	c.Stderr = &stderr
	if err := c.Run(); err != nil {
		return fmt.Errorf("fetch %s from %s: %w (%s)", remotePath, s.Addr, err, strings.TrimSpace(stderr.String()))
	}
	return out.Close()
}
