// Package executor runs local and remote commands.
//
// Convention: Run returns a nil error for any command that ran to completion,
// even when the exit code is non-zero. Errors are reserved for failures to
// start the command, timeouts, context cancellation and transport problems.
// Callers must check Result.ExitCode / Result.OK().
package executor

import (
	"context"
	"fmt"
	"strings"
	"time"
)

// Op identifies the semantic operation behind a command. It is used for
// logging, diagnostics and deterministic test doubles.
type Op string

const (
	OpGeneric        Op = "generic"
	OpProbe          Op = "probe"
	OpDpkgQuery      Op = "dpkg.query"
	OpKubeadmVersion Op = "kubeadm.version"
	OpAptUpdate      Op = "apt.update"
	OpAptResolve     Op = "apt.resolve"
	OpAptInstall     Op = "apt.install"
	OpAptSimulate    Op = "apt.simulate"
	OpAptMark        Op = "apt.mark"
	OpAptShowHold    Op = "apt.showhold"
	OpWriteFile      Op = "file.write"
	OpReadFile       Op = "file.read"
	OpSha256         Op = "file.sha256"
	OpSystemctl      Op = "systemctl"
	OpKubeadmPlan    Op = "kubeadm.plan"
	OpKubeadmApply   Op = "kubeadm.apply"
	OpKubeadmNode    Op = "kubeadm.node"
	OpKeyringCheck   Op = "keyring.check"
	OpDF             Op = "system.df"
	OpEtcdctl        Op = "etcdctl"
	OpKubectl        Op = "kubectl"
)

// Command is one command to execute.
type Command struct {
	Op      Op
	Path    string
	Args    []string
	Stdin   []byte
	Env     []string // KEY=VALUE pairs
	Dir     string
	Timeout time.Duration
	// KillRemote wraps the remote command with coreutils `timeout`. Only use
	// for read-only probes: killing apt or kubeadm mid-flight can leave the
	// node in a partially installed state.
	KillRemote bool
	// Meta carries semantic parameters for logging and test doubles
	// (for example the package versions being installed).
	Meta map[string]string
	// Desc is a short human-readable description for logs.
	Desc string
}

// Result is the outcome of a command.
type Result struct {
	Op       Op
	Display  string
	Stdout   string
	Stderr   string
	ExitCode int
	Duration time.Duration
	TimedOut bool
}

func (r *Result) OK() bool { return r != nil && r.ExitCode == 0 && !r.TimedOut }

func (r *Result) Summary() string {
	return fmt.Sprintf("exit=%d duration=%s", r.ExitCode, r.Duration.Round(time.Millisecond))
}

// Executor runs commands.
type Executor interface {
	Run(ctx context.Context, cmd Command) (*Result, error)
	// Describe identifies the execution target for logs.
	Describe() string
}

// FileFetcher streams a remote file to the operator host. It is implemented by
// SSH and local executors but kept separate so test doubles can opt in.
type FileFetcher interface {
	FetchFile(ctx context.Context, remotePath, localPath string) error
}

// TimeoutError indicates that a command exceeded its timeout.
type TimeoutError struct {
	Result *Result
}

func (e *TimeoutError) Error() string {
	return fmt.Sprintf("command timed out after %s: %s", e.Result.Duration.Round(time.Millisecond), e.Result.Display)
}

// Display renders a command for logs without exposing stdin.
func Display(path string, args ...string) string {
	parts := make([]string, 0, len(args)+1)
	parts = append(parts, path)
	parts = append(parts, args...)
	return strings.Join(parts, " ")
}

 
// RemoteExecutionUncertainError marks an SSH timeout or disconnect where the
// client cannot prove whether the remote process finished or is still running.
// Such an operation must be reconciled, not automatically replayed.
type RemoteExecutionUncertainError struct {
	Cause error
}

func (e *RemoteExecutionUncertainError) Error() string {
	if e == nil || e.Cause == nil {
		return "remote execution outcome uncertain: SSH connection ended before the remote command result was confirmed"
	}
	return "remote execution outcome uncertain: SSH connection ended before the remote command result was confirmed: " + e.Cause.Error()
}

func (e *RemoteExecutionUncertainError) Unwrap() error {
	if e == nil { return nil }
	return e.Cause
}

const RemoteExecutionUncertainPrefix = "remote execution outcome uncertain:"
