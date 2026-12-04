package executor

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"time"
)

// Local runs commands on the operator host.
type Local struct{}

func NewLocal() *Local { return &Local{} }

func (l *Local) Describe() string { return "local" }

func (l *Local) Run(ctx context.Context, cmd Command) (*Result, error) {
	if cmd.Path == "" {
		return nil, errors.New("executor: empty command path")
	}
	start := time.Now()
	timeout := cmd.Timeout
	if timeout <= 0 {
		timeout = 30 * time.Minute
	}
	runCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()

	c := exec.CommandContext(runCtx, cmd.Path, cmd.Args...)
	c.Dir = cmd.Dir
	if len(cmd.Env) > 0 {
		c.Env = append(os.Environ(), cmd.Env...)
	}
	if len(cmd.Stdin) > 0 {
		c.Stdin = bytes.NewReader(cmd.Stdin)
	}
	var stdout, stderr bytes.Buffer
	c.Stdout = &stdout
	c.Stderr = &stderr

	res := &Result{Op: cmd.Op, Display: Display(cmd.Path, cmd.Args...)}
	err := c.Run()
	res.Duration = time.Since(start)
	res.Stdout = stdout.String()
	res.Stderr = stderr.String()

	if err != nil {
		// Check context first: a killed process also surfaces as ExitError.
		switch {
		case errors.Is(runCtx.Err(), context.DeadlineExceeded):
			res.TimedOut = true
			res.ExitCode = -1
			return res, &TimeoutError{Result: res}
		case errors.Is(runCtx.Err(), context.Canceled):
			res.ExitCode = -1
			return res, runCtx.Err()
		}
		var exitErr *exec.ExitError
		switch {
		case errors.As(err, &exitErr):
			res.ExitCode = exitErr.ExitCode()
			return res, nil
		default:
			res.ExitCode = -1
			return res, fmt.Errorf("start %s: %w", cmd.Path, err)
		}
	}
	res.ExitCode = 0
	return res, nil
}

// FetchFile copies a local file. It exists so local and SSH executors share
// the same interface.
func (l *Local) FetchFile(ctx context.Context, src, dst string) error {
	in, err := os.Open(src)
	if err != nil {
		return err
	}
	defer in.Close()
	out, err := os.OpenFile(dst, os.O_CREATE|os.O_TRUNC|os.O_WRONLY, 0o600)
	if err != nil {
		return err
	}
	if _, err := io.Copy(out, in); err != nil {
		out.Close()
		return err
	}
	return out.Close()
}
