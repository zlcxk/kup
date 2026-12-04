package cli

import (
	"context"
	"errors"

	"k8s-upgrade/internal/state"
	"k8s-upgrade/internal/upgrade"
)

const (
	ExitOK          = 0
	ExitFailure     = 1
	ExitUsage       = 2
	ExitBlocked     = 3
	ExitInterrupted = 4
	ExitConflict    = 5
	ExitAttention   = 6
)

type codedError struct {
	code int
	err  error
}

func (e *codedError) Error() string { return e.err.Error() }
func (e *codedError) Unwrap() error { return e.err }

func withCode(code int, err error) error {
	if err == nil {
		return nil
	}
	return &codedError{code: code, err: err}
}

func codeOf(err error) int {
	if err == nil {
		return ExitOK
	}
	var ce *codedError
	if errors.As(err, &ce) {
		return ce.code
	}
	if errors.Is(err, state.ErrLocked) {
		return ExitConflict
	}
	var na *upgrade.NeedsAttentionError
	if errors.As(err, &na) {
		return ExitAttention
	}
	if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		return ExitInterrupted
	}
	return ExitFailure
}
