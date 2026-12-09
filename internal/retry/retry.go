// Package retry provides bounded retry policies for safe, read-only observations.
package retry

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"strings"
	"time"
)

// Policy bounds retry attempts and total elapsed time.
type Policy struct {
	MaxAttempts  int
	InitialDelay time.Duration
	MaxDelay     time.Duration
	MaxElapsed   time.Duration
}

// ObservationPolicy is deliberately conservative: it retries only a small
// number of transient observation failures and never changes the operation.
var ObservationPolicy = Policy{
	MaxAttempts:  5,
	InitialDelay: time.Second,
	MaxDelay:     8 * time.Second,
	MaxElapsed:   75 * time.Second,
}

// PolicyForTimeout expands the retry budget so a single command may use
// its configured timeout, while retaining a bounded backoff window. It does
// not multiply the command timeout by the number of attempts.
func PolicyForTimeout(base Policy, commandTimeout time.Duration) Policy {
	if commandTimeout <= 0 {
		return base
	}
	if base.MaxAttempts <= 0 {
		base.MaxAttempts = 1
	}
	delayBudget := time.Duration(0)
	delay := base.InitialDelay
	for attempt := 1; attempt < base.MaxAttempts; attempt++ {
		if delay > 0 {
			delayBudget += delay
		}
		if delay < base.MaxDelay {
			if delay > base.MaxDelay/2 {
				delay = base.MaxDelay
			} else {
				delay *= 2
			}
		}
	}
	minimum := commandTimeout + delayBudget
	if base.MaxElapsed < minimum {
		base.MaxElapsed = minimum
	}
	return base
}

// Outcome describes how a retry operation completed.
type Outcome struct {
	Attempts int
	Elapsed  time.Duration
}

// Event is emitted immediately before a retry.
type Event struct {
	Attempt int
	Delay   time.Duration
	Err     error
}

// ExhaustedError reports a retryable observation that did not recover within
// the configured bounds. Last is retained for errors.Is/errors.As.
type ExhaustedError struct {
	Operation string
	Attempts  int
	Elapsed   time.Duration
	Last      error
}

func (e *ExhaustedError) Error() string {
	if e == nil {
		return "observation retry budget exhausted"
	}
	return fmt.Sprintf("%s: transient observation failed after %d attempt(s) over %s: %v",
		e.Operation, e.Attempts, e.Elapsed.Round(time.Millisecond), e.Last)
}

func (e *ExhaustedError) Unwrap() error { return e.Last }

// Do executes fn with a bounded retry policy. fn must be read-only or otherwise
// safe to repeat. retryable decides which errors may be retried.
func Do(
	ctx context.Context,
	policy Policy,
	operation string,
	fn func(context.Context) error,
	retryable func(error) bool,
	onRetry func(Event),
) (Outcome, error) {
	if fn == nil {
		return Outcome{}, fmt.Errorf("retry %s: nil operation", operation)
	}
	if retryable == nil {
		return Outcome{}, fmt.Errorf("retry %s: nil error classifier", operation)
	}
	if policy.MaxAttempts <= 0 {
		policy.MaxAttempts = 1
	}
	if policy.InitialDelay < 0 {
		policy.InitialDelay = 0
	}
	if policy.MaxDelay <= 0 || policy.MaxDelay < policy.InitialDelay {
		policy.MaxDelay = policy.InitialDelay
	}

	started := time.Now()
	runCtx := ctx
	cancel := func() {}
	if policy.MaxElapsed > 0 {
		runCtx, cancel = context.WithTimeout(ctx, policy.MaxElapsed)
	}
	defer cancel()

	out := Outcome{}
	var last error
	for attempt := 1; attempt <= policy.MaxAttempts; attempt++ {
		if err := ctx.Err(); err != nil {
			out.Elapsed = time.Since(started)
			return out, err
		}
		if err := runCtx.Err(); err != nil {
			out.Elapsed = time.Since(started)
			if last != nil {
				return out, &ExhaustedError{Operation: operation, Attempts: out.Attempts, Elapsed: out.Elapsed, Last: last}
			}
			return out, fmt.Errorf("%s: retry budget expired before first attempt: %w", operation, err)
		}

		out.Attempts = attempt
		err := fn(runCtx)
		if parentErr := ctx.Err(); parentErr != nil {
			out.Elapsed = time.Since(started)
			return out, parentErr
		}
		if budgetErr := runCtx.Err(); budgetErr != nil {
			out.Elapsed = time.Since(started)
			if err == nil {
				last = budgetErr
			} else {
				last = err
			}
			return out, &ExhaustedError{Operation: operation, Attempts: attempt, Elapsed: out.Elapsed, Last: last}
		}
		if err == nil {
			out.Elapsed = time.Since(started)
			return out, nil
		}
		last = err
		if !retryable(err) {
			out.Elapsed = time.Since(started)
			return out, err
		}
		if attempt == policy.MaxAttempts {
			out.Elapsed = time.Since(started)
			return out, &ExhaustedError{Operation: operation, Attempts: attempt, Elapsed: out.Elapsed, Last: err}
		}

		delay := policy.InitialDelay
		for n := 1; n < attempt && delay < policy.MaxDelay; n++ {
			if delay > policy.MaxDelay/2 {
				delay = policy.MaxDelay
				break
			}
			delay *= 2
		}
		if delay > policy.MaxDelay {
			delay = policy.MaxDelay
		}
		if policy.MaxElapsed > 0 && time.Since(started)+delay >= policy.MaxElapsed {
			out.Elapsed = time.Since(started)
			return out, &ExhaustedError{Operation: operation, Attempts: attempt, Elapsed: out.Elapsed, Last: err}
		}
		if onRetry != nil {
			onRetry(Event{Attempt: attempt, Delay: delay, Err: err})
		}
		timer := time.NewTimer(delay)
		select {
		case <-ctx.Done():
			timer.Stop()
			out.Elapsed = time.Since(started)
			return out, ctx.Err()
		case <-runCtx.Done():
			timer.Stop()
			out.Elapsed = time.Since(started)
			if parentErr := ctx.Err(); parentErr != nil {
				return out, parentErr
			}
			return out, &ExhaustedError{Operation: operation, Attempts: attempt, Elapsed: out.Elapsed, Last: err}
		case <-timer.C:
		}
	}
	out.Elapsed = time.Since(started)
	return out, &ExhaustedError{Operation: operation, Attempts: out.Attempts, Elapsed: out.Elapsed, Last: last}
}

// IsTransientObservation classifies errors that are commonly caused by
// temporary API/network availability problems. Call it only for explicitly
// read-only observations; mutation commands must never use this classifier.
func IsTransientObservation(err error) bool {
	if err == nil {
		return false
	}
	var netErr net.Error
	if errors.As(err, &netErr) && netErr.Timeout() {
		return true
	}
	if errors.Is(err, context.DeadlineExceeded) || errors.Is(err, io.EOF) {
		return true
	}

	msg := strings.ToLower(err.Error())
	permanent := []string{
		"forbidden", "unauthorized", "permission denied",
		"you must be logged in", "the server could not find the requested resource",
		"notfound", "not found", "no matches for kind",
		"invalid character", "unexpected end of json input",
		"cannot unmarshal", "response kind",
	}
	for _, token := range permanent {
		if strings.Contains(msg, token) {
			return false
		}
	}
	// SSH marks a transport timeout/disconnect as uncertain regardless of
	// command semantics. This classifier is only used by read-only wrappers,
	// where repeating the observation is safe.
	if strings.Contains(msg, "remote execution outcome uncertain:") {
		return true
	}
	transient := []string{
		"tls handshake timeout",
		"i/o timeout",
		"connection reset by peer",
		"connection refused",
		"connection timed out",
		"unexpected eof",
		"http2: client connection lost",
		"server is currently unable to handle the request",
		"too many requests",
		"toomanyrequests",
		"service unavailable",
		"serviceunavailable",
		"bad gateway",
		"gateway timeout",
		"gatewaytimeout",
		"internal server error",
		"internal error occurred",
		"internalerror",
		"badgateway",
		"status code 500",
		"status code 502",
		"status code 503",
		"status code 504",
		"could not get lock",
		"unable to acquire the dpkg frontend lock",
		"resource temporarily unavailable",
		"temporarily unavailable",
		"unable to connect to the server",
		"the connection to the server",
		"context deadline exceeded",
		"timed out",
	}
	for _, token := range transient {
		if strings.Contains(msg, token) {
			return true
		}
	}
	return false
}


// IsRetryableNodeObservation extends the normal read-only retry classifier for
// Kubernetes Node reads. During control-plane transitions, a Node read may
// briefly receive a Forbidden response even when the configured identity is
// otherwise authorized. Only the explicit get/list nodes RBAC denial is
// retried; persistent authorization failures still exhaust the bounded retry
// budget and are returned to the caller. Mutating requests must never use this
// classifier.
func IsRetryableNodeObservation(err error) bool {
	if IsTransientObservation(err) {
		return true
	}
	if err == nil {
		return false
	}
	msg := strings.ToLower(err.Error())
	if !strings.Contains(msg, "(forbidden)") {
		return false
	}
	return strings.Contains(msg, `cannot get resource "nodes"`) ||
		strings.Contains(msg, `cannot list resource "nodes"`)
}
