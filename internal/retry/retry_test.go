package retry

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"
)

func TestDoRetriesTransientThenSucceeds(t *testing.T) {
	calls := 0
	var events []Event
	out, err := Do(context.Background(), Policy{
		MaxAttempts: 3, InitialDelay: time.Millisecond, MaxDelay: time.Millisecond,
	}, "test read", func(context.Context) error {
		calls++
		if calls < 3 {
			return errors.New("TLS handshake timeout")
		}
		return nil
	}, IsTransientObservation, func(e Event) { events = append(events, e) })
	if err != nil {
		t.Fatalf("Do returned error: %v", err)
	}
	if calls != 3 || out.Attempts != 3 || len(events) != 2 {
		t.Fatalf("calls=%d outcome=%+v events=%d", calls, out, len(events))
	}
}

func TestDoDoesNotRetryPermanentErrors(t *testing.T) {
	calls := 0
	want := errors.New("forbidden")
	out, err := Do(context.Background(), Policy{MaxAttempts: 5}, "test read",
		func(context.Context) error { calls++; return want }, IsTransientObservation, nil)
	if !errors.Is(err, want) || calls != 1 || out.Attempts != 1 {
		t.Fatalf("calls=%d outcome=%+v err=%v", calls, out, err)
	}
}

func TestDoStopsOnParentCancellation(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	calls := 0
	_, err := Do(ctx, Policy{
		MaxAttempts: 5, InitialDelay: time.Second, MaxDelay: time.Second,
	}, "test read", func(context.Context) error {
		calls++
		cancel()
		return errors.New("connection reset by peer")
	}, IsTransientObservation, nil)
	if !errors.Is(err, context.Canceled) || calls != 1 {
		t.Fatalf("calls=%d err=%v", calls, err)
	}
}

func TestDoReturnsExhaustedError(t *testing.T) {
	want := errors.New("TLS handshake timeout")
	out, err := Do(context.Background(), Policy{
		MaxAttempts: 2, InitialDelay: time.Millisecond, MaxDelay: time.Millisecond,
	}, "test read", func(context.Context) error { return want }, IsTransientObservation, nil)
	var exhausted *ExhaustedError
	if !errors.As(err, &exhausted) || exhausted.Attempts != 2 || out.Attempts != 2 {
		t.Fatalf("outcome=%+v err=%v", out, err)
	}
	if !strings.Contains(err.Error(), "after 2 attempt") {
		t.Fatalf("retry count missing from error: %v", err)
	}
}

func TestTransientClassifier(t *testing.T) {
	cases := []struct {
		message string
		want    bool
	}{
		{"kubectl get failed: TLS handshake timeout", true},
		{"connection reset by peer", true},
		{"the server is currently unable to handle the request", true},
		{"Error from server (Forbidden): nodes is forbidden", false},
		{"Error from server (NotFound): node not found", false},
		{"parse nodes: invalid character 'x'", false},
		{"SSH host key verification failed", false},
	}
	for _, tt := range cases {
		t.Run(tt.message, func(t *testing.T) {
			if got := IsTransientObservation(errors.New(tt.message)); got != tt.want {
				t.Fatalf("IsTransientObservation() = %t, want %t", got, tt.want)
			}
		})
	}
}


func TestRetryableNodeObservationClassifier(t *testing.T) {
	cases := []struct {
		name    string
		message string
		want    bool
	}{
		{
			name:    "get node RBAC denial",
			message: `kubectl get node master01 failed: Error from server (Forbidden): nodes "master01" is forbidden: User "kubernetes-admin" cannot get resource "nodes" in API group "" at the cluster scope`,
			want:    true,
		},
		{
			name:    "list nodes RBAC denial",
			message: `kubectl get nodes failed: Error from server (Forbidden): User "kubernetes-admin" cannot list resource "nodes" in API group "" at the cluster scope`,
			want:    true,
		},
		{
			name:    "other resource Forbidden",
			message: `Error from server (Forbidden): User "kubernetes-admin" cannot get resource "pods" in API group "" in the namespace "default"`,
			want:    false,
		},
		{
			name:    "generic Forbidden without node RBAC detail",
			message: `Error from server (Forbidden): nodes is forbidden`,
			want:    false,
		},
		{
			name:    "unauthorized is not retried",
			message: `Error from server (Unauthorized): invalid bearer token`,
			want:    false,
		},
		{
			name:    "network timeout remains retryable",
			message: `kubectl get node failed: TLS handshake timeout`,
			want:    true,
		},
	}
	for _, tt := range cases {
		t.Run(tt.name, func(t *testing.T) {
			if got := IsRetryableNodeObservation(errors.New(tt.message)); got != tt.want {
				t.Fatalf("IsRetryableNodeObservation() = %t, want %t", got, tt.want)
			}
		})
	}
}

func TestPolicyForTimeoutPreservesSingleCommandTimeoutAndBackoff(t *testing.T) {
	base := Policy{
		MaxAttempts: 5, InitialDelay: time.Second, MaxDelay: 8 * time.Second,
		MaxElapsed: 75 * time.Second,
	}
	got := PolicyForTimeout(base, 5*time.Minute)
	if want := 5*time.Minute + 15*time.Second; got.MaxElapsed != want {
		t.Fatalf("MaxElapsed=%s, want %s", got.MaxElapsed, want)
	}
	if got.MaxAttempts != base.MaxAttempts {
		t.Fatalf("MaxAttempts changed: got %d want %d", got.MaxAttempts, base.MaxAttempts)
	}

	short := PolicyForTimeout(base, 30*time.Second)
	if short.MaxElapsed != base.MaxElapsed {
		t.Fatalf("short command should retain default budget: got %s want %s", short.MaxElapsed, base.MaxElapsed)
	}
}

