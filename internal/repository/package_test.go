package repository

import (
	"context"
	"io"
	"errors"
	"log/slog"
	"strings"
	"testing"

	"k8s-upgrade/internal/executor"
	"k8s-upgrade/internal/fake"
	"k8s-upgrade/internal/retry"
)

func testManager(host *fake.Host) (*Manager, *fake.Executor) {
	ex := &fake.Executor{Host: host}
	log := slog.New(slog.NewTextHandler(io.Discard, nil))
	return New(ex, host.Name, Options{LockTimeoutSeconds: 30}, log), ex
}

func TestSimulateInstallAllowsOnlyHeldTargetPackagesWithoutChangingHolds(t *testing.T) {
	host := fake.NewHost("cp-1", "10.0.0.1", "first-control-plane", "1.33.13")
	host.Holds["kubeadm"] = true
	host.Holds["kubelet"] = false
	manager, ex := testManager(host)

	if err := manager.SimulateInstall(context.Background(), map[string]string{
		"kubeadm": "1.34.13-1.1",
		"kubelet": "1.34.13-1.1",
	}); err != nil {
		t.Fatalf("SimulateInstall: %v", err)
	}
	if !host.Holds["kubeadm"] || host.Holds["kubelet"] {
		t.Fatalf("simulation changed hold state: %#v", host.Holds)
	}

	foundFlag := false
	for _, call := range host.CallLog {
		if call.Op == executor.OpAptSimulate {
			for _, arg := range call.Args {
				if arg == "--allow-change-held-packages" {
					foundFlag = true
				}
			}
		}
		if call.Op == executor.OpAptMark {
			t.Fatal("simulation must not mutate apt-mark state")
		}
	}
	if !foundFlag {
		t.Fatalf("simulation did not allow the held target package: calls=%+v", ex.Host.CallLog)
	}
}

func TestInstallRestoresOriginalHoldStateAndTouchesOnlyTargets(t *testing.T) {
	host := fake.NewHost("cp-1", "10.0.0.1", "first-control-plane", "1.33.13")
	host.Holds["kubeadm"] = true
	host.Holds["kubelet"] = false
	host.Holds["kubectl"] = true
	manager, _ := testManager(host)

	original := map[string]bool{"kubeadm": true, "kubelet": false, "kubectl": true}
	err := manager.Install(context.Background(), map[string]string{
		"kubeadm": "1.34.13-1.1",
		"kubelet": "1.34.13-1.1",
	}, HoldRestore, original)
	if err != nil {
		t.Fatalf("Install: %v", err)
	}
	if host.Holds["kubeadm"] != true || host.Holds["kubelet"] != false || host.Holds["kubectl"] != true {
		t.Fatalf("hold state not restored: %#v", host.Holds)
	}
	if host.Installed["kubeadm"] != "1.34.13-1.1" || host.Installed["kubelet"] != "1.34.13-1.1" {
		t.Fatalf("target package versions not installed: %#v", host.Installed)
	}
	for _, call := range host.CallLog {
		if call.Op == executor.OpAptMark && strings.Contains(call.Meta["packages"], "kubectl") {
			t.Fatalf("unrelated package kubectl was modified: %+v", call)
		}
	}
}

func TestInstallEnforcesHoldsOnlyForRequestedPackages(t *testing.T) {
	host := fake.NewHost("cp-1", "10.0.0.1", "first-control-plane", "1.33.13")
	host.Holds["kubeadm"] = true
	host.Holds["kubelet"] = false
	host.Holds["kubectl"] = false
	manager, _ := testManager(host)

	err := manager.Install(context.Background(), map[string]string{
		"kubeadm": "1.34.13-1.1",
		"kubelet": "1.34.13-1.1",
	}, HoldEnforce, nil)
	if err != nil {
		t.Fatalf("Install: %v", err)
	}
	if !host.Holds["kubeadm"] || !host.Holds["kubelet"] {
		t.Fatalf("target packages should be held after install: %#v", host.Holds)
	}
	if host.Holds["kubectl"] {
		t.Fatalf("unrequested kubectl hold state changed: %#v", host.Holds)
	}
}

func TestInstallRestoreRequiresOriginalHoldBaseline(t *testing.T) {
	host := fake.NewHost("cp-1", "10.0.0.1", "first-control-plane", "1.33.13")
	manager, _ := testManager(host)
	err := manager.Install(context.Background(), map[string]string{
		"kubeadm": "1.34.13-1.1",
	}, HoldRestore, nil)
	if err == nil || !strings.Contains(err.Error(), "baseline was not recorded") {
		t.Fatalf("expected missing-baseline error, got %v", err)
	}
	for _, call := range host.CallLog {
		if call.Op == executor.OpAptInstall || call.Op == executor.OpAptMark {
			t.Fatalf("must fail before mutating packages or holds: %+v", call)
		}
	}
}

type transientOnceExecutor struct {
	executor.Executor
	op    executor.Op
	calls int
}

func (e *transientOnceExecutor) Run(ctx context.Context, cmd executor.Command) (*executor.Result, error) {
	if cmd.Op == e.op {
		e.calls++
		if e.calls == 1 {
			return &executor.Result{Op: cmd.Op, ExitCode: 1, Stderr: "TLS handshake timeout"}, nil
		}
	}
	return e.Executor.Run(ctx, cmd)
}

func TestReadOnlyPackageVersionRetriesTransientFailure(t *testing.T) {
	host := fake.NewHost("cp-1", "10.0.0.1", "first-control-plane", "1.33.13")
	base := &fake.Executor{Host: host}
	wrapped := &transientOnceExecutor{Executor: base, op: executor.OpDpkgQuery}
	manager := New(wrapped, host.Name, Options{}, slog.New(slog.NewTextHandler(io.Discard, nil)))
	manager.retryPolicy = retry.Policy{MaxAttempts: 3, InitialDelay: time.Millisecond, MaxDelay: time.Millisecond}

	got, err := manager.PackageVersion(context.Background(), "kubelet")
	if err != nil {
		t.Fatalf("PackageVersion: %v", err)
	}
	if got != "1.33.13-1.1" || wrapped.calls != 2 {
		t.Fatalf("version=%q query attempts=%d", got, wrapped.calls)
	}
}

