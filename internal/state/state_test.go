package state

import (
	"errors"
	"os"
	"path/filepath"
	"testing"
	"strings"
)

func TestStoreSaveLoadAndBackupRecovery(t *testing.T) {
	store := NewStore(t.TempDir())
	st := NewStage("cluster-a", "1.33.13", "1.34.13", []NodeState{
		NewNodeState("cp-1", "first-control-plane", "10.0.0.11", "1.33.13", "1.34.13"),
	}, "test", "host", "ctx")

	st.Status = StatusApproved
	if err := store.Save(st); err != nil { t.Fatal(err) }
	st.Status = StatusRunning
	if err := store.Save(st); err != nil { t.Fatal(err) }

	got, recovered, err := store.Load("cluster-a", "1.34.13")
	if err != nil { t.Fatal(err) }
	if recovered { t.Fatal("valid primary file should not require recovery") }
	if got.Status != StatusRunning { t.Fatalf("status=%s, want Running", got.Status) }
	if len(got.Nodes) != 1 || got.Node("cp-1") == nil { t.Fatal("node state was not restored") }

	current, err := store.LoadCurrent("cluster-a")
	if err != nil { t.Fatal(err) }
	if current.TargetVersion != "1.34.13" || current.Status != StatusRunning {
		t.Fatalf("current pointer = %+v", current)
	}

	path, err := store.stagePath("cluster-a", "1.34.13")
	if err != nil { t.Fatal(err) }
	if err := os.WriteFile(path, []byte("{corrupt"), 0o600); err != nil { t.Fatal(err) }
	got, recovered, err = store.Load("cluster-a", "1.34.13")
	if err != nil { t.Fatal(err) }
	if !recovered { t.Fatal("expected recovery from backup") }
	if got.Status != StatusApproved {
		t.Fatalf("recovered status=%s, want previous durable status Approved", got.Status)
	}
	// A later save must not rotate the corrupt pre-recovery primary over the
	// last known-good backup.
	if err := store.Save(got); err != nil { t.Fatal(err) }
	if err := os.WriteFile(path, []byte("{corrupt-again"), 0o600); err != nil { t.Fatal(err) }
	again, recovered, err := store.Load("cluster-a", "1.34.13")
	if err != nil { t.Fatal(err) }
	if !recovered || again.Status != StatusApproved {
		t.Fatalf("valid backup was not retained after recovery: recovered=%t status=%s", recovered, again.Status)
	}
}

func TestSafePartRejectsPathTraversal(t *testing.T) {
	for _, value := range []string{"../escape", "a/b", `C:\\temp`, "-bad", "white space"} {
		if _, err := safePart(value); err == nil {
			t.Errorf("safePart(%q) unexpectedly succeeded", value)
		}
	}
	for _, value := range []string{"cluster-a", "1.34.13", "v1.34.13-rc.1"} {
		if _, err := safePart(value); err != nil {
			t.Errorf("safePart(%q): %v", value, err)
		}
	}
}

func TestStoreNotFound(t *testing.T) {
	store := NewStore(t.TempDir())
	_, _, err := store.Load("missing", "1.34.13")
	if !errors.Is(err, ErrNotFound) { t.Fatalf("err=%v, want ErrNotFound", err) }
	_, err = store.LoadCurrent("missing")
	if !errors.Is(err, ErrNotFound) { t.Fatalf("current err=%v, want ErrNotFound", err) }
}

func TestLockExcludesConcurrentWriters(t *testing.T) {
	path := filepath.Join(t.TempDir(), "cluster", "upgrade.lock")
	first, err := AcquireLock(path)
	if err != nil { t.Fatal(err) }
	defer first.Release()

	_, err = AcquireLock(path)
	if !errors.Is(err, ErrLocked) {
		t.Fatalf("second lock error=%v, want ErrLocked", err)
	}
	if err := first.Release(); err != nil { t.Fatal(err) }
	third, err := AcquireLock(path)
	if err != nil { t.Fatalf("lock after release: %v", err) }
	if err := third.Release(); err != nil { t.Fatal(err) }
}

func TestManagerStepTransitions(t *testing.T) {
	store := NewStore(t.TempDir())
	st := NewStage("cluster-a", "1.33.13", "1.34.13", []NodeState{
		NewNodeState("worker-1", "worker", "10.0.0.21", "1.33.13", "1.34.13"),
	}, "test", "host", "")
	if err := store.Save(st); err != nil { t.Fatal(err) }
	mgr := NewManager(store, st)

	if err := mgr.BeginStep("worker-1", StepKubeadmInstalled); err != nil { t.Fatal(err) }
	if got := mgr.Stage().Node("worker-1").Steps[StepKubeadmInstalled].Status; got != StepRunning {
		t.Fatalf("step status=%s, want Running", got)
	}
	if err := mgr.CompleteStep("worker-1", StepKubeadmInstalled, "installed"); err != nil { t.Fatal(err) }
	if got := mgr.Stage().Node("worker-1").Steps[StepKubeadmInstalled].Status; got != StepSucceeded {
		t.Fatalf("step status=%s, want Succeeded", got)
	}
	if err := mgr.ResetStep("worker-1", StepKubeadmInstalled, "version drift"); err != nil { t.Fatal(err) }
	n := mgr.Stage().Node("worker-1")
	if n.Steps[StepKubeadmInstalled].Status != StepPending || n.Steps[StepDrained].Status != StepPending {
		t.Fatal("reset must invalidate this step and all later steps")
	}
	persisted, _, err := store.Load("cluster-a", "1.34.13")
	if err != nil { t.Fatal(err) }
	if persisted.Node("worker-1").Steps[StepKubeadmInstalled].Status != StepPending {
		t.Fatal("manager update was not persisted")
	}
}

func TestManagerReconcileUncertainStep(t *testing.T) {
	store := NewStore(t.TempDir())
	st := NewStage("cluster-a", "1.33.13", "1.34.13", []NodeState{
		NewNodeState("cp-1", "first-control-plane", "10.0.0.11", "1.33.13", "1.34.13"),
	}, "test", "host", "")
	if err := store.Save(st); err != nil {
		t.Fatal(err)
	}
	mgr := NewManager(store, st)
	if err := mgr.FailStep("cp-1", StepKubeletInstalled, "remote execution outcome uncertain: SSH disconnected"); err != nil {
		t.Fatal(err)
	}
	if err := mgr.BeginStep("cp-1", StepKubeletRestarted); err != nil {
		t.Fatal(err)
	}
	if err := mgr.ReconcileStep("cp-1", StepKubeletInstalled, "verified apt/dpkg are idle and package versions/holds match"); err != nil {
		t.Fatalf("ReconcileStep: %v", err)
	}

	n := mgr.Stage().Node("cp-1")
	step := n.Steps[StepKubeletInstalled]
	if step.Status != StepPending || step.Error != "" || step.ReconciledAt == nil ||
		!strings.Contains(step.ReconciliationNote, "apt/dpkg are idle") {
		t.Fatalf("reconciliation metadata not recorded: %+v", step)
	}
	if n.Steps[StepKubeletRestarted].Status != StepPending {
		t.Fatal("reconciliation must reset later steps")
	}
	persisted, _, err := store.Load("cluster-a", "1.34.13")
	if err != nil {
		t.Fatal(err)
	}
	if persisted.Node("cp-1").Steps[StepKubeletInstalled].ReconciledAt == nil {
		t.Fatal("reconciliation was not persisted")
	}
}

func TestManagerReconcileRejectsOrdinaryFailure(t *testing.T) {
	store := NewStore(t.TempDir())
	st := NewStage("cluster-a", "1.33.13", "1.34.13", []NodeState{
		NewNodeState("cp-1", "first-control-plane", "10.0.0.11", "1.33.13", "1.34.13"),
	}, "test", "host", "")
	if err := store.Save(st); err != nil {
		t.Fatal(err)
	}
	mgr := NewManager(store, st)
	if err := mgr.FailStep("cp-1", StepKubeletInstalled, "APT returned exit 100"); err != nil {
		t.Fatal(err)
	}
	before := mgr.Stage().UpdatedAt
	if err := mgr.ReconcileStep("cp-1", StepKubeletInstalled, "checked"); err == nil {
		t.Fatal("ordinary failure must not be bypassed by reconcile")
	}
	if !mgr.Stage().UpdatedAt.Equal(before) {
		t.Fatal("rejected reconciliation must not mutate in-memory stage state")
	}
}

func TestManagerReconcileRequiresNote(t *testing.T) {
	store := NewStore(t.TempDir())
	st := NewStage("cluster-a", "1.33.13", "1.34.13", []NodeState{
		NewNodeState("cp-1", "first-control-plane", "10.0.0.11", "1.33.13", "1.34.13"),
	}, "test", "host", "")
	if err := store.Save(st); err != nil {
		t.Fatal(err)
	}
	mgr := NewManager(store, st)
	if err := mgr.BeginStep("cp-1", StepKubeadmInstalled); err != nil {
		t.Fatal(err)
	}
	if err := mgr.ReconcileStep("cp-1", StepKubeadmInstalled, " "); err == nil {
		t.Fatal("empty reconciliation note must be rejected")
	}
}

func TestManagerReconcileRejectsReadOnlyStep(t *testing.T) {
	store := NewStore(t.TempDir())
	st := NewStage("cluster-a", "1.33.13", "1.34.13", []NodeState{
		NewNodeState("cp-1", "first-control-plane", "10.0.0.11", "1.33.13", "1.34.13"),
	}, "test", "host", "")
	if err := store.Save(st); err != nil {
		t.Fatal(err)
	}
	mgr := NewManager(store, st)
	if err := mgr.BeginStep("cp-1", StepNodeReady); err != nil {
		t.Fatal(err)
	}
	if err := mgr.ReconcileStep("cp-1", StepNodeReady, "operator checked"); err == nil ||
		!strings.Contains(err.Error(), "read-only") {
		t.Fatalf("expected read-only reconciliation to be rejected, got %v", err)
	}
}

