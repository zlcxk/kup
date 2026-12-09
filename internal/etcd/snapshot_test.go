package etcd

import (
	"context"
	"os"
	"strings"
	"testing"

	"k8s-upgrade/internal/executor"
	"k8s-upgrade/internal/fake"
)

func TestValidateSnapshotStatus(t *testing.T) {
	tests := []struct {
		name    string
		output  string
		wantErr bool
	}{
		{
			name: "valid JSON status",
			output: `{"hash":12345,"revision":42,"totalKey":100,"totalSize":2048}`,
		},
		{
			name: "deprecated etcdctl notice before JSON",
			output: "Deprecated: Use etcdutl snapshot status instead.\n"+`{"hash":12345,"revision":42,"totalKey":100,"totalSize":2048}`,
		},
		{name: "empty output", output: "", wantErr: true},
		{name: "malformed JSON", output: `{"hash":123`, wantErr: true},
		{name: "missing hash", output: `{"revision":42,"totalKey":100,"totalSize":2048}`, wantErr: true},
		{name: "missing revision", output: `{"hash":12345,"totalKey":100,"totalSize":2048}`, wantErr: true},
		{name: "zero revision", output: `{"hash":12345,"revision":0,"totalKey":100,"totalSize":2048}`, wantErr: true},
		{name: "zero size", output: `{"hash":12345,"revision":42,"totalKey":100,"totalSize":0}`, wantErr: true},
		{name: "malformed hash", output: `{"hash":"not-a-number","revision":42,"totalKey":100,"totalSize":2048}`, wantErr: true},
		{name: "table output rejected", output: "+---------+----------+\\n| HASH | REVISION |\\n", wantErr: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := validateSnapshotStatus(tt.output)
			if (err != nil) != tt.wantErr {
				t.Fatalf("validateSnapshotStatus() error = %v, wantErr %t", err, tt.wantErr)
			}
		})
	}
}

func TestSnapshotUsesHostEtcdToolsAndRemovesRemoteTemporaryFile(t *testing.T) {
	host := fake.NewHost("cp-1", "10.0.0.11", "first-control-plane", "1.33.13")
	host.EtcdMember = true
	host.EtcdHealthy = true
	env := fake.NewEnv(host)
	execs := map[string]executor.Executor{
		host.Name: env.Executor(host.Name),
	}
	checker := NewStacked(env.Cluster(), execs, []string{host.Name}, false, "", 0, nil)

	got, err := checker.Snapshot(context.Background(), t.TempDir(), "1.32 -> 1.33.13")
	if err != nil {
		t.Fatalf("Snapshot() error = %v", err)
	}
	if !got.Verified || got.Size <= 0 || got.SHA256 == "" {
		t.Fatalf("snapshot metadata is incomplete: %+v", got)
	}
	if !strings.Contains(got.Tool, "etcdctl 3.5.16") {
		t.Fatalf("snapshot tool metadata = %q", got.Tool)
	}
	if _, err := os.Stat(got.Path); err != nil {
		t.Fatalf("local snapshot was not retained: %v", err)
	}
	for path := range host.Files {
		if strings.HasPrefix(path, "/var/tmp/kup-etcd-snapshot-") {
			t.Fatalf("remote temporary snapshot was not removed: %s", path)
		}
	}
}

func TestSnapshotBlocksWhenHostEtcdctlProbeFails(t *testing.T) {
	host := fake.NewHost("cp-1", "10.0.0.11", "first-control-plane", "1.33.13")
	host.EtcdMember = true
	host.EtcdHealthy = true
	env := fake.NewEnv(host)
	host.FailOps[executor.OpEtcdctl] = "host etcdctl version probe failed"
	checker := NewStacked(env.Cluster(), map[string]executor.Executor{host.Name: env.Executor(host.Name)}, []string{host.Name}, false, "", 0, nil)

	if _, err := checker.Snapshot(context.Background(), t.TempDir(), "test"); err == nil {
		t.Fatal("expected host etcdctl probe failure to block snapshot")
	}
	for path := range host.Files {
		if strings.HasPrefix(path, "/var/tmp/kup-etcd-snapshot-") {
			t.Fatalf("snapshot should not have started after tool probe failure: %s", path)
		}
	}
}

func TestSnapshotFallsBackToEtcdctlStatusOnEtcd35(t *testing.T) {
	host := fake.NewHost("cp-1", "10.0.0.11", "first-control-plane", "1.33.13")
	host.EtcdMember = true
	host.EtcdHealthy = true
	host.EtcdutlAvailable = false
	env := fake.NewEnv(host)
	checker := NewStacked(env.Cluster(), map[string]executor.Executor{host.Name: env.Executor(host.Name)}, []string{host.Name}, false, "", 0, nil)

	got, err := checker.Snapshot(context.Background(), t.TempDir(), "fallback")
	if err != nil {
		t.Fatalf("Snapshot() with etcdctl 3.5 status fallback failed: %v", err)
	}
	if !strings.Contains(got.Tool, "snapshot status fallback") {
		t.Fatalf("expected etcdctl snapshot status fallback, got tool metadata %q", got.Tool)
	}
}

func TestSnapshotRejectsIncompatibleHostEtcdctlVersion(t *testing.T) {
	host := fake.NewHost("cp-1", "10.0.0.11", "first-control-plane", "1.33.13")
	host.EtcdMember = true
	host.EtcdHealthy = true
	host.EtcdctlVersion = "3.6.1"
	env := fake.NewEnv(host)
	checker := NewStacked(env.Cluster(), map[string]executor.Executor{host.Name: env.Executor(host.Name)}, []string{host.Name}, false, "", 0, nil)

	if _, err := checker.Snapshot(context.Background(), t.TempDir(), "version-mismatch"); err == nil {
		t.Fatal("expected host etcdctl/server version mismatch to block snapshot")
	}
	for path := range host.Files {
		if strings.HasPrefix(path, "/var/tmp/kup-etcd-snapshot-") {
			t.Fatalf("snapshot should not have started with an incompatible etcdctl version: %s", path)
		}
	}
}

func TestSameEtcdMinor(t *testing.T) {
	if !sameEtcdMinor("3.5.16", "v3.5.16") {
		t.Fatal("matching etcd minor versions should be accepted")
	}
	if sameEtcdMinor("3.6.0", "3.5.16") {
		t.Fatal("different etcd minor versions must be rejected")
	}
	if sameEtcdMinor("", "3.5.16") {
		t.Fatal("unknown versions must be rejected")
	}
}

func TestSnapshotRejectsRemovedHelperPodMethod(t *testing.T) {
	host := fake.NewHost("cp-1", "10.0.0.11", "first-control-plane", "1.33.13")
	env := fake.NewEnv(host)
	checker := NewStacked(env.Cluster(), map[string]executor.Executor{host.Name: env.Executor(host.Name)}, []string{host.Name}, false, "helper-pod", 0, nil)

	_, err := checker.Snapshot(context.Background(), t.TempDir(), "legacy")
	if err == nil || !strings.Contains(err.Error(), "no longer supported") {
		t.Fatalf("helper-pod method should fail with a migration hint, got %v", err)
	}
}
