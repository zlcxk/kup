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

func TestSnapshotDataDirsMapsConfiguredHostPath(t *testing.T) {
	pod := []byte(`{"spec":{"containers":[{"name":"etcd","command":["etcd"],"args":["--data-dir=/var/lib/etcd"],"volumeMounts":[{"name":"etcd-data","mountPath":"/var/lib/etcd"}]}],"volumes":[{"name":"etcd-data","hostPath":{"path":"/srv/k8s/etcd","type":"Directory"}}]}}`)
	containerDir, hostDir, err := snapshotDataDirs(pod)
	if err != nil {
		t.Fatal(err)
	}
	if containerDir != "/var/lib/etcd" || hostDir != "/srv/k8s/etcd" {
		t.Fatalf("snapshotDataDirs() = (%q, %q), want (/var/lib/etcd, /srv/k8s/etcd)", containerDir, hostDir)
	}
}

func TestSnapshotDataDirsMapsNestedDataDirectory(t *testing.T) {
	pod := []byte(`{"spec":{"containers":[{"name":"etcd","args":["--data-dir","/var/lib/etcd"],"volumeMounts":[{"name":"host-data","mountPath":"/var"}]}],"volumes":[{"name":"host-data","hostPath":{"path":"/srv"}}]}}`)
	containerDir, hostDir, err := snapshotDataDirs(pod)
	if err != nil {
		t.Fatal(err)
	}
	if containerDir != "/var/lib/etcd" || hostDir != "/srv/lib/etcd" {
		t.Fatalf("snapshotDataDirs() = (%q, %q), want (/var/lib/etcd, /srv/lib/etcd)", containerDir, hostDir)
	}
}

func TestSnapshotDataDirsRejectsReadOnlyOrNonHostPathMount(t *testing.T) {
	tests := []struct {
		name string
		pod  string
	}{
		{
			name: "read-only mount",
			pod: `{"spec":{"containers":[{"name":"etcd","args":["--data-dir=/var/lib/etcd"],"volumeMounts":[{"name":"data","mountPath":"/var/lib/etcd","readOnly":true}]}],"volumes":[{"name":"data","hostPath":{"path":"/var/lib/etcd"}}]}}`,
		},
		{
			name: "non-hostPath volume",
			pod: `{"spec":{"containers":[{"name":"etcd","args":["--data-dir=/var/lib/etcd"],"volumeMounts":[{"name":"data","mountPath":"/var/lib/etcd"}]}],"volumes":[{"name":"data","emptyDir":{}}]}}`,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if _, _, err := snapshotDataDirs([]byte(tt.pod)); err == nil {
				t.Fatal("expected snapshot data directory resolution to fail closed")
			}
		})
	}
}

func TestEtcdDataDir(t *testing.T) {
	if got := etcdDataDir(nil, []string{"--data-dir", "/data/etcd"}); got != "/data/etcd" {
		t.Fatalf("etcdDataDir() = %q, want /data/etcd", got)
	}
	if got := etcdDataDir(nil, nil); got != "/var/lib/etcd" {
		t.Fatalf("default etcdDataDir() = %q, want /var/lib/etcd", got)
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
