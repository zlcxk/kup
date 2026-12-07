package etcd

import "testing"

func TestValidateSnapshotStatus(t *testing.T) {
	tests := []struct {
		name    string
		output  string
		wantErr bool
	}{
		{
			name: "valid snapshot",
			output: "Hash: 0123456789abcdef\nRevision: 42\nTotal Keys: 100\nTotal Size: 1.2 MB\n",
		},
		{name: "empty output", output: "", wantErr: true},
		{name: "missing hash", output: "Revision: 42\nTotal Keys: 100\n", wantErr: true},
		{name: "missing revision", output: "Hash: 0123456789abcdef\nTotal Keys: 100\n", wantErr: true},
		{name: "zero revision", output: "Hash: 0123456789abcdef\nRevision: 0\n", wantErr: true},
		{name: "malformed hash", output: "Hash: not-a-hash\nRevision: 42\n", wantErr: true},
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
