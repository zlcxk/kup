package config

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	"k8s-upgrade/internal/version"
)

func writeFile(t *testing.T, dir, name, content string) string {
	t.Helper()
	p := filepath.Join(dir, name)
	if err := os.WriteFile(p, []byte(content), 0o600); err != nil {
		t.Fatal(err)
	}
	return p
}

func baseInvYAML() string {
	return `cluster:
  name: rtd-k8s
  controlPlane:
    - name: cp-1
      address: 10.0.0.11
      role: first-control-plane
    - name: cp-2
      address: 10.0.0.12
      role: control-plane
  workers:
    - name: worker-1
      address: 10.0.0.21
`
}

func baseEnv() string {
	return `CLUSTER_NAME=rtd-k8s
EXPECTED_CURRENT_VERSION=1.33.13
UPGRADE_VERSIONS=1.34.13
K8S_REPO_BASE=https://mirror.example/kubernetes
SSH_PRIVATE_KEY=/tmp/does-not-exist
SSH_KNOWN_HOSTS=/tmp/does-not-exist
STATE_DIR=./state
LOG_DIR=./logs
`
}

func TestLoadValid(t *testing.T) {
	dir := t.TempDir()
	env := writeFile(t, dir, ".env", baseEnv())
	inv := writeFile(t, dir, "inventory.yaml", baseInvYAML())
	rt, err := Load(env, inv)
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	if rt.Config.Cluster.ExpectedCurrent.String() != "1.33.13" {
		t.Fatalf("unexpected version %s", rt.Config.Cluster.ExpectedCurrent)
	}
	if len(rt.Nodes) != 3 {
		t.Fatalf("expected 3 nodes, got %d", len(rt.Nodes))
	}
	if !rt.Nodes[0].IsFirstControlPlane() {
		t.Fatal("first node must be the first control plane")
	}
	if rt.Nodes[2].Role != RoleWorker {
		t.Fatalf("unexpected role %s", rt.Nodes[2].Role)
	}
}

func TestLoadMissingEnv(t *testing.T) {
	dir := t.TempDir()
	inv := writeFile(t, dir, "inventory.yaml", baseInvYAML())
	if _, err := Load(filepath.Join(dir, ".env"), inv); err == nil {
		t.Fatal("expected error for missing .env")
	}
}

func TestInvalidInventoryDuplicates(t *testing.T) {
	dir := t.TempDir()
	env := writeFile(t, dir, ".env", baseEnv())
	inv := writeFile(t, dir, "inventory.yaml", `cluster:
  name: rtd-k8s
  controlPlane:
    - name: cp-1
      address: 10.0.0.11
      role: first-control-plane
    - name: cp-1
      address: 10.0.0.12
      role: control-plane
  workers:
    - name: cp-1
      address: 10.0.0.11
`)
	_, err := Load(env, inv)
	if err == nil || !strings.Contains(err.Error(), "duplicate") {
		t.Fatalf("expected duplicate error, got %v", err)
	}
}

func TestFirstControlPlaneRoleRequired(t *testing.T) {
	dir := t.TempDir()
	env := writeFile(t, dir, ".env", baseEnv())
	inv := writeFile(t, dir, "inventory.yaml", `cluster:
  name: rtd-k8s
  controlPlane:
    - name: cp-1
      address: 10.0.0.11
      role: control-plane
`)
	_, err := Load(env, inv)
	if err == nil || !strings.Contains(err.Error(), "first") {
		t.Fatalf("expected first-control-plane error, got %v", err)
	}
}

func TestInvalidVersionChain(t *testing.T) {
	for _, chain := range []string{"1.35.0", "1.34.13,1.36.7", "1.34.13,1.34.14"} {
		dir := t.TempDir()
		env := writeFile(t, dir, ".env", strings.Replace(baseEnv(), "UPGRADE_VERSIONS=1.34.13", "UPGRADE_VERSIONS="+chain, 1))
		inv := writeFile(t, dir, "inventory.yaml", baseInvYAML())
		if _, err := Load(env, inv); err == nil {
			t.Errorf("chain %q should be rejected", chain)
		}
	}
}

func TestNonRootSSHRejected(t *testing.T) {
	dir := t.TempDir()
	env := writeFile(t, dir, ".env", baseEnv()+"SSH_USER=ubuntu\n")
	inv := writeFile(t, dir, "inventory.yaml", baseInvYAML())
	if _, err := Load(env, inv); err == nil || !strings.Contains(err.Error(), "root") {
		t.Fatalf("expected root-only error, got %v", err)
	}
}

func TestHTTPRepoRejected(t *testing.T) {
	dir := t.TempDir()
	env := writeFile(t, dir, ".env", strings.Replace(baseEnv(), "https://", "http://", 1))
	inv := writeFile(t, dir, "inventory.yaml", baseInvYAML())
	if _, err := Load(env, inv); err == nil {
		t.Fatal("http repository must be rejected")
	}
}

func TestInvalidSkipPhaseRejected(t *testing.T) {
	dir := t.TempDir()
	env := writeFile(t, dir, ".env", baseEnv()+"KUBEADM_SKIP_PHASES=addon/kube-proxy,--force\n")
	inv := writeFile(t, dir, "inventory.yaml", baseInvYAML())
	if _, err := Load(env, inv); err == nil {
		t.Fatal("unexpected skip phase must be rejected")
	}
}

func TestNodeOverrides(t *testing.T) {
	dir := t.TempDir()
	env := writeFile(t, dir, ".env", baseEnv())
	inv := writeFile(t, dir, "inventory.yaml", `cluster:
  name: rtd-k8s
  controlPlane:
    - name: cp-1
      address: 10.0.0.11
      role: first-control-plane
      ssh:
        port: 2200
        privateKey: /tmp/key-cp1
      drain:
        deleteEmptyDirData: true
        timeout: 2m
`)
	rt, err := Load(env, inv)
	if err != nil {
		t.Fatal(err)
	}
	n := rt.Nodes[0]
	if n.SSHPort != 2200 || n.SSHKey != "/tmp/key-cp1" {
		t.Fatalf("SSH overrides not applied: %+v", n)
	}
	if !n.DrainDeleteEmptyDirData || n.DrainTimeout.Minutes() != 2 {
		t.Fatalf("drain overrides not applied: %+v", n)
	}
}

func TestStageStart(t *testing.T) {
	dir := t.TempDir()
	env := writeFile(t, dir, ".env", strings.Replace(baseEnv(), "UPGRADE_VERSIONS=1.34.13", "UPGRADE_VERSIONS=1.34.13,1.35.11,1.36.7", 1))
	inv := writeFile(t, dir, "inventory.yaml", baseInvYAML())
	rt, err := Load(env, inv)
	if err != nil {
		t.Fatal(err)
	}
	cases := map[string]string{
		"1.34.13": "1.33.13",
		"1.35.11": "1.34.13",
		"1.36.7":  "1.35.11",
	}
	for target, want := range cases {
		got, err := rt.Config.Cluster.StageStart(version.MustParse(target))
		if err != nil {
			t.Fatalf("StageStart(%s): %v", target, err)
		}
		if got.String() != want {
			t.Errorf("StageStart(%s) = %s, want %s", target, got, want)
		}
	}
	if _, err := rt.Config.Cluster.StageStart(version.MustParse("1.40.0")); err == nil {
		t.Error("unknown target must fail")
	}
}

func TestClusterNameMismatch(t *testing.T) {
	dir := t.TempDir()
	env := writeFile(t, dir, ".env", strings.Replace(baseEnv(), "CLUSTER_NAME=rtd-k8s", "CLUSTER_NAME=other", 1))
	inv := writeFile(t, dir, "inventory.yaml", baseInvYAML())
	if _, err := Load(env, inv); err == nil {
		t.Fatal("cluster name mismatch must be rejected")
	}
}


func TestKubeconfigEndpointPolicyDefaultsAndOverride(t *testing.T) {
	dir := t.TempDir()
	inv := writeFile(t, dir, "inventory.yaml", baseInvYAML())

	defaultEnv := writeFile(t, dir, ".env-default", baseEnv())
	rt, err := Load(defaultEnv, inv)
	if err != nil {
		t.Fatalf("Load default endpoint policy: %v", err)
	}
	if got := rt.Config.Cluster.KubeconfigEndpointPolicy; got != EndpointPolicyHARequired {
		t.Fatalf("default endpoint policy=%q, want %q", got, EndpointPolicyHARequired)
	}

	overrideEnv := writeFile(t, dir, ".env-override", baseEnv()+"KUBECONFIG_ENDPOINT_POLICY=allow-direct-control-plane\n")
	rt, err = Load(overrideEnv, inv)
	if err != nil {
		t.Fatalf("Load explicit degraded endpoint policy: %v", err)
	}
	if got := rt.Config.Cluster.KubeconfigEndpointPolicy; got != EndpointPolicyAllowDirectControlPlane {
		t.Fatalf("override endpoint policy=%q, want %q", got, EndpointPolicyAllowDirectControlPlane)
	}
}

func TestInvalidKubeconfigEndpointPolicyRejected(t *testing.T) {
	dir := t.TempDir()
	env := writeFile(t, dir, ".env", baseEnv()+"KUBECONFIG_ENDPOINT_POLICY=force\n")
	inv := writeFile(t, dir, "inventory.yaml", baseInvYAML())
	if _, err := Load(env, inv); err == nil || !strings.Contains(err.Error(), "KUBECONFIG_ENDPOINT_POLICY") {
		t.Fatalf("invalid endpoint policy must be rejected, got %v", err)
	}
}

func TestCooldownDefaultsAndOverrides(t *testing.T) {
	dir := t.TempDir()
	inv := writeFile(t, dir, "inventory.yaml", baseInvYAML())
	env := writeFile(t, dir, ".env", baseEnv())
	rt, err := Load(env, inv)
	if err != nil {
		t.Fatalf("Load defaults: %v", err)
	}
	if rt.Config.Cooldown.ControlPlane.String() != "2m0s" ||
		rt.Config.Cooldown.Worker.String() != "5m0s" ||
		rt.Config.Cooldown.RecoveryTimeout.String() != "20m0s" ||
		rt.Config.Cooldown.CheckInterval.String() != "15s" {
		t.Fatalf("unexpected cooldown defaults: %+v", rt.Config.Cooldown)
	}

	env = writeFile(t, dir, ".env-override", baseEnv()+`CONTROL_PLANE_COOLDOWN=45s
WORKER_COOLDOWN=4m
NODE_RECOVERY_TIMEOUT=10m
NODE_RECOVERY_CHECK_INTERVAL=10s
`)
	rt, err = Load(env, inv)
	if err != nil {
		t.Fatalf("Load overrides: %v", err)
	}
	if rt.Config.Cooldown.ControlPlane.String() != "45s" ||
		rt.Config.Cooldown.Worker.String() != "4m0s" ||
		rt.Config.Cooldown.RecoveryTimeout.String() != "10m0s" ||
		rt.Config.Cooldown.CheckInterval.String() != "10s" {
		t.Fatalf("unexpected cooldown overrides: %+v", rt.Config.Cooldown)
	}
}

func TestCooldownPolicyValidation(t *testing.T) {
	dir := t.TempDir()
	inv := writeFile(t, dir, "inventory.yaml", baseInvYAML())
	env := writeFile(t, dir, ".env", baseEnv()+`WORKER_COOLDOWN=30m
NODE_RECOVERY_TIMEOUT=20m
`)
	if _, err := Load(env, inv); err == nil || !strings.Contains(err.Error(), "NODE_RECOVERY_TIMEOUT") {
		t.Fatalf("recovery timeout shorter than cooldown must be rejected, got %v", err)
	}
}
