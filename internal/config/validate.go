package config

import (
	"fmt"
	"net"
	"os"
	"regexp"
	"strings"

	"k8s-upgrade/internal/version"
)

var allowedSkipPhases = map[string]bool{
	"addon/kube-proxy":      true,
	"addon/coredns":         true,
	"upload-config":         true,
	"upload-config/kubeadm": true,
	"upload-config/kubelet": true,
	"bootstrap-token":       true,
	"kubelet-config":        true,
	"preflight":             true,
	"etcd":                  true,
	"control-plane":         true,
}

var imageRefRe = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9._/:@-]*$`)

var fingerprintRe = regexp.MustCompile(`^([0-9A-Fa-f]{40}|([0-9A-Fa-f]{2}:){19}[0-9A-Fa-f]{2})$`)

func validateRuntime(rt *Runtime, env map[string]string) []error {
	cfg, inv := rt.Config, rt.Inventory
	var errs []error
	add := func(format string, args ...any) { errs = append(errs, fmt.Errorf(format, args...)) }
	warn := func(format string, args ...any) {
		rt.Warnings = append(rt.Warnings, fmt.Sprintf(format, args...))
	}

	// --- cluster / versions -------------------------------------------------
	if len(cfg.Cluster.UpgradeVersions) == 0 {
		add("UPGRADE_VERSIONS must contain at least one target version")
	} else if !cfg.Cluster.ExpectedCurrent.IsZero() {
		chain, err := version.NewChain(cfg.Cluster.ExpectedCurrent, cfg.Cluster.UpgradeVersions)
		if err != nil {
			add("UPGRADE_VERSIONS: %v", err)
		} else {
			cfg.Cluster.UpgradeVersions = chain
		}
	}

	switch cfg.Cluster.KubeconfigEndpointPolicy {
	case EndpointPolicyHARequired, EndpointPolicyAllowDirectControlPlane:
	default:
		add("KUBECONFIG_ENDPOINT_POLICY must be %q or %q (got %q)",
			EndpointPolicyHARequired, EndpointPolicyAllowDirectControlPlane, cfg.Cluster.KubeconfigEndpointPolicy)
	}

	// --- inventory ----------------------------------------------------------
	if inv == nil {
		add("inventory is not loaded")
	} else {
		if inv.Cluster.Name != cfg.Cluster.Name && inv.Cluster.Name != "" {
			add("cluster name mismatch: CLUSTER_NAME=%q but inventory cluster.name=%q", cfg.Cluster.Name, inv.Cluster.Name)
		}
		if len(inv.Cluster.ControlPlane) == 0 {
			add("inventory must contain at least one control plane node")
		}
		if len(inv.Cluster.ControlPlane) > 0 && inv.Cluster.ControlPlane[0].Role != string(RoleFirstControlPlane) {
			add("inventory: the first control plane node must be the first-control-plane")
		}
		if len(rt.Nodes) == 0 {
			add("inventory resolved to zero nodes")
		}
	}

	// --- SSH ----------------------------------------------------------------
	if cfg.SSH.User != "root" {
		add("SSH_USER must be root in v1 (got %q); sudo-based operation is not supported", cfg.SSH.User)
	}
	if cfg.SSH.Port < 1 || cfg.SSH.Port > 65535 {
		add("SSH_PORT must be between 1 and 65535")
	}
	if cfg.SSH.PrivateKey == "" {
		add("SSH_PRIVATE_KEY is required")
	} else if _, err := os.Stat(cfg.SSH.PrivateKey); err != nil {
		warn("SSH private key %s is not readable from this host: %v", cfg.SSH.PrivateKey, err)
	}
	if cfg.SSH.KnownHostsFile == "" {
		add("SSH_KNOWN_HOSTS is required (strict host key checking)")
	} else if _, err := os.Stat(cfg.SSH.KnownHostsFile); err != nil {
		warn("known_hosts file %s is not readable; SSH connections will fail until host keys are added", cfg.SSH.KnownHostsFile)
	}
	if cfg.SSH.ConnectTimeout <= 0 {
		add("SSH_CONNECT_TIMEOUT must be positive")
	}
	if cfg.SSH.CommandTimeout <= 0 {
		add("SSH_COMMAND_TIMEOUT must be positive")
	}

	// --- APT repository -----------------------------------------------------
	if cfg.Repo.BaseURL != "" {
		if !strings.HasPrefix(cfg.Repo.BaseURL, "https://") {
			add("K8S_REPO_BASE must use https:// (got %q)", cfg.Repo.BaseURL)
		}
		if strings.ContainsAny(cfg.Repo.BaseURL, " \t\r\n'\"`;$|&<>") {
			add("K8S_REPO_BASE contains characters that are not allowed in a repository URL")
		}
	}
	// These are paths on the remote nodes, so validate POSIX absoluteness
	// even when the operator host is Windows.
	if !strings.HasPrefix(cfg.Repo.KeyringPath, "/") {
		add("K8S_APT_KEYRING must be an absolute POSIX path (got %q)", cfg.Repo.KeyringPath)
	}
	if !strings.HasPrefix(cfg.Repo.SourceFilePath, "/") {
		add("K8S_APT_SOURCE must be an absolute POSIX path (got %q)", cfg.Repo.SourceFilePath)
	}
	for _, fp := range cfg.Repo.AllowedKeyFingerprints {
		if !fingerprintRe.MatchString(fp) {
			add("K8S_APT_KEY_FINGERPRINTS entry %q is not a valid GPG fingerprint", fp)
		}
	}
	if cfg.Repo.APTUpdateRetries < 0 {
		add("APT_UPDATE_RETRIES must be >= 0")
	}
	if cfg.Repo.LockTimeoutSeconds < 0 {
		add("APT_LOCK_TIMEOUT must be >= 0")
	}

	// --- etcd ---------------------------------------------------------------
	switch cfg.Etcd.Type {
	case EtcdStacked:
	case EtcdExternal:
		if len(cfg.Etcd.External.Endpoints) == 0 {
			add("EXTERNAL_ETCD_ENDPOINTS is required when ETCD_TYPE=external")
		}
		for _, ep := range cfg.Etcd.External.Endpoints {
			if !strings.HasPrefix(ep, "https://") && !strings.HasPrefix(ep, "http://") {
				add("external etcd endpoint %q must start with http:// or https://", ep)
			}
		}
		if cfg.Etcd.External.CAFile == "" || cfg.Etcd.External.CertFile == "" || cfg.Etcd.External.KeyFile == "" {
			add("external etcd requires EXTERNAL_ETCD_CA, EXTERNAL_ETCD_CERT and EXTERNAL_ETCD_KEY (paths on the operator host)")
		}
	default:
		add("ETCD_TYPE must be %q or %q (got %q)", EtcdStacked, EtcdExternal, cfg.Etcd.Type)
	}
	switch cfg.Etcd.SnapshotMethod {
	case SnapshotAuto, SnapshotHelperPod, SnapshotHostEtcdctl:
	default:
		add("ETCD_SNAPSHOT_METHOD must be auto, helper-pod or host-etcdctl")
	}
	if cfg.Etcd.SnapshotRequired && cfg.Etcd.SnapshotDir == "" {
		add("ETCD_SNAPSHOT_DIR is required when snapshots are enabled")
	}

	// --- drain / worker -----------------------------------------------------
	if cfg.Drain.Timeout <= 0 {
		add("DRAIN_TIMEOUT must be positive")
	}
	if cfg.Drain.NodeReadyTimeout <= 0 {
		add("NODE_READY_TIMEOUT must be positive")
	}
	if cfg.Cooldown.ControlPlane < 0 {
		add("CONTROL_PLANE_COOLDOWN must be >= 0")
	}
	if cfg.Cooldown.Worker < 0 {
		add("WORKER_COOLDOWN must be >= 0")
	}
	if cfg.Cooldown.RecoveryTimeout <= 0 {
		add("NODE_RECOVERY_TIMEOUT must be positive")
	}
	if cfg.Cooldown.CheckInterval <= 0 {
		add("NODE_RECOVERY_CHECK_INTERVAL must be positive")
	}
	if cfg.Cooldown.RecoveryTimeout < cfg.Cooldown.ControlPlane ||
		cfg.Cooldown.RecoveryTimeout < cfg.Cooldown.Worker {
		add("NODE_RECOVERY_TIMEOUT must be greater than or equal to both configured cooldown windows")
	}
	if cfg.Worker.Parallelism != 1 {
		add("WORKER_PARALLELISM must be 1 in v1 (parallel worker upgrades are not implemented)")
	}

	// --- execution ----------------------------------------------------------
	switch cfg.Exec.Mode {
	case ModePreflight, ModeDryRun, ModeRun:
	default:
		add("EXECUTION_MODE must be preflight, dry-run or run (got %q)", cfg.Exec.Mode)
	}
	switch cfg.Exec.HoldMode {
	case HoldEnforce, HoldRestore:
	default:
		add("K8S_HOLD_MODE must be enforce or restore (got %q)", cfg.Exec.HoldMode)
	}
	for _, p := range cfg.Exec.KubeadmSkipPhases {
		if !allowedSkipPhases[p] {
			add("KUBEADM_SKIP_PHASES entry %q is not allowed", p)
		}
	}
	if cfg.Exec.CgroupV2FromMinor < 1 || cfg.Exec.CgroupV2FromMinor > 99 {
		add("CGROUP_V2_FROM_MINOR must be between 1 and 99")
	}
	if cfg.Exec.DNSProbeImage != "" && !imageRefRe.MatchString(cfg.Exec.DNSProbeImage) {
		add("DNS_PROBE_IMAGE %q is not a valid image reference", cfg.Exec.DNSProbeImage)
	}
	if cfg.Exec.DiskMinFreeBytes < 0 {
		add("DISK_MIN_FREE_GB must be >= 0")
	}
	if cfg.Exec.ProbeTimeout <= 0 {
		add("PROBE_TIMEOUT must be positive")
	}
	if cfg.Paths.StateDir == "" {
		add("STATE_DIR is required")
	}
	if cfg.Paths.LogDir == "" {
		add("LOG_DIR is required")
	}

	_ = env
	return errs
}

// ValidateOnly performs configuration validation for the `config validate`
// command without reading any cluster state.
func ValidateOnly(rt *Runtime) []string {
	var out []string
	if rt == nil || rt.Config == nil {
		return []string{"configuration is not loaded"}
	}
	if _, err := version.NewChain(rt.Config.Cluster.ExpectedCurrent, rt.Config.Cluster.UpgradeVersions); err != nil {
		out = append(out, err.Error())
	}
	for _, n := range rt.Nodes {
		if net.ParseIP(n.Address) == nil && !hostnameRe.MatchString(n.Address) {
			out = append(out, fmt.Sprintf("node %s: invalid address %q", n.Name, n.Address))
		}
	}
	return out
}
