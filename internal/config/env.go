package config

import (
	"fmt"
	"strconv"
	"strings"
	"time"

	"github.com/joho/godotenv"
	"k8s-upgrade/internal/version"
)

func loadEnvFile(path string) (map[string]string, error) {
	env, err := godotenv.Read(path)
	if err != nil {
		return nil, fmt.Errorf("read env file %s: %w", path, err)
	}
	return env, nil
}

type loader struct {
	env   map[string]string
	errs  []error
	warns []string
}

func (l *loader) required(key string) string {
	v := strings.TrimSpace(l.env[key])
	if v == "" {
		l.errs = append(l.errs, fmt.Errorf("%s is required", key))
	}
	return v
}

func (l *loader) str(key, def string) string {
	if v, ok := l.env[key]; ok && strings.TrimSpace(v) != "" {
		return strings.TrimSpace(v)
	}
	return def
}

func (l *loader) int(key string, def int) int {
	v, ok := l.env[key]
	if !ok || strings.TrimSpace(v) == "" {
		return def
	}
	n, err := strconv.Atoi(strings.TrimSpace(v))
	if err != nil {
		l.errs = append(l.errs, fmt.Errorf("%s must be an integer: %v", key, err))
		return def
	}
	return n
}

func (l *loader) bool(key string, def bool) bool {
	v, ok := l.env[key]
	if !ok || strings.TrimSpace(v) == "" {
		return def
	}
	b, err := parseBool(v)
	if err != nil {
		l.errs = append(l.errs, fmt.Errorf("%s must be true or false", key))
		return def
	}
	return b
}

func parseBool(s string) (bool, error) {
	switch strings.ToLower(strings.TrimSpace(s)) {
	case "true", "1", "yes", "y", "on":
		return true, nil
	case "false", "0", "no", "n", "off":
		return false, nil
	}
	return false, fmt.Errorf("invalid boolean %q", s)
}

// dur accepts Go duration syntax ("30m", "10s") and bare seconds ("300").
func (l *loader) dur(key string, def time.Duration) time.Duration {
	v, ok := l.env[key]
	if !ok || strings.TrimSpace(v) == "" {
		return def
	}
	v = strings.TrimSpace(v)
	d, err := time.ParseDuration(v)
	if err != nil {
		if n, nerr := strconv.Atoi(v); nerr == nil && n >= 0 {
			return time.Duration(n) * time.Second
		}
		l.errs = append(l.errs, fmt.Errorf("%s must be a duration (e.g. 30m): %v", key, err))
		return def
	}
	return d
}

func (l *loader) list(key string) []string {
	v := strings.TrimSpace(l.env[key])
	if v == "" {
		return nil
	}
	var out []string
	for _, p := range strings.Split(v, ",") {
		if p = strings.TrimSpace(p); p != "" {
			out = append(out, p)
		}
	}
	return out
}

func (l *loader) version(key string) version.Version {
	s := l.required(key)
	if s == "" {
		return version.Version{}
	}
	v, err := version.Parse(s)
	if err != nil {
		l.errs = append(l.errs, err)
		return version.Version{}
	}
	return v
}

func parseConfig(env map[string]string) (*Config, []string, []error) {
	l := &loader{env: env}
	cfg := &Config{}

	cfg.Cluster.Name = l.required("CLUSTER_NAME")
	cfg.Cluster.ExpectedCurrent = l.version("EXPECTED_CURRENT_VERSION")
	for i, s := range l.list("UPGRADE_VERSIONS") {
		v, err := version.Parse(s)
		if err != nil {
			l.errs = append(l.errs, fmt.Errorf("UPGRADE_VERSIONS[%d]: %v", i, err))
			continue
		}
		cfg.Cluster.UpgradeVersions = append(cfg.Cluster.UpgradeVersions, v)
	}
	cfg.Cluster.Kubeconfig = ExpandHome(l.str("KUBECONFIG", "~/.kube/config"))
	cfg.Cluster.KubeContext = l.str("KUBE_CONTEXT", "")
	cfg.Cluster.KubeconfigEndpointPolicy = KubeconfigEndpointPolicy(
		l.str("KUBECONFIG_ENDPOINT_POLICY", string(EndpointPolicyHARequired)))

	cfg.SSH.User = l.str("SSH_USER", "root")
	cfg.SSH.Port = l.int("SSH_PORT", 22)
	cfg.SSH.PrivateKey = ExpandHome(l.str("SSH_PRIVATE_KEY", "~/.ssh/id_ed25519"))
	cfg.SSH.KnownHostsFile = ExpandHome(l.str("SSH_KNOWN_HOSTS", "~/.ssh/known_hosts"))
	cfg.SSH.ConnectTimeout = l.dur("SSH_CONNECT_TIMEOUT", 10*time.Second)
	cfg.SSH.CommandTimeout = l.dur("SSH_COMMAND_TIMEOUT", 30*time.Minute)
	cfg.SSH.Multiplex = l.bool("SSH_MULTIPLEX", false)

	cfg.Repo.BaseURL = l.required("K8S_REPO_BASE")
	cfg.Repo.KeyringPath = l.str("K8S_APT_KEYRING", "/etc/apt/keyrings/kubernetes-apt-keyring.gpg")
	cfg.Repo.SourceFilePath = l.str("K8S_APT_SOURCE", "/etc/apt/sources.list.d/kubernetes.list")
	cfg.Repo.AllowedKeyFingerprints = l.list("K8S_APT_KEY_FINGERPRINTS")
	cfg.Repo.APTUpdateRetries = l.int("APT_UPDATE_RETRIES", 3)
	cfg.Repo.APTCommandTimeout = l.dur("APT_COMMAND_TIMEOUT", 20*time.Minute)
	cfg.Repo.LockTimeoutSeconds = l.int("APT_LOCK_TIMEOUT", 300)

	cfg.Etcd.Type = EtcdType(l.str("ETCD_TYPE", "stacked"))
	cfg.Etcd.EtcdctlBin = l.str("ETCDCTL_BIN", "etcdctl")
	cfg.Etcd.HealthcheckRequired = l.bool("ETCD_HEALTHCHECK_REQUIRED", true)
	cfg.Etcd.SnapshotRequired = l.bool("ETCD_SNAPSHOT_REQUIRED", true)
	cfg.Etcd.SnapshotDir = ExpandHome(l.str("ETCD_SNAPSHOT_DIR", "./backups/etcd"))
	cfg.Etcd.SnapshotMethod = SnapshotMethod(l.str("ETCD_SNAPSHOT_METHOD", "auto"))
	cfg.Etcd.RequireAllHealthy = l.bool("ETCD_REQUIRE_ALL_HEALTHY", true)
	cfg.Etcd.SnapshotTimeout = l.dur("ETCD_SNAPSHOT_TIMEOUT", 10*time.Minute)
	cfg.Etcd.External.Endpoints = l.list("EXTERNAL_ETCD_ENDPOINTS")
	cfg.Etcd.External.CAFile = ExpandHome(l.str("EXTERNAL_ETCD_CA", ""))
	cfg.Etcd.External.CertFile = ExpandHome(l.str("EXTERNAL_ETCD_CERT", ""))
	cfg.Etcd.External.KeyFile = ExpandHome(l.str("EXTERNAL_ETCD_KEY", ""))

	cfg.Drain.IgnoreDaemonSets = l.bool("DRAIN_IGNORE_DAEMONSETS", true)
	cfg.Drain.DeleteEmptyDirData = l.bool("DRAIN_DELETE_EMPTYDIR_DATA", false)
	cfg.Drain.Force = l.bool("DRAIN_FORCE", false)
	cfg.Drain.Timeout = l.dur("DRAIN_TIMEOUT", 10*time.Minute)
	cfg.Drain.NodeReadyTimeout = l.dur("NODE_READY_TIMEOUT", 5*time.Minute)

	cfg.Worker.Parallelism = l.int("WORKER_PARALLELISM", 1)
	cfg.Worker.InstallKubectl = l.bool("INSTALL_KUBECTL_ON_WORKERS", true)

	cfg.Cooldown.ControlPlane = l.dur("CONTROL_PLANE_COOLDOWN", 2*time.Minute)
	cfg.Cooldown.Worker = l.dur("WORKER_COOLDOWN", 5*time.Minute)
	cfg.Cooldown.RecoveryTimeout = l.dur("NODE_RECOVERY_TIMEOUT", 20*time.Minute)
	cfg.Cooldown.CheckInterval = l.dur("NODE_RECOVERY_CHECK_INTERVAL", 15*time.Second)

	cfg.Exec.Mode = Mode(l.str("EXECUTION_MODE", "preflight"))
	cfg.Exec.RequireApproval = l.bool("REQUIRE_STAGE_APPROVAL", true)
	cfg.Exec.HoldMode = HoldMode(l.str("K8S_HOLD_MODE", "enforce"))
	cfg.Exec.KubeadmSkipPhases = l.list("KUBEADM_SKIP_PHASES")
	cfg.Exec.KubeadmUpgradeTimeout = l.dur("KUBEADM_UPGRADE_TIMEOUT", 30*time.Minute)
	cfg.Exec.CgroupV2FromMinor = l.int("CGROUP_V2_FROM_MINOR", 37)
	cfg.Exec.DiskMinFreeBytes = int64(l.int("DISK_MIN_FREE_GB", 10)) * 1024 * 1024 * 1024
	cfg.Exec.AllowPartialInventory = l.bool("ALLOW_PARTIAL_INVENTORY", false)
	cfg.Exec.DNSProbeImage = l.str("DNS_PROBE_IMAGE", "")
	cfg.Exec.HealthNamespaces = l.list("HEALTH_NAMESPACES")
	if len(cfg.Exec.HealthNamespaces) == 0 {
		cfg.Exec.HealthNamespaces = []string{"monitoring", "logging", "skywalking"}
	}
	cfg.Exec.CiliumMinVersion = l.str("CILIUM_MIN_VERSION", "")
	cfg.Exec.ProbeTimeout = l.dur("PROBE_TIMEOUT", 30*time.Second)
	cfg.Exec.LogMaxOutputBytes = l.int("LOG_MAX_OUTPUT_BYTES", 64*1024)

	cfg.Paths.StateDir = ExpandHome(l.str("STATE_DIR", "./state"))
	cfg.Paths.LogDir = ExpandHome(l.str("LOG_DIR", "./logs"))

	return cfg, l.warns, l.errs
}
