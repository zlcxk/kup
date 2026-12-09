// Package config loads and validates .env and inventory.yaml.
package config

import (
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"time"

	"k8s-upgrade/internal/version"
)

type Mode string

const (
	ModePreflight Mode = "preflight"
	ModeDryRun    Mode = "dry-run"
	ModeRun       Mode = "run"
)

type HoldMode string

const (
	HoldEnforce HoldMode = "enforce" // hold kubeadm/kubelet/kubectl after install
	HoldRestore HoldMode = "restore" // restore the hold state observed before the upgrade
)

type EtcdType string

const (
	EtcdStacked  EtcdType = "stacked"
	EtcdExternal EtcdType = "external"
)

type SnapshotMethod string

const (
	SnapshotAuto        SnapshotMethod = "auto"
	SnapshotHelperPod   SnapshotMethod = "helper-pod"
	SnapshotHostEtcdctl SnapshotMethod = "host-etcdctl"
)

// KubeconfigEndpointPolicy controls whether a multi-control-plane cluster may
// use a direct API endpoint on one control-plane node.
type KubeconfigEndpointPolicy string

const (
	// EndpointPolicyHARequired is the safe default: multi-control-plane
	// clusters must use a stable API load balancer or VIP.
	EndpointPolicyHARequired KubeconfigEndpointPolicy = "ha-required"
	// EndpointPolicyAllowDirectControlPlane explicitly permits a single API
	// endpoint on a control-plane node, with a visible non-HA warning.
	EndpointPolicyAllowDirectControlPlane KubeconfigEndpointPolicy = "allow-direct-control-plane"
)

type Config struct {
	Cluster  ClusterConfig
	SSH      SSHConfig
	Repo     RepoConfig
	Etcd     EtcdConfig
	Drain    DrainConfig
	Worker   WorkerConfig
	Cooldown CooldownConfig
	Exec     ExecConfig
	Paths    PathsConfig
}

type CooldownConfig struct {
	ControlPlane    time.Duration
	Worker          time.Duration
	RecoveryTimeout time.Duration
	CheckInterval   time.Duration
}

type ClusterConfig struct {
	Name            string
	ExpectedCurrent version.Version
	UpgradeVersions version.Chain
	Kubeconfig      string
	KubeContext     string
	KubeconfigEndpointPolicy KubeconfigEndpointPolicy
}

type SSHConfig struct {
	User           string
	Port           int
	PrivateKey     string
	KnownHostsFile string
	ConnectTimeout time.Duration
	CommandTimeout time.Duration
	Multiplex      bool
}

type RepoConfig struct {
	BaseURL                string
	KeyringPath            string
	SourceFilePath         string
	AllowedKeyFingerprints []string
	APTUpdateRetries       int
	APTCommandTimeout      time.Duration
	LockTimeoutSeconds     int
}

type EtcdConfig struct {
	Type                EtcdType
	EtcdctlBin          string
	HealthcheckRequired bool
	SnapshotRequired    bool
	SnapshotDir         string
	SnapshotMethod      SnapshotMethod
	RequireAllHealthy   bool
	SnapshotTimeout     time.Duration
	External            ExternalEtcdConfig
}

type ExternalEtcdConfig struct {
	Endpoints []string
	CAFile    string
	CertFile  string
	KeyFile   string
}

type DrainConfig struct {
	IgnoreDaemonSets   bool
	DeleteEmptyDirData bool
	Force              bool
	Timeout            time.Duration
	NodeReadyTimeout   time.Duration
}

type WorkerConfig struct {
	Parallelism    int
	InstallKubectl bool
}

type ExecConfig struct {
	Mode              Mode
	RequireApproval   bool
	HoldMode          HoldMode
	KubeadmSkipPhases []string
	// KubeadmUpgradeTimeout bounds a single kubeadm upgrade command.
	KubeadmUpgradeTimeout time.Duration
	CgroupV2FromMinor     int
	DiskMinFreeBytes      int64
	AllowPartialInventory bool
	DNSProbeImage         string
	HealthNamespaces      []string
	CiliumMinVersion      string
	ProbeTimeout          time.Duration
	LogMaxOutputBytes     int
}

type PathsConfig struct {
	StateDir string
	LogDir   string
}

// Runtime is the fully loaded and validated configuration.
type Runtime struct {
	Config    *Config
	Inventory *Inventory
	Nodes     []Node
	Warnings  []string
}

// StageStart returns the version a stage starts from: the expected current
// version for the first chain entry, otherwise the previous chain entry. This
// lets one .env drive the whole chain without editing EXPECTED_CURRENT_VERSION
// between stages.
func (c ClusterConfig) StageStart(target version.Version) (version.Version, error) {
	for i, v := range c.UpgradeVersions {
		if v.Equal(target) {
			if i == 0 {
				return c.ExpectedCurrent, nil
			}
			return c.UpgradeVersions[i-1], nil
		}
	}
	return version.Version{}, fmt.Errorf("target %s is not in UPGRADE_VERSIONS", target)
}

func (r *Runtime) FirstControlPlane() (Node, bool) {
	for _, n := range r.Nodes {
		if n.IsFirstControlPlane() {
			return n, true
		}
	}
	return Node{}, false
}

func (r *Runtime) ControlPlanes() []Node {
	var out []Node
	for _, n := range r.Nodes {
		if n.IsControlPlane() {
			out = append(out, n)
		}
	}
	return out
}

func (r *Runtime) Workers() []Node {
	var out []Node
	for _, n := range r.Nodes {
		if n.IsWorker() {
			out = append(out, n)
		}
	}
	return out
}

func (r *Runtime) NodeByName(name string) (Node, bool) {
	for _, n := range r.Nodes {
		if n.Name == name {
			return n, true
		}
	}
	return Node{}, false
}

// Load reads both configuration sources and validates them.
func Load(envPath, inventoryPath string) (*Runtime, error) {
	env, err := loadEnvFile(envPath)
	if err != nil {
		return nil, err
	}
	inv, err := LoadInventory(inventoryPath)
	if err != nil {
		return nil, err
	}
	return FromEnvMap(env, inv)
}

// FromEnvMap builds a Runtime from an already parsed environment map. It is
// used by tests and by Load.
func FromEnvMap(env map[string]string, inv *Inventory) (*Runtime, error) {
	cfg, warns, errs := parseConfig(env)
	rt := &Runtime{Config: cfg, Inventory: inv, Warnings: warns}
	if inv != nil {
		rt.Nodes = inv.ResolveNodes(cfg)
	}
	errs = append(errs, validateRuntime(rt, env)...)
	if len(errs) > 0 {
		msgs := make([]string, len(errs))
		for i, e := range errs {
			msgs[i] = e.Error()
		}
		return rt, fmt.Errorf("configuration is invalid:\n  - %s", strings.Join(msgs, "\n  - "))
	}
	return rt, nil
}

// ExpandHome expands a leading ~ using the current user's home directory.
func ExpandHome(p string) string {
	if p == "" || !strings.HasPrefix(p, "~") {
		return p
	}
	home, err := os.UserHomeDir()
	if err != nil || home == "" {
		return p
	}
	if p == "~" {
		return home
	}
	if strings.HasPrefix(p, "~/") || strings.HasPrefix(p, `~\`) {
		return filepath.Join(home, p[2:])
	}
	return p
}
