package config

import (
	"fmt"
	"os"
	"regexp"
	"strings"
	"time"

	"gopkg.in/yaml.v3"
)

// Role is a node role in the inventory.
type Role string

const (
	RoleFirstControlPlane Role = "first-control-plane"
	RoleControlPlane      Role = "control-plane"
	RoleWorker            Role = "worker"
)

// Inventory mirrors configs/inventory.yaml.
type Inventory struct {
	Cluster struct {
		Name         string          `yaml:"name"`
		ControlPlane []InventoryNode `yaml:"controlPlane"`
		Workers      []InventoryNode `yaml:"workers"`
	} `yaml:"cluster"`
}

// InventoryNode is a single raw inventory entry.
type InventoryNode struct {
	Name    string     `yaml:"name"`
	Address string     `yaml:"address"`
	Role    string     `yaml:"role"`
	SSH     *NodeSSH   `yaml:"ssh"`
	Drain   *NodeDrain `yaml:"drain"`
}

type NodeSSH struct {
	User       string `yaml:"user"`
	Port       int    `yaml:"port"`
	PrivateKey string `yaml:"privateKey"`
	KnownHosts string `yaml:"knownHosts"`
}

type NodeDrain struct {
	IgnoreDaemonSets   *bool  `yaml:"ignoreDaemonSets"`
	DeleteEmptyDirData *bool  `yaml:"deleteEmptyDirData"`
	Force              *bool  `yaml:"force"`
	Timeout            string `yaml:"timeout"`
}

// Node is a fully resolved node, with global SSH/drain settings applied.
type Node struct {
	Name    string
	Address string
	Role    Role

	SSHUser       string
	SSHPort       int
	SSHKey        string
	SSHKnownHosts string

	DrainIgnoreDaemonSets   bool
	DrainDeleteEmptyDirData bool
	DrainForce              bool
	DrainTimeout            time.Duration
}

func (n Node) IsControlPlane() bool {
	return n.Role == RoleControlPlane || n.Role == RoleFirstControlPlane
}

func (n Node) IsFirstControlPlane() bool { return n.Role == RoleFirstControlPlane }

func (n Node) IsWorker() bool { return n.Role == RoleWorker }

// LoadInventory reads and structurally validates an inventory file.
func LoadInventory(path string) (*Inventory, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("read inventory %s: %w", path, err)
	}
	var inv Inventory
	if err := yaml.Unmarshal(data, &inv); err != nil {
		return nil, fmt.Errorf("parse inventory %s: %w", path, err)
	}
	if err := validateInventory(&inv); err != nil {
		return nil, err
	}
	return &inv, nil
}

var (
	dns1123Re  = regexp.MustCompile(`^[a-z0-9]([-a-z0-9]*[a-z0-9])?(\.[a-z0-9]([-a-z0-9]*[a-z0-9])?)*$`)
	hostnameRe = regexp.MustCompile(`^[a-zA-Z0-9]([a-zA-Z0-9._-]*[a-zA-Z0-9])?$`)
)

func validateInventory(inv *Inventory) error {
	var errs []string
	add := func(format string, args ...any) { errs = append(errs, fmt.Sprintf(format, args...)) }

	if strings.TrimSpace(inv.Cluster.Name) == "" {
		add("cluster.name is required")
	}
	if len(inv.Cluster.ControlPlane) == 0 {
		add("at least one control plane node is required")
	}

	names := map[string]string{}
	addrs := map[string]string{}

	checkNode := func(n InventoryNode, index int, cp bool) {
		where := fmt.Sprintf("node[%d] %q", index, n.Name)
		if strings.TrimSpace(n.Name) == "" {
			add("%s: name is required", where)
		} else {
			if len(n.Name) > 253 || !dns1123Re.MatchString(n.Name) {
				add("%s: name %q is not a valid DNS-1123 subdomain and may not match the Kubernetes Node name", where, n.Name)
			}
			if prev, ok := names[n.Name]; ok {
				add("%s: duplicate node name (already used by %s)", where, prev)
			}
			names[n.Name] = where
		}
		if strings.TrimSpace(n.Address) == "" {
			add("%s: address is required", where)
		} else {
			if !validAddress(n.Address) {
				add("%s: address %q is not a valid IP or hostname", where, n.Address)
			}
			if prev, ok := addrs[n.Address]; ok {
				add("%s: duplicate address %s (already used by %s)", where, n.Address, prev)
			}
			addrs[n.Address] = where
		}
		if n.SSH != nil {
			if n.SSH.Port != 0 && (n.SSH.Port < 1 || n.SSH.Port > 65535) {
				add("%s: ssh.port must be between 1 and 65535", where)
			}
			if n.SSH.User != "" && n.SSH.User != "root" {
				add("%s: ssh.user %q is not supported in v1 (root only)", where, n.SSH.User)
			}
		}
		if n.Drain != nil && n.Drain.Timeout != "" {
			if _, err := time.ParseDuration(n.Drain.Timeout); err != nil {
				add("%s: invalid drain.timeout %q", where, n.Drain.Timeout)
			}
		}
		if cp {
			switch n.Role {
			case string(RoleFirstControlPlane):
				if index != 0 {
					add("%s: only the first control plane entry may use role %q", where, RoleFirstControlPlane)
				}
			case string(RoleControlPlane):
			case "":
				add("%s: control plane nodes must declare role %q", where, RoleControlPlane)
			default:
				add("%s: unknown role %q for a control plane node", where, n.Role)
			}
		} else {
			if n.Role != "" && n.Role != string(RoleWorker) {
				add("%s: worker nodes may only use role %q (got %q)", where, RoleWorker, n.Role)
			}
		}
	}

	for i, n := range inv.Cluster.ControlPlane {
		checkNode(n, i, true)
	}
	for i, n := range inv.Cluster.Workers {
		checkNode(n, i+len(inv.Cluster.ControlPlane), false)
	}

	if len(inv.Cluster.ControlPlane) > 0 && inv.Cluster.ControlPlane[0].Role != string(RoleFirstControlPlane) {
		add("the first control plane entry must have role %q", RoleFirstControlPlane)
	}
	if len(errs) > 0 {
		return fmt.Errorf("invalid inventory:\n  - %s", strings.Join(errs, "\n  - "))
	}
	return nil
}

func validAddress(s string) bool {
	if s == "" {
		return false
	}
	// net.ParseIP is used by the caller-facing validation; hostnames are allowed
	// because addresses may be DNS names resolvable from the operator host.
	return hostnameRe.MatchString(s)
}

// ResolveNodes applies global settings and per-node overrides.
func (inv *Inventory) ResolveNodes(cfg *Config) []Node {
	var out []Node
	resolve := func(n InventoryNode, role Role) Node {
		node := Node{
			Name:                    n.Name,
			Address:                 n.Address,
			Role:                    role,
			SSHUser:                 cfg.SSH.User,
			SSHPort:                 cfg.SSH.Port,
			SSHKey:                  cfg.SSH.PrivateKey,
			SSHKnownHosts:           cfg.SSH.KnownHostsFile,
			DrainIgnoreDaemonSets:   cfg.Drain.IgnoreDaemonSets,
			DrainDeleteEmptyDirData: cfg.Drain.DeleteEmptyDirData,
			DrainForce:              cfg.Drain.Force,
			DrainTimeout:            cfg.Drain.Timeout,
		}
		if n.SSH != nil {
			if n.SSH.User != "" {
				node.SSHUser = n.SSH.User
			}
			if n.SSH.Port != 0 {
				node.SSHPort = n.SSH.Port
			}
			if n.SSH.PrivateKey != "" {
				node.SSHKey = ExpandHome(n.SSH.PrivateKey)
			}
			if n.SSH.KnownHosts != "" {
				node.SSHKnownHosts = ExpandHome(n.SSH.KnownHosts)
			}
		}
		if n.Drain != nil {
			if n.Drain.IgnoreDaemonSets != nil {
				node.DrainIgnoreDaemonSets = *n.Drain.IgnoreDaemonSets
			}
			if n.Drain.DeleteEmptyDirData != nil {
				node.DrainDeleteEmptyDirData = *n.Drain.DeleteEmptyDirData
			}
			if n.Drain.Force != nil {
				node.DrainForce = *n.Drain.Force
			}
			if n.Drain.Timeout != "" {
				if d, err := time.ParseDuration(n.Drain.Timeout); err == nil {
					node.DrainTimeout = d
				}
			}
		}
		return node
	}
	for _, n := range inv.Cluster.ControlPlane {
		role := RoleControlPlane
		if n.Role == string(RoleFirstControlPlane) {
			role = RoleFirstControlPlane
		}
		out = append(out, resolve(n, role))
	}
	for _, n := range inv.Cluster.Workers {
		out = append(out, resolve(n, RoleWorker))
	}
	return out
}
