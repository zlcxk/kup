// Package fake provides an in-memory node/cluster simulation used by tests
// and by the demo report generator. It is never wired into the production CLI.
package fake

import (
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"sort"
	"strings"

	"k8s-upgrade/internal/executor"
	"k8s-upgrade/internal/version"
)

// Host simulates one Debian/Ubuntu node managed over SSH.
type Host struct {
	Name    string
	Address string
	Role    string

	Arch       string
	OSID       string
	OSVersion  string
	Cgroup     string
	NTP        string
	Containerd bool
	CRI        bool
	DiskAvail  int64

	Installed map[string]string
	Holds     map[string]bool
	Files     map[string]string
	KeyringOK bool

	RepoVersions map[string]bool // upstream versions available in the target minor repo
	RepoLine     string
	// SimulatedChanges are extra apt-get -s transaction lines used to model
	// dependencies that APT would change beyond the requested package set.
	SimulatedChanges []string

	KubeadmVersion        string
	APIServerVersion      string
	KubeletRunningVersion string
	KubeletNodeUpgraded   bool
	ServiceActive         bool
	NodeReady             bool
	Unschedulable         bool

	EtcdMember        bool
	EtcdHealthy       bool
	FailEtcdSnapshot  bool
	EtcdctlVersion    string
	EtcdutlAvailable  bool

	FailOps map[executor.Op]string
	// FailActions injects failures for a specific command action, such as
	// systemctl restart, without breaking read-only status probes.
	FailActions map[string]string

	// CallLog records every command, useful for ordering assertions.
	CallLog []executor.Command
}

// NewHost returns a healthy node with the given role and baseline version.
func NewHost(name, address, role, baseVersion string) *Host {
	ver := version.MustParse(baseVersion)
	return &Host{
		Name:                  name,
		Address:               address,
		Role:                  role,
		Arch:                  "x86_64",
		OSID:                  "ubuntu",
		OSVersion:             "22.04",
		Cgroup:                "cgroup2fs",
		NTP:                   "yes",
		Containerd:            true,
		CRI:                   true,
		DiskAvail:             50 << 30,
		Installed:             map[string]string{"kubeadm": ver.String() + "-1.1", "kubelet": ver.String() + "-1.1", "kubectl": ver.String() + "-1.1"},
		Holds:                 map[string]bool{"kubeadm": true, "kubelet": true, "kubectl": true},
		Files:                 map[string]string{},
		KeyringOK:             true,
		RepoVersions:          map[string]bool{},
		KubeadmVersion:        ver.Short(),
		APIServerVersion:      ver.String(),
		KubeletRunningVersion: ver.String(),
		ServiceActive:         true,
		NodeReady:             true,
		FailOps:               map[executor.Op]string{},
		FailActions:           map[string]string{},
		EtcdctlVersion:        "3.5.16",
		EtcdutlAvailable:      true,
	}
}

func (h *Host) IsControlPlane() bool {
	return h.Role == "control-plane" || h.Role == "first-control-plane"
}

func (h *Host) holds() string {
	var held []string
	for p, isHeld := range h.Holds {
		if isHeld {
			held = append(held, p)
		}
	}
	sort.Strings(held)
	return strings.Join(held, "\n")
}

func (h *Host) probeOutput() string {
	containerd := "unknown"
	if h.Containerd {
		containerd = "active"
	}
	cri := "missing"
	if h.CRI {
		cri = "ok"
	}
	return fmt.Sprintf("os_id=%s\nos_version=%s\narch=%s\ncgroup=%s\nntp=%s\ncontainerd=%s\ncri=%s\ndisk_avail=%d\n",
		h.OSID, h.OSVersion, h.Arch, h.Cgroup, h.NTP, containerd, cri, h.DiskAvail)
}

func (h *Host) packageVersion(pkg string) (string, bool) {
	v, ok := h.Installed[pkg]
	return v, ok
}

func (h *Host) setUpstreamVersion(pkg string) {
	v, ok := h.Installed[pkg]
	if !ok {
		return
	}
	upstream := v
	if i := strings.IndexByte(v, '-'); i >= 0 {
		upstream = v[:i]
	}
	if pkg == "kubelet" {
		h.KubeletRunningVersion = upstream
		h.ServiceActive = true
		h.NodeReady = true
	}
	if pkg == "kubeadm" {
		h.KubeadmVersion = "v" + upstream
	}
}

func (h *Host) snapshotBytes() []byte {
	return []byte("fake-etcd-snapshot:" + h.Name + ":" + h.APIServerVersion)
}

func sumFor(b []byte) string {
	s := sha256.Sum256(b)
	return hex.EncodeToString(s[:])
}

// upstreamOf strips the Debian revision from an APT version.
func upstreamOf(v string) string {
	if i := strings.IndexByte(v, '-'); i >= 0 {
		return v[:i]
	}
	return v
}
