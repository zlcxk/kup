package upgrade

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"sort"
	"strings"

	"k8s-upgrade/internal/config"
	"k8s-upgrade/internal/version"
)

type Plan struct {
	Cluster      string
	Stage        string
	From         version.Version
	Target       version.Version
	StepKind     version.StepKind
	RepoURL      string
	SourceLine   string
	SkipPhases   []string
	Packages     map[string]map[string]string
	ControlPlane []config.Node
	Workers      []config.Node
	Risks        []string
	Hash         string
}

func BuildPlan(rt *config.Runtime, target version.Version, packages map[string]map[string]string, risks []string) (*Plan, error) {
	start, err := rt.Config.Cluster.StageStart(target)
	if err != nil {
		return nil, err
	}
	step, err := rt.Config.Cluster.UpgradeVersions.ResolveStep(start, target)
	if err != nil {
		return nil, err
	}
	repoURL := strings.TrimRight(rt.Config.Repo.BaseURL, "/") + "/v" + target.MinorString() + "/deb/"
	plan := &Plan{
		Cluster:      rt.Config.Cluster.Name,
		Stage:        start.String() + " -> " + target.String(),
		From:         start,
		Target:       target,
		StepKind:     step.Kind,
		RepoURL:      repoURL,
		SourceLine:   fmt.Sprintf("deb [signed-by=%s] %s /", rt.Config.Repo.KeyringPath, repoURL),
		SkipPhases:   append([]string(nil), rt.Config.Exec.KubeadmSkipPhases...),
		Packages:     packages,
		ControlPlane: rt.ControlPlanes(),
		Workers:      rt.Workers(),
		Risks:        risks,
	}
	plan.Hash = plan.computeHash()
	return plan, nil
}

type planHashInput struct {
	Cluster    string                       `json:"cluster"`
	From       string                       `json:"from"`
	Target     string                       `json:"target"`
	RepoURL    string                       `json:"repoURL"`
	SkipPhases []string                     `json:"skipPhases"`
	Packages   map[string]map[string]string `json:"packages"`
	CP         []string                     `json:"controlPlane"`
	Workers    []string                     `json:"workers"`
}

func (p *Plan) computeHash() string {
	in := planHashInput{
		Cluster:    p.Cluster,
		From:       p.From.String(),
		Target:     p.Target.String(),
		RepoURL:    p.RepoURL,
		SkipPhases: p.SkipPhases,
		Packages:   p.Packages,
	}
	for _, n := range p.ControlPlane {
		in.CP = append(in.CP, n.Name+"/"+n.Address)
	}
	for _, n := range p.Workers {
		in.Workers = append(in.Workers, n.Name+"/"+n.Address)
	}
	data, _ := json.Marshal(in)
	sum := sha256.Sum256(data)
	return hex.EncodeToString(sum[:])
}

// NodePackages returns the approved exact versions for one node.
func (p *Plan) NodePackages(node string) map[string]string {
	return p.Packages[node]
}

func (p *Plan) Render() string {
	var b strings.Builder
	fmt.Fprintf(&b, "Upgrade plan\n")
	fmt.Fprintf(&b, "  Cluster:      %s\n", p.Cluster)
	fmt.Fprintf(&b, "  Stage:        %s (%s upgrade)\n", p.Stage, p.StepKind)
	fmt.Fprintf(&b, "  Repository:   %s\n", p.RepoURL)
	fmt.Fprintf(&b, "  Source line:  %s\n", p.SourceLine)
	fmt.Fprintf(&b, "  Plan hash:    %s\n", p.Hash)
	if len(p.SkipPhases) > 0 {
		fmt.Fprintf(&b, "  Skip phases:  %s\n", strings.Join(p.SkipPhases, ","))
	}
	fmt.Fprintf(&b, "\nControl plane order:\n")
	for i, n := range p.ControlPlane {
		action := "kubeadm upgrade node"
		if i == 0 {
			action = "kubeadm upgrade apply " + p.Target.Short()
		}
		fmt.Fprintf(&b, "  %d. %s (%s)  %s\n", i+1, n.Name, n.Address, action)
	}
	if len(p.ControlPlane) == 0 {
		fmt.Fprintf(&b, "  (none)\n")
	}
	fmt.Fprintf(&b, "\nWorker order (serial):\n")
	for i, n := range p.Workers {
		fmt.Fprintf(&b, "  %d. %s (%s)  kubeadm upgrade node -> drain -> kubelet -> uncordon\n", i+1, n.Name, n.Address)
	}
	if len(p.Workers) == 0 {
		fmt.Fprintf(&b, "  (none)\n")
	}

	fmt.Fprintf(&b, "\nPackages (exact APT versions):\n")
	nodes := make([]string, 0, len(p.Packages))
	for n := range p.Packages {
		nodes = append(nodes, n)
	}
	sort.Strings(nodes)
	for _, n := range nodes {
		fmt.Fprintf(&b, "  %s: %s\n", n, formatPackages(p.Packages[n]))
	}

	fmt.Fprintf(&b, "\nPhases:\n")
	fmt.Fprintf(&b, "  1. etcd snapshot + verification\n")
	fmt.Fprintf(&b, "  2. configure the v%s APT repository on every node\n", p.Target.MinorString())
	fmt.Fprintf(&b, "  3. control plane API servers (first: apply, others: node)\n")
	fmt.Fprintf(&b, "  4. control plane kubelets (drain/restart/uncordon, one at a time)\n")
	fmt.Fprintf(&b, "  5. workers (one at a time)\n")
	fmt.Fprintf(&b, "  6. cluster health verification and report\n")

	if len(p.Risks) > 0 {
		fmt.Fprintf(&b, "\nRisks / manual items:\n")
		for _, r := range p.Risks {
			fmt.Fprintf(&b, "  - %s\n", r)
		}
	}
	return b.String()
}
