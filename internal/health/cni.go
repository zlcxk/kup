package health

import (
	"context"
	"fmt"
	"strings"

	"k8s-upgrade/internal/cluster"
)

// CNIChecks detects the installed CNI before running provider-specific checks.
// It deliberately fails closed when the provider cannot be identified: an
// unsupported or unobservable CNI must be reviewed before a Kubernetes upgrade.
func (e *Engine) CNIChecks(ctx context.Context) []Result {
	pods, err := e.allPods(ctx)
	if err != nil {
		return []Result{{ID: "cni/provider", Title: "CNI provider detection", Status: MANUAL,
			Severity: SeverityBlocking, Detail: "cannot list pods across namespaces: " + err.Error()}}
	}

	hasCilium, hasCalico := detectCNI(pods)
	switch {
	case hasCilium && hasCalico:
		return []Result{{ID: "cni/provider", Title: "CNI provider detection", Status: MANUAL,
			Severity: SeverityBlocking,
			Detail: "both Cilium and Calico agent pods were detected; verify the active CNI and remove stale or unintended agents before upgrading"}}
	case hasCilium:
		return e.ciliumChecks(ctx, pods)
	case hasCalico:
		return e.calicoChecks(ctx, pods)
	default:
		return []Result{{ID: "cni/provider", Title: "CNI provider detection", Status: MANUAL,
			Severity: SeverityBlocking, Detail: "no supported CNI agent pods found; identify the installed CNI and verify its health manually"}}
	}
}

// CiliumChecks remains available for callers that explicitly request Cilium
// checks. Normal preflight/postflight uses CNIChecks to detect the provider.
func (e *Engine) CiliumChecks(ctx context.Context) []Result {
	pods, err := e.allPods(ctx)
	if err != nil {
		return []Result{{ID: "cilium", Title: "Cilium", Status: NOT_CHECKED,
			Detail: "cannot list pods across namespaces: " + err.Error()}}
	}
	if !hasCiliumAgents(pods) {
		return []Result{{ID: "cilium/agent", Title: "Cilium agents", Status: SKIPPED,
			Severity: SeverityInfo, Detail: "Cilium agent pods not found"}}
	}
	return e.ciliumChecks(ctx, pods)
}

func (e *Engine) allPods(ctx context.Context) ([]cluster.Pod, error) {
	data, err := e.Cluster.GetJSON(ctx, "pods", "-A")
	if err != nil {
		return nil, err
	}
	pods, err := cluster.ParsePods(data)
	if err != nil {
		return nil, fmt.Errorf("parse all-namespaces pod list: %w", err)
	}
	return pods, nil
}

func detectCNI(pods []cluster.Pod) (cilium, calico bool) {
	return hasCiliumAgents(pods), hasCalicoAgents(pods)
}

func hasCiliumAgents(pods []cluster.Pod) bool {
	for _, p := range pods {
		if p.Labels["k8s-app"] == "cilium" || p.Labels["app.kubernetes.io/name"] == "cilium" {
			return true
		}
	}
	return false
}

func hasCalicoAgents(pods []cluster.Pod) bool {
	for _, p := range pods {
		if p.Labels["k8s-app"] == "calico-node" ||
			p.Labels["app.kubernetes.io/name"] == "calico-node" ||
			strings.HasPrefix(p.Name, "calico-node-") {
			return true
		}
	}
	return false
}

func (e *Engine) calicoChecks(ctx context.Context, pods []cluster.Pod) []Result {
	var agents []cluster.Pod
	for _, p := range pods {
		if p.Labels["k8s-app"] == "calico-node" ||
			p.Labels["app.kubernetes.io/name"] == "calico-node" ||
			strings.HasPrefix(p.Name, "calico-node-") {
			agents = append(agents, p)
		}
	}
	if len(agents) == 0 {
		return []Result{{ID: "calico/agent", Title: "Calico agents", Status: NOT_CHECKED,
			Severity: SeverityBlocking, Detail: "Calico was detected but no calico-node pods were available"}}
	}

	nodes, err := e.Cluster.Nodes(ctx)
	if err != nil {
		return []Result{{ID: "calico/agent", Title: "Calico agents", Status: NOT_CHECKED,
			Severity: SeverityBlocking, Detail: "cannot list nodes: " + err.Error()}}
	}
	return []Result{checkCalicoAgents(agents, nodes)}
}

func checkCalicoAgents(agents []cluster.Pod, nodes []cluster.Node) Result {
	readyNodes := make(map[string]bool)
	for _, node := range nodes {
		if node.Ready {
			readyNodes[node.Name] = true
		}
	}
	if len(readyNodes) == 0 {
		return Result{ID: "calico/agent", Title: "Calico agents", Status: NOT_CHECKED,
			Severity: SeverityBlocking, Detail: "no Ready Kubernetes nodes available for Calico coverage validation"}
	}

	activeByNode := make(map[string][]cluster.Pod)
	ignored := 0
	for _, agent := range agents {
		if isPodInactive(agent) {
			ignored++
			continue
		}
		if readyNodes[agent.NodeName] {
			activeByNode[agent.NodeName] = append(activeByNode[agent.NodeName], agent)
		}
	}

	var notReady, missing []string
	readyAgentCount := 0
	coveredNodes := 0
	for nodeName := range readyNodes {
		nodeAgents := activeByNode[nodeName]
		if len(nodeAgents) == 0 {
			missing = append(missing, nodeName)
			continue
		}
		nodeCovered := false
		for _, agent := range nodeAgents {
			if agent.Phase == "Running" && agent.Ready {
				nodeCovered = true
				readyAgentCount++
			}
		}
		if nodeCovered {
			coveredNodes++
			continue
		}
		for _, agent := range nodeAgents {
			notReady = append(notReady, podReadinessDetail(agent))
		}
	}
	if len(notReady) > 0 || len(missing) > 0 {
		detail := fmt.Sprintf("%d calico-node pods found; not ready on Ready nodes: %s; Ready nodes without an active agent: %s",
			len(agents), joinOrNone(notReady), joinOrNone(missing))
		if ignored > 0 {
			detail += fmt.Sprintf("; ignored %d terminating/terminal pod(s)", ignored)
		}
		return Result{ID: "calico/agent", Title: "Calico agents", Status: FAIL,
			Severity: SeverityBlocking, Detail: detail}
	}

	detail := fmt.Sprintf("%d Ready Calico agent pod(s) cover %d/%d Ready nodes",
		readyAgentCount, coveredNodes, len(readyNodes))
	if ignored > 0 {
		detail += fmt.Sprintf("; ignored %d terminating/terminal old pod(s)", ignored)
	}
	return Result{ID: "calico/agent", Title: "Calico agents", Status: PASS, Detail: detail}
}

func isPodInactive(p cluster.Pod) bool {
	return p.Deleting || p.Phase == "Succeeded" || p.Phase == "Failed"
}

func podReadinessDetail(p cluster.Pod) string {
	parts := []string{p.Namespace + "/" + p.Name}
	if p.NodeName != "" {
		parts = append(parts, "node="+p.NodeName)
	}
	if p.Phase != "" {
		parts = append(parts, "phase="+p.Phase)
	}
	if p.Deleting {
		parts = append(parts, "deleting=true")
	}
	if len(p.ContainerIssues) > 0 {
		parts = append(parts, "reason="+strings.Join(p.ContainerIssues, " | "))
	}
	return strings.Join(parts, " ")
}

func joinOrNone(values []string) string {
	if len(values) == 0 {
		return "none"
	}
	return strings.Join(values, ", ")
}
