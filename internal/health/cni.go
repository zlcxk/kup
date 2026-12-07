package health

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"

	"k8s-upgrade/internal/cluster"
)

type podList struct {
	Items []struct {
		Metadata struct {
			Name      string            `json:"name"`
			Namespace string            `json:"namespace"`
			Labels    map[string]string `json:"labels"`
		} `json:"metadata"`
		Spec struct {
			NodeName   string `json:"nodeName"`
			Containers []struct {
				Image string `json:"image"`
			} `json:"containers"`
		} `json:"spec"`
		Status struct {
			Phase             string `json:"phase"`
			ContainerStatuses []struct {
				Ready bool `json:"ready"`
			} `json:"containerStatuses"`
		} `json:"status"`
	} `json:"items"`
}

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
	if !hasCilium && !hasCalico {
		return []Result{{ID: "cni/provider", Title: "CNI provider detection", Status: MANUAL,
			Severity: SeverityBlocking, Detail: "no supported CNI agent pods found; identify the installed CNI and verify its health manually"}}
	}

	var out []Result
	switch {
	case hasCilium && hasCalico:
		out = append(out, Result{ID: "cni/provider", Title: "CNI provider", Status: PASS,
			Detail: "Cilium and Calico agent pods detected; checking both"})
	case hasCilium:
		out = append(out, Result{ID: "cni/provider", Title: "CNI provider", Status: PASS, Detail: "Cilium detected"})
	case hasCalico:
		out = append(out, Result{ID: "cni/provider", Title: "CNI provider", Status: PASS, Detail: "Calico detected"})
	}

	if hasCilium {
		out = append(out, e.ciliumChecks(ctx, pods)...)
	} else {
		out = append(out, Result{ID: "cilium/agent", Title: "Cilium agents", Status: SKIPPED,
			Severity: SeverityInfo, Detail: "Cilium is not installed; detected CNI is checked separately"})
	}

	if hasCalico {
		out = append(out, e.calicoChecks(ctx, pods)...)
	} else {
		out = append(out, Result{ID: "calico/agent", Title: "Calico agents", Status: SKIPPED,
			Severity: SeverityInfo, Detail: "Calico is not installed"})
	}
	return out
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
	var list podList
	if err := json.Unmarshal(data, &list); err != nil {
		return nil, fmt.Errorf("parse all-namespaces pod list: %w", err)
	}

	pods := make([]cluster.Pod, 0, len(list.Items))
	for _, item := range list.Items {
		p := cluster.Pod{
			Name: item.Metadata.Name, Namespace: item.Metadata.Namespace,
			Labels: item.Metadata.Labels, NodeName: item.Spec.NodeName, Phase: item.Status.Phase,
			Ready: len(item.Status.ContainerStatuses) > 0,
		}
		for _, status := range item.Status.ContainerStatuses {
			if !status.Ready {
				p.Ready = false
				break
			}
		}
		for _, container := range item.Spec.Containers {
			p.Images = append(p.Images, container.Image)
		}
		pods = append(pods, p)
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

	seenNodes := make(map[string]bool)
	var notReady, missing []string
	for _, agent := range agents {
		if !agent.Ready {
			notReady = append(notReady, agent.Namespace+"/"+agent.Name)
		}
		if agent.NodeName != "" {
			seenNodes[agent.NodeName] = true
		}
	}
	for node := range readyNodes {
		if !seenNodes[node] {
			missing = append(missing, node)
		}
	}
	if len(readyNodes) == 0 {
		return Result{ID: "calico/agent", Title: "Calico agents", Status: NOT_CHECKED,
			Severity: SeverityBlocking, Detail: "no Ready Kubernetes nodes available for Calico coverage validation"}
	}
	if len(notReady) > 0 || len(missing) > 0 {
		detail := fmt.Sprintf("%d calico-node pods found; not ready: %s; Ready nodes without an agent: %s",
			len(agents), joinOrNone(notReady), joinOrNone(missing))
		return Result{ID: "calico/agent", Title: "Calico agents", Status: FAIL,
			Severity: SeverityBlocking, Detail: detail}
	}
	return Result{ID: "calico/agent", Title: "Calico agents", Status: PASS,
		Detail: fmt.Sprintf("%d calico-node pods ready across %d/%d Ready nodes",
			len(agents), len(seenNodes), len(readyNodes))}
}

func joinOrNone(values []string) string {
	if len(values) == 0 {
		return "none"
	}
	return strings.Join(values, ", ")
}
