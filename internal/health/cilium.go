package health

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"

	"k8s-upgrade/internal/cluster"
	"k8s-upgrade/internal/version"
)

// ciliumCompat maps a Kubernetes minor to the minimum Cilium version that
// officially supports it. Entries must be verified against the Cilium
// documentation at upgrade time; unknown combinations are reported as
// NOT_CHECKED rather than silently passing.
var ciliumCompat = map[string]string{
	"1.28": "1.15.0",
	"1.29": "1.16.0",
	"1.30": "1.16.0",
	"1.31": "1.16.0",
	"1.32": "1.17.0",
	"1.33": "1.17.0",
	"1.34": "1.18.0",
}

func (e *Engine) CiliumChecks(ctx context.Context) []Result {
	var out []Result

	agents, err := e.Cluster.Pods(ctx, "kube-system")
	if err != nil {
		return []Result{{ID: "cilium", Title: "Cilium", Status: NOT_CHECKED, Detail: "cannot list pods: " + err.Error()}}
	}
	var agentPods []cluster.Pod
	var operatorPods []cluster.Pod
	for _, p := range agents {
		if p.Labels["k8s-app"] == "cilium" {
			agentPods = append(agentPods, p)
		}
		if strings.HasPrefix(p.Name, "cilium-operator-") {
			operatorPods = append(operatorPods, p)
		}
	}
	if len(agentPods) == 0 {
		out = append(out, Result{ID: "cilium/agent", Title: "Cilium agents", Status: NOT_CHECKED,
			Detail: "no cilium agent pods found (Cilium may not be the CNI)"})
		return out
	}

	ready := 0
	var notReady []string
	for _, p := range agentPods {
		if p.Ready {
			ready++
		} else {
			notReady = append(notReady, p.Name)
		}
	}
	if ready != len(agentPods) {
		out = append(out, Result{
			ID: "cilium/agent", Title: "Cilium agents", Status: FAIL, Severity: SeverityBlocking,
			Detail: fmt.Sprintf("%d/%d agents ready; not ready: %s", ready, len(agentPods), strings.Join(notReady, ", ")),
		})
	} else {
		out = append(out, Result{ID: "cilium/agent", Title: "Cilium agents", Status: PASS,
			Detail: fmt.Sprintf("%d/%d agents ready", ready, len(agentPods))})
	}

	if len(operatorPods) == 0 {
		out = append(out, Result{ID: "cilium/operator", Title: "Cilium operator", Status: NOT_CHECKED, Detail: "operator pods not found"})
	} else {
		opReady := 0
		for _, p := range operatorPods {
			if p.Ready {
				opReady++
			}
		}
		if opReady == 0 {
			out = append(out, Result{ID: "cilium/operator", Title: "Cilium operator", Status: FAIL, Severity: SeverityBlocking, Detail: "no operator replica is ready"})
		} else {
			out = append(out, Result{ID: "cilium/operator", Title: "Cilium operator", Status: PASS, Detail: fmt.Sprintf("%d/%d ready", opReady, len(operatorPods))})
		}
	}

	// CiliumNode objects (CRD may not exist on very old installs).
	if data, gerr := e.Cluster.GetJSON(ctx, "ciliumnodes.cilium.io"); gerr != nil {
		out = append(out, Result{ID: "cilium/nodes", Title: "CiliumNode objects", Status: NOT_CHECKED, Detail: gerr.Error()})
	} else {
		var list struct {
			Items []json.RawMessage `json:"items"`
		}
		if err := json.Unmarshal(data, &list); err != nil {
			out = append(out, Result{ID: "cilium/nodes", Title: "CiliumNode objects", Status: NOT_CHECKED, Detail: "parse error: " + err.Error()})
		} else if len(list.Items) != len(agentPods) {
			// Agents and nodes are not required to be 1:1 in every deployment,
			// but a mismatch is worth flagging.
			out = append(out, Result{ID: "cilium/nodes", Title: "CiliumNode objects", Status: FAIL, Severity: SeverityWarning,
				Detail: fmt.Sprintf("%d CiliumNode objects for %d Cilium agents", len(list.Items), len(agentPods))})
		} else {
			out = append(out, Result{ID: "cilium/nodes", Title: "CiliumNode objects", Status: PASS, Detail: fmt.Sprintf("%d objects", len(list.Items))})
		}
	}

	// Datapath status from the first agent.
	statusRes, serr := e.Cluster.ExecInPod(ctx, "kube-system", agentPods[0].Name,
		[]string{"cilium-dbg", "status", "--verbose"})
	if serr != nil {
		out = append(out, Result{ID: "cilium/datapath", Title: "Cilium datapath status", Status: NOT_CHECKED, Detail: serr.Error()})
	} else {
		body := statusRes.Stdout
		if strings.Contains(body, "Cilium is OK") {
			out = append(out, Result{ID: "cilium/datapath", Title: "Cilium datapath status", Status: PASS, Detail: agentPods[0].Name})
		} else {
			out = append(out, Result{ID: "cilium/datapath", Title: "Cilium datapath status", Status: FAIL, Severity: SeverityWarning,
				Detail: "cilium-dbg did not report 'Cilium is OK'", Evidence: []string{short(body, 400)}})
		}
	}

	// Version compatibility.
	out = append(out, e.ciliumVersionCheck(agentPods[0]))
	return out
}

func (e *Engine) ciliumVersionCheck(pod cluster.Pod) Result {
	var image string
	if len(pod.Images) > 0 {
		image = pod.Images[0]
	}
	tag := cluster.ImageTag(image)
	if tag == "" {
		return Result{ID: "cilium/version", Title: "Cilium compatibility", Status: NOT_CHECKED, Detail: "cannot determine Cilium version from image " + image}
	}
	ciliumV, err := version.Parse(strings.TrimPrefix(tag, "v"))
	if err != nil {
		return Result{ID: "cilium/version", Title: "Cilium compatibility", Status: NOT_CHECKED, Detail: "unparseable Cilium version " + tag}
	}

	minStr := e.Config.Exec.CiliumMinVersion
	source := "configured CILIUM_MIN_VERSION"
	if minStr == "" {
		source = "built-in compatibility table"
		minor := fmt.Sprintf("%d.%d", e.Target.Major, e.Target.Minor)
		minStr = ciliumCompat[minor]
		if minStr == "" {
			return Result{ID: "cilium/version", Title: "Cilium compatibility", Status: NOT_CHECKED,
				Detail: fmt.Sprintf("no built-in compatibility data for Kubernetes %s with Cilium %s; verify manually against the Cilium support matrix", minor, ciliumV)}
		}
	}
	minV, err := version.Parse(minStr)
	if err != nil {
		return Result{ID: "cilium/version", Title: "Cilium compatibility", Status: NOT_CHECKED, Detail: "invalid minimum Cilium version " + minStr}
	}
	if ciliumV.Before(minV) {
		return Result{ID: "cilium/version", Title: "Cilium compatibility", Status: FAIL, Severity: SeverityBlocking,
			Detail: fmt.Sprintf("Cilium %s is older than %s required for Kubernetes %s (%s)", ciliumV, minV, e.Target, source)}
	}
	return Result{ID: "cilium/version", Title: "Cilium compatibility", Status: PASS,
		Detail: fmt.Sprintf("Cilium %s >= %s (%s)", ciliumV, minV, source)}
}
