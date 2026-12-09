package health

import (
	"context"
	"fmt"
	"strings"
	"time"

	"k8s-upgrade/internal/cluster"
	"k8s-upgrade/internal/version"
)

func (e *Engine) ClusterChecks(ctx context.Context) []Result {
	var out []Result

	// API server readiness.
	cctx, cancel := ctxTimeout(ctx, 30*time.Second)
	checks, err := e.Cluster.ReadyZ(cctx)
	cancel()
	if err != nil {
		out = append(out, Result{
			ID: "k8s/readyz", Title: "API server readyz", Status: FAIL, Severity: SeverityBlocking,
			Detail: err.Error(),
		})
	} else if len(checks) == 0 {
		out = append(out, Result{
			ID: "k8s/readyz", Title: "API server readyz", Status: NOT_CHECKED, Severity: SeverityBlocking,
			Detail: "readyz returned no check results",
		})
	} else {
		var bad []string
		evidence := make([]string, 0, len(checks))
		for _, c := range checks {
			evidence = append(evidence, fmt.Sprintf("%s ok=%t %s", c.Name, c.OK, c.Detail))
			if !c.OK {
				bad = append(bad, c.Name)
			}
		}
		if len(bad) > 0 {
			out = append(out, Result{
				ID: "k8s/readyz", Title: "API server readyz", Status: FAIL, Severity: SeverityBlocking,
				Detail: "failing checks: " + strings.Join(bad, ", "), Evidence: joinEvidence(evidence, 30),
			})
		} else {
			out = append(out, Result{
				ID: "k8s/readyz", Title: "API server readyz", Status: PASS, Severity: SeverityBlocking,
				Detail: fmt.Sprintf("%d checks passed", len(checks)), Evidence: joinEvidence(evidence, 10),
			})
		}
	}

	nodes, err := e.Cluster.Nodes(ctx)
	if err != nil {
		out = append(out, Result{ID: "k8s/nodes", Title: "Node readiness", Status: FAIL, Severity: SeverityBlocking, Detail: err.Error()})
		return out
	}
	for _, n := range nodes {
		id := "node/" + n.Name
		switch {
		case !n.Ready:
			out = append(out, Result{ID: id, Title: "Node ready (" + n.Name + ")", Status: FAIL, Severity: SeverityBlocking,
				Detail: "node is NotReady", Evidence: conditionEvidence(n)})
		case n.Unschedulable:
			out = append(out, Result{ID: id, Title: "Node ready (" + n.Name + ")", Status: PASS, Severity: SeverityBlocking,
				Detail: "Ready, SchedulingDisabled (cordoned)", Evidence: conditionEvidence(n)})
		default:
			out = append(out, Result{ID: id, Title: "Node ready (" + n.Name + ")", Status: PASS, Severity: SeverityBlocking,
				Detail: "Ready, kubelet " + n.KubeletVersion})
		}
	}

	// Control plane pods in kube-system.
	pods, err := e.Cluster.Pods(ctx, "kube-system")
	if err != nil {
		out = append(out, Result{ID: "k8s/kube-system", Title: "kube-system pods", Status: FAIL, Severity: SeverityWarning, Detail: err.Error()})
	} else {
		var badControl, badOther []string
		for _, p := range pods {
			if p.Phase == "Succeeded" || p.Phase == "Failed" {
				continue
			}
			if p.Ready {
				continue
			}
			if isControlPlanePod(p.Name) {
				badControl = append(badControl, p.Name)
			} else {
				badOther = append(badOther, p.Name)
			}
		}
		if len(badControl) > 0 {
			out = append(out, Result{
				ID: "k8s/kube-system", Title: "Control plane pods", Status: FAIL, Severity: SeverityBlocking,
				Detail: "not ready: " + strings.Join(badControl, ", "),
			})
		} else if len(badOther) > 0 {
			out = append(out, Result{
				ID: "k8s/kube-system", Title: "kube-system pods", Status: FAIL, Severity: SeverityWarning,
				Detail: "not ready: " + strings.Join(badOther, ", "),
			})
		} else {
			out = append(out, Result{ID: "k8s/kube-system", Title: "kube-system pods", Status: PASS, Detail: "all pods ready"})
		}
	}
	return out
}

func isControlPlanePod(name string) bool {
	for _, prefix := range []string{"kube-apiserver-", "etcd-", "kube-controller-manager-", "kube-scheduler-"} {
		if strings.HasPrefix(name, prefix) {
			return true
		}
	}
	return false
}

func conditionEvidence(n cluster.Node) []string {
	var out []string
	for typ, c := range n.Conditions {
		if c.Status != "True" && typ != "Ready" {
			out = append(out, fmt.Sprintf("%s=%s %s %s", typ, c.Status, c.Reason, short(c.Message, 120)))
		}
	}
	return out
}

// NodeVersionChecks asserts that every node runs the target kubelet.
func (e *Engine) NodeVersionChecks(ctx context.Context) []Result {
	nodes, err := e.Cluster.Nodes(ctx)
	if err != nil {
		return []Result{{ID: "version/nodes", Title: "Kubelet versions", Status: FAIL, Severity: SeverityBlocking, Detail: err.Error()}}
	}
	var out []Result
	for _, n := range nodes {
		id := "version/kubelet/" + n.Name
		v, perr := version.Parse(n.KubeletVersion)
		switch {
		case perr != nil:
			out = append(out, Result{ID: id, Title: "kubelet version (" + n.Name + ")", Status: FAIL, Severity: SeverityBlocking, Detail: "unparseable version " + n.KubeletVersion})
		case !v.Equal(e.Target):
			out = append(out, Result{ID: id, Title: "kubelet version (" + n.Name + ")", Status: FAIL, Severity: SeverityBlocking,
				Detail: fmt.Sprintf("kubelet is %s, expected %s", v, e.Target)})
		default:
			out = append(out, Result{ID: id, Title: "kubelet version (" + n.Name + ")", Status: PASS, Detail: v.String()})
		}
	}
	return out
}

// ControlPlaneVersionChecks inspects the kube-apiserver static pod image on
// each control plane node.
func (e *Engine) ControlPlaneVersionChecks(ctx context.Context) []Result {
	nodes, err := e.Cluster.Nodes(ctx)
	if err != nil {
		return []Result{{ID: "version/apiserver", Title: "API server versions", Status: FAIL, Severity: SeverityBlocking, Detail: err.Error()}}
	}
	var out []Result
	want := e.Target.Short()
	for _, n := range nodes {
		if !n.IsControlPlane {
			continue
		}
		id := "version/apiserver/" + n.Name
		image, ierr := e.Cluster.PodImage(ctx, "kube-system", "kube-apiserver-"+n.Name)
		if ierr != nil {
			out = append(out, Result{ID: id, Title: "API server version (" + n.Name + ")", Status: FAIL, Severity: SeverityBlocking,
				Detail: "cannot read kube-apiserver pod: " + ierr.Error()})
			continue
		}
		tag := cluster.ImageTag(image)
		if tag == want {
			out = append(out, Result{ID: id, Title: "API server version (" + n.Name + ")", Status: PASS, Detail: tag})
		} else {
			out = append(out, Result{ID: id, Title: "API server version (" + n.Name + ")", Status: FAIL, Severity: SeverityBlocking,
				Detail: fmt.Sprintf("container image tag is %q, expected %q", tag, want)})
		}
	}
	if len(out) == 0 {
		out = append(out, Result{ID: "version/apiserver", Title: "API server versions", Status: NOT_CHECKED, Severity: SeverityBlocking, Detail: "no control plane nodes found"})
	}
	return out
}
