package health

import (
	"context"
	"fmt"
	"strings"
)

// WorkloadChecks reports readiness of pods in the configured namespaces.
// Missing namespaces are reported as NOT_CHECKED, never as PASS.
func (e *Engine) WorkloadChecks(ctx context.Context) []Result {
	var out []Result
	for _, ns := range e.Config.Exec.HealthNamespaces {
		pods, err := e.Cluster.Pods(ctx, ns)
		if err != nil {
			out = append(out, Result{
				ID: "workloads/" + ns, Title: "Workloads in " + ns, Status: NOT_CHECKED,
				Detail: "namespace not readable: " + short(err.Error(), 200),
			})
			continue
		}
		var total, ready int
		var bad []string
		for _, p := range pods {
			if p.Phase == "Succeeded" || p.Phase == "Failed" {
				continue
			}
			total++
			if p.Ready {
				ready++
			} else {
				bad = append(bad, p.Name)
			}
		}
		switch {
		case total == 0:
			out = append(out, Result{ID: "workloads/" + ns, Title: "Workloads in " + ns, Status: NOT_CHECKED, Detail: "no active pods"})
		case ready != total:
			out = append(out, Result{
				ID: "workloads/" + ns, Title: "Workloads in " + ns, Status: FAIL, Severity: SeverityWarning,
				Detail:   fmt.Sprintf("%d/%d pods ready", ready, total),
				Evidence: joinEvidence([]string{"not ready: " + strings.Join(bad, ", ")}, 1),
			})
		default:
			out = append(out, Result{ID: "workloads/" + ns, Title: "Workloads in " + ns, Status: PASS, Detail: fmt.Sprintf("%d/%d pods ready", ready, total)})
		}
	}
	return out
}
