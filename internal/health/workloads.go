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

// WorkloadRecoveryChecks is stricter than the final informational workload
// summary: it blocks the next node until replacement Pods are active and Ready.
// Terminating old Pods are ignored only when at least one active replacement
// exists; a namespace containing only terminating/failed Pods is not recovered.
func (e *Engine) WorkloadRecoveryChecks(ctx context.Context) []Result {
	var out []Result
	for _, ns := range e.Config.Exec.HealthNamespaces {
		pods, err := e.Cluster.Pods(ctx, ns)
		if err != nil {
			out = append(out, Result{ID: "recovery/workloads/" + ns, Title: "Workload recovery in " + ns,
				Status: NOT_CHECKED, Severity: SeverityBlocking, Detail: "cannot observe namespace Pods: " + short(err.Error(), 200)})
			continue
		}
		active, ready, terminating, failed := 0, 0, 0, 0
		var notReady []string
		for _, p := range pods {
			if p.Phase == "Succeeded" {
				continue
			}
			if p.Phase == "Failed" {
				failed++
				continue
			}
			if p.Deleting {
				terminating++
				continue
			}
			active++
			if p.Phase == "Running" && p.Ready {
				ready++
			} else {
				notReady = append(notReady, podReadinessDetail(p))
			}
		}
		switch {
		case active == 0 && terminating+failed > 0:
			out = append(out, Result{ID: "recovery/workloads/" + ns, Title: "Workload recovery in " + ns,
				Status: FAIL, Severity: SeverityBlocking,
				Detail: fmt.Sprintf("no active replacement Pods; %d terminating and %d failed Pod(s)", terminating, failed)})
		case active == 0:
			out = append(out, Result{ID: "recovery/workloads/" + ns, Title: "Workload recovery in " + ns,
				Status: NOT_CHECKED, Severity: SeverityInfo, Detail: "no active Pods in configured health namespace"})
		case ready != active:
			out = append(out, Result{ID: "recovery/workloads/" + ns, Title: "Workload recovery in " + ns,
				Status: FAIL, Severity: SeverityBlocking, Detail: fmt.Sprintf("%d/%d active Pods Ready", ready, active),
				Evidence: joinEvidence(notReady, 20)})
		default:
			detail := fmt.Sprintf("%d/%d active Pods Ready", ready, active)
			if terminating > 0 {
				detail += fmt.Sprintf("; ignored %d terminating old Pod(s)", terminating)
			}
			out = append(out, Result{ID: "recovery/workloads/" + ns, Title: "Workload recovery in " + ns,
				Status: PASS, Detail: detail})
		}
	}
	return out
}
