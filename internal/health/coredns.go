package health

import (
	"context"
	"fmt"
	"strings"
)

func (e *Engine) CoreDNSChecks(ctx context.Context) []Result {
	var out []Result
	pods, err := e.Cluster.Pods(ctx, "kube-system")
	if err != nil {
		return []Result{{ID: "coredns/pods", Title: "CoreDNS pods", Status: NOT_CHECKED, Severity: SeverityBlocking, Detail: err.Error()}}
	}
	var dns []string
	ready := 0
	terminating, failed := 0, 0
	var notReady []string
	for _, p := range pods {
		if p.Labels["k8s-app"] != "kube-dns" {
			continue
		}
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
		dns = append(dns, p.Name)
		if p.Ready && p.Phase == "Running" {
			ready++
		} else {
			notReady = append(notReady, podReadinessDetail(p))
		}
	}
	switch {
	case len(dns) == 0 && terminating+failed > 0:
		out = append(out, Result{ID: "coredns/pods", Title: "CoreDNS pods", Status: FAIL, Severity: SeverityBlocking,
			Detail: fmt.Sprintf("no active CoreDNS replica; %d terminating and %d failed pod(s)", terminating, failed)})
	case len(dns) == 0:
		out = append(out, Result{ID: "coredns/pods", Title: "CoreDNS pods", Status: NOT_CHECKED, Detail: "no CoreDNS pods found"})
	case ready != len(dns):
		out = append(out, Result{
			ID: "coredns/pods", Title: "CoreDNS pods", Status: FAIL, Severity: SeverityBlocking,
			Detail: fmt.Sprintf("%d/%d active CoreDNS pods ready: %s", ready, len(dns), strings.Join(notReady, ", ")),
		})
	default:
		detail := fmt.Sprintf("%d/%d active replicas ready", ready, len(dns))
		if terminating > 0 {
			detail += fmt.Sprintf("; ignored %d terminating old pod(s)", terminating)
		}
		out = append(out, Result{ID: "coredns/pods", Title: "CoreDNS pods", Status: PASS, Detail: detail})
	}

	if _, err := e.Cluster.GetJSON(ctx, "svc", "-n", "kube-system", "kube-dns"); err != nil {
		out = append(out, Result{ID: "coredns/service", Title: "CoreDNS service", Status: NOT_CHECKED,
			Detail: "kube-dns service not readable: " + strings.TrimSpace(err.Error())})
	} else {
		out = append(out, Result{ID: "coredns/service", Title: "CoreDNS service", Status: PASS, Detail: "kube-dns service exists"})
	}
	return out
}
