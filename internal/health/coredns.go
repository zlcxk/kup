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
		return []Result{{ID: "coredns/pods", Title: "CoreDNS pods", Status: NOT_CHECKED, Detail: err.Error()}}
	}
	var dns []string
	ready := 0
	for _, p := range pods {
		if p.Labels["k8s-app"] != "kube-dns" {
			continue
		}
		dns = append(dns, p.Name)
		if p.Ready {
			ready++
		}
	}
	switch {
	case len(dns) == 0:
		out = append(out, Result{ID: "coredns/pods", Title: "CoreDNS pods", Status: NOT_CHECKED, Detail: "no CoreDNS pods found"})
	case ready != len(dns):
		out = append(out, Result{
			ID: "coredns/pods", Title: "CoreDNS pods", Status: FAIL, Severity: SeverityBlocking,
			Detail: fmt.Sprintf("%d/%d CoreDNS pods ready", ready, len(dns)),
		})
	default:
		out = append(out, Result{ID: "coredns/pods", Title: "CoreDNS pods", Status: PASS,
			Detail: fmt.Sprintf("%d/%d ready", ready, len(dns))})
	}

	if _, err := e.Cluster.GetJSON(ctx, "svc", "-n", "kube-system", "kube-dns"); err != nil {
		out = append(out, Result{ID: "coredns/service", Title: "CoreDNS service", Status: NOT_CHECKED,
			Detail: "kube-dns service not readable: " + strings.TrimSpace(err.Error())})
	} else {
		out = append(out, Result{ID: "coredns/service", Title: "CoreDNS service", Status: PASS, Detail: "kube-dns service exists"})
	}
	return out
}
