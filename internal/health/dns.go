package health

import (
	"context"
	"fmt"
	"strings"
	"time"
)

// DNSCheck creates a short-lived pod and resolves the Kubernetes API service.
// It creates a pod, so it is only used after the stage completes, never during
// preflight. When no probe image is configured the check is NOT_CHECKED.
func (e *Engine) DNSCheck(ctx context.Context) Result {
	image := e.Config.Exec.DNSProbeImage
	if image == "" {
		return Result{
			ID: "dns/probe", Title: "DNS resolution", Status: NOT_CHECKED,
			Detail: "DNS_PROBE_IMAGE is not configured; run the DNS check manually",
		}
	}
	name := fmt.Sprintf("k8s-upgrade-dns-%d", time.Now().UnixNano())
	manifest := fmt.Sprintf(`apiVersion: v1
kind: Pod
metadata:
  name: %s
  namespace: default
  labels:
    app.kubernetes.io/managed-by: k8s-upgrade
spec:
  restartPolicy: Never
  tolerations:
    - operator: Exists
  containers:
    - name: probe
      image: %s
      imagePullPolicy: IfNotPresent
      command: ["nslookup", "kubernetes.default.svc.cluster.local"]
`, name, image)

	applyCtx, cancel := context.WithTimeout(ctx, 30*time.Second)
	err := e.Cluster.Apply(applyCtx, []byte(manifest))
	cancel()
	if err != nil {
		return Result{ID: "dns/probe", Title: "DNS resolution", Status: FAIL, Severity: SeverityWarning,
			Detail: "create DNS probe pod: " + err.Error()}
	}
	defer func() {
		dctx, dcancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer dcancel()
		_ = e.Cluster.DeletePod(dctx, "default", name)
	}()

	waitCtx, wcancel := context.WithTimeout(ctx, 120*time.Second)
	err = e.Cluster.WaitPodPhase(waitCtx, "default", name, "Succeeded", 120*time.Second)
	wcancel()
	if err != nil {
		logs, _ := e.Cluster.PodLogs(ctx, "default", name, "")
		return Result{ID: "dns/probe", Title: "DNS resolution", Status: FAIL, Severity: SeverityWarning,
			Detail: "DNS probe pod failed: " + err.Error(), Evidence: []string{short(logs, 300)}}
	}
	logs, _ := e.Cluster.PodLogs(ctx, "default", name, "")
	if strings.TrimSpace(logs) == "" {
		return Result{ID: "dns/probe", Title: "DNS resolution", Status: FAIL, Severity: SeverityWarning,
			Detail: "probe pod produced no output"}
	}
	return Result{ID: "dns/probe", Title: "DNS resolution", Status: PASS, Detail: "kubernetes.default resolved",
		Evidence: []string{short(logs, 300)}}
}
