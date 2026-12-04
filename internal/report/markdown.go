package report

import (
	"fmt"
	"sort"
	"strings"
	"time"
)

func RenderMarkdown(r *Report) string {
	var b strings.Builder
	fmt.Fprintf(&b, "# Kubernetes Upgrade Report\n\n")
	if r.Simulation {
		fmt.Fprintf(&b, "> **SIMULATION** — this report was produced against a simulated cluster. It is not evidence of a real upgrade.\n\n")
	}
	fmt.Fprintf(&b, "- **Cluster:** %s\n", r.Cluster)
	fmt.Fprintf(&b, "- **Stage:** %s\n", r.Stage)
	fmt.Fprintf(&b, "- **From / To:** %s → %s\n", r.From, r.Target)
	fmt.Fprintf(&b, "- **Status:** %s\n", strings.ToUpper(r.Status))
	fmt.Fprintf(&b, "- **Started:** %s\n", r.StartedAt.Format(time.RFC3339))
	fmt.Fprintf(&b, "- **Finished:** %s\n", r.FinishedAt.Format(time.RFC3339))

	fmt.Fprintf(&b, "\n## Control Plane\n\n")
	fmt.Fprintf(&b, "| Node | Previous | Current (kubelet) | Status |\n")
	fmt.Fprintf(&b, "|---|---|---|---|\n")
	for _, n := range r.ControlPlane {
		fmt.Fprintf(&b, "| %s | %s | %s | %s |\n", n.Name, n.Previous, n.Current, n.Status)
	}
	if len(r.ControlPlane) == 0 {
		fmt.Fprintf(&b, "| (none) | | | |\n")
	}

	fmt.Fprintf(&b, "\n## Workers\n\n")
	fmt.Fprintf(&b, "| Node | Previous | Current (kubelet) | Status |\n")
	fmt.Fprintf(&b, "|---|---|---|---|\n")
	for _, n := range r.Workers {
		fmt.Fprintf(&b, "| %s | %s | %s | %s |\n", n.Name, n.Previous, n.Current, n.Status)
	}
	if len(r.Workers) == 0 {
		fmt.Fprintf(&b, "| (none) | | | |\n")
	}

	if len(r.Checks) > 0 {
		fmt.Fprintf(&b, "\n## Health Checks\n\n")
		fmt.Fprintf(&b, "| Check | Status | Detail |\n")
		fmt.Fprintf(&b, "|---|---|---|\n")
		checks := append([]CheckReport(nil), r.Checks...)
		sort.SliceStable(checks, func(i, j int) bool { return checks[i].ID < checks[j].ID })
		for _, c := range checks {
			fmt.Fprintf(&b, "| %s | %s | %s |\n", mdEscape(c.Title), c.Status, mdEscape(truncate(c.Detail, 160)))
		}
	}

	if r.Backup != nil {
		fmt.Fprintf(&b, "\n## etcd Backup\n\n")
		fmt.Fprintf(&b, "- Path: `%s`\n", r.Backup.Path)
		fmt.Fprintf(&b, "- SHA256: `%s`\n", r.Backup.SHA256)
		fmt.Fprintf(&b, "- Size: %d bytes\n", r.Backup.Size)
		fmt.Fprintf(&b, "- Taken at: %s\n", r.Backup.TakenAt.Format(time.RFC3339))
		fmt.Fprintf(&b, "- Node: %s\n", r.Backup.Node)
		fmt.Fprintf(&b, "- Verified: %t\n", r.Backup.Verified)
	}

	if r.LastError != "" {
		fmt.Fprintf(&b, "\n## Last Error\n\n```\n%s\n```\n", r.LastError)
	}

	fmt.Fprintf(&b, "\n## Result\n\n%s\n", r.Result)
	return b.String()
}

func mdEscape(s string) string {
	s = strings.ReplaceAll(s, "|", "\\|")
	s = strings.ReplaceAll(s, "\n", " ")
	return s
}

func truncate(s string, n int) string {
	if len(s) <= n {
		return s
	}
	return s[:n] + "..."
}
