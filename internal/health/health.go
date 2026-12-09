// Package health implements the preflight and post-upgrade checks.
package health

import (
	"context"
	"fmt"
	"log/slog"
	"strings"
	"time"

	"k8s-upgrade/internal/cluster"
	"k8s-upgrade/internal/config"
	"k8s-upgrade/internal/version"
)

type Status string

const (
	PASS        Status = "PASS"
	FAIL        Status = "FAIL"
	SKIPPED     Status = "SKIPPED"
	NOT_CHECKED Status = "NOT_CHECKED"
	MANUAL      Status = "MANUAL"
)

type Severity string

const (
	SeverityBlocking Severity = "blocking"
	SeverityWarning  Severity = "warning"
	SeverityInfo     Severity = "info"
)

type Result struct {
	ID       string
	Title    string
	Status   Status
	Severity Severity
	Detail   string
	Evidence []string
}

// Blocking treats an unverified required check as unsafe, not as success.
// Optional checks must use warning/info severity so NOT_CHECKED remains visible
// without preventing an upgrade.
func (r Result) Blocking() bool {
	if r.Severity != SeverityBlocking {
		return false
	}
	switch r.Status {
	case FAIL, NOT_CHECKED, MANUAL:
		return true
	default:
		return false
	}
}

// BlockingFailures returns failures that must stop the upgrade.
func BlockingFailures(results []Result) []Result {
	var out []Result
	for _, r := range results {
		if r.Blocking() {
			out = append(out, r)
		}
	}
	return out
}

func Worst(results []Result) Status {
	rank := map[Status]int{PASS: 5, NOT_CHECKED: 4, SKIPPED: 3, MANUAL: 2, FAIL: 0}
	worst := PASS
	for _, r := range results {
		if rank[r.Status] < rank[worst] {
			worst = r.Status
		}
	}
	return worst
}

// Facts are the read-only facts collected from one node.
type Facts struct {
	Name             string
	OSID             string
	OSVersion        string
	Arch             string
	Cgroup           string
	NTPSynchronized  string // yes / no / unknown
	ContainerdActive bool
	CRIOK            bool
	DiskAvailBytes   int64

	KubeadmPackage string
	KubeletPackage string
	KubectlPackage string
	KubeadmVersion string

	Holds            map[string]bool
	RepoLine         string
	KeyringSHA256    string
	ResolvedPackages map[string]string
}

type Engine struct {
	Cluster cluster.Client
	Config  *config.Config
	Target  version.Version
	Log     *slog.Logger
}

func New(cl cluster.Client, cfg *config.Config, target version.Version, log *slog.Logger) *Engine {
	if log == nil {
		log = slog.Default()
	}
	return &Engine{Cluster: cl, Config: cfg, Target: target, Log: log}
}

// Preflight runs cluster, system and compatibility checks before approval.
func (e *Engine) Preflight(ctx context.Context, facts map[string]Facts) []Result {
	var out []Result
	out = append(out, e.SystemChecks(facts)...)
	out = append(out, e.ClusterChecks(ctx)...)
	out = append(out, e.CNIChecks(ctx)...)
	return out
}

// Postflight runs the checks that must pass after a stage completes.
func (e *Engine) Postflight(ctx context.Context) []Result {
	var out []Result
	out = append(out, e.ClusterChecks(ctx)...)
	out = append(out, e.NodeVersionChecks(ctx)...)
	out = append(out, e.CNIChecks(ctx)...)
	out = append(out, e.CoreDNSChecks(ctx)...)
	out = append(out, e.GatewayChecks(ctx)...)
	out = append(out, e.WorkloadChecks(ctx)...)
	out = append(out, e.DNSCheck(ctx))
	return out
}

// NodeRecoveryChecks validates the cluster after a single node operation.
// It intentionally omits all-node target-version checks because the remaining
// nodes may not have been upgraded yet.
func (e *Engine) NodeRecoveryChecks(ctx context.Context) []Result {
	var out []Result
	out = append(out, e.ClusterChecks(ctx)...)
	out = append(out, e.CNIChecks(ctx)...)
	out = append(out, e.CoreDNSChecks(ctx)...)
	out = append(out, e.GatewayChecks(ctx)...)
	out = append(out, e.WorkloadRecoveryChecks(ctx)...)
	return out
}

func ctxTimeout(parent context.Context, d time.Duration) (context.Context, context.CancelFunc) {
	return context.WithTimeout(parent, d)
}

func joinEvidence(lines []string, max int) []string {
	if len(lines) <= max {
		return lines
	}
	return append(lines[:max], fmt.Sprintf("... and %d more", len(lines)-max))
}

func short(s string, n int) string {
	s = strings.TrimSpace(s)
	if len(s) <= n {
		return s
	}
	return s[:n] + "..."
}
