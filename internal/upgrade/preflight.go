package upgrade

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"net"
	"net/url"
	"sort"
	"strconv"
	"strings"
	"time"

	"k8s-upgrade/internal/cluster"
	"k8s-upgrade/internal/config"
	"k8s-upgrade/internal/etcd"
	"k8s-upgrade/internal/executor"
	"k8s-upgrade/internal/health"
	"k8s-upgrade/internal/repository"
	"k8s-upgrade/internal/retry"
	"k8s-upgrade/internal/version"
)

type CollectOptions struct {
	// Strict requires a clean stage start: API server equals
	// EXPECTED_CURRENT_VERSION and every kubelet runs the same minor.
	Strict bool
}

type Observation struct {
	Target         version.Version
	ExpectedStart  version.Version
	ServerVersion  version.Version
	LocalKubectl   version.Version
	ServerEndpoint      string
	ServerEndpointError string
	LocalKubectlError   string
	ClusterNodes        []cluster.Node
	Facts          map[string]health.Facts
	Etcd           *etcd.Health
	Packages       map[string]map[string]string
	Checks         []health.Result
	Risks          []string
	ExecutionRecommendations []string
}

func (o *Observation) Blocking() []health.Result { return health.BlockingFailures(o.Checks) }

func (o *Observation) NodeByName(name string) (cluster.Node, bool) {
	for _, n := range o.ClusterNodes {
		if n.Name == name {
			return n, true
		}
	}
	return cluster.Node{}, false
}

// Collect performs the full read-only preflight for a new stage.
func Collect(ctx context.Context, rt *config.Runtime, target version.Version,
	cl cluster.Client, execs map[string]executor.Executor, etcdChecker etcd.Checker,
	log *slog.Logger, opts CollectOptions) (*Observation, error) {

	start, err := rt.Config.Cluster.StageStart(target)
	if err != nil {
		return nil, err
	}
	if _, err := rt.Config.Cluster.UpgradeVersions.ResolveStep(start, target); err != nil {
		return nil, err
	}

	obs := &Observation{
		Target:        target,
		ExpectedStart: start,
		Facts:         map[string]health.Facts{},
		Packages:      map[string]map[string]string{},
	}

	svStr, err := cl.ServerVersion(ctx)
	if err != nil {
		return nil, fmt.Errorf("read API server version: %w", err)
	}
	sv, err := version.Parse(svStr)
	if err != nil {
		return nil, fmt.Errorf("parse API server version %q: %w", svStr, err)
	}
	obs.ServerVersion = sv

	lv, lerr := cl.LocalVersion(ctx)
	if lerr != nil {
		obs.LocalKubectlError = lerr.Error()
	} else if parsed, perr := version.Parse(lv); perr != nil {
		obs.LocalKubectlError = fmt.Sprintf("parse local kubectl version %q: %v", lv, perr)
	} else {
		obs.LocalKubectl = parsed
	}
	endpoint, endpointErr := cl.ServerEndpoint(ctx)
	if endpointErr != nil {
		obs.ServerEndpointError = endpointErr.Error()
	} else {
		obs.ServerEndpoint = strings.TrimSpace(endpoint)
	}

	nodes, err := cl.Nodes(ctx)
	if err != nil {
		return nil, fmt.Errorf("list cluster nodes: %w", err)
	}
	obs.ClusterNodes = nodes

	var checks []health.Result
	checks = append(checks, inventoryChecks(rt, nodes)...)
	endpointResults := endpointChecks(ctx, rt, nodes, obs.ServerEndpoint, obs.ServerEndpointError, rt.Config.Cluster.KubeconfigEndpointPolicy)
	checks = append(checks, endpointResults...)
	obs.ExecutionRecommendations = executionRecommendations(endpointResults)

	// Per-node facts, keyring and package resolution.
	for _, n := range rt.Nodes {
		ex, ok := execs[n.Name]
		if !ok {
			return nil, fmt.Errorf("no executor configured for node %s", n.Name)
		}
		repoMgr := newRepoManager(ex, n.Name, rt.Config, log)
		facts, err := probeFacts(ctx, ex, n, rt.Config, repoMgr, log)
		if err != nil {
			return nil, fmt.Errorf("node %s: %w", n.Name, err)
		}
		keyringSHA, err := repoMgr.CheckKeyring(ctx)
		if err != nil {
			return nil, fmt.Errorf("node %s: %w", n.Name, err)
		}
		facts.KeyringSHA256 = keyringSHA
		if len(rt.Config.Repo.AllowedKeyFingerprints) > 0 {
			if err := verifyKeyFingerprints(ctx, repoMgr, rt.Config.Repo.AllowedKeyFingerprints); err != nil {
				return nil, fmt.Errorf("node %s: %w", n.Name, err)
			}
		}
		exact, err := resolveNodePackages(ctx, repoMgr, rt.Config, n, target)
		if err != nil {
			return nil, fmt.Errorf("node %s: %w", n.Name, err)
		}
		obs.Facts[n.Name] = facts
		obs.Packages[n.Name] = exact
		checks = append(checks, health.Result{
			ID: "repo/" + n.Name, Title: "Package availability (" + n.Name + ")",
			Status: health.PASS, Severity: health.SeverityBlocking,
			Detail:   formatPackages(exact),
			Evidence: []string{"keyring sha256 " + keyringSHA},
		})
	}

	engine := health.New(cl, rt.Config, target, log)
	checks = append(checks, engine.SystemChecks(obs.Facts)...)
	checks = append(checks, engine.ClusterChecks(ctx)...)
	checks = append(checks, engine.CiliumChecks(ctx)...)
	checks = append(checks, engine.PackageVersionChecks(obs.Facts)...)
	checks = append(checks, versionChecks(ctx, cl, rt, obs, opts.Strict, target)...)
	checks = append(checks, kubeProxyChecks(ctx, cl, rt.Config)...)

	// etcd.
	if etcdChecker == nil {
		if rt.Config.Etcd.HealthcheckRequired {
			checks = append(checks, health.Result{
				ID: "etcd/health", Title: "etcd health", Status: health.FAIL, Severity: health.SeverityBlocking,
				Detail: "no etcd checker is available (ETCD_TYPE=" + string(rt.Config.Etcd.Type) + ")",
			})
		}
	} else {
		h, herr := etcdChecker.Health(ctx)
		switch {
		case herr != nil:
			checks = append(checks, health.Result{ID: "etcd/health", Title: "etcd health", Status: health.FAIL, Severity: health.SeverityBlocking, Detail: herr.Error()})
		case h.Ready() != nil:
			checks = append(checks, health.Result{ID: "etcd/health", Title: "etcd health", Status: health.FAIL, Severity: health.SeverityBlocking, Detail: h.Ready().Error()})
		default:
			obs.Etcd = h
			checks = append(checks, health.Result{
				ID: "etcd/health", Title: "etcd health", Status: health.PASS, Severity: health.SeverityBlocking,
				Detail:   fmt.Sprintf("%d/%d members healthy, quorum %d, leader %d", h.HealthyCount(), len(h.Members), h.Quorum, h.LeaderID),
				Evidence: etcdEvidence(h),
			})
		}
	}

	obs.Checks = checks
	obs.Risks = collectRisks(ctx, cl, rt)
	obs.Risks = append(obs.Risks, obs.ExecutionRecommendations...)
	return obs, nil
}

// Observe is the lighter read-only check used by resume.
func Observe(ctx context.Context, rt *config.Runtime, target version.Version,
	cl cluster.Client, etcdChecker etcd.Checker, log *slog.Logger) (*Observation, error) {

	start, err := rt.Config.Cluster.StageStart(target)
	if err != nil {
		return nil, err
	}
	obs := &Observation{Target: target, ExpectedStart: start}
	svStr, err := cl.ServerVersion(ctx)
	if err != nil {
		return nil, fmt.Errorf("read API server version: %w", err)
	}
	sv, err := version.Parse(svStr)
	if err != nil {
		return nil, err
	}
	obs.ServerVersion = sv
	lv, lerr := cl.LocalVersion(ctx)
	if lerr != nil {
		obs.LocalKubectlError = lerr.Error()
	} else if parsed, perr := version.Parse(lv); perr != nil {
		obs.LocalKubectlError = fmt.Sprintf("parse local kubectl version %q: %v", lv, perr)
	} else {
		obs.LocalKubectl = parsed
	}
	endpoint, endpointErr := cl.ServerEndpoint(ctx)
	if endpointErr != nil {
		obs.ServerEndpointError = endpointErr.Error()
	} else {
		obs.ServerEndpoint = strings.TrimSpace(endpoint)
	}
	nodes, err := cl.Nodes(ctx)
	if err != nil {
		return nil, err
	}
	obs.ClusterNodes = nodes

	var checks []health.Result
	engine := health.New(cl, rt.Config, target, log)
	checks = append(checks, engine.ClusterChecks(ctx)...)
	checks = append(checks, versionChecks(ctx, cl, rt, obs, false, target)...)
	endpointResults := endpointChecks(ctx, rt, nodes, obs.ServerEndpoint, obs.ServerEndpointError, rt.Config.Cluster.KubeconfigEndpointPolicy)
	checks = append(checks, endpointResults...)
	obs.ExecutionRecommendations = executionRecommendations(endpointResults)
	if rt.Config.Etcd.HealthcheckRequired {
		if etcdChecker == nil {
			checks = append(checks, health.Result{ID: "etcd/health", Title: "etcd health", Status: health.NOT_CHECKED,
				Severity: health.SeverityBlocking, Detail: "etcd health is required but no etcd checker is configured"})
		} else {
			h, herr := etcdChecker.Health(ctx)
			if herr != nil {
				checks = append(checks, health.Result{ID: "etcd/health", Title: "etcd health", Status: health.FAIL, Severity: health.SeverityBlocking, Detail: herr.Error()})
			} else if h == nil {
				checks = append(checks, health.Result{ID: "etcd/health", Title: "etcd health", Status: health.NOT_CHECKED,
					Severity: health.SeverityBlocking, Detail: "etcd health checker returned no observation"})
			} else if rerr := h.Ready(); rerr != nil {
				checks = append(checks, health.Result{ID: "etcd/health", Title: "etcd health", Status: health.FAIL, Severity: health.SeverityBlocking, Detail: rerr.Error()})
			} else {
				obs.Etcd = h
				checks = append(checks, health.Result{ID: "etcd/health", Title: "etcd health", Status: health.PASS, Severity: health.SeverityBlocking,
					Detail: fmt.Sprintf("%d/%d members healthy", h.HealthyCount(), len(h.Members)), Evidence: etcdEvidence(h)})
			}
		}
	}
	obs.Checks = checks
	return obs, nil
}

func etcdEvidence(h *etcd.Health) []string {
	var out []string
	for _, m := range h.Members {
		role := ""
		if m.IsLeader {
			role = " (leader)"
		}
		out = append(out, fmt.Sprintf("%s %s healthy=%t%s", m.Name, m.Endpoint, m.Healthy, role))
	}
	return out
}

func newRepoManager(ex executor.Executor, node string, cfg *config.Config, log *slog.Logger) *repository.Manager {
	return repository.New(ex, node, repository.Options{
		RepoBase:           cfg.Repo.BaseURL,
		KeyringPath:        cfg.Repo.KeyringPath,
		SourceFilePath:     cfg.Repo.SourceFilePath,
		APTUpdateRetries:   cfg.Repo.APTUpdateRetries,
		APTTimeout:         cfg.Repo.APTCommandTimeout,
		LockTimeoutSeconds: cfg.Repo.LockTimeoutSeconds,
	}, log)
}

const probeScript = `set -eu
. /etc/os-release
printf 'os_id=%s\n' "$(printf '%s' "${ID:-unknown}" | tr '[:upper:]' '[:lower:]')"
printf 'os_version=%s\n' "${VERSION_ID:-unknown}"
printf 'arch=%s\n' "$(uname -m)"
printf 'cgroup=%s\n' "$(stat -fc %T /sys/fs/cgroup 2>/dev/null || echo unknown)"
printf 'ntp=%s\n' "$(timedatectl show -p NTPSynchronized --value 2>/dev/null || echo unknown)"
printf 'containerd=%s\n' "$(systemctl is-active containerd 2>/dev/null || echo unknown)"
if command -v crictl >/dev/null 2>&1; then
  if crictl --runtime-endpoint unix:///run/containerd/containerd.sock info >/dev/null 2>&1; then
    printf 'cri=ok\n'
  else
    printf 'cri=fail\n'
  fi
elif [ -S /run/containerd/containerd.sock ]; then
  printf 'cri=ok\n'
else
  printf 'cri=missing\n'
fi
avail=$(df -B1 --output=avail /var/lib/kubelet /var/lib/etcd / 2>/dev/null | tail -n +2 | sort -n | head -1)
printf 'disk_avail=%s\n' "${avail:-0}"
`

func probeFacts(ctx context.Context, ex executor.Executor, node config.Node, cfg *config.Config, repoMgr *repository.Manager, log *slog.Logger) (health.Facts, error) {
	f := health.Facts{
		Name:   node.Name,
		Holds:  map[string]bool{},
		Arch:   "unknown",
		Cgroup: "unknown",
	}
	cmd := executor.Command{
		Op:         executor.OpProbe,
		Path:       "/bin/bash",
		Args:       []string{"-c", probeScript},
		Timeout:    cfg.Exec.ProbeTimeout,
		KillRemote: true,
	}
	res, err := runReadOnlyCommand(ctx, ex, log, node.Name, cmd)
	if err != nil {
		return f, fmt.Errorf("probe: %w", err)
	}
	kv := parseKV(res.Stdout)
	f.OSID = kv["os_id"]
	f.OSVersion = kv["os_version"]
	f.Arch = kv["arch"]
	f.Cgroup = kv["cgroup"]
	f.NTPSynchronized = kv["ntp"]
	f.ContainerdActive = kv["containerd"] == "active"
	f.CRIOK = kv["cri"] == "ok"
	if n, err := strconv.ParseInt(kv["disk_avail"], 10, 64); err == nil {
		f.DiskAvailBytes = n
	}

	for _, p := range []string{"kubeadm", "kubelet", "kubectl"} {
		v, err := repoMgr.PackageVersion(ctx, p)
		if err != nil {
			return f, err
		}
		switch p {
		case "kubeadm":
			f.KubeadmPackage = v
		case "kubelet":
			f.KubeletPackage = v
		case "kubectl":
			f.KubectlPackage = v
		}
	}
	if f.KubeadmPackage != "" {
		out, err := runReadOnlyCommand(ctx, ex, log, node.Name, executor.Command{
			Op:      executor.OpKubeadmVersion,
			Path:    "kubeadm",
			Args:    []string{"version", "-o", "short"},
			Timeout: 30 * time.Second,
		})
		if err == nil {
			f.KubeadmVersion = strings.TrimSpace(out.Stdout)
		}
	}
	holds, err := repoMgr.HoldState(ctx, []string{"kubeadm", "kubelet", "kubectl"})
	if err != nil {
		return f, err
	}
	f.Holds = holds
	if line, rerr := repoMgr.ReadSource(ctx); rerr == nil {
		f.RepoLine = strings.TrimSpace(line)
	}
	return f, nil
}

// runReadOnlyCommand applies the shared bounded retry policy to a
// remote observation. It is intentionally not used for any mutation op.
func runReadOnlyCommand(ctx context.Context, ex executor.Executor, log *slog.Logger, node string, cmd executor.Command) (*executor.Result, error) {
	if log == nil {
		log = slog.Default()
	}
	command := cmd.Desc
	if command == "" {
		command = executor.Display(cmd.Path, cmd.Args...)
	}
	var result *executor.Result
	outcome, err := retry.Do(ctx, retry.PolicyForTimeout(retry.ObservationPolicy, cmd.Timeout), command,
		func(attemptCtx context.Context) error {
			var runErr error
			result, runErr = ex.Run(attemptCtx, cmd)
			if runErr != nil {
				return runErr
			}
			if result == nil {
				return fmt.Errorf("%s returned no command result", command)
			}
			if !result.OK() {
				return fmt.Errorf("%s failed (exit %d): %s", command, result.ExitCode, tail(result.Stderr, 400))
			}
			return nil
		}, retry.IsTransientObservation, func(event retry.Event) {
			log.Warn("transient read-only host observation failure; retrying",
				"node", node, "command", command, "attempt", event.Attempt,
				"next_attempt", event.Attempt+1, "delay", event.Delay, "error", event.Err)
		})
	if err != nil {
		return result, err
	}
	if outcome.Attempts > 1 {
		log.Info("read-only host observation recovered", "node", node, "command", command,
			"attempts", outcome.Attempts, "duration", outcome.Elapsed.Round(time.Millisecond))
	}
	return result, nil
}

func parseKV(out string) map[string]string {
	m := map[string]string{}
	for _, line := range strings.Split(out, "\n") {
		line = strings.TrimSpace(line)
		if line == "" {
			continue
		}
		if k, v, ok := strings.Cut(line, "="); ok {
			m[strings.TrimSpace(k)] = strings.TrimSpace(v)
		}
	}
	return m
}

func verifyKeyFingerprints(ctx context.Context, m *repository.Manager, allowed []string) error {
	fps, err := m.KeyringFingerprints(ctx)
	if err != nil {
		return fmt.Errorf("read APT keyring fingerprints: %w", err)
	}
	present := map[string]bool{}
	for _, fp := range fps {
		present[normalizeFingerprint(fp)] = true
	}
	for _, want := range allowed {
		if !present[normalizeFingerprint(want)] {
			return fmt.Errorf("APT keyring does not contain the configured fingerprint %s", want)
		}
	}
	return nil
}

func normalizeFingerprint(s string) string {
	s = strings.ToUpper(strings.TrimSpace(s))
	return strings.ReplaceAll(s, ":", "")
}

func resolveNodePackages(ctx context.Context, m *repository.Manager, cfg *config.Config, node config.Node, target version.Version) (map[string]string, error) {
	pkgs := []string{"kubeadm", "kubelet"}
	if !node.IsWorker() || cfg.Worker.InstallKubectl {
		pkgs = append(pkgs, "kubectl")
	}
	policies, err := m.ResolveIsolated(ctx, target, pkgs)
	if err != nil {
		return nil, err
	}
	out := map[string]string{}
	for _, p := range pkgs {
		pol, ok := policies[p]
		if !ok {
			return nil, fmt.Errorf("no APT policy entry for %s", p)
		}
		exact, err := repository.SelectExact(pol, target)
		if err != nil {
			return nil, err
		}
		out[p] = exact
	}
	return out, nil
}

// --- checks ------------------------------------------------------------------

func versionChecks(ctx context.Context, cl cluster.Client, rt *config.Runtime, obs *Observation, strict bool, target version.Version) []health.Result {
	var out []health.Result
	expected := obs.ExpectedStart
	if expected.IsZero() {
		expected = rt.Config.Cluster.ExpectedCurrent
	}

	if strict {
		if !obs.ServerVersion.Equal(expected) {
			out = append(out, health.Result{
				ID: "preflight/apiserver", Title: "Preflight: current API server version", Status: health.FAIL, Severity: health.SeverityBlocking,
				Detail: fmt.Sprintf("cluster reports %s but this stage must start from %s", obs.ServerVersion, expected),
			})
		} else {
			out = append(out, health.Result{ID: "preflight/apiserver", Title: "Preflight: current API server version", Status: health.PASS, Detail: obs.ServerVersion.String()})
		}
	}

	if obs.LocalKubectl.IsZero() {
		detail := "local kubectl version could not be determined"
		if obs.LocalKubectlError != "" {
			detail += ": " + obs.LocalKubectlError
		}
		out = append(out, health.Result{
			ID: "version/kubectl", Title: "Local kubectl skew", Status: health.NOT_CHECKED,
			Severity: health.SeverityBlocking, Detail: detail,
		})
	} else if err := version.CheckKubectl(obs.LocalKubectl, obs.ServerVersion); err != nil {
		out = append(out, health.Result{
			ID: "version/kubectl", Title: "Local kubectl skew", Status: health.FAIL,
			Severity: health.SeverityBlocking, Detail: err.Error(),
		})
	} else {
		out = append(out, health.Result{ID: "version/kubectl", Title: "Local kubectl skew", Status: health.PASS, Detail: obs.LocalKubectl.String()})
	}

	// Every node must be on the expected current stage before a new
	// minor upgrade starts. During resume, mixed versions are expected and
	// are reconciled by per-step verification instead.
	if strict {
		for _, n := range obs.ClusterNodes {
			v, perr := version.Parse(n.KubeletVersion)
			if perr != nil {
				out = append(out, health.Result{
					ID: "version/kubelet/" + n.Name, Title: "kubelet version (" + n.Name + ")",
					Status: health.FAIL, Severity: health.SeverityBlocking,
					Detail: "unparseable " + n.KubeletVersion,
				})
				continue
			}
			if err := version.CheckKubelet(obs.ServerVersion, v); err != nil {
				out = append(out, health.Result{
					ID: "version/kubelet/" + n.Name, Title: "kubelet version (" + n.Name + ")",
					Status: health.FAIL, Severity: health.SeverityBlocking, Detail: err.Error(),
				})
			}
			if v.Minor != expected.Minor {
				out = append(out, health.Result{
					ID: "version/start/" + n.Name, Title: "Stage start consistency (" + n.Name + ")",
					Status: health.FAIL, Severity: health.SeverityBlocking,
					Detail: fmt.Sprintf("kubelet is %s but the stage starts at %s; if a previous upgrade was interrupted, use `k8s-upgrade resume --version %s`", v, expected, target),
				})
			}
			if v.Minor == expected.Minor && v.Patch != expected.Patch {
				out = append(out, health.Result{
					ID: "version/patch/" + n.Name, Title: "Patch drift (" + n.Name + ")",
					Status: health.FAIL, Severity: health.SeverityWarning,
					Detail: fmt.Sprintf("kubelet patch %s differs from expected current %s", v, expected),
				})
			}
		}
	}

	var apiservers []version.Version
	var controlPlanes []cluster.Node
	for _, n := range obs.ClusterNodes {
		if n.IsControlPlane {
			controlPlanes = append(controlPlanes, n)
		}
	}
	expectedControlPlanes := len(rt.ControlPlanes())
	if expectedControlPlanes == 0 || len(controlPlanes) != expectedControlPlanes {
		out = append(out, health.Result{
			ID: "version/controlplane-count", Title: "Control-plane node observation", Status: health.FAIL,
			Severity: health.SeverityBlocking,
			Detail: fmt.Sprintf("observed %d control-plane nodes but inventory expects %d; API server versions cannot be fully verified", len(controlPlanes), expectedControlPlanes),
		})
	}
	for _, n := range controlPlanes {
		id := "version/apiserver/" + n.Name
		image, err := cl.PodImage(ctx, "kube-system", "kube-apiserver-"+n.Name)
		if err != nil {
			out = append(out, health.Result{ID: id, Title: "API server version (" + n.Name + ")", Status: health.NOT_CHECKED,
				Severity: health.SeverityBlocking, Detail: "cannot read kube-apiserver pod: " + err.Error()})
			continue
		}
		if strings.TrimSpace(image) == "" {
			out = append(out, health.Result{ID: id, Title: "API server version (" + n.Name + ")", Status: health.NOT_CHECKED,
				Severity: health.SeverityBlocking, Detail: "kube-apiserver image is empty"})
			continue
		}
		tag := cluster.ImageTag(image)
		if tag == "" {
			out = append(out, health.Result{ID: id, Title: "API server version (" + n.Name + ")", Status: health.NOT_CHECKED,
				Severity: health.SeverityBlocking, Detail: fmt.Sprintf("cannot extract a version tag from image %q", image)})
			continue
		}
		v, perr := version.Parse(tag)
		if perr != nil {
			out = append(out, health.Result{ID: id, Title: "API server version (" + n.Name + ")", Status: health.NOT_CHECKED,
				Severity: health.SeverityBlocking, Detail: fmt.Sprintf("cannot parse image version %q: %v", tag, perr)})
			continue
		}
		apiservers = append(apiservers, v)
		out = append(out, health.Result{ID: id, Title: "API server version (" + n.Name + ")", Status: health.PASS, Detail: v.String()})
	}
	if expectedControlPlanes > 0 && len(apiservers) == expectedControlPlanes {
		if err := version.CheckHA(apiservers); err != nil {
			out = append(out, health.Result{ID: "version/ha", Title: "HA API server skew", Status: health.FAIL, Severity: health.SeverityBlocking, Detail: err.Error()})
		} else {
			out = append(out, health.Result{ID: "version/ha", Title: "HA API server skew", Status: health.PASS, Detail: fmt.Sprintf("%d API servers within one minor", len(apiservers))})
		}
	} else {
		out = append(out, health.Result{ID: "version/ha", Title: "HA API server skew", Status: health.NOT_CHECKED,
			Severity: health.SeverityBlocking,
			Detail: fmt.Sprintf("only %d of %d API server versions were verified; HA skew check is incomplete", len(apiservers), expectedControlPlanes)})
	}
	return out
}

func inventoryChecks(rt *config.Runtime, nodes []cluster.Node) []health.Result {
	var out []health.Result
	byName := map[string]cluster.Node{}
	for _, n := range nodes {
		byName[n.Name] = n
	}
	inventory := map[string]bool{}
	for _, n := range rt.Nodes {
		inventory[n.Name] = true
		cn, ok := byName[n.Name]
		switch {
		case !ok:
			out = append(out, health.Result{
				ID: "inventory/" + n.Name, Title: "Inventory node exists (" + n.Name + ")", Status: health.FAIL, Severity: health.SeverityBlocking,
				Detail: "inventory node is not present in the Kubernetes cluster",
			})
		case n.IsControlPlane() && !cn.IsControlPlane:
			out = append(out, health.Result{
				ID: "inventory/" + n.Name, Title: "Inventory role (" + n.Name + ")", Status: health.FAIL, Severity: health.SeverityBlocking,
				Detail: "inventory marks this node as control-plane but the Node object is not labeled control-plane",
			})
		case n.IsWorker() && cn.IsControlPlane:
			out = append(out, health.Result{
				ID: "inventory/" + n.Name, Title: "Inventory role (" + n.Name + ")", Status: health.FAIL, Severity: health.SeverityBlocking,
				Detail: "inventory marks this node as worker but the Node object is a control plane",
			})
		default:
			out = append(out, health.Result{ID: "inventory/" + n.Name, Title: "Inventory node (" + n.Name + ")", Status: health.PASS, Detail: n.Address})
		}
	}
	for _, n := range nodes {
		if inventory[n.Name] {
			continue
		}
		if rt.Config.Exec.AllowPartialInventory {
			out = append(out, health.Result{
				ID: "inventory/extra/" + n.Name, Title: "Node not in inventory (" + n.Name + ")", Status: health.FAIL, Severity: health.SeverityWarning,
				Detail: "ALLOW_PARTIAL_INVENTORY is enabled; this node will not be upgraded",
			})
		} else {
			out = append(out, health.Result{
				ID: "inventory/extra/" + n.Name, Title: "Node not in inventory (" + n.Name + ")", Status: health.FAIL, Severity: health.SeverityBlocking,
				Detail: "cluster node is missing from inventory; set ALLOW_PARTIAL_INVENTORY=true to override",
			})
		}
	}
	return out
}

func endpointChecks(ctx context.Context, rt *config.Runtime, nodes []cluster.Node, endpoint, readErr string, policy config.KubeconfigEndpointPolicy) []health.Result {
	blocking := health.SeverityBlocking
	result := func(status health.Status, detail string) []health.Result {
		return []health.Result{{ID: "endpoint", Title: "Kubeconfig endpoint", Status: status, Severity: blocking, Detail: detail}}
	}
	if readErr != "" {
		return result(health.NOT_CHECKED, "cannot read kubeconfig API server endpoint: "+readErr)
	}
	if strings.TrimSpace(endpoint) == "" {
		return result(health.NOT_CHECKED, "kubeconfig server endpoint is empty")
	}
	u, err := url.Parse(endpoint)
	if err != nil || u.Scheme != "https" || u.Hostname() == "" {
		return result(health.FAIL, "invalid kubeconfig API server endpoint "+endpoint+"; expected an https URL with a host")
	}
	host := strings.TrimSpace(u.Hostname())

	// Do not relax endpoint validation until the complete control-plane
	// inventory has been proven consistent with the live cluster.
	inventoryCP := map[string]bool{}
	for _, n := range rt.Nodes {
		if n.IsControlPlane() {
			inventoryCP[n.Name] = true
		}
	}
	clusterCP := map[string]cluster.Node{}
	for _, n := range nodes {
		if n.IsControlPlane {
			clusterCP[n.Name] = n
		}
	}
	if len(inventoryCP) == 0 || len(inventoryCP) != len(clusterCP) {
		return result(health.NOT_CHECKED, fmt.Sprintf("cannot determine a consistent control-plane topology: inventory has %d control-plane nodes but the cluster reports %d", len(inventoryCP), len(clusterCP)))
	}
	for name := range inventoryCP {
		if _, ok := clusterCP[name]; !ok {
			return result(health.NOT_CHECKED, fmt.Sprintf("control-plane inventory does not match the cluster: node %s is not observed as a control plane", name))
		}
	}
	singleControlPlane := len(clusterCP) == 1

	directResult := func(name, description string) []health.Result {
		if singleControlPlane {
			return result(health.PASS, fmt.Sprintf("%s; direct access is allowed for a single-control-plane cluster, but a stable API endpoint is recommended before adding control-plane nodes", description))
		}
		if policy == config.EndpointPolicyAllowDirectControlPlane {
			return []health.Result{{
				ID: "endpoint", Title: "Kubeconfig endpoint", Status: health.PASS,
				Severity: health.SeverityWarning,
				Detail: fmt.Sprintf("WARNING: %s; KUBECONFIG_ENDPOINT_POLICY=%q explicitly allows this degraded single-endpoint mode. The endpoint has no automatic failover.",
					description, config.EndpointPolicyAllowDirectControlPlane),
			}}
		}
		return result(health.FAIL, fmt.Sprintf("%s; multi-control-plane clusters require a stable API load balancer/VIP", description))
	}

	controlPlaneIPs := map[string]string{}
	for _, n := range rt.Nodes {
		if !n.IsControlPlane() {
			continue
		}
		if ip := net.ParseIP(n.Address); ip != nil {
			controlPlaneIPs[ip.String()] = n.Name
		}
		if strings.EqualFold(host, n.Address) || strings.EqualFold(host, n.Name) {
			return directResult(n.Name, fmt.Sprintf("kubeconfig points directly at control-plane node %s (%s)", n.Name, host))
		}
	}
	for _, n := range clusterCP {
		if n.InternalIP != "" {
			if ip := net.ParseIP(n.InternalIP); ip != nil {
				controlPlaneIPs[ip.String()] = n.Name
			}
			if strings.EqualFold(host, n.InternalIP) {
				return directResult(n.Name, fmt.Sprintf("kubeconfig points directly at control-plane node %s (%s)", n.Name, host))
			}
		}
		if strings.EqualFold(host, n.Name) {
			return directResult(n.Name, fmt.Sprintf("kubeconfig points directly at control-plane node %s (%s)", n.Name, host))
		}
	}

	endpointIPs, resolveErr := resolveEndpointIPs(ctx, host)
	if resolveErr != nil {
		return result(health.MANUAL, fmt.Sprintf("cannot resolve API endpoint host %q to verify it is not a control-plane address: %v", host, resolveErr))
	}
	for _, ip := range endpointIPs {
		if name, found := controlPlaneIPs[ip.String()]; found {
			return directResult(name, fmt.Sprintf("kubeconfig endpoint %s resolves to control-plane node %s (%s)", endpoint, name, ip))
		}
	}
	return result(health.PASS, endpoint)
}

// executionRecommendations turns an explicitly accepted degraded API endpoint
// into concrete operator guidance. It is intentionally empty for ordinary HA
// endpoints and for any endpoint check that still blocks preflight.
func executionRecommendations(endpointResults []health.Result) []string {
	for _, check := range endpointResults {
		if check.ID != "endpoint" || check.Status != health.PASS || check.Severity != health.SeverityWarning {
			continue
		}
		return []string{
			check.Detail,
			"All kup kubectl/API observations continue to use this one kubeconfig endpoint; kup does not automatically fail over to another control-plane node.",
			"Before execution, verify SSH and out-of-band console access to the other control-plane nodes, and keep the verified etcd snapshot outside the cluster.",
			"When the selected endpoint node restarts kube-apiserver, API operations may be temporarily unavailable. kup must wait for that same endpoint and the configured recovery health window to recover before continuing.",
			"If the endpoint node does not recover within NODE_RECOVERY_TIMEOUT, kup stops. Restore a working endpoint and verify its TLS certificate SAN/connectivity before using resume; do not assume another API server is an interchangeable endpoint.",
		}
	}
	return nil
}

func resolveEndpointIPs(ctx context.Context, host string) ([]net.IP, error) {
	if ip := net.ParseIP(host); ip != nil {
		return []net.IP{ip}, nil
	}
	addrs, err := net.DefaultResolver.LookupIPAddr(ctx, host)
	if err != nil {
		return nil, err
	}
	if len(addrs) == 0 {
		return nil, fmt.Errorf("DNS lookup returned no addresses")
	}
	out := make([]net.IP, 0, len(addrs))
	for _, addr := range addrs {
		out = append(out, addr.IP)
	}
	return out, nil
}

func kubeProxyChecks(ctx context.Context, cl cluster.Client, cfg *config.Config) []health.Result {
	pods, err := cl.Pods(ctx, "kube-system")
	if err != nil {
		return []health.Result{{ID: "addon/kube-proxy", Title: "kube-proxy addon", Status: health.NOT_CHECKED, Detail: err.Error()}}
	}
	found := false
	for _, p := range pods {
		if strings.HasPrefix(p.Name, "kube-proxy-") || p.Labels["k8s-app"] == "kube-proxy" {
			found = true
			break
		}
	}
	skipping := false
	for _, p := range cfg.Exec.KubeadmSkipPhases {
		if p == "addon/kube-proxy" {
			skipping = true
		}
	}
	if found {
		return []health.Result{{ID: "addon/kube-proxy", Title: "kube-proxy addon", Status: health.PASS, Detail: "kube-proxy DaemonSet pods present"}}
	}
	if !skipping {
		return []health.Result{{
			ID: "addon/kube-proxy", Title: "kube-proxy addon", Status: health.FAIL, Severity: health.SeverityBlocking,
			Detail: "no kube-proxy found (Cilium kube-proxy replacement). kubeadm upgrade apply would recreate the addon; add addon/kube-proxy to KUBEADM_SKIP_PHASES",
		}}
	}
	return []health.Result{{ID: "addon/kube-proxy", Title: "kube-proxy addon", Status: health.PASS, Detail: "absent and addon/kube-proxy is skipped"}}
}

func collectRisks(ctx context.Context, cl cluster.Client, rt *config.Runtime) []string {
	risks := []string{
		"kubeadm itself upgrades the etcd static pod and CoreDNS addon as part of its upgrade phases; this tool takes and verifies an etcd snapshot first.",
		"drain uses the eviction API and respects PodDisruptionBudgets; the tool never bypasses a PDB, emptydir protection, or uses --force unless configured.",
		"containerd, Cilium, Prometheus and other addons are not upgraded by this tool.",
		"if a worker hosts single-replica workloads without a controller, eviction can cause an outage; review the workload list before approving.",
	}
	if len(rt.Workers()) > 0 {
		risks = append(risks, fmt.Sprintf("%d worker(s) are upgraded serially; each drain may take up to %s.", len(rt.Workers()), rt.Config.Drain.Timeout))
	}
	if data, err := cl.GetJSON(ctx, "pods", "-A"); err == nil {
		var list struct {
			Items []struct {
				Metadata struct {
					Name            string            `json:"name"`
					Namespace       string            `json:"namespace"`
					OwnerReferences []json.RawMessage `json:"ownerReferences"`
					Annotations     map[string]string `json:"annotations"`
				} `json:"metadata"`
				Spec struct {
					NodeName string `json:"nodeName"`
				} `json:"spec"`
			} `json:"items"`
		}
		if json.Unmarshal(data, &list) == nil {
			var bare []string
			for _, p := range list.Items {
				if len(p.Metadata.OwnerReferences) > 0 || p.Metadata.Namespace == "kube-system" {
					continue
				}
				if p.Metadata.Annotations["kubernetes.io/config.mirror"] != "" {
					continue
				}
				bare = append(bare, p.Metadata.Namespace+"/"+p.Metadata.Name)
			}
			sort.Strings(bare)
			if len(bare) > 0 {
				if len(bare) > 10 {
					bare = append(bare[:10], fmt.Sprintf("... and %d more", len(bare)-10))
				}
				risks = append(risks, "pods without a controller will block drain: "+strings.Join(bare, ", "))
			}
		}
	}
	return risks
}
