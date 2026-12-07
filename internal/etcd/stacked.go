package etcd

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"time"

	"k8s-upgrade/internal/cluster"
	"k8s-upgrade/internal/executor"
	"k8s-upgrade/internal/retry"
)

const (
	etcdCertDir       = "/etc/kubernetes/pki/etcd"
	etcdCAFile        = etcdCertDir + "/ca.crt"
	etcdServerCert    = etcdCertDir + "/server.crt"
	etcdServerKey     = etcdCertDir + "/server.key"
	etcdSnapshotPodNS = "kube-system"
)

// Stacked checks etcd members that run as static pods on control plane nodes.
type Stacked struct {
	cluster    cluster.Client
	execs      map[string]executor.Executor
	cpNodes    []string
	requireAll bool
	method     string
	timeout    time.Duration
	log        *slog.Logger
}

func NewStacked(cl cluster.Client, execs map[string]executor.Executor, cpNodes []string, requireAll bool, method string, timeout time.Duration, log *slog.Logger) *Stacked {
	if log == nil {
		log = slog.Default()
	}
	if timeout <= 0 {
		timeout = 10 * time.Minute
	}
	return &Stacked{cluster: cl, execs: execs, cpNodes: cpNodes, requireAll: requireAll, method: method, timeout: timeout, log: log}
}

func (s *Stacked) Type() Type { return TypeStacked }

type etcdStatus struct {
	Endpoint string `json:"Endpoint"`
	Status   *struct {
		Header struct {
			MemberID uint64 `json:"member_id"`
		} `json:"header"`
		Version string `json:"version"`
		DBSize  int64  `json:"dbSize"`
		Leader  uint64 `json:"leader"`
	} `json:"Status"`
	Error string `json:"error"`
}

type etcdMemberList struct {
	Members []struct {
		ID         uint64   `json:"ID"`
		Name       string   `json:"name"`
		ClientURLs []string `json:"clientURLs"`
	} `json:"members"`
}

func (s *Stacked) Health(ctx context.Context) (*Health, error) {
	pod, err := s.etcdPod(ctx)
	if err != nil {
		return nil, err
	}
	statusOut, err := s.etcdctl(ctx, pod, "endpoint", "status", "--cluster", "-w", "json")
	if err != nil {
		return nil, err
	}
	members, err := parseEtcdStatus(statusOut)
	if err != nil {
		return nil, fmt.Errorf("parse etcd endpoint status: %w", err)
	}
	// Member identity is a safety requirement: without a complete name map,
	// the orchestrator cannot prove that the control-plane node being changed
	// has a healthy local etcd member.
	listOut, err := s.etcdctl(ctx, pod, "member", "list", "-w", "json")
	if err != nil {
		return nil, fmt.Errorf("read etcd member list: %w", err)
	}
	if err := applyMemberNames(members, listOut); err != nil {
		return nil, fmt.Errorf("map etcd members: %w", err)
	}
	if len(members) != len(s.cpNodes) {
		return nil, fmt.Errorf("etcd reports %d members but inventory has %d stacked control-plane nodes", len(members), len(s.cpNodes))
	}
	byName := make(map[string]bool, len(members))
	for _, member := range members { byName[member.Name] = true }
	for _, node := range s.cpNodes {
		if !byName[node] {
			return nil, fmt.Errorf("etcd member for control-plane node %s was not discovered", node)
		}
	}
	h := NewHealth(members, s.requireAll)
	for _, m := range members {
		if m.IsLeader {
			h.LeaderID = m.ID
		}
	}
	return h, nil
}

func (s *Stacked) etcdPod(ctx context.Context) (string, error) {
	var failures []string
	for _, node := range s.cpNodes {
		name := "etcd-" + node
		pod, err := s.cluster.Pod(ctx, etcdSnapshotPodNS, name)
		if err != nil {
			failures = append(failures, name+": "+err.Error())
			continue
		}
		if pod.Phase != "Running" || !pod.Ready {
			failures = append(failures, fmt.Sprintf("%s is %s (ready=%t)", name, pod.Phase, pod.Ready))
			continue
		}
		if len(pod.Images) == 0 {
			failures = append(failures, name+": no container image reported")
			continue
		}
		return name, nil
	}
	return "", fmt.Errorf("no healthy etcd static Pod found on control-plane nodes (%v): %s", s.cpNodes, strings.Join(failures, "; "))
}

func (s *Stacked) etcdctl(ctx context.Context, pod string, args ...string) (string, error) {
	argv := []string{
		"/usr/local/bin/etcdctl",
		"--endpoints=https://127.0.0.1:2379",
		"--cacert=" + etcdCAFile,
		"--cert=" + etcdCertDir + "/healthcheck-client.crt",
		"--key=" + etcdCertDir + "/healthcheck-client.key",
	}
	argv = append(argv, args...)
	var output string
	command := "etcdctl " + strings.Join(args, " ")
	outcome, err := retry.Do(ctx, retry.PolicyForTimeout(retry.ObservationPolicy, 60*time.Second), command, func(attemptCtx context.Context) error {
		res, runErr := s.cluster.ExecInPod(attemptCtx, etcdSnapshotPodNS, pod, argv)
		if runErr != nil {
			return runErr
		}
		if res == nil || !res.OK() {
			if res == nil {
				return fmt.Errorf("%s returned no command result", command)
			}
			return fmt.Errorf("%s failed (exit %d): %s", command, res.ExitCode, strings.TrimSpace(res.Stderr))
		}
		output = res.Stdout
		return nil
	}, retry.IsTransientObservation, func(event retry.Event) {
		s.log.Warn("transient read-only etcd observation failure; retrying",
			"pod", pod, "command", command, "attempt", event.Attempt,
			"next_attempt", event.Attempt+1, "delay", event.Delay, "error", event.Err)
	})
	if err != nil {
		return "", err
	}
	if outcome.Attempts > 1 {
		s.log.Info("etcd observation recovered", "pod", pod, "command", command,
			"attempts", outcome.Attempts, "duration", outcome.Elapsed.Round(time.Millisecond))
	}
	return output, nil
}

func parseEtcdStatus(out string) ([]Member, error) {
	out = strings.TrimSpace(out)
	if out == "" {
		return nil, fmt.Errorf("empty etcd status output")
	}
	var items []etcdStatus
	if strings.HasPrefix(out, "{") {
		var single etcdStatus
		if err := json.Unmarshal([]byte(out), &single); err != nil {
			return nil, err
		}
		items = []etcdStatus{single}
	} else if err := json.Unmarshal([]byte(out), &items); err != nil {
		return nil, err
	}
	members := make([]Member, 0, len(items))
	for _, it := range items {
		m := Member{Endpoint: it.Endpoint, Error: it.Error}
		if it.Status != nil {
			m.ID = it.Status.Header.MemberID
			m.Version = it.Status.Version
			m.DBSize = it.Status.DBSize
			m.Healthy = it.Error == ""
		}
		members = append(members, m)
	}
	// Determine leader using the member IDs in the status payload.
	var leader uint64
	for _, it := range items {
		if it.Status != nil && it.Status.Leader != 0 {
			leader = it.Status.Leader
			break
		}
	}
	for i := range members {
		if leader != 0 && members[i].ID == leader {
			members[i].IsLeader = true
		}
	}
	return members, nil
}

func applyMemberNames(members []Member, listOut string) error {
	var list etcdMemberList
	if err := json.Unmarshal([]byte(listOut), &list); err != nil {
		return fmt.Errorf("parse etcd member list: %w", err)
	}
	if len(list.Members) == 0 {
		return fmt.Errorf("etcd member list is empty")
	}
	byID := map[uint64]string{}
	byURL := map[string]string{}
	for _, m := range list.Members {
		if m.Name == "" {
			return fmt.Errorf("etcd member %d has no name", m.ID)
		}
		byID[m.ID] = m.Name
		for _, u := range m.ClientURLs {
			byURL[u] = m.Name
		}
	}
	for i := range members {
		if name, ok := byID[members[i].ID]; ok && name != "" {
			members[i].Name = name
			continue
		}
		if name, ok := byURL[members[i].Endpoint]; ok && name != "" {
			members[i].Name = name
			continue
		}
		return fmt.Errorf("cannot map etcd status endpoint %s (member ID %d) to a named member", members[i].Endpoint, members[i].ID)
	}
	return nil
}

// UncertainSnapshotError means SSH lost confirmation while a remote etcd
// command may still be running. Do not retry automatically or remove its file.
type UncertainSnapshotError struct {
	RemotePath string
	Cause      error
}

func (e *UncertainSnapshotError) Error() string {
	return fmt.Sprintf("etcd snapshot outcome is uncertain; remote process may still be running and temporary file is retained at %s: %v",
		e.RemotePath, e.Cause)
}

func (e *UncertainSnapshotError) Unwrap() error { return e.Cause }

var (
	etcdctlVersionRE = regexp.MustCompile(`(?m)^etcdctl version:\s*v?([0-9]+\.[0-9]+\.[0-9]+)`)
	etcdutlVersionRE = regexp.MustCompile(`(?m)^etcdutl version:\s*v?([0-9]+\.[0-9]+\.[0-9]+)`)
)

// Snapshot runs etcdctl directly on a healthy control-plane host over SSH.
// The node-local file is transferred to kup's backup directory and removed
// from the node only after the local copy has passed SHA256/size verification.
func (s *Stacked) Snapshot(ctx context.Context, destDir, stage string) (*Snapshot, error) {
	switch s.method {
	case "", "auto", "host-etcdctl":
		// Auto now selects the host-installed etcdctl path. No helper Pod
		// fallback is attempted because it adds a second execution strategy
		// and depends on utilities that are absent from minimal etcd images.
	case "helper-pod":
		return nil, fmt.Errorf("ETCD_SNAPSHOT_METHOD=helper-pod is no longer supported; use auto or host-etcdctl")
	default:
		return nil, fmt.Errorf("unsupported ETCD_SNAPSHOT_METHOD %q; supported values are auto and host-etcdctl", s.method)
	}

	health, err := s.Health(ctx)
	if err != nil {
		return nil, fmt.Errorf("check etcd health before snapshot: %w", err)
	}
	if err := health.Ready(); err != nil {
		return nil, fmt.Errorf("etcd is not ready for snapshot: %w", err)
	}
	member, node, err := s.snapshotMember(health)
	if err != nil {
		return nil, err
	}

	ex, ok := s.execs[node]
	if !ok {
		return nil, fmt.Errorf("no executor for healthy control-plane node %s", node)
	}
	fetcher, ok := ex.(executor.FileFetcher)
	if !ok {
		return nil, fmt.Errorf("executor for control-plane node %s cannot transfer snapshot files", node)
	}

	etcdctlVersion, etcdutlVersion, err := probeHostSnapshotTools(ctx, ex)
	if err != nil {
		return nil, fmt.Errorf("snapshot tools on %s: %w", node, err)
	}
	if !sameEtcdMinor(etcdctlVersion, member.Version) {
		return nil, fmt.Errorf("host etcdctl version %s does not match running etcd %s on node %s", etcdctlVersion, member.Version, node)
	}

	healthScript := `set -eu
ETCDCTL="$(command -v etcdctl)"
ETCDCTL_API=3 "$ETCDCTL" --endpoints=https://127.0.0.1:2379 --cacert=` + executor.QuotePOSIX(etcdCAFile) +
		` --cert=` + executor.QuotePOSIX(etcdCertDir+"/healthcheck-client.crt") +
		` --key=` + executor.QuotePOSIX(etcdCertDir+"/healthcheck-client.key") +
		` endpoint health
`
	hostHealth, healthErr := ex.Run(ctx, executor.Command{
		Op: executor.OpEtcdctl, Path: "/bin/sh",
		Args: []string{"-c", healthScript},
		Timeout: 30 * time.Second, Meta: map[string]string{"purpose": "snapshot-endpoint-health"},
	})
	if healthErr != nil {
		return nil, fmt.Errorf("check local etcd endpoint on %s: %w", node, healthErr)
	}
	if !hostHealth.OK() {
		return nil, fmt.Errorf("local etcd endpoint on %s is not healthy: %s", node, strings.TrimSpace(hostHealth.Stderr))
	}
	statusTool := "etcdutl"
	toolDescription := fmt.Sprintf("etcdctl %s + etcdutl %s", etcdctlVersion, etcdutlVersion)
	if etcdutlVersion != "" {
		if !sameEtcdMinor(etcdutlVersion, member.Version) {
			return nil, fmt.Errorf("host etcdutl version %s does not match running etcd %s on node %s", etcdutlVersion, member.Version, node)
		}
	} else {
		// etcdctl snapshot status is deprecated in etcd 3.5 and removed in 3.6.
		// Permit its use only when the running cluster is known to be 3.5.x.
		if !strings.HasPrefix(strings.TrimPrefix(member.Version, "v"), "3.5.") {
			return nil, fmt.Errorf("host has no etcdutl; etcdctl snapshot status fallback is supported only with etcd 3.5.x (server is %s)", member.Version)
		}
		statusTool = "etcdctl-snapshot-status"
		toolDescription = fmt.Sprintf("etcdctl %s (snapshot status fallback)", etcdctlVersion)
	}

	if err := os.MkdirAll(destDir, 0o700); err != nil {
		return nil, fmt.Errorf("create snapshot destination: %w", err)
	}
	if err := os.Chmod(destDir, 0o700); err != nil {
		return nil, fmt.Errorf("secure snapshot destination permissions: %w", err)
	}
	ts := time.Now().UTC()
	fileName := fmt.Sprintf("kup-etcd-snapshot-%d.db", ts.UnixNano())
	remotePath := "/var/tmp/" + fileName
	localName := fmt.Sprintf("etcd-%s-%s.db", sanitizeStage(stage), ts.Format("20060102T150405.000000000Z"))
	localPath := filepath.Join(destDir, localName)
	partialPath := localPath + ".partial"

	if member.DBSize <= 0 {
		return nil, fmt.Errorf("etcd member %s reported an invalid database size %d; cannot estimate snapshot storage", node, member.DBSize)
	}
	if err := checkSnapshotSpace(ctx, ex, member.DBSize); err != nil {
		return nil, fmt.Errorf("snapshot storage precheck on %s failed: %w", node, err)
	}

	saveScript := `set -eu
umask 077
ETCDCTL="$(command -v etcdctl)" || { echo "etcdctl not found in PATH" >&2; exit 127; }
ETCDCTL_API=3 "$ETCDCTL" --endpoints=https://127.0.0.1:2379 --cacert=` + executor.QuotePOSIX(etcdCAFile) +
		` --cert=` + executor.QuotePOSIX(etcdCertDir+"/healthcheck-client.crt") +
		` --key=` + executor.QuotePOSIX(etcdCertDir+"/healthcheck-client.key") +
		` snapshot save "$1"
`
	saveRes, saveErr := ex.Run(ctx, executor.Command{
		Op: executor.OpEtcdctl, Path: "/bin/sh",
		Args: []string{"-c", saveScript, "kup", remotePath},
		Timeout: s.timeout, Meta: map[string]string{"purpose": "snapshot-save", "path": remotePath},
	})
	if saveErr != nil {
		if isUncertainRemoteCommand(saveErr) {
			return nil, &UncertainSnapshotError{RemotePath: remotePath, Cause: saveErr}
		}
		return nil, fmt.Errorf("run etcdctl snapshot save on %s: %w", node, saveErr)
	}
	if !saveRes.OK() {
		if cleanupErr := removeRemoteFile(ctx, ex, remotePath); cleanupErr != nil {
			s.log.Warn("failed to remove partial etcd snapshot after snapshot command failure", "node", node, "path", remotePath, "error", cleanupErr)
		}
		detail := strings.TrimSpace(saveRes.Stderr)
		if detail == "" {
			detail = strings.TrimSpace(saveRes.Stdout)
		}
		return nil, fmt.Errorf("etcdctl snapshot save on %s failed (exit %d): %s", node, saveRes.ExitCode, detail)
	}

	cleaned := false
	keepRemote := false
	defer func() {
		_ = os.Remove(partialPath)
		if cleaned || keepRemote {
			return
		}
		cleanupCtx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		if cleanupErr := removeRemoteFile(cleanupCtx, ex, remotePath); cleanupErr != nil {
			s.log.Warn("failed to remove temporary etcd snapshot from control-plane host", "node", node, "path", remotePath, "error", cleanupErr)
		}
	}()

	statusScript := `set -eu
SNAPSHOT="$1"
if ETCDUTL="$(command -v etcdutl 2>/dev/null)" && [ -n "$ETCDUTL" ]; then
  exec "$ETCDUTL" --write-out=json snapshot status "$SNAPSHOT"
fi
ETCDCTL="$(command -v etcdctl)"
ETCDCTL_API=3 "$ETCDCTL" --write-out=json snapshot status "$SNAPSHOT"
`
	if statusTool == "etcdutl" {
		statusScript = `set -eu
ETCDUTL="$(command -v etcdutl)"
exec "$ETCDUTL" --write-out=json snapshot status "$1"
`
	}
	statusRes, statusErr := ex.Run(ctx, executor.Command{
		Op: executor.OpEtcdctl, Path: "/bin/sh",
		Args: []string{"-c", statusScript, "kup", remotePath},
		Timeout: 2 * time.Minute, Meta: map[string]string{"purpose": "snapshot-status", "path": remotePath},
	})
	if statusErr != nil {
		if isUncertainRemoteCommand(statusErr) {
			keepRemote = true
			return nil, &UncertainSnapshotError{RemotePath: remotePath, Cause: statusErr}
		}
		return nil, fmt.Errorf("run %s snapshot status on %s: %w", statusTool, node, statusErr)
	}
	if !statusRes.OK() {
		return nil, fmt.Errorf("%s snapshot status on %s failed (exit %d): %s", statusTool, node, statusRes.ExitCode, strings.TrimSpace(statusRes.Stderr))
	}
	if err := validateSnapshotStatus(statusRes.Stdout); err != nil {
		return nil, fmt.Errorf("%s snapshot verification on %s failed: %w", statusTool, node, err)
	}

	remoteSHA, remoteSize, err := remoteFileInfo(ctx, ex, remotePath)
	if err != nil {
		return nil, fmt.Errorf("inspect snapshot on %s: %w", node, err)
	}
	if remoteSize <= 0 {
		return nil, fmt.Errorf("snapshot on %s is empty", node)
	}
	if err := fetcher.FetchFile(ctx, remotePath, partialPath); err != nil {
		return nil, fmt.Errorf("transfer etcd snapshot from %s: %w", node, err)
	}
	localSHA, localSize, err := localFileInfo(partialPath)
	if err != nil {
		return nil, fmt.Errorf("verify transferred snapshot: %w", err)
	}
	if localSHA != remoteSHA || localSize != remoteSize {
		return nil, fmt.Errorf("snapshot checksum/size mismatch: remote=%s/%d local=%s/%d", remoteSHA, remoteSize, localSHA, localSize)
	}
	if err := os.Rename(partialPath, localPath); err != nil {
		return nil, fmt.Errorf("finalize local etcd snapshot: %w", err)
	}

	if err := removeRemoteFile(ctx, ex, remotePath); err != nil {
		s.log.Warn("verified etcd snapshot was copied locally but temporary host file could not be removed", "node", node, "path", remotePath, "error", err)
	} else {
		cleaned = true
	}

	return &Snapshot{
		Path: localPath, SHA256: localSHA, Size: localSize,
		TakenAt: ts, Node: node, Verified: true,
		Tool: toolDescription,
	}, nil
}

func (s *Stacked) snapshotMember(health *Health) (Member, string, error) {
	// Prefer a healthy leader; otherwise use the first healthy member in the
	// inventory order. A snapshot only needs one healthy endpoint.
	for _, node := range s.cpNodes {
		member, found := health.MemberOnNode(node)
		if found && member.Healthy && member.IsLeader {
			return member, node, nil
		}
	}
	for _, node := range s.cpNodes {
		member, found := health.MemberOnNode(node)
		if found && member.Healthy {
			return member, node, nil
		}
	}
	return Member{}, "", fmt.Errorf("no healthy stacked-etcd member is available for snapshot")
}

func probeHostSnapshotTools(ctx context.Context, ex executor.Executor) (etcdctlVersion, etcdutlVersion string, err error) {
	script := `set -eu
for file in ` + executor.QuotePOSIX(etcdCAFile) + " " +
		executor.QuotePOSIX(etcdCertDir+"/healthcheck-client.crt") + " " +
		executor.QuotePOSIX(etcdCertDir+"/healthcheck-client.key") + `; do
  [ -r "$file" ] || { echo "required etcd client credential is not readable: $file" >&2; exit 1; }
done
ETCDCTL="$(command -v etcdctl)" || { echo "etcdctl not found in PATH" >&2; exit 127; }
"$ETCDCTL" version
if ETCDUTL="$(command -v etcdutl 2>/dev/null)"; then
  "$ETCDUTL" version
fi
`
	res, err := ex.Run(ctx, executor.Command{Op: executor.OpEtcdctl, Path: "/bin/sh", Args: []string{"-c", script}, Timeout: 30 * time.Second, Meta: map[string]string{"purpose": "snapshot-tool-probe"}})
	if err != nil {
		return "", "", err
	}
	if !res.OK() {
		return "", "", fmt.Errorf("host etcd tool/credential probe failed (exit %d): %s", res.ExitCode, strings.TrimSpace(res.Stderr))
	}
	output := res.Stdout + "\n" + res.Stderr
	m := etcdctlVersionRE.FindStringSubmatch(output)
	if m == nil {
		return "", "", fmt.Errorf("cannot parse host etcdctl version from output %q", strings.TrimSpace(output))
	}
	etcdctlVersion = m[1]
	if m := etcdutlVersionRE.FindStringSubmatch(output); m != nil {
		etcdutlVersion = m[1]
	}
	return etcdctlVersion, etcdutlVersion, nil
}

func sameEtcdMinor(a, b string) bool {
	a = strings.TrimPrefix(strings.TrimSpace(a), "v")
	b = strings.TrimPrefix(strings.TrimSpace(b), "v")
	pa, pb := strings.Split(a, "."), strings.Split(b, ".")
	return len(pa) >= 2 && len(pb) >= 2 && pa[0] == pb[0] && pa[1] == pb[1]
}

func checkSnapshotSpace(ctx context.Context, ex executor.Executor, dbSize int64) error {
	if dbSize <= 0 {
		return fmt.Errorf("invalid etcd database size %d", dbSize)
	}
	requiredBytes := dbSize + dbSize/5
	requiredKB := (requiredBytes + 1023) / 1024
	script := `set -eu
available_kb="$(df -Pk /var/tmp | awk 'END {print $4}')"
case "$available_kb" in
  ''|*[!0-9]*) echo "cannot determine free space on /var/tmp" >&2; exit 1 ;;
esac
[ "$available_kb" -ge "$1" ] || { echo "insufficient /var/tmp space: available ${available_kb}KB, required ${1}KB (includes 20% reserve)" >&2; exit 1; }
`
	res, err := ex.Run(ctx, executor.Command{Op: executor.OpProbe, Path: "/bin/sh", Args: []string{"-c", script, "kup", strconv.FormatInt(requiredKB, 10)}, Timeout: 30 * time.Second, Meta: map[string]string{"purpose": "snapshot-space", "required_kb": strconv.FormatInt(requiredKB, 10)}})
	if err != nil {
		return err
	}
	if !res.OK() {
		return fmt.Errorf("%s", strings.TrimSpace(res.Stderr))
	}
	return nil
}

func remoteFileInfo(ctx context.Context, ex executor.Executor, remotePath string) (string, int64, error) {
	script := "sha256sum -- " + executor.QuotePOSIX(remotePath) + " && stat -c %s -- " + executor.QuotePOSIX(remotePath)
	res, err := ex.Run(ctx, executor.Command{Op: executor.OpSha256, Path: "/bin/sh", Args: []string{"-c", script}, Timeout: 2 * time.Minute, Meta: map[string]string{"path": remotePath}})
	if err != nil {
		return "", 0, err
	}
	if !res.OK() {
		return "", 0, fmt.Errorf("sha256/stat failed: %s", strings.TrimSpace(res.Stderr))
	}
	fields := strings.Fields(res.Stdout)
	if len(fields) < 3 || len(fields[0]) != 64 {
		return "", 0, fmt.Errorf("unexpected sha256/stat output: %q", res.Stdout)
	}
	if _, err := hex.DecodeString(fields[0]); err != nil {
		return "", 0, fmt.Errorf("invalid remote SHA256 %q: %w", fields[0], err)
	}
	size, err := strconv.ParseInt(fields[len(fields)-1], 10, 64)
	if err != nil || size < 0 {
		return "", 0, fmt.Errorf("invalid remote file size in %q", res.Stdout)
	}
	return strings.ToLower(fields[0]), size, nil
}

func removeRemoteFile(ctx context.Context, ex executor.Executor, remotePath string) error {
	res, err := ex.Run(ctx, executor.Command{Op: executor.OpGeneric, Path: "/bin/rm", Args: []string{"-f", "--", remotePath}, Timeout: 30 * time.Second, Meta: map[string]string{"purpose": "snapshot-cleanup", "path": remotePath}})
	if err != nil {
		return err
	}
	if !res.OK() {
		return fmt.Errorf("rm failed (exit %d): %s", res.ExitCode, strings.TrimSpace(res.Stderr))
	}
	return nil
}

func isUncertainRemoteCommand(err error) bool {
	var uncertain *executor.RemoteExecutionUncertainError
	var timeout *executor.TimeoutError
	return errors.As(err, &uncertain) || errors.As(err, &timeout) || errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded)
}

// validateSnapshotStatus requires structured etcdutl JSON. Table text is
// intentionally not parsed because spacing and formatting vary by release.
func validateSnapshotStatus(output string) error {
	// etcdctl v3.5 may emit a deprecation notice before its JSON payload.
	// Extract exactly the JSON object rather than accepting arbitrary text.
	start := strings.Index(output, "{")
	end := strings.LastIndex(output, "}")
	if start < 0 || end < start {
		return fmt.Errorf("snapshot status output does not contain a JSON object: %q", strings.TrimSpace(output))
	}
	var status map[string]json.RawMessage
	if err := json.Unmarshal([]byte(output[start:end+1]), &status); err != nil {
		return fmt.Errorf("parse snapshot status JSON: %w", err)
	}
	for _, key := range []string{"hash", "revision", "totalKey", "totalSize"} {
		if _, ok := status[key]; !ok {
			return fmt.Errorf("etcdutl status is missing %q: %s", key, strings.TrimSpace(output))
		}
	}
	var revision int64
	if err := json.Unmarshal(status["revision"], &revision); err != nil || revision <= 0 {
		return fmt.Errorf("etcdutl returned an invalid snapshot revision: %s", strings.TrimSpace(string(status["revision"])))
	}
	var totalSize int64
	if err := json.Unmarshal(status["totalSize"], &totalSize); err != nil || totalSize <= 0 {
		return fmt.Errorf("etcdutl returned an invalid snapshot size: %s", strings.TrimSpace(string(status["totalSize"])))
	}
	var totalKeys int64
	if err := json.Unmarshal(status["totalKey"], &totalKeys); err != nil || totalKeys < 0 {
		return fmt.Errorf("etcdutl returned an invalid total key count: %s", strings.TrimSpace(string(status["totalKey"])))
	}
	var hash uint64
	if err := json.Unmarshal(status["hash"], &hash); err != nil {
		return fmt.Errorf("etcdutl returned an invalid snapshot hash: %s", strings.TrimSpace(string(status["hash"])))
	}
	return nil
}

func localFileInfo(path string) (string, int64, error) {
	f, err := os.Open(path)
	if err != nil {
		return "", 0, err
	}
	defer f.Close()
	h := sha256.New()
	n, err := io.Copy(h, f)
	if err != nil {
		return "", 0, err
	}
	return hex.EncodeToString(h.Sum(nil)), n, nil
}

func sanitizeStage(stage string) string {
	// Stage names are used in local filenames; keep only portable filename
	// characters and prevent separators or dot-dot path components.
	name := regexp.MustCompile(`[^A-Za-z0-9_-]+`).ReplaceAllString(stage, "_")
	name = strings.Trim(name, "_-")
	if name == "" {
		return "stage"
	}
	return name
}
