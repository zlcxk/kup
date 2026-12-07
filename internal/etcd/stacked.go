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
	"path"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"time"

	"k8s-upgrade/internal/cluster"
	"k8s-upgrade/internal/executor"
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
		"--cert=" + etcdServerCert,
		"--key=" + etcdServerKey,
	}
	argv = append(argv, args...)
	res, err := s.cluster.ExecInPod(ctx, etcdSnapshotPodNS, pod, argv)
	if err != nil {
		return "", err
	}
	return res.Stdout, nil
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

type podCommandRunner interface {
	ExecInPodWithTimeout(ctx context.Context, namespace, pod string, argv []string, timeout time.Duration) (*executor.Result, error)
}

// UncertainSnapshotError means kubectl lost confirmation while etcdctl may
// still be writing the snapshot. The remote file is deliberately left in
// place; an operator must reconcile it before retrying.
type UncertainSnapshotError struct {
	ContainerPath string
	HostPath      string
	Cause         error
}

func (e *UncertainSnapshotError) Error() string {
	return fmt.Sprintf("etcd snapshot outcome is uncertain; remote temporary file may still be in use (container path %s, host path %s): %v",
		e.ContainerPath, e.HostPath, e.Cause)
}

func (e *UncertainSnapshotError) Unwrap() error { return e.Cause }

// Snapshot uses the etcdctl/etcdutl binaries in the existing etcd static Pod.
// The snapshot is written into a writable hostPath already mounted as the
// etcd data directory, fetched from the node over SSH, and removed after the
// local copy has been verified. This avoids kubectl cp (and its tar dependency)
// and does not require etcd clients on the host.
func (s *Stacked) Snapshot(ctx context.Context, destDir, stage string) (*Snapshot, error) {
	pod, err := s.etcdPod(ctx)
	if err != nil {
		return nil, err
	}
	node := strings.TrimPrefix(pod, "etcd-")
	if node == pod {
		return nil, fmt.Errorf("unexpected etcd Pod name %q", pod)
	}

	ex, ok := s.execs[node]
	if !ok {
		return nil, fmt.Errorf("no executor for control plane node %s", node)
	}
	fetcher, ok := ex.(executor.FileFetcher)
	if !ok {
		return nil, fmt.Errorf("executor for control plane node %s cannot fetch files over SSH", node)
	}
	runner, ok := s.cluster.(podCommandRunner)
	if !ok {
		return nil, fmt.Errorf("cluster client does not support configurable Pod exec timeouts required for etcd snapshot")
	}

	podJSON, err := s.cluster.GetJSON(ctx, "pod", "-n", etcdSnapshotPodNS, pod)
	if err != nil {
		return nil, fmt.Errorf("inspect etcd Pod %s volume mounts: %w", pod, err)
	}
	containerDir, hostDir, err := snapshotDataDirs(podJSON)
	if err != nil {
		return nil, fmt.Errorf("resolve etcd data hostPath for Pod %s: %w", pod, err)
	}

	if err := os.MkdirAll(destDir, 0o700); err != nil {
		return nil, fmt.Errorf("create snapshot destination: %w", err)
	}

	ts := time.Now().UTC()
	fileName := fmt.Sprintf("kup-snapshot-%d.db", ts.UnixNano())
	containerPath := path.Join(containerDir, fileName)
	hostPath := path.Join(hostDir, fileName)
	localName := fmt.Sprintf("etcd-%s-%s.db", sanitizeStage(stage), ts.Format("20060102T150405Z"))
	localPath := filepath.Join(destDir, localName)
	partialPath := localPath + ".partial"

	if err := checkSnapshotSpace(ctx, ex, hostDir); err != nil {
		return nil, fmt.Errorf("etcd snapshot storage precheck on %s failed: %w", node, err)
	}

	etcdctl := []string{
		"/usr/local/bin/etcdctl",
		"--endpoints=https://127.0.0.1:2379",
		"--cacert=" + etcdCAFile,
		"--cert=" + etcdCertDir + "/healthcheck-client.crt",
		"--key=" + etcdCertDir + "/healthcheck-client.key",
	}
	saveArgs := append(append([]string{}, etcdctl...), "snapshot", "save", containerPath)
	_, saveErr := runner.ExecInPodWithTimeout(ctx, etcdSnapshotPodNS, pod, saveArgs, s.timeout)
	if saveErr != nil {
		if isUncertainPodCommand(saveErr) {
			return nil, &UncertainSnapshotError{ContainerPath: containerPath, HostPath: hostPath, Cause: saveErr}
		}
		return nil, fmt.Errorf("create etcd snapshot on %s: %w", node, saveErr)
	}

	// From this point onward etcdctl has exited, so the hostPath file is stable.
	// Always try to remove it on a known-completion failure.
	cleaned := false
	keepRemote := false
	defer func() {
		if !cleaned && !keepRemote {
			cleanupCtx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
			defer cancel()
			if cleanupErr := removeRemoteFile(cleanupCtx, ex, hostPath); cleanupErr != nil {
				s.log.Warn("failed to remove temporary etcd snapshot from node", "node", node, "path", hostPath, "error", cleanupErr)
			}
		}
		_ = os.Remove(partialPath)
	}()

	verifyArgs := []string{"/usr/local/bin/etcdutl", "snapshot", "status", "--write-out=json", containerPath}
	verify, err := s.cluster.ExecInPod(ctx, etcdSnapshotPodNS, pod, verifyArgs)
	if err != nil {
		if isUncertainPodCommand(err) {
			keepRemote = true
			return nil, &UncertainSnapshotError{ContainerPath: containerPath, HostPath: hostPath, Cause: err}
		}
		return nil, fmt.Errorf("verify etcd snapshot on %s: %w", node, err)
	}
	if err := validateSnapshotStatus(verify.Stdout); err != nil {
		return nil, fmt.Errorf("etcd snapshot verification on %s failed: %w", node, err)
	}

	remoteSHA, remoteSize, err := remoteFileInfo(ctx, ex, hostPath)
	if err != nil {
		return nil, fmt.Errorf("inspect snapshot on node %s: %w", node, err)
	}
	if remoteSize == 0 {
		return nil, fmt.Errorf("snapshot on node %s is empty", node)
	}
	if err := fetcher.FetchFile(ctx, hostPath, partialPath); err != nil {
		return nil, fmt.Errorf("fetch etcd snapshot from node %s: %w (temporary source: %s; cleanup will be attempted)", node, err, hostPath)
	}
	localSHA, localSize, err := localFileInfo(partialPath)
	if err != nil {
		return nil, fmt.Errorf("verify transferred snapshot file: %w", err)
	}
	if localSHA != remoteSHA || localSize != remoteSize {
		return nil, fmt.Errorf("etcd snapshot checksum/size mismatch after transfer: remote=%s/%d local=%s/%d (temporary source: %s; cleanup will be attempted)",
			remoteSHA, remoteSize, localSHA, localSize, hostPath)
	}
	if err := os.Rename(partialPath, localPath); err != nil {
		return nil, fmt.Errorf("finalize transferred etcd snapshot: %w", err)
	}

	if err := removeRemoteFile(ctx, ex, hostPath); err != nil {
		return nil, fmt.Errorf("snapshot is verified and copied to %s, but temporary node file %s could not be removed; upgrade is blocked: %w",
			localPath, hostPath, err)
	}
	cleaned = true

	return &Snapshot{
		Path: localPath, SHA256: localSHA, Size: localSize,
		TakenAt: ts, Node: node, Verified: true, Tool: "etcdutl",
	}, nil
}

type etcdPodVolumeSpec struct {
	Spec struct {
		Containers []struct {
			Name         string
			Command      []string
			Args         []string
			VolumeMounts []struct {
				Name      string
				MountPath string
				ReadOnly  bool
			}
		}
		Volumes []struct {
			Name     string
			HostPath *struct {
				Path string
				Type string
			}
		}
	}
}

// snapshotDataDirs maps the etcd container's configured data directory to a
// writable hostPath mount. It never assumes that container and host paths are
// identical unless the Pod spec explicitly says so.
func snapshotDataDirs(podJSON []byte) (containerDir, hostDir string, err error) {
	var pod etcdPodVolumeSpec
	if err := json.Unmarshal(podJSON, &pod); err != nil {
		return "", "", fmt.Errorf("parse Pod JSON: %w", err)
	}
	var etcdContainer *struct {
		Name         string
		Command      []string
		Args         []string
		VolumeMounts []struct {
			Name      string
			MountPath string
			ReadOnly  bool
		}
	}
	for i := range pod.Spec.Containers {
		if pod.Spec.Containers[i].Name == "etcd" {
			etcdContainer = &pod.Spec.Containers[i]
			break
		}
	}
	if etcdContainer == nil {
		return "", "", fmt.Errorf("Pod has no container named etcd")
	}
	dataDir := etcdDataDir(etcdContainer.Command, etcdContainer.Args)
	volumeHostPaths := make(map[string]string, len(pod.Spec.Volumes))
	for _, volume := range pod.Spec.Volumes {
		if volume.HostPath != nil {
			volumeHostPaths[volume.Name] = volume.HostPath.Path
		}
	}
	for _, mount := range etcdContainer.VolumeMounts {
		if mount.ReadOnly || !path.IsAbs(mount.MountPath) {
			continue
		}
		mountPath := path.Clean(mount.MountPath)
		rel := ""
		switch {
		case dataDir == mountPath:
			rel = "."
		case mountPath == "/":
			rel = strings.TrimPrefix(dataDir, "/")
		case strings.HasPrefix(dataDir, mountPath+"/"):
			rel = strings.TrimPrefix(dataDir, mountPath+"/")
		default:
			continue
		}
		hostMount, ok := volumeHostPaths[mount.Name]
		if !ok || !path.IsAbs(hostMount) {
			continue
		}
		hostDataDir := path.Clean(path.Join(hostMount, rel))
		if !path.IsAbs(hostDataDir) || hostDataDir == "/" {
			continue
		}
		return dataDir, hostDataDir, nil
	}
	return "", "", fmt.Errorf("no writable hostPath volume covers etcd data directory %s", dataDir)
}

func etcdDataDir(command, args []string) string {
	all := append(append([]string{}, command...), args...)
	for i := 0; i < len(all); i++ {
		switch {
		case strings.HasPrefix(all[i], "--data-dir="):
			if value := strings.TrimPrefix(all[i], "--data-dir="); value != "" {
				return path.Clean(value)
			}
		case all[i] == "--data-dir" && i+1 < len(all):
			return path.Clean(all[i+1])
		}
	}
	return "/var/lib/etcd"
}

func checkSnapshotSpace(ctx context.Context, ex executor.Executor, hostDir string) error {
	dbPath := path.Join(hostDir, "member", "snap", "db")
	script := fmt.Sprintf("set -eu; db_bytes=$(stat -c %%s -- %s); available_kb=$(df -Pk -- %s | awk 'END {print $4}'); required_kb=$(( (db_bytes + db_bytes / 5 + 1023) / 1024 )); printf 'etcd_db_bytes=%%s available_kb=%%s required_kb=%%s\\n' \"$db_bytes\" \"$available_kb\" \"$required_kb\"; [ \"$available_kb\" -ge \"$required_kb\" ] || { echo 'insufficient free space for snapshot plus 20%% reserve' >&2; exit 1; }",
		executor.QuotePOSIX(dbPath), executor.QuotePOSIX(hostDir))
	res, err := ex.Run(ctx, executor.Command{Op: executor.OpProbe, Path: "/bin/sh", Args: []string{"-c", script}, Timeout: 30 * time.Second})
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
	res, err := ex.Run(ctx, executor.Command{Op: executor.OpGeneric, Path: "/bin/rm", Args: []string{"-f", "--", remotePath}, Timeout: 30 * time.Second})
	if err != nil {
		return err
	}
	if !res.OK() {
		return fmt.Errorf("rm failed (exit %d): %s", res.ExitCode, strings.TrimSpace(res.Stderr))
	}
	return nil
}

func isUncertainPodCommand(err error) bool {
	var timeout *executor.TimeoutError
	return errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) || errors.As(err, &timeout)
}

// validateSnapshotStatus requires structured etcdutl JSON. Table text is
// intentionally not parsed because spacing and formatting vary by release.
func validateSnapshotStatus(output string) error {
	var status map[string]json.RawMessage
	if err := json.Unmarshal([]byte(output), &status); err != nil {
		return fmt.Errorf("parse etcdutl JSON status: %w", err)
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
