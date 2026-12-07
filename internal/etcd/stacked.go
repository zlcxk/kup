package etcd

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"regexp"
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
	for _, node := range s.cpNodes {
		name := "etcd-" + node
		if _, err := s.cluster.PodImage(ctx, etcdSnapshotPodNS, name); err == nil {
			return name, nil
		}
	}
	return "", fmt.Errorf("could not find an etcd static pod on any control plane node (%v)", s.cpNodes)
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

// podFileCopier is implemented by the kubectl client. kubectl cp transfers
// the snapshot to the machine running kup; it does not write to the Pod's node.
type podFileCopier interface {
	CopyFromPod(ctx context.Context, namespace, pod, container, source, destination string) error
}

// Snapshot takes a snapshot using the etcdctl/etcdutl binaries in an existing
// etcd static Pod, verifies it there, and copies it to the kup operator host.
// No helper Pod is created and no snapshot is stored in the node's host backup
// directory.
func (s *Stacked) Snapshot(ctx context.Context, destDir, stage string) (*Snapshot, error) {
	pod, err := s.etcdPod(ctx)
	if err != nil {
		return nil, err
	}
	node := strings.TrimPrefix(pod, "etcd-")
	if node == pod {
		return nil, fmt.Errorf("unexpected etcd Pod name %q", pod)
	}
	copier, ok := s.cluster.(podFileCopier)
	if !ok {
		return nil, fmt.Errorf("cluster client does not support kubectl cp from Pods")
	}
	if err := os.MkdirAll(destDir, 0o700); err != nil {
		return nil, fmt.Errorf("create snapshot destination: %w", err)
	}

	// kubectl cp requires tar inside the source container. Probe this before
	// creating a potentially large snapshot so unsupported images fail early.
	if _, err := s.cluster.ExecInPod(ctx, etcdSnapshotPodNS, pod, []string{"tar", "--version"}); err != nil {
		return nil, fmt.Errorf("etcd container %s does not provide tar required by kubectl cp: %w", pod, err)
	}

	ts := time.Now().UTC()
	fileName := fmt.Sprintf("etcd-%s-%s.db", sanitizeStage(stage), ts.Format("20060102T150405Z"))
	remotePath := fmt.Sprintf("/tmp/kup-etcd-snapshot-%d.db", ts.UnixNano())
	localPath := filepath.Join(destDir, fileName)
	partialPath := localPath + ".partial"

	// The snapshot is temporary inside the etcd container. Always attempt
	// cleanup, including after transfer or verification failures.
	defer func() {
		cleanupCtx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		if _, cleanupErr := s.cluster.ExecInPod(cleanupCtx, etcdSnapshotPodNS, pod, []string{"rm", "-f", remotePath}); cleanupErr != nil {
			s.log.Warn("failed to remove temporary etcd snapshot from container", "pod", pod, "path", remotePath, "error", cleanupErr)
		}
		_ = os.Remove(partialPath)
	}()

	etcdctl := []string{
		"/usr/local/bin/etcdctl",
		"--endpoints=https://127.0.0.1:2379",
		"--cacert=" + etcdCAFile,
		"--cert=" + etcdCertDir + "/healthcheck-client.crt",
		"--key=" + etcdCertDir + "/healthcheck-client.key",
	}
	saveArgs := append(append([]string{}, etcdctl...), "snapshot", "save", remotePath)
	if _, err := s.cluster.ExecInPod(ctx, etcdSnapshotPodNS, pod, saveArgs); err != nil {
		return nil, fmt.Errorf("create etcd snapshot on %s: %w", node, err)
	}

	verifyArgs := []string{"/usr/local/bin/etcdutl", "snapshot", "status", remotePath, "--write-out=table"}
	verify, err := s.cluster.ExecInPod(ctx, etcdSnapshotPodNS, pod, verifyArgs)
	if err != nil {
		return nil, fmt.Errorf("verify etcd snapshot on %s: %w", node, err)
	}
	if err := validateSnapshotStatus(verify.Stdout); err != nil {
		return nil, fmt.Errorf("etcd snapshot verification on %s failed: %w", node, err)
	}

	if err := copier.CopyFromPod(ctx, etcdSnapshotPodNS, pod, "etcd", remotePath, partialPath); err != nil {
		return nil, fmt.Errorf("copy etcd snapshot from Pod %s to kup host: %w", pod, err)
	}
	localSHA, localSize, err := localFileInfo(partialPath)
	if err != nil {
		return nil, fmt.Errorf("verify transferred snapshot file: %w", err)
	}
	if localSize == 0 {
		return nil, fmt.Errorf("transferred etcd snapshot is empty")
	}
	if err := os.Rename(partialPath, localPath); err != nil {
		return nil, fmt.Errorf("finalize transferred etcd snapshot: %w", err)
	}

	return &Snapshot{
		Path: localPath, SHA256: localSHA, Size: localSize,
		TakenAt: ts, Node: node, Verified: true, Tool: "etcdutl",
	}, nil
}

// validateSnapshotStatus rejects empty or incomplete etcdutl output. A
// successful process exit alone is not sufficient evidence of a valid snapshot.
func validateSnapshotStatus(output string) error {
	hashRE := regexp.MustCompile(`(?im)^\s*Hash:\s*[0-9a-f]+\s*$`)
	revisionRE := regexp.MustCompile(`(?im)^\s*Revision:\s*[1-9][0-9]*\s*$`)
	if !hashRE.MatchString(output) || !revisionRE.MatchString(output) {
		return fmt.Errorf("etcdutl output did not contain a valid Hash and non-zero Revision: %q", strings.TrimSpace(output))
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
	repl := strings.NewReplacer(" -> ", "-", " ", "_", ".", "_")
	return repl.Replace(stage)
}

// helperPodManifest renders a pod using the etcd image already present on the
// node. The image has no shell, so the save and verify steps are separate
// containers (init + main) invoked as direct binaries.
func helperPodManifest(pod, node, image, remotePath string) string {
	return fmt.Sprintf(`apiVersion: v1
kind: Pod
metadata:
  name: %s
  namespace: %s
  labels:
    app.kubernetes.io/managed-by: k8s-upgrade
    app.kubernetes.io/component: etcd-snapshot
spec:
  nodeName: %s
  hostNetwork: true
  restartPolicy: Never
  tolerations:
    - operator: Exists
  initContainers:
    - name: save
      image: %s
      imagePullPolicy: IfNotPresent
      command:
        - /usr/local/bin/etcdctl
      args:
        - --endpoints=https://127.0.0.1:2379
        - --cacert=%s
        - --cert=%s
        - --key=%s
        - snapshot
        - save
        - %s
      volumeMounts:
        - name: etcd-certs
          mountPath: %s
          readOnly: true
        - name: backup
          mountPath: /backup
  containers:
    - name: verify
      image: %s
      imagePullPolicy: IfNotPresent
      command:
        - /usr/local/bin/etcdutl
      args:
        - snapshot
        - status
        - %s
      volumeMounts:
        - name: backup
          mountPath: /backup
  volumes:
    - name: etcd-certs
      hostPath:
        path: %s
        type: Directory
    - name: backup
      hostPath:
        path: %s
        type: DirectoryOrCreate
`, pod, etcdSnapshotPodNS, node, image,
		etcdCAFile, etcdServerCert, etcdServerKey, remotePath, etcdCertDir,
		image, remotePath, etcdCertDir, nodeBackupDir)
}
