package fake

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"regexp"
	"strings"
	"time"

	"k8s-upgrade/internal/cluster"
	"k8s-upgrade/internal/executor"
)

type snapPod struct {
	node string
	path string
}

// Env is the shared simulated cluster.
type Env struct {
	Hosts         map[string]*Host
	Order         []string
	LocalKubectl  string
	Endpoint      string
	Cilium        bool
	CiliumVersion string
	Calico        bool
	CoreDNS       bool
	Gateway       bool
	KubeProxy     bool
	FailDrain     bool
	FailReadyZ    bool
	FailSnapshot  bool
	FailDNS       bool
	PodsByNS      map[string][]cluster.Pod

	snapshotPods map[string]snapPod
	dnsPods      map[string]bool
}

func NewEnv(hosts ...*Host) *Env {
	e := &Env{
		Hosts:         map[string]*Host{},
		LocalKubectl:  "v1.33.13",
		Endpoint:      "https://10.0.0.100:6443",
		Cilium:        true,
		CiliumVersion: "v1.18.2",
		CoreDNS:       true,
		Gateway:       true,
		PodsByNS:      map[string][]cluster.Pod{},
		snapshotPods:  map[string]snapPod{},
		dnsPods:       map[string]bool{},
	}
	for _, h := range hosts {
		e.Hosts[h.Name] = h
		e.Order = append(e.Order, h.Name)
	}
	e.PodsByNS["monitoring"] = []cluster.Pod{
		{Name: "prometheus-0", Namespace: "monitoring", Phase: "Running", Ready: true, Labels: map[string]string{"app": "prometheus"}},
		{Name: "grafana-abc", Namespace: "monitoring", Phase: "Running", Ready: true, Labels: map[string]string{"app": "grafana"}},
	}
	return e
}

func (e *Env) Executor(name string) *Executor { return &Executor{Host: e.Hosts[name]} }

func (e *Env) Cluster() *Cluster { return &Cluster{env: e} }

func (e *Env) FirstControlPlane() *Host {
	for _, name := range e.Order {
		if e.Hosts[name].IsControlPlane() {
			return e.Hosts[name]
		}
	}
	return nil
}

// Cluster implements cluster.Client against the Env.
type Cluster struct {
	env *Env
}

func (c *Cluster) ServerVersion(ctx context.Context) (string, error) {
	if cp := c.env.FirstControlPlane(); cp != nil {
		return "v" + cp.APIServerVersion, nil
	}
	return "", fmt.Errorf("no control plane hosts")
}

func (c *Cluster) LocalVersion(ctx context.Context) (string, error) { return c.env.LocalKubectl, nil }

func (c *Cluster) ServerEndpoint(ctx context.Context) (string, error) { return c.env.Endpoint, nil }

func (c *Cluster) Nodes(ctx context.Context) ([]cluster.Node, error) {
	var out []cluster.Node
	for _, name := range c.env.Order {
		h := c.env.Hosts[name]
		out = append(out, cluster.Node{
			Name:           h.Name,
			Unschedulable:  h.Unschedulable,
			Ready:          h.NodeReady && h.ServiceActive,
			KubeletVersion: "v" + h.KubeletRunningVersion,
			InternalIP:     h.Address,
			IsControlPlane: h.IsControlPlane(),
			Conditions:     map[string]cluster.NodeCondition{"Ready": {Type: "Ready", Status: "True"}},
		})
	}
	return out, nil
}

func (c *Cluster) Node(ctx context.Context, name string) (*cluster.Node, error) {
	nodes, err := c.Nodes(ctx)
	if err != nil {
		return nil, err
	}
	for i := range nodes {
		if nodes[i].Name == name {
			return &nodes[i], nil
		}
	}
	return nil, fmt.Errorf("node %q not found", name)
}

func (c *Cluster) ReadyZ(ctx context.Context) ([]cluster.ReadyCheck, error) {
	if c.env.FailReadyZ {
		return nil, fmt.Errorf("readyz endpoint unavailable")
	}
	return []cluster.ReadyCheck{
		{Name: "ping", OK: true},
		{Name: "log", OK: true},
		{Name: "etcd", OK: true},
	}, nil
}

func (c *Cluster) Pods(ctx context.Context, namespace string) ([]cluster.Pod, error) {
	return c.podsFor(namespace), nil
}

func (c *Cluster) podsFor(namespace string) []cluster.Pod {
	switch namespace {
	case "kube-system":
		var out []cluster.Pod
		for _, name := range c.env.Order {
			h := c.env.Hosts[name]
			if !h.IsControlPlane() {
				continue
			}
			out = append(out,
				cluster.Pod{Name: "etcd-" + h.Name, Namespace: namespace, Phase: "Running", Ready: true,
					Labels: map[string]string{"component": "etcd"}, Images: []string{"registry.k8s.io/etcd:3.5.16-0"}},
				cluster.Pod{Name: "kube-apiserver-" + h.Name, Namespace: namespace, Phase: "Running", Ready: true,
					Labels: map[string]string{"component": "kube-apiserver"}, Images: []string{"registry.k8s.io/kube-apiserver:v" + h.APIServerVersion}},
				cluster.Pod{Name: "kube-controller-manager-" + h.Name, Namespace: namespace, Phase: "Running", Ready: true,
					Labels: map[string]string{"component": "kube-controller-manager"}},
				cluster.Pod{Name: "kube-scheduler-" + h.Name, Namespace: namespace, Phase: "Running", Ready: true,
					Labels: map[string]string{"component": "kube-scheduler"}},
			)
		}
		if c.env.Cilium {
			for i, name := range c.env.Order {
				out = append(out, cluster.Pod{Name: fmt.Sprintf("cilium-%05d", i), Namespace: namespace, NodeName: name, Phase: "Running", Ready: true,
					Labels: map[string]string{"k8s-app": "cilium"}, Images: []string{"quay.io/cilium/cilium:" + c.env.CiliumVersion}})
			}
			out = append(out, cluster.Pod{Name: "cilium-operator-abc", Namespace: namespace, Phase: "Running", Ready: true,
				Labels: map[string]string{"name": "cilium-operator"}})
		}
		if c.env.CoreDNS {
			out = append(out, cluster.Pod{Name: "coredns-abc", Namespace: namespace, Phase: "Running", Ready: true,
				Labels: map[string]string{"k8s-app": "kube-dns"}})
		}
		if c.env.KubeProxy {
			out = append(out, cluster.Pod{Name: "kube-proxy-abc", Namespace: namespace, Phase: "Running", Ready: true,
				Labels: map[string]string{"k8s-app": "kube-proxy"}})
		}
		return out
	case "calico-system":
		var out []cluster.Pod
		if c.env.Calico {
			for _, name := range c.env.Order {
				out = append(out, cluster.Pod{Name: "calico-node-" + name, Namespace: namespace, NodeName: name,
					Phase: "Running", Ready: true, Labels: map[string]string{"k8s-app": "calico-node"},
					Images: []string{"docker.io/calico/node:v3.29.0"}})
			}
			out = append(out, cluster.Pod{Name: "calico-kube-controllers-abc", Namespace: namespace,
				Phase: "Running", Ready: true, Labels: map[string]string{"k8s-app": "calico-kube-controllers"}})
		}
		return out
	case "default":
		var out []cluster.Pod
		for name := range c.env.dnsPods {
			out = append(out, cluster.Pod{Name: name, Namespace: "default", Phase: "Succeeded", Ready: true})
		}
		return out
	default:
		return c.env.PodsByNS[namespace]
	}
}

func (c *Cluster) Pod(ctx context.Context, namespace, name string) (*cluster.Pod, error) {
	for _, p := range c.podsFor(namespace) {
		if p.Name == name {
			return &p, nil
		}
	}
	if sp, ok := c.env.snapshotPods[name]; ok && namespace == "kube-system" {
		_ = sp
		return &cluster.Pod{Name: name, Namespace: namespace, Phase: "Succeeded", Ready: true}, nil
	}
	return nil, fmt.Errorf("pod %s/%s not found", namespace, name)
}

func (c *Cluster) PodImage(ctx context.Context, namespace, pod string) (string, error) {
	p, err := c.Pod(ctx, namespace, pod)
	if err != nil {
		return "", err
	}
	if len(p.Images) == 0 {
		return "", fmt.Errorf("pod %s has no containers", pod)
	}
	return p.Images[0], nil
}

func (c *Cluster) PodLogs(ctx context.Context, namespace, pod, container string) (string, error) {
	if _, ok := c.env.snapshotPods[pod]; ok {
		if container == "save" {
			return "Snapshot saved at " + c.env.snapshotPods[pod].path, nil
		}
		return `{"hash":123456,"revision":42,"totalKey":10,"totalSize":22}`, nil
	}
	if c.env.dnsPods[pod] {
		return "Server:\t\t10.96.0.10\nAddress:\t10.96.0.10:53\n\nName:\tkubernetes.default.svc.cluster.local\nAddress: 10.96.0.1\n", nil
	}
	return "", nil
}

func (c *Cluster) GetJSON(ctx context.Context, resource string, extra ...string) ([]byte, error) {
	switch {
	case resource == "pods" && contains(extra, "-A"):
		return c.allPodsJSON()
	case resource == "pod":
		podName := ""
		for _, arg := range extra {
			if strings.HasPrefix(arg, "etcd-") {
				podName = arg
				break
			}
		}
		if podName == "" {
			return nil, fmt.Errorf("fake: expected etcd Pod name")
		}
		nodeName := strings.TrimPrefix(podName, "etcd-")
		if _, ok := c.env.Hosts[nodeName]; !ok {
			return nil, fmt.Errorf("fake: etcd node %s not found", nodeName)
		}
		return json.Marshal(map[string]any{
			"spec": map[string]any{
				"containers": []any{map[string]any{
					"name": "etcd",
					"command": []string{"/usr/local/bin/etcd"},
					"args": []string{"--data-dir=/var/lib/etcd"},
					"volumeMounts": []any{map[string]any{"name": "etcd-data", "mountPath": "/var/lib/etcd"}},
				}},
				"volumes": []any{map[string]any{"name": "etcd-data", "hostPath": map[string]any{"path": "/var/lib/etcd", "type": "Directory"}}},
			},
		})
	case strings.HasPrefix(resource, "ciliumnodes"):
		if !c.env.Cilium {
			return nil, fmt.Errorf("the server could not find the requested resource")
		}
		items := make([]map[string]any, 0, len(c.env.Order))
		for _, name := range c.env.Order {
			items = append(items, map[string]any{"metadata": map[string]any{"name": name}})
		}
		return json.Marshal(map[string]any{"items": items})
	case strings.HasPrefix(resource, "gatewayclasses"):
		if !c.env.Gateway {
			return nil, fmt.Errorf("the server could not find the requested resource")
		}
		return json.Marshal(map[string]any{"items": []any{
			map[string]any{"metadata": map[string]any{"name": "eg"}, "status": map[string]any{"conditions": []any{
				map[string]any{"type": "Accepted", "status": "True", "reason": "Accepted"},
			}}},
		}})
	case strings.HasPrefix(resource, "gateways"):
		if !c.env.Gateway {
			return nil, fmt.Errorf("the server could not find the requested resource")
		}
		return json.Marshal(map[string]any{"items": []any{
			map[string]any{"metadata": map[string]any{"name": "eg", "namespace": "default"}, "status": map[string]any{"conditions": []any{
				map[string]any{"type": "Accepted", "status": "True", "reason": "Accepted"},
				map[string]any{"type": "Programmed", "status": "True", "reason": "Programmed"},
			}}},
		}})
	case strings.HasPrefix(resource, "httproutes"):
		if !c.env.Gateway {
			return nil, fmt.Errorf("the server could not find the requested resource")
		}
		return json.Marshal(map[string]any{"items": []any{
			map[string]any{"metadata": map[string]any{"name": "route", "namespace": "default"}, "status": map[string]any{"conditions": []any{
				map[string]any{"type": "Accepted", "status": "True", "reason": "Accepted"},
				map[string]any{"type": "ResolvedRefs", "status": "True", "reason": "ResolvedRefs"},
			}}},
		}})
	case resource == "svc":
		return []byte(`{}`), nil
	}
	return []byte(`{"items":[]}`), nil
}

func (c *Cluster) allPodsJSON() ([]byte, error) {
	var items []map[string]any
	for _, ns := range []string{"kube-system", "calico-system", "default", "monitoring"} {
		for _, p := range c.podsFor(ns) {
			nodeName := p.NodeName
			if nodeName == "" && len(c.env.Order) > 0 {
				nodeName = c.env.Order[0]
			}
			containers := make([]any, 0, len(p.Images))
			for _, img := range p.Images {
				containers = append(containers, map[string]any{"image": img})
			}
			items = append(items, map[string]any{
				"metadata": map[string]any{
					"name": p.Name, "namespace": ns, "labels": p.Labels,
					"ownerReferences": []any{map[string]any{"kind": "ReplicaSet"}},
				},
				"spec": map[string]any{"nodeName": nodeName, "containers": containers},
				"status": map[string]any{
					"phase": p.Phase,
					"containerStatuses": []any{map[string]any{"ready": p.Ready}},
				},
			})
		}
	}
	return json.Marshal(map[string]any{"items": items})
}

func (c *Cluster) Drain(ctx context.Context, node string, opts cluster.DrainOptions) error {
	if c.env.FailDrain {
		return fmt.Errorf("cannot evict pod: poddisruptionbudget prevents eviction")
	}
	h, ok := c.env.Hosts[node]
	if !ok {
		return fmt.Errorf("node %s not found", node)
	}
	h.Unschedulable = true
	return nil
}

func (c *Cluster) Uncordon(ctx context.Context, node string) error {
	h, ok := c.env.Hosts[node]
	if !ok {
		return fmt.Errorf("node %s not found", node)
	}
	h.Unschedulable = false
	return nil
}

var (
	podNameRe = regexp.MustCompile(`name:\s*(k8s-upgrade-etcd-snap-[0-9]+)`)
	nodeRe    = regexp.MustCompile(`nodeName:\s*(\S+)`)
	pathRe    = regexp.MustCompile(`(/var/backups/k8s-upgrade/[A-Za-z0-9._-]+)`)
	dnsRe     = regexp.MustCompile(`name:\s*(k8s-upgrade-dns-[0-9]+)`)
)

func (c *Cluster) Apply(ctx context.Context, manifest []byte) error {
	text := string(manifest)
	if m := podNameRe.FindStringSubmatch(text); m != nil {
		name := m[1]
		node := ""
		if nm := nodeRe.FindStringSubmatch(text); nm != nil {
			node = nm[1]
		}
		path := ""
		if pm := pathRe.FindStringSubmatch(text); pm != nil {
			path = pm[1]
		}
		if node == "" || path == "" {
			return fmt.Errorf("fake: cannot parse snapshot pod manifest (node=%q path=%q name=%q)", node, path, name)
		}
		c.env.snapshotPods[name] = snapPod{node: node, path: path}
		if h, ok := c.env.Hosts[node]; ok {
			h.Files[path] = string(h.snapshotBytes())
		}
		return nil
	}
	if m := dnsRe.FindStringSubmatch(text); m != nil {
		c.env.dnsPods[m[1]] = true
		return nil
	}
	return nil
}

func (c *Cluster) DeletePod(ctx context.Context, namespace, pod string) error {
	delete(c.env.snapshotPods, pod)
	delete(c.env.dnsPods, pod)
	return nil
}

func (c *Cluster) WaitPodPhase(ctx context.Context, namespace, pod, phase string, timeout time.Duration) error {
	if _, ok := c.env.snapshotPods[pod]; ok {
		if c.env.FailSnapshot {
			return fmt.Errorf("snapshot container exited with code 1")
		}
		return nil
	}
	if c.env.dnsPods[pod] {
		if c.env.FailDNS {
			return fmt.Errorf("dns probe failed")
		}
		return nil
	}
	return fmt.Errorf("pod %s/%s not found", namespace, pod)
}

// CopyFromPod simulates kubectl cp by writing the selected etcd node's snapshot.
func (c *Cluster) CopyFromPod(ctx context.Context, namespace, pod, container, source, destination string) error {
	if namespace != "kube-system" || container != "etcd" || !strings.HasPrefix(pod, "etcd-") {
		return fmt.Errorf("fake: unsupported pod copy source %s/%s:%s", namespace, pod, source)
	}
	node := strings.TrimPrefix(pod, "etcd-")
	host, ok := c.env.Hosts[node]
	if !ok {
		return fmt.Errorf("fake: etcd node %s not found", node)
	}
	return os.WriteFile(destination, host.snapshotBytes(), 0o600)
}

func (c *Cluster) ExecInPodWithTimeout(ctx context.Context, namespace, pod string, argv []string, timeout time.Duration) (*executor.Result, error) {
	return c.ExecInPod(ctx, namespace, pod, argv)
}

func (c *Cluster) ExecInPod(ctx context.Context, namespace, pod string, argv []string) (*executor.Result, error) {
	joined := strings.Join(argv, " ")
	switch {
	case strings.Contains(joined, "snapshot save"):
		node := strings.TrimPrefix(pod, "etcd-")
		host, ok := c.env.Hosts[node]
		if !ok || len(argv) == 0 {
			return nil, fmt.Errorf("fake: etcd snapshot target unavailable")
		}
		host.Files[argv[len(argv)-1]] = string(host.snapshotBytes())
		return &executor.Result{Op: executor.OpEtcdctl, Stdout: "Snapshot saved", ExitCode: 0}, nil
	case strings.Contains(joined, "endpoint status"):
		return &executor.Result{Op: executor.OpEtcdctl, Stdout: c.etcdStatusJSON(), ExitCode: 0}, nil
	case strings.Contains(joined, "member list"):
		return &executor.Result{Op: executor.OpEtcdctl, Stdout: c.etcdMemberJSON(), ExitCode: 0}, nil
	case strings.Contains(joined, "snapshot status"):
		return &executor.Result{Op: executor.OpEtcdctl, Stdout: "Hash: 1234567890abcdef\nRevision: 42\nTotal Keys: 10\nTotal Size: 22 B\n", ExitCode: 0}, nil
	case strings.Contains(joined, "snapshot save"), strings.Contains(joined, "tar --version"), strings.Contains(joined, "etcdctl version"), strings.Contains(joined, "rm -f"):
		return &executor.Result{Op: executor.OpEtcdctl, Stdout: "ok\n", ExitCode: 0}, nil
	case strings.Contains(joined, "cilium-dbg"):
		return &executor.Result{Op: executor.OpKubectl, Stdout: "Cilium is OK: 42/42 nodes ready\n", ExitCode: 0}, nil
	}
	return &executor.Result{Op: executor.OpKubectl, Stdout: "", ExitCode: 0}, nil
}

func (c *Cluster) etcdStatusJSON() string {
	type status struct {
		Endpoint string `json:"Endpoint"`
		Status   any    `json:"Status"`
		Error    string `json:"Error"`
	}
	var items []map[string]any
	leader := uint64(0)
	for i, name := range c.env.Order {
		h := c.env.Hosts[name]
		if !h.IsControlPlane() || !h.EtcdMember {
			continue
		}
		id := uint64(i + 1)
		if leader == 0 && h.EtcdHealthy {
			leader = id
		}
	}
	for i, name := range c.env.Order {
		h := c.env.Hosts[name]
		if !h.IsControlPlane() || !h.EtcdMember {
			continue
		}
		id := uint64(i + 1)
		item := map[string]any{"Endpoint": "https://" + h.Address + ":2379"}
		if h.EtcdHealthy {
			item["Status"] = map[string]any{
				"header":  map[string]any{"member_id": id},
				"version": "3.5.16",
				"dbSize":  1024 * 1024,
				"leader":  leader,
			}
			item["Error"] = ""
		} else {
			item["Status"] = nil
			item["Error"] = "context deadline exceeded"
		}
		items = append(items, item)
	}
	data, _ := json.Marshal(items)
	return string(data)
}

func (c *Cluster) etcdMemberJSON() string {
	type member struct {
		ID         uint64   `json:"ID"`
		Name       string   `json:"name"`
		ClientURLs []string `json:"clientURLs"`
	}
	var members []member
	for i, name := range c.env.Order {
		h := c.env.Hosts[name]
		if !h.IsControlPlane() || !h.EtcdMember {
			continue
		}
		members = append(members, member{
			ID:         uint64(i + 1),
			Name:       h.Name,
			ClientURLs: []string{"https://" + h.Address + ":2379"},
		})
	}
	data, _ := json.Marshal(map[string]any{"members": members})
	return string(data)
}

func contains(list []string, want string) bool {
	for _, s := range list {
		if s == want {
			return true
		}
	}
	return false
}
