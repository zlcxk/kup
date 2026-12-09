package cluster

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"strconv"
	"strings"
	"time"

	"k8s-upgrade/internal/executor"
	"k8s-upgrade/internal/retry"
)

// Kubectl implements Client using the local kubectl binary.
type Kubectl struct {
	exec       executor.Executor
	kubeconfig string
	kubeCtx    string
	log         *slog.Logger
	retryPolicy retry.Policy
}

func NewKubectl(ex executor.Executor, kubeconfig, kubeContext string, log *slog.Logger) *Kubectl {
	if log == nil {
		log = slog.Default()
	}
	return &Kubectl{exec: ex, kubeconfig: kubeconfig, kubeCtx: kubeContext, log: log, retryPolicy: retry.ObservationPolicy}
}

// KubeContext returns the configured context name (may be empty).
func (k *Kubectl) KubeContext() string { return k.kubeCtx }

func (k *Kubectl) baseArgs(requestTimeout time.Duration) []string {
	args := make([]string, 0, 6)
	args = append(args, "--kubeconfig", k.kubeconfig)
	if k.kubeCtx != "" {
		args = append(args, "--context", k.kubeCtx)
	}
	if requestTimeout > 0 {
		args = append(args, "--request-timeout", strconv.Itoa(int(requestTimeout/time.Second))+"s")
	}
	return args
}

func (k *Kubectl) run(ctx context.Context, timeout, requestTimeout time.Duration, op executor.Op, args ...string) (*executor.Result, error) {
	full := append(k.baseArgs(requestTimeout), args...)
	cmd := executor.Command{
		Op:      op,
		Path:    "kubectl",
		Args:    full,
		Timeout: timeout,
		Desc:    "kubectl " + strings.Join(args, " "),
	}
	res, err := k.exec.Run(ctx, cmd)
	if res != nil {
		k.log.Debug("kubectl",
			"command", res.Display,
			"exit", res.ExitCode,
			"duration", res.Duration.Round(time.Millisecond).String(),
			"stderr", firstLines(res.Stderr, 3),
		)
	}
	if err != nil {
		return res, fmt.Errorf("run kubectl: %w", err)
	}
	if !res.OK() {
		return res, fmt.Errorf("kubectl %s failed (exit %d): %s", strings.Join(args, " "), res.ExitCode, firstLines(res.Stderr, 5))
	}
	return res, nil
}

// runReadOnly retries only explicitly read-only kubectl observations. Mutating
// commands continue to use run() and are never automatically replayed.
func (k *Kubectl) runReadOnly(ctx context.Context, timeout, requestTimeout time.Duration, op executor.Op, args ...string) (*executor.Result, error) {
	return k.runReadOnlyWithClassifier(ctx, timeout, requestTimeout, op, retry.IsTransientObservation, args...)
}

// runReadOnlyWithClassifier allows a read-only resource observation to add a
// narrowly-scoped retry condition without weakening the default classifier.
func (k *Kubectl) runReadOnlyWithClassifier(
	ctx context.Context,
	timeout, requestTimeout time.Duration,
	op executor.Op,
	retryable func(error) bool,
	args ...string,
) (*executor.Result, error) {
	command := "kubectl " + strings.Join(args, " ")
	var result *executor.Result
	outcome, err := retry.Do(
		ctx,
		retry.PolicyForTimeout(k.retryPolicy, timeout),
		command,
		func(attemptCtx context.Context) error {
			var runErr error
			result, runErr = k.run(attemptCtx, timeout, requestTimeout, op, args...)
			return runErr
		},
		retryable,
		func(event retry.Event) {
			k.log.Warn("read-only Kubernetes observation failed; retrying",
				"command", command,
				"attempt", event.Attempt,
				"next_attempt", event.Attempt+1,
				"delay", event.Delay,
				"error", event.Err,
			)
		},
	)
	if err != nil {
		return result, err
	}
	if outcome.Attempts > 1 {
		k.log.Info("read-only Kubernetes observation recovered",
			"command", command,
			"attempts", outcome.Attempts,
			"duration", outcome.Elapsed.Round(time.Millisecond),
		)
	}
	return result, nil
}

func firstLines(s string, n int) string {
	s = strings.TrimSpace(s)
	if s == "" {
		return "(no stderr)"
	}
	lines := strings.Split(s, "\n")
	if len(lines) > n {
		lines = lines[:n]
	}
	return strings.Join(lines, " | ")
}

func (k *Kubectl) ServerVersion(ctx context.Context) (string, error) {
	res, err := k.runReadOnly(ctx, 30*time.Second, 20*time.Second, executor.OpKubectl, "get", "--raw", "/version")
	if err != nil {
		return "", err
	}
	var v struct {
		GitVersion string `json:"gitVersion"`
	}
	if err := json.Unmarshal([]byte(res.Stdout), &v); err != nil {
		return "", fmt.Errorf("parse /version: %w", err)
	}
	return strings.TrimSpace(v.GitVersion), nil
}

func (k *Kubectl) LocalVersion(ctx context.Context) (string, error) {
	res, err := k.runReadOnly(ctx, 30*time.Second, 20*time.Second, executor.OpKubectl, "version", "--client", "-o", "json")
	if err != nil {
		return "", err
	}
	var v struct {
		ClientVersion struct {
			GitVersion string `json:"gitVersion"`
		} `json:"clientVersion"`
	}
	if err := json.Unmarshal([]byte(res.Stdout), &v); err != nil {
		return "", fmt.Errorf("parse kubectl version: %w", err)
	}
	return strings.TrimSpace(v.ClientVersion.GitVersion), nil
}

func (k *Kubectl) ServerEndpoint(ctx context.Context) (string, error) {
	res, err := k.runReadOnly(ctx, 30*time.Second, 20*time.Second, executor.OpKubectl, "config", "view", "--minify", "-o", "json")
	if err != nil {
		return "", err
	}
	var v struct {
		Clusters []struct {
			Cluster struct {
				Server string `json:"server"`
			} `json:"cluster"`
		} `json:"clusters"`
	}
	if err := json.Unmarshal([]byte(res.Stdout), &v); err != nil {
		return "", fmt.Errorf("parse kubeconfig: %w", err)
	}
	if len(v.Clusters) == 0 {
		return "", fmt.Errorf("kubeconfig has no cluster entry")
	}
	return v.Clusters[0].Cluster.Server, nil
}

func (k *Kubectl) Nodes(ctx context.Context) ([]Node, error) {
	res, err := k.runReadOnlyWithClassifier(ctx, 60*time.Second, 30*time.Second, executor.OpKubectl,
		retry.IsRetryableNodeObservation, "get", "nodes", "-o", "json")
	if err != nil {
		return nil, err
	}
	return parseNodes([]byte(res.Stdout))
}

func (k *Kubectl) Node(ctx context.Context, name string) (*Node, error) {
	res, err := k.runReadOnlyWithClassifier(ctx, 30*time.Second, 20*time.Second, executor.OpKubectl,
		retry.IsRetryableNodeObservation, "get", "node", name, "-o", "json")
	if err != nil {
		return nil, err
	}
	nodes, err := parseNodes([]byte(res.Stdout))
	if err != nil {
		return nil, err
	}
	if len(nodes) != 1 {
		return nil, fmt.Errorf("expected one node, got %d", len(nodes))
	}
	if nodes[0].Name != name {
		return nil, fmt.Errorf("expected node %q, got %q", name, nodes[0].Name)
	}
	return &nodes[0], nil
}

func (k *Kubectl) ReadyZ(ctx context.Context) ([]ReadyCheck, error) {
	res, err := k.runReadOnly(ctx, 30*time.Second, 20*time.Second, executor.OpKubectl, "get", "--raw", "/readyz?verbose")
	if err != nil {
		return nil, err
	}
	return parseReadyZ(res.Stdout)
}

// parseReadyZ accepts only the verbose readyz format with a recognized final
// summary. Unknown or empty output is an observation failure, never success.
func parseReadyZ(output string) ([]ReadyCheck, error) {
	var checks []ReadyCheck
	passed, failed := false, false
	for _, line := range strings.Split(output, "\n") {
		line = strings.TrimSpace(line)
		if line == "" {
			continue
		}
		switch {
		case line == "readyz check passed":
			passed = true
		case line == "readyz check failed":
			failed = true
		case strings.HasPrefix(line, "[+]"):
			fields := strings.Fields(strings.TrimSpace(line[3:]))
			if len(fields) < 2 || fields[1] != "ok" {
				return nil, fmt.Errorf("unrecognized readyz success line %q", line)
			}
			checks = append(checks, ReadyCheck{Name: fields[0], OK: true})
		case strings.HasPrefix(line, "[-]"):
			fields := strings.Fields(strings.TrimSpace(line[3:]))
			if len(fields) < 2 || (fields[1] != "failed" && fields[1] != "failed:") {
				return nil, fmt.Errorf("unrecognized readyz failure line %q", line)
			}
			detail := strings.TrimSpace(strings.TrimPrefix(strings.TrimSpace(line[3:]), fields[0]+" failed"))
			checks = append(checks, ReadyCheck{Name: fields[0], OK: false, Detail: detail})
		default:
			return nil, fmt.Errorf("unrecognized readyz output line %q", line)
		}
	}
	if len(checks) == 0 {
		return nil, fmt.Errorf("readyz output contained no recognized checks")
	}
	if passed == failed {
		return nil, fmt.Errorf("readyz output must contain exactly one recognized summary (passed or failed)")
	}
	if passed {
		for _, check := range checks {
			if !check.OK {
				return nil, fmt.Errorf("readyz summary says passed but check %q failed", check.Name)
			}
		}
	}
	if failed {
		hasFailure := false
		for _, check := range checks {
			if !check.OK {
				hasFailure = true
				break
			}
		}
		if !hasFailure {
			return nil, fmt.Errorf("readyz summary says failed but no failed check was reported")
		}
	}
	return checks, nil
}

func (k *Kubectl) Pods(ctx context.Context, namespace string) ([]Pod, error) {
	res, err := k.runReadOnly(ctx, 60*time.Second, 30*time.Second, executor.OpKubectl, "get", "pods", "-n", namespace, "-o", "json")
	if err != nil {
		return nil, err
	}
	pods, err := parsePods([]byte(res.Stdout))
	if err != nil {
		return nil, err
	}
	for i := range pods {
		pods[i].Namespace = namespace
	}
	return pods, nil
}

func (k *Kubectl) Pod(ctx context.Context, namespace, name string) (*Pod, error) {
	res, err := k.runReadOnly(ctx, 30*time.Second, 20*time.Second, executor.OpKubectl, "get", "pod", "-n", namespace, name, "-o", "json")
	if err != nil {
		return nil, err
	}
	pods, err := parsePods([]byte(res.Stdout))
	if err != nil {
		return nil, err
	}
	if len(pods) != 1 {
		return nil, fmt.Errorf("expected one pod, got %d", len(pods))
	}
	pods[0].Namespace = namespace
	return &pods[0], nil
}

func (k *Kubectl) PodImage(ctx context.Context, namespace, pod string) (string, error) {
	res, err := k.runReadOnly(ctx, 30*time.Second, 20*time.Second, executor.OpKubectl,
		"get", "pod", "-n", namespace, pod, "-o", "jsonpath={.spec.containers[0].image}")
	if err != nil {
		return "", err
	}
	return strings.TrimSpace(res.Stdout), nil
}

func (k *Kubectl) PodLogs(ctx context.Context, namespace, pod, container string) (string, error) {
	args := []string{"logs", "-n", namespace, pod, "--tail=200"}
	if container != "" {
		args = append(args, "-c", container)
	}
	res, err := k.runReadOnly(ctx, 60*time.Second, 0, executor.OpKubectl, args...)
	if err != nil {
		return "", err
	}
	return res.Stdout, nil
}

func (k *Kubectl) GetJSON(ctx context.Context, resource string, extra ...string) ([]byte, error) {
	args := []string{"get", resource}
	args = append(args, extra...)
	args = append(args, "-o", "json")
	res, err := k.runReadOnly(ctx, 60*time.Second, 30*time.Second, executor.OpKubectl, args...)
	if err != nil {
		return nil, err
	}
	return []byte(res.Stdout), nil
}

func (k *Kubectl) Drain(ctx context.Context, node string, opts DrainOptions) error {
	timeout := opts.Timeout
	if timeout <= 0 {
		timeout = 10 * time.Minute
	}
	args := []string{"drain", node, "--timeout=" + timeout.String()}
	if opts.IgnoreDaemonSets {
		args = append(args, "--ignore-daemonsets")
	}
	if opts.DeleteEmptyDirData {
		args = append(args, "--delete-emptydir-data")
	}
	if opts.Force {
		args = append(args, "--force")
	}
	_, err := k.run(ctx, timeout+2*time.Minute, 0, executor.OpKubectl, args...)
	return err
}

func (k *Kubectl) Uncordon(ctx context.Context, node string) error {
	_, err := k.run(ctx, 60*time.Second, 30*time.Second, executor.OpKubectl, "uncordon", node)
	return err
}

func (k *Kubectl) Apply(ctx context.Context, manifest []byte) error {
	full := append(k.baseArgs(0), "apply", "-f", "-")
	cmd := executor.Command{
		Op:      executor.OpKubectl,
		Path:    "kubectl",
		Args:    full,
		Stdin:   manifest,
		Timeout: 60 * time.Second,
		Desc:    "kubectl apply -f -",
	}
	res, err := k.exec.Run(ctx, cmd)
	if err != nil {
		return err
	}
	if !res.OK() {
		return fmt.Errorf("kubectl apply failed: %s", firstLines(res.Stderr, 5))
	}
	return nil
}

func (k *Kubectl) DeletePod(ctx context.Context, namespace, pod string) error {
	_, err := k.run(ctx, 60*time.Second, 30*time.Second, executor.OpKubectl,
		"delete", "pod", "-n", namespace, pod, "--ignore-not-found=true", "--wait=false")
	return err
}

func (k *Kubectl) WaitPodPhase(ctx context.Context, namespace, pod, phase string, timeout time.Duration) error {
	deadline := time.Now().Add(timeout)
	for {
		p, err := k.Pod(ctx, namespace, pod)
		if err == nil {
			switch {
			case p.Phase == phase:
				return nil
			case p.Phase == "Failed":
				return fmt.Errorf("pod %s/%s entered phase Failed", namespace, pod)
			}
		}
		if time.Now().After(deadline) {
			if err != nil {
				return fmt.Errorf("wait for pod %s/%s to reach %s: %w", namespace, pod, phase, err)
			}
			return fmt.Errorf("timed out waiting for pod %s/%s to reach phase %s", namespace, pod, phase)
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(3 * time.Second):
		}
	}
}

func (k *Kubectl) ExecInPod(ctx context.Context, namespace, pod string, argv []string) (*executor.Result, error) {
	if len(argv) == 0 {
		return nil, fmt.Errorf("exec: empty argv")
	}
	args := append([]string{"exec", "-n", namespace, pod, "--"}, argv...)
	full := append(k.baseArgs(0), args...)
	cmd := executor.Command{
		Op:      executor.OpKubectl,
		Path:    "kubectl",
		Args:    full,
		Timeout: 5 * time.Minute,
		Desc:    "kubectl exec " + namespace + "/" + pod,
	}
	res, err := k.exec.Run(ctx, cmd)
	if err != nil {
		return res, err
	}
	if !res.OK() {
		return res, fmt.Errorf("kubectl exec %s/%s %s failed (exit %d): %s", namespace, pod, strings.Join(argv, " "), res.ExitCode, firstLines(res.Stderr, 3))
	}
	return res, nil
}

// --- JSON parsing -----------------------------------------------------------

type nodeEntry struct {
	Metadata struct {
		Name   string            `json:"name"`
		Labels map[string]string `json:"labels"`
	} `json:"metadata"`
	Spec struct {
		Unschedulable bool `json:"unschedulable"`
	} `json:"spec"`
	Status struct {
		Conditions []struct {
			Type    string `json:"type"`
			Status  string `json:"status"`
			Reason  string `json:"reason"`
			Message string `json:"message"`
		} `json:"conditions"`
		NodeInfo struct {
			KubeletVersion          string `json:"kubeletVersion"`
			OSImage                 string `json:"osImage"`
			Architecture            string `json:"architecture"`
			ContainerRuntimeVersion string `json:"containerRuntimeVersion"`
		} `json:"nodeInfo"`
		Addresses []struct {
			Type    string `json:"type"`
			Address string `json:"address"`
		} `json:"addresses"`
	} `json:"status"`
}

func parseNodeEntry(e nodeEntry) (Node, error) {
	if strings.TrimSpace(e.Metadata.Name) == "" {
		return Node{}, fmt.Errorf("node entry has no metadata.name")
	}

	n := Node{
		Name:           e.Metadata.Name,
		Unschedulable:  e.Spec.Unschedulable,
		KubeletVersion: strings.TrimSpace(e.Status.NodeInfo.KubeletVersion),
		OSImage:        e.Status.NodeInfo.OSImage,
		Architecture:   e.Status.NodeInfo.Architecture,
		RuntimeVersion: e.Status.NodeInfo.ContainerRuntimeVersion,
		Conditions:     map[string]NodeCondition{},
	}
	_, n.IsControlPlane = e.Metadata.Labels["node-role.kubernetes.io/control-plane"]
	if !n.IsControlPlane {
		_, n.IsControlPlane = e.Metadata.Labels["node-role.kubernetes.io/master"]
	}
	for _, c := range e.Status.Conditions {
		n.Conditions[c.Type] = NodeCondition{Type: c.Type, Status: c.Status, Reason: c.Reason, Message: c.Message}
	}
	if c, ok := n.Conditions["Ready"]; ok {
		n.Ready = strings.EqualFold(c.Status, "True")
	}
	for _, a := range e.Status.Addresses {
		if a.Type == "InternalIP" {
			n.InternalIP = a.Address
			break
		}
	}
	return n, nil
}

func parseNodes(data []byte) ([]Node, error) {
	var envelope struct {
		Kind  string            `json:"kind"`
		Items []json.RawMessage `json:"items"`
	}
	if err := json.Unmarshal(data, &envelope); err != nil {
		return nil, fmt.Errorf("parse nodes: %w", err)
	}

	switch envelope.Kind {
	case "NodeList", "List":
		out := make([]Node, 0, len(envelope.Items))
		for i, raw := range envelope.Items {
			// A generic Kubernetes List does not identify its resource type at
			// the top level. Require every item to explicitly identify itself
			// as a Node rather than interpreting arbitrary objects as nodes.
			if envelope.Kind == "List" {
				var itemKind struct {
					Kind string `json:"kind"`
				}
				if err := json.Unmarshal(raw, &itemKind); err != nil {
					return nil, fmt.Errorf("parse nodes: items[%d]: %w", i, err)
				}
				if itemKind.Kind != "Node" {
					return nil, fmt.Errorf("parse nodes: items[%d] in generic List has kind %q, want Node", i, itemKind.Kind)
				}
			}

			var entry nodeEntry
			if err := json.Unmarshal(raw, &entry); err != nil {
				return nil, fmt.Errorf("parse nodes: items[%d]: %w", i, err)
			}
			node, err := parseNodeEntry(entry)
			if err != nil {
				return nil, fmt.Errorf("parse nodes: items[%d]: %w", i, err)
			}
			out = append(out, node)
		}
		return out, nil
	case "Node":
		var entry nodeEntry
		if err := json.Unmarshal(data, &entry); err != nil {
			return nil, fmt.Errorf("parse node: %w", err)
		}
		node, err := parseNodeEntry(entry)
		if err != nil {
			return nil, fmt.Errorf("parse node: %w", err)
		}
		return []Node{node}, nil
	default:
		return nil, fmt.Errorf("parse nodes: response kind %q is neither Node, NodeList nor List", envelope.Kind)
	}
}

type podEntry struct {
	Metadata struct {
		Name              string            `json:"name"`
		Namespace         string            `json:"namespace"`
		DeletionTimestamp string            `json:"deletionTimestamp"`
		Labels            map[string]string `json:"labels"`
	} `json:"metadata"`
	Spec struct {
		NodeName   string `json:"nodeName"`
		Containers []struct {
			Image string `json:"image"`
		} `json:"containers"`
	} `json:"spec"`
	Status struct {
		Phase      string `json:"phase"`
		Reason     string `json:"reason"`
		Message    string `json:"message"`
		Conditions []struct {
			Type    string `json:"type"`
			Status  string `json:"status"`
			Reason  string `json:"reason"`
			Message string `json:"message"`
		} `json:"conditions"`
		ContainerStatuses []struct {
			Name         string `json:"name"`
			Ready        bool   `json:"ready"`
			RestartCount int    `json:"restartCount"`
			State struct {
				Waiting *struct {
					Reason  string `json:"reason"`
					Message string `json:"message"`
				} `json:"waiting"`
				Terminated *struct {
					Reason   string `json:"reason"`
					Message  string `json:"message"`
					ExitCode int    `json:"exitCode"`
				} `json:"terminated"`
			} `json:"state"`
			LastState struct {
				Terminated *struct {
					Reason   string `json:"reason"`
					Message  string `json:"message"`
					ExitCode int    `json:"exitCode"`
				} `json:"terminated"`
			} `json:"lastState"`
		} `json:"containerStatuses"`
	} `json:"status"`
}

func parsePodEntry(e podEntry) Pod {
	p := Pod{
		Name:              e.Metadata.Name,
		Namespace:         e.Metadata.Namespace,
		Labels:            e.Metadata.Labels,
		NodeName:          e.Spec.NodeName,
		Phase:             e.Status.Phase,
		DeletionTimestamp: strings.TrimSpace(e.Metadata.DeletionTimestamp),
		Deleting:          strings.TrimSpace(e.Metadata.DeletionTimestamp) != "",
	}
	for _, c := range e.Spec.Containers {
		p.Images = append(p.Images, c.Image)
	}

	readyConditionFound := false
	for _, condition := range e.Status.Conditions {
		if condition.Type != "Ready" {
			continue
		}
		readyConditionFound = true
		p.Ready = strings.EqualFold(condition.Status, "True")
		if !p.Ready {
			detail := strings.TrimSpace(strings.TrimSpace(condition.Reason) + " " + strings.TrimSpace(condition.Message))
			if detail != "" {
				p.ContainerIssues = append(p.ContainerIssues, "PodReady: "+detail)
			}
		}
		break
	}

	if !readyConditionFound {
		p.Ready = len(e.Status.ContainerStatuses) > 0
	}
	for _, cs := range e.Status.ContainerStatuses {
		p.Restarts += cs.RestartCount
		if cs.Ready {
			continue
		}
		p.Ready = false
		name := strings.TrimSpace(cs.Name)
		if name == "" {
			name = "container"
		}
		detail := "not ready"
		switch {
		case cs.State.Waiting != nil:
			waiting := cs.State.Waiting
			detail = "waiting"
			if waiting.Reason != "" {
				detail += ": " + waiting.Reason
			}
			if waiting.Message != "" {
				detail += ": " + waiting.Message
			}
		case cs.State.Terminated != nil:
			terminated := cs.State.Terminated
			detail = fmt.Sprintf("terminated: exitCode=%d", terminated.ExitCode)
			if terminated.Reason != "" {
				detail += " reason=" + terminated.Reason
			}
			if terminated.Message != "" {
				detail += " message=" + terminated.Message
			}
		case cs.LastState.Terminated != nil:
			last := cs.LastState.Terminated
			detail = fmt.Sprintf("last termination: exitCode=%d", last.ExitCode)
			if last.Reason != "" {
				detail += " reason=" + last.Reason
			}
			if last.Message != "" {
				detail += " message=" + last.Message
			}
		}
		p.ContainerIssues = append(p.ContainerIssues, name+": "+detail)
	}
	if !p.Ready && len(p.ContainerIssues) == 0 {
		detail := strings.TrimSpace(strings.TrimSpace(e.Status.Reason) + " " + strings.TrimSpace(e.Status.Message))
		if detail != "" {
			p.ContainerIssues = append(p.ContainerIssues, detail)
		}
	}
	return p
}

func parsePods(data []byte) ([]Pod, error) {
	// kubectl may return a typed Pod/PodList, or a generic Kubernetes List
	// containing typed Pod items. Validate generic List item kinds strictly.
	var envelope struct {
		Kind  string            `json:"kind"`
		Items []json.RawMessage `json:"items"`
	}
	if err := json.Unmarshal(data, &envelope); err != nil {
		return nil, fmt.Errorf("parse pods: %w", err)
	}

	switch envelope.Kind {
	case "PodList", "List":
		out := make([]Pod, 0, len(envelope.Items))
		for i, raw := range envelope.Items {
			if envelope.Kind == "List" {
				var itemKind struct {
					Kind string `json:"kind"`
				}
				if err := json.Unmarshal(raw, &itemKind); err != nil {
					return nil, fmt.Errorf("parse pods: items[%d]: %w", i, err)
				}
				if itemKind.Kind != "Pod" {
					return nil, fmt.Errorf("parse pods: items[%d] in generic List has kind %q, want Pod", i, itemKind.Kind)
				}
			}

			var entry podEntry
			if err := json.Unmarshal(raw, &entry); err != nil {
				return nil, fmt.Errorf("parse pods: items[%d]: %w", i, err)
			}
			if strings.TrimSpace(entry.Metadata.Name) == "" {
				return nil, fmt.Errorf("parse pods: items[%d] has no metadata.name", i)
			}
			out = append(out, parsePodEntry(entry))
		}
		return out, nil
	case "Pod":
		var single podEntry
		if err := json.Unmarshal(data, &single); err != nil {
			return nil, fmt.Errorf("parse pod: %w", err)
		}
		if strings.TrimSpace(single.Metadata.Name) == "" {
			return nil, fmt.Errorf("parse pod: response has no metadata.name")
		}
		return []Pod{parsePodEntry(single)}, nil
	default:
		return nil, fmt.Errorf("parse pods: response kind %q is neither Pod, PodList nor List", envelope.Kind)
	}
}


// ParsePods parses a Kubernetes Pod or PodList response and retains lifecycle
// and readiness details needed by post-upgrade health checks.
func ParsePods(data []byte) ([]Pod, error) {
	return parsePods(data)
}
