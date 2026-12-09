package cluster

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"strings"
	"testing"
	"time"

	"k8s-upgrade/internal/executor"
	"k8s-upgrade/internal/retry"
)

func TestParseReadyZ(t *testing.T) {
	tests := []struct {
		name string
		out  string
		wantErr bool
		wantChecks int
	}{
		{name:"healthy", out:"[+]ping ok\n[+]log ok\n[+]etcd ok\nreadyz check passed\n", wantChecks:3},
		{name:"unhealthy", out:"[+]ping ok\n[-]etcd failed: context deadline exceeded\nreadyz check failed\n", wantChecks:2},
		{name:"empty", out:"", wantErr:true},
		{name:"unknown", out:"apiserver is ready\n", wantErr:true},
		{name:"summary missing", out:"[+]ping ok\n", wantErr:true},
		{name:"summary mismatch", out:"[+]ping ok\n[-]etcd failed: timeout\nreadyz check passed\n", wantErr:true},
		{name:"no checks", out:"readyz check passed\n", wantErr:true},
		{name:"malformed check", out:"[+]ping\nreadyz check passed\n", wantErr:true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := parseReadyZ(tt.out)
			if (err != nil) != tt.wantErr {
				t.Fatalf("parseReadyZ error = %v, wantErr %t", err, tt.wantErr)
			}
			if err != nil { return }
			if len(got) != tt.wantChecks {
				t.Fatalf("checks = %d, want %d", len(got), tt.wantChecks)
			}
			if tt.name == "unhealthy" && (got[1].OK || !strings.Contains(got[1].Detail, "context deadline exceeded")) {
				t.Fatalf("failed check not preserved: %+v", got[1])
			}
		})
	}
}

func TestParsePodsAcceptsPodAndPodList(t *testing.T) {
	single := `{
		"apiVersion":"v1",
		"kind":"Pod",
		"metadata":{"name":"etcd-master01","labels":{"component":"etcd"}},
		"spec":{"nodeName":"master01","containers":[{"image":"registry.k8s.io/etcd:3.5.16"}]},
		"status":{"phase":"Running","containerStatuses":[{"ready":true,"restartCount":2}]}
	}`
	got, err := parsePods([]byte(single))
	if err != nil {
		t.Fatalf("parse single Pod: %v", err)
	}
	if len(got) != 1 || got[0].Name != "etcd-master01" || got[0].NodeName != "master01" || got[0].Phase != "Running" || !got[0].Ready || got[0].Restarts != 2 || len(got[0].Images) != 1 {
		t.Fatalf("unexpected single Pod result: %+v", got)
	}

	list := `{"apiVersion":"v1","kind":"PodList","items":[{"metadata":{"name":"etcd-master01"},"spec":{"nodeName":"master01"},"status":{"phase":"Running","containerStatuses":[{"ready":true}]}}]}`
	got, err = parsePods([]byte(list))
	if err != nil {
		t.Fatalf("parse PodList: %v", err)
	}
	if len(got) != 1 || got[0].Name != "etcd-master01" {
		t.Fatalf("unexpected PodList result: %+v", got)
	}
}

func TestParsePodsCapturesDeletionAndContainerReadinessReason(t *testing.T) {
	data := []byte(`{
		"apiVersion":"v1",
		"kind":"Pod",
		"metadata":{"name":"calico-node-old","namespace":"calico-system","deletionTimestamp":"2026-12-07T09:00:00Z"},
		"spec":{"nodeName":"worker-1","containers":[{"image":"docker.io/calico/node:v3.29.0"}]},
		"status":{
			"phase":"Running",
			"conditions":[{"type":"Ready","status":"False","reason":"ContainersNotReady","message":"containers with unready status: [calico-node]"}],
			"containerStatuses":[{"name":"calico-node","ready":false,"restartCount":3,
				"state":{"waiting":{"reason":"CrashLoopBackOff","message":"back-off restarting failed container"}}}]
		}
	}`)
	pods, err := ParsePods(data)
	if err != nil {
		t.Fatalf("ParsePods: %v", err)
	}
	if len(pods) != 1 {
		t.Fatalf("got %d Pods, want 1", len(pods))
	}
	pod := pods[0]
	if !pod.Deleting || pod.DeletionTimestamp == "" {
		t.Fatalf("deletion lifecycle was not captured: %+v", pod)
	}
	if pod.Ready || pod.Restarts != 3 {
		t.Fatalf("readiness/restart state not parsed: %+v", pod)
	}
	joined := strings.Join(pod.ContainerIssues, " ")
	if !strings.Contains(joined, "CrashLoopBackOff") || !strings.Contains(joined, "back-off restarting") {
		t.Fatalf("container failure detail was not preserved: %v", pod.ContainerIssues)
	}
}

func TestParsePodsRejectsUnknownObject(t *testing.T) {
	if _, err := parsePods([]byte(`{"kind":"Node","metadata":{"name":"master01"}}`)); err == nil {
		t.Fatal("expected non-Pod object to be rejected")
	}
}


func TestParseNodesAcceptsNodeAndNodeList(t *testing.T) {
	single := `{
		"apiVersion":"v1",
		"kind":"Node",
		"metadata":{
			"name":"master01",
			"labels":{"node-role.kubernetes.io/control-plane":""}
		},
		"spec":{"unschedulable":true},
		"status":{
			"conditions":[{"type":"Ready","status":"True","reason":"KubeletReady","message":"ready"}],
			"nodeInfo":{
				"kubeletVersion":"v1.33.13",
				"osImage":"Ubuntu 24.04.1 LTS",
				"architecture":"amd64",
				"containerRuntimeVersion":"containerd://2.0.5"
			},
			"addresses":[{"type":"InternalIP","address":"172.30.170.254"}]
		}
	}`

	got, err := parseNodes([]byte(single))
	if err != nil {
		t.Fatalf("parse single Node: %v", err)
	}
	if len(got) != 1 {
		t.Fatalf("single Node count = %d, want 1", len(got))
	}
	node := got[0]
	if node.Name != "master01" || !node.Unschedulable || !node.IsControlPlane || !node.Ready {
		t.Fatalf("unexpected single Node identity/status: %+v", node)
	}
	if node.KubeletVersion != "v1.33.13" || node.OSImage != "Ubuntu 24.04.1 LTS" ||
		node.Architecture != "amd64" || node.RuntimeVersion != "containerd://2.0.5" ||
		node.InternalIP != "172.30.170.254" {
		t.Fatalf("unexpected single Node details: %+v", node)
	}
	if condition, ok := node.Conditions["Ready"]; !ok || condition.Reason != "KubeletReady" || condition.Message != "ready" {
		t.Fatalf("Ready condition not preserved: %+v", node.Conditions)
	}

	list := `{
		"apiVersion":"v1",
		"kind":"NodeList",
		"items":[
			{
				"metadata":{"name":"master01","labels":{"node-role.kubernetes.io/control-plane":""}},
				"spec":{"unschedulable":true},
				"status":{"nodeInfo":{"kubeletVersion":"v1.33.13"}}
			},
			{
				"metadata":{"name":"worker01","labels":{"node-role.kubernetes.io/worker":""}},
				"status":{"nodeInfo":{"kubeletVersion":"v1.32.13"}}
			}
		]
	}`
	got, err = parseNodes([]byte(list))
	if err != nil {
		t.Fatalf("parse NodeList: %v", err)
	}
	if len(got) != 2 || got[0].Name != "master01" || got[1].Name != "worker01" ||
		!got[0].IsControlPlane || got[1].IsControlPlane {
		t.Fatalf("unexpected NodeList result: %+v", got)
	}
}

func TestParseNodesAcceptsEmptyNodeList(t *testing.T) {
	got, err := parseNodes([]byte(`{"apiVersion":"v1","kind":"NodeList","items":[]}`))
	if err != nil {
		t.Fatalf("parse empty NodeList: %v", err)
	}
	if len(got) != 0 {
		t.Fatalf("empty NodeList count = %d, want 0", len(got))
	}
}

func TestParseNodesRejectsUnknownOrMalformedObjects(t *testing.T) {
	tests := []struct {
		name string
		data string
	}{
		{name: "unknown kind", data: `{"apiVersion":"v1","kind":"Pod","metadata":{"name":"not-a-node"}}`},
		{name: "missing kind", data: `{"metadata":{"name":"master01"}}`},
		{name: "Node without metadata.name", data: `{"apiVersion":"v1","kind":"Node","metadata":{}}`},
		{name: "NodeList item without metadata.name", data: `{"apiVersion":"v1","kind":"NodeList","items":[{"metadata":{}}]}`},
		{name: "invalid JSON", data: `{"kind":`},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if _, err := parseNodes([]byte(tt.data)); err == nil {
				t.Fatal("expected parseNodes to reject malformed or unsupported object")
			}
		})
	}
}

func TestParseNodesAcceptsGenericList(t *testing.T) {
	data := `{
		"apiVersion":"v1",
		"kind":"List",
		"items":[{
			"apiVersion":"v1",
			"kind":"Node",
			"metadata":{"name":"master01","labels":{"node-role.kubernetes.io/control-plane":""}},
			"spec":{"unschedulable":true},
			"status":{"nodeInfo":{"kubeletVersion":"v1.33.13"}}
		}]
	}`

	got, err := parseNodes([]byte(data))
	if err != nil {
		t.Fatalf("parse generic List of Nodes: %v", err)
	}
	if len(got) != 1 || got[0].Name != "master01" || !got[0].IsControlPlane ||
		!got[0].Unschedulable || got[0].KubeletVersion != "v1.33.13" {
		t.Fatalf("unexpected generic List result: %+v", got)
	}
}

func TestParseNodesRejectsNonNodeGenericListItems(t *testing.T) {
	data := `{
		"apiVersion":"v1",
		"kind":"List",
		"items":[{
			"apiVersion":"v1",
			"kind":"Pod",
			"metadata":{"name":"not-a-node"}
		}]
	}`
	if _, err := parseNodes([]byte(data)); err == nil {
		t.Fatal("expected generic List containing a Pod to be rejected")
	}
}

func TestParsePodsAcceptsGenericList(t *testing.T) {
	data := `{
		"apiVersion":"v1",
		"kind":"List",
		"items":[{
			"apiVersion":"v1",
			"kind":"Pod",
			"metadata":{"name":"etcd-master01","labels":{"component":"etcd"}},
			"spec":{"nodeName":"master01","containers":[{"image":"registry.k8s.io/etcd:3.5.24"}]},
			"status":{"phase":"Running","containerStatuses":[{"ready":true,"restartCount":1}]}
		}]
	}`

	got, err := parsePods([]byte(data))
	if err != nil {
		t.Fatalf("parse generic List of Pods: %v", err)
	}
	if len(got) != 1 || got[0].Name != "etcd-master01" || got[0].NodeName != "master01" ||
		got[0].Phase != "Running" || !got[0].Ready || got[0].Restarts != 1 {
		t.Fatalf("unexpected generic List result: %+v", got)
	}
}

type scriptedKubectlExecutor struct {
	calls   int
	fail    error
	failAll bool
	stderr  string
	stdout  string
}

func (e *scriptedKubectlExecutor) Describe() string { return "scripted-kubectl" }

func (e *scriptedKubectlExecutor) Run(ctx context.Context, cmd executor.Command) (*executor.Result, error) {
	e.calls++
	if e.fail != nil && (e.calls == 1 || e.failAll) {
		return &executor.Result{Op: cmd.Op, ExitCode: 1, Stderr: e.stderr}, nil
	}
	return &executor.Result{Op: cmd.Op, ExitCode: 0, Stdout: e.stdout}, nil
}

func TestNodeRetriesTransientReadOnlyObservation(t *testing.T) {
	ex := &scriptedKubectlExecutor{
		fail: errors.New("transient"),
		stderr: "Unable to connect to the server: net/http: TLS handshake timeout",
		stdout: `{"apiVersion":"v1","kind":"Node","metadata":{"name":"master01"},"status":{"conditions":[{"type":"Ready","status":"True"}],"nodeInfo":{"kubeletVersion":"v1.33.13"}}}`,
	}
	log := slog.New(slog.NewTextHandler(io.Discard, nil))
	k := NewKubectl(ex, "/tmp/kubeconfig", "", log)
	k.retryPolicy = retry.Policy{MaxAttempts: 3, InitialDelay: time.Millisecond, MaxDelay: time.Millisecond}

	node, err := k.Node(context.Background(), "master01")
	if err != nil {
		t.Fatalf("Node: %v", err)
	}
	if ex.calls != 2 {
		t.Fatalf("kubectl calls=%d, want 2", ex.calls)
	}
	if node.Name != "master01" || node.KubeletVersion != "v1.33.13" || !node.Ready {
		t.Fatalf("unexpected node: %+v", node)
	}
}


func TestNodeRetriesForbiddenRBACObservationThenSucceeds(t *testing.T) {
	ex := &scriptedKubectlExecutor{
		fail: errors.New("forbidden"),
		stderr: `Error from server (Forbidden): nodes "master01" is forbidden: User "kubernetes-admin" cannot get resource "nodes" in API group "" at the cluster scope`,
		stdout: `{"apiVersion":"v1","kind":"Node","metadata":{"name":"master01"},"status":{"conditions":[{"type":"Ready","status":"True"}],"nodeInfo":{"kubeletVersion":"v1.33.13"}}}`,
	}
	log := slog.New(slog.NewTextHandler(io.Discard, nil))
	k := NewKubectl(ex, "/tmp/kubeconfig", "", log)
	k.retryPolicy = retry.Policy{MaxAttempts: 3, InitialDelay: time.Millisecond, MaxDelay: time.Millisecond}

	node, err := k.Node(context.Background(), "master01")
	if err != nil {
		t.Fatalf("Node: %v", err)
	}
	if ex.calls != 2 {
		t.Fatalf("kubectl calls=%d, want 2", ex.calls)
	}
	if node.Name != "master01" || node.KubeletVersion != "v1.33.13" || !node.Ready {
		t.Fatalf("unexpected node: %+v", node)
	}
}


func TestNodeStopsAfterBoundedForbiddenRBACRetries(t *testing.T) {
	ex := &scriptedKubectlExecutor{
		fail: errors.New("forbidden"),
		failAll: true,
		stderr: `Error from server (Forbidden): nodes "master01" is forbidden: User "kubernetes-admin" cannot get resource "nodes" in API group "" at the cluster scope`,
	}
	log := slog.New(slog.NewTextHandler(io.Discard, nil))
	k := NewKubectl(ex, "/tmp/kubeconfig", "", log)
	k.retryPolicy = retry.Policy{MaxAttempts: 3, InitialDelay: time.Millisecond, MaxDelay: time.Millisecond}

	_, err := k.Node(context.Background(), "master01")
	var exhausted *retry.ExhaustedError
	if !errors.As(err, &exhausted) {
		t.Fatalf("expected bounded retry exhaustion, got %v", err)
	}
	if ex.calls != 3 || exhausted.Attempts != 3 {
		t.Fatalf("kubectl calls=%d exhausted=%+v, want exactly 3 attempts", ex.calls, exhausted)
	}
	if !strings.Contains(err.Error(), "Forbidden") {
		t.Fatalf("final error should preserve the authorization denial, got %v", err)
	}
}

func TestNodeDoesNotRetryPermanentObservationError(t *testing.T) {
	ex := &scriptedKubectlExecutor{
		fail:   errors.New("permanent"),
		stderr: "Error from server (Forbidden): nodes is forbidden",
	}
	log := slog.New(slog.NewTextHandler(io.Discard, nil))
	k := NewKubectl(ex, "/tmp/kubeconfig", "", log)
	k.retryPolicy = retry.Policy{MaxAttempts: 5, InitialDelay: time.Millisecond, MaxDelay: time.Millisecond}

	_, err := k.Node(context.Background(), "master01")
	if err == nil || !strings.Contains(err.Error(), "Forbidden") {
		t.Fatalf("expected Forbidden error, got %v", err)
	}
	if ex.calls != 1 {
		t.Fatalf("kubectl calls=%d, want 1 for permanent error", ex.calls)
	}
}

