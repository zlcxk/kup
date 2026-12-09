package logger

import (
	"bytes"
	"context"
	"encoding/json"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestConsoleHandlerFormatsStepEventsCompactly(t *testing.T) {
	var output bytes.Buffer
	handler := newConsoleHandler(&output, slog.LevelInfo, nil).WithAttrs([]slog.Attr{
		slog.String("node", "master03"),
		slog.String("role", "control-plane"),
	})

	record := slog.NewRecord(
		time.Date(2026, 12, 9, 15, 16, 31, 0, time.FixedZone("UTC+8", 8*60*60)),
		slog.LevelInfo,
		"step completed",
		0,
	)
	record.AddAttrs(
		slog.String("step", "RepoConfigured"),
		slog.Duration("duration", 3594*time.Millisecond),
	)
	if err := handler.Handle(context.Background(), record); err != nil {
		t.Fatalf("Handle: %v", err)
	}

	got := output.String()
	for _, want := range []string{
		"15:16:31 INFO  step completed",
		"node=master03",
		"role=control-plane",
		"step=RepoConfigured",
		"duration=3.594s",
	} {
		if !strings.Contains(got, want) {
			t.Errorf("console output missing %q:\n%s", want, got)
		}
	}
	if strings.Contains(got, "time=") || strings.Contains(got, "level=INFO") || strings.Contains(got, "msg=") {
		t.Fatalf("console output should not use raw slog key/value framing:\n%s", got)
	}
}

func TestConsoleHandlerRendersKubeadmPlanAsMultilineBlock(t *testing.T) {
	var output bytes.Buffer
	handler := newConsoleHandler(&output, slog.LevelInfo, nil).WithAttrs([]slog.Attr{
		slog.String("node", "master01"),
	})
	plan := "[preflight] Running pre-flight checks.\n[upgrade/versions] Cluster version: 1.32.13\nCOMPONENT   CURRENT    TARGET\nkubelet     v1.32.13   v1.33.13"

	record := slog.NewRecord(time.Date(2026, 12, 9, 15, 18, 37, 0, time.Local), slog.LevelInfo, "kubeadm upgrade plan", 0)
	record.AddAttrs(slog.String("output", plan))
	if err := handler.Handle(context.Background(), record); err != nil {
		t.Fatalf("Handle: %v", err)
	}

	got := output.String()
	for _, want := range []string{
		"INFO  kubeadm upgrade plan node=master01",
		"┌─ kubeadm upgrade plan output",
		"│ [preflight] Running pre-flight checks.",
		"│ [upgrade/versions] Cluster version: 1.32.13",
		"│ COMPONENT   CURRENT    TARGET",
		"│ kubelet     v1.32.13   v1.33.13",
		"└─",
	} {
		if !strings.Contains(got, want) {
			t.Errorf("multiline plan output missing %q:\n%s", want, got)
		}
	}
	if strings.Contains(got, "output=\"") || strings.Contains(got, "\\n") {
		t.Fatalf("plan output should be rendered as real lines, not an escaped attribute:\n%s", got)
	}
}

func TestConsoleHandlerSummarizesVerboseApplyOutput(t *testing.T) {
	var output bytes.Buffer
	handler := newConsoleHandler(&output, slog.LevelInfo, nil).WithAttrs([]slog.Attr{
		slog.String("node", "master01"),
	})
	record := slog.NewRecord(time.Now(), slog.LevelInfo, "kubeadm upgrade apply completed", 0)
	record.AddAttrs(slog.String("output", "step one\nstep two\nstep three"))
	if err := handler.Handle(context.Background(), record); err != nil {
		t.Fatalf("Handle: %v", err)
	}

	got := output.String()
	if !strings.Contains(got, "output=\"3 lines captured; see master01.log\"") {
		t.Fatalf("expected concise output reference:\n%s", got)
	}
	if strings.Contains(got, "step one") || strings.Contains(got, "step two") {
		t.Fatalf("verbose apply output should remain in the node log, not flood the console:\n%s", got)
	}
}

func TestConsoleHandlerExpandsHealthFailuresIntoBullets(t *testing.T) {
	var output bytes.Buffer
	handler := newConsoleHandler(&output, slog.LevelWarn, nil)
	record := slog.NewRecord(time.Now(), slog.LevelWarn, "post-upgrade health is not yet stable; recovery window will restart", 0)
	record.AddAttrs(slog.String("failures", "Control plane pods: not ready: kube-apiserver-master01 | Calico agents: not ready on master01 | CoreDNS pods: 0/2 ready"))

	if err := handler.Handle(context.Background(), record); err != nil {
		t.Fatalf("Handle: %v", err)
	}
	got := output.String()
	if strings.Contains(got, " | ") {
		t.Fatalf("health failures should not stay in one pipe-delimited line:\n%s", got)
	}
	for _, want := range []string{
		"WARN  post-upgrade health is not yet stable",
		"- Control plane pods: not ready: kube-apiserver-master01",
		"- Calico agents: not ready on master01",
		"- CoreDNS pods: 0/2 ready",
	} {
		if !strings.Contains(got, want) {
			t.Errorf("expanded health output missing %q:\n%s", want, got)
		}
	}
}


func TestConsoleHandlerSummarizesReadyZFailure(t *testing.T) {
	var output bytes.Buffer
	handler := newConsoleHandler(&output, slog.LevelWarn, nil)
	err := `kubectl get --raw /readyz?verbose failed: Error from server (InternalError): an error on the server ("[+]ping ok\n[-]poststarthook/apiservice-discovery-controller failed: reason withheld\n[+]etcd ok\nreadyz check failed") has prevented the request from succeeding`
	record := slog.NewRecord(time.Now(), slog.LevelWarn, "read-only Kubernetes observation failed; retrying", 0)
	record.AddAttrs(slog.String("command", "kubectl get --raw /readyz?verbose"), slog.String("error", err))
	if handleErr := handler.Handle(context.Background(), record); handleErr != nil {
		t.Fatalf("Handle: %v", handleErr)
	}
	got := output.String()
	for _, want := range []string{
		"API server ReadyZ failed: poststarthook/apiservice-discovery-controller",
		"details in run.log",
	} {
		if !strings.Contains(got, want) {
			t.Errorf("console output missing %q:\n%s", want, got)
		}
	}
	if strings.Contains(got, "ping ok") || strings.Contains(got, "etcd ok") || len(got) > 500 {
		t.Fatalf("ReadyZ console error was not compacted:\n%s", got)
	}
}

func TestConsoleHandlerTruncatesLongGenericError(t *testing.T) {
	var output bytes.Buffer
	handler := newConsoleHandler(&output, slog.LevelWarn, nil)
	longError := strings.Repeat("verbose API error ", 80)
	record := slog.NewRecord(time.Now(), slog.LevelWarn, "observation failed", 0)
	record.AddAttrs(slog.String("error", longError))
	if err := handler.Handle(context.Background(), record); err != nil {
		t.Fatalf("Handle: %v", err)
	}
	got := output.String()
	if len(got) > 450 || !strings.Contains(got, "truncated; details in run.log") {
		t.Fatalf("expected bounded console error with log reference:\n%s", got)
	}
}

func TestNodeLogRetainsFullStructuredCommandOutput(t *testing.T) {
	dir := t.TempDir()
	var console bytes.Buffer
	logger, err := New(dir, &console, slog.LevelInfo)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	fullOutput := "first command output line\nsecond command output line"
	logger.Node("master01").Info("kubeadm upgrade apply completed", "output", fullOutput)
	if err := logger.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	data, err := os.ReadFile(filepath.Join(dir, "master01.log"))
	if err != nil {
		t.Fatalf("read node log: %v", err)
	}
	var record map[string]any
	if err := json.Unmarshal(bytes.TrimSpace(data), &record); err != nil {
		t.Fatalf("node log is not valid JSON: %v\n%s", err, data)
	}
	if got, _ := record["output"].(string); got != fullOutput {
		t.Fatalf("node log output=%q, want full output %q", got, fullOutput)
	}
	if strings.Contains(console.String(), "first command output line") {
		t.Fatalf("verbose command output unexpectedly appeared on console:\n%s", console.String())
	}
}
