package report

import (
	"strings"
	"testing"
	"time"

	"k8s-upgrade/internal/state"
)

func sampleState() *state.StageState {
	nodes := []state.NodeState{
		state.NewNodeState("cp-1", "first-control-plane", "10.0.0.11", "1.33.13", "1.34.13"),
		state.NewNodeState("worker-1", "worker", "10.0.0.21", "1.33.13", "1.34.13"),
	}
	nodes[0].KubeletVersion = "v1.34.13"
	nodes[1].KubeletVersion = "v1.34.13"
	for i := range nodes {
		for _, id := range state.AllSteps {
			nodes[i].Steps[id].Status = state.StepSucceeded
		}
	}
	nodes[1].Status = state.NodeFailed
	nodes[1].LastError = "kubelet restart failed"

	step := nodes[0].Steps[state.StepKubeadmInstalled]
	step.Status = state.StepPending
	reconciledAt := time.Now().UTC()
	step.ReconciledAt = &reconciledAt
	step.ReconciliationNote = "verified remote apt process exited and package state matches"
	step.Evidence = "operator reconciled; resume will verify the postcondition"
	nodes[1].Steps[state.StepKubeletRestarted].Status = state.StepFailed
	nodes[1].Steps[state.StepKubeletRestarted].Error = "TLS handshake timeout after bounded retries"

	st := state.NewStage("rtd-k8s", "1.33.13", "1.34.13", nodes, "test", "host", "ctx")
	st.Status = state.StatusFailed
	st.LastError = "kubelet restart failed"
	st.EtcdBackup = &state.BackupRecord{
		Path: "/backups/etcd.db", SHA256: "abc123", Size: 1024, TakenAt: time.Now().UTC(), Verified: true,
	}
	st.Checks = []state.CheckRecord{
		{ID: "k8s/readyz", Title: "API server readyz", Status: "PASS"},
		{ID: "dns/probe", Title: "DNS resolution", Status: "NOT_CHECKED", Detail: "DNS_PROBE_IMAGE is not configured"},
	}
	return st
}

func TestBuildAndRender(t *testing.T) {
	r := Build(sampleState())
	if len(r.ControlPlane) != 1 || len(r.Workers) != 1 {
		t.Fatalf("unexpected report shape: %+v", r)
	}
	md := RenderMarkdown(r)
	if !strings.Contains(md, "NOT_CHECKED") {
		t.Fatal("NOT_CHECKED must be preserved in the report")
	}
	if strings.Contains(md, "| API server readyz | PASS |") == false {
		t.Fatal("PASS checks must be rendered")
	}
	if !strings.Contains(md, "kubelet restart failed") {
		t.Fatal("error must be included")
	}
	if r.Backup == nil || !r.Backup.Verified {
		t.Fatal("backup missing")
	}
	var reconciled, failed *StepReport
	for i := range r.ControlPlane[0].Steps {
		if r.ControlPlane[0].Steps[i].ID == string(state.StepKubeadmInstalled) {
			reconciled = &r.ControlPlane[0].Steps[i]
		}
	}
	for i := range r.Workers[0].Steps {
		if r.Workers[0].Steps[i].ID == string(state.StepKubeletRestarted) {
			failed = &r.Workers[0].Steps[i]
		}
	}
	if reconciled == nil || reconciled.ReconciledAt == nil || reconciled.ReconciliationNote == "" {
		t.Fatalf("step reconciliation metadata missing from report: %+v", r.ControlPlane[0].Steps)
	}
	if failed == nil || failed.Error == "" {
		t.Fatalf("step error evidence missing from report: %+v", r.Workers[0].Steps)
	}
	if !strings.Contains(md, "verified remote apt process exited") ||
		!strings.Contains(md, "TLS handshake timeout after bounded retries") {
		t.Fatal("step evidence / reconciliation note missing from Markdown timeline")
	}
}

func TestSimulationBanner(t *testing.T) {
	r := Build(sampleState())
	r.Simulation = true
	md := RenderMarkdown(r)
	if !strings.Contains(md, "SIMULATION") {
		t.Fatal("simulation banner missing")
	}
}

func TestWriteFiles(t *testing.T) {
	dir := t.TempDir()
	r := Build(sampleState())
	md, js, err := Write(r, dir)
	if err != nil {
		t.Fatal(err)
	}
	if md == "" || js == "" {
		t.Fatal("expected paths")
	}
}
