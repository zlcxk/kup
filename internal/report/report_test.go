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
