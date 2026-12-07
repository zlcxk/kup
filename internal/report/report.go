// Package report renders upgrade results from persisted state.
package report

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"time"

	"k8s-upgrade/internal/state"
)

type StepReport struct {
	ID                  string     `json:"id"`
	Status              string     `json:"status"`
	StartedAt           *time.Time `json:"startedAt,omitempty"`
	EndedAt             *time.Time `json:"endedAt,omitempty"`
	Evidence            string     `json:"evidence,omitempty"`
	Error               string     `json:"error,omitempty"`
	ReconciledAt        *time.Time `json:"reconciledAt,omitempty"`
	ReconciliationNote  string     `json:"reconciliationNote,omitempty"`
}

type NodeReport struct {
	Name               string `json:"name"`
	Role               string `json:"role"`
	Address            string `json:"address"`
	Previous           string `json:"previous"`
	Current            string `json:"current"`
	Kubelet            string `json:"kubelet,omitempty"`
	Status             string `json:"status"`
	LastError          string `json:"lastError,omitempty"`
	OriginallyCordoned bool         `json:"originallyCordoned,omitempty"`
	Steps              []StepReport `json:"steps,omitempty"`
}

type CheckReport struct {
	ID        string    `json:"id"`
	Title     string    `json:"title"`
	Status    string    `json:"status"`
	Severity  string    `json:"severity,omitempty"`
	Detail    string    `json:"detail,omitempty"`
	Evidence  []string  `json:"evidence,omitempty"`
	CheckedAt time.Time `json:"checkedAt"`
}

type BackupReport struct {
	Path     string    `json:"path"`
	SHA256   string    `json:"sha256"`
	Size     int64     `json:"size"`
	TakenAt  time.Time `json:"takenAt"`
	Node     string    `json:"node,omitempty"`
	Verified bool      `json:"verified"`
}

type Report struct {
	SchemaVersion int           `json:"schemaVersion"`
	Cluster       string        `json:"cluster"`
	Stage         string        `json:"stage"`
	From          string        `json:"from"`
	Target        string        `json:"target"`
	Status        string        `json:"status"`
	StartedAt     time.Time     `json:"startedAt"`
	FinishedAt    time.Time     `json:"finishedAt"`
	ApprovedAt    *time.Time    `json:"approvedAt,omitempty"`
	ControlPlane  []NodeReport  `json:"controlPlane"`
	Workers       []NodeReport  `json:"workers"`
	Checks        []CheckReport `json:"checks"`
	Backup        *BackupReport `json:"etcdBackup,omitempty"`
	Result        string        `json:"result"`
	Simulation    bool          `json:"simulation,omitempty"`
	LastError     string        `json:"lastError,omitempty"`
}

// Build projects a StageState into a report. Checks are de-duplicated by ID,
// keeping the most recent result.
func Build(st *state.StageState) *Report {
	r := &Report{
		SchemaVersion: 1,
		Cluster:       st.Cluster,
		Stage:         st.Stage,
		From:          st.FromVersion,
		Target:        st.TargetVersion,
		Status:        string(st.Status),
		StartedAt:     st.StartedAt,
		FinishedAt:    st.UpdatedAt,
		ApprovedAt:    st.ApprovedAt,
		LastError:     st.LastError,
	}
	for _, n := range st.Nodes {
		current := n.KubeletVersion
		if current == "" {
			if n.Status == state.NodeSucceeded {
				current = n.TargetVersion
			} else {
				current = "unknown"
			}
		}
		nr := NodeReport{
			Name:               n.Name,
			Role:               n.Role,
			Address:            n.Address,
			Previous:           n.FromVersion,
			Current:            current,
			Kubelet:            n.KubeletVersion,
			Status:             string(n.Status),
			LastError:          n.LastError,
			OriginallyCordoned: n.OriginallyUnschedulable,
		}
		for _, id := range state.AllSteps {
			step := n.Steps[id]
			if step == nil || (step.Status == state.StepPending && step.ReconciledAt == nil) {
				continue
			}
			nr.Steps = append(nr.Steps, StepReport{
				ID: string(id), Status: string(step.Status),
				StartedAt: step.StartedAt, EndedAt: step.EndedAt,
				Evidence: step.Evidence, Error: step.Error,
				ReconciledAt: step.ReconciledAt, ReconciliationNote: step.ReconciliationNote,
			})
		}
		if n.IsControlPlaneRole() {
			r.ControlPlane = append(r.ControlPlane, nr)
		} else {
			r.Workers = append(r.Workers, nr)
		}
	}

	// Latest result per check ID.
	index := map[string]int{}
	for _, c := range st.Checks {
		cr := CheckReport{
			ID: c.ID, Title: c.Title, Status: c.Status, Severity: c.Severity,
			Detail: c.Detail, Evidence: c.Evidence, CheckedAt: c.CheckedAt,
		}
		if i, ok := index[c.ID]; ok {
			r.Checks[i] = cr
		} else {
			index[c.ID] = len(r.Checks)
			r.Checks = append(r.Checks, cr)
		}
	}

	if st.EtcdBackup != nil {
		r.Backup = &BackupReport{
			Path: st.EtcdBackup.Path, SHA256: st.EtcdBackup.SHA256, Size: st.EtcdBackup.Size,
			TakenAt: st.EtcdBackup.TakenAt, Node: st.EtcdBackup.Node, Verified: st.EtcdBackup.Verified,
		}
	}

	switch st.Status {
	case state.StatusCompleted:
		r.Result = "All nodes successfully upgraded."
	case state.StatusInterrupted:
		r.Result = "Upgrade was interrupted. No node was uncordoned automatically. Re-run `k8s-upgrade resume --version " + st.TargetVersion + "` after reviewing the node state."
	case state.StatusAttention:
		r.Result = "Upgrade stopped because the real state could not be determined safely. Manual inspection is required."
	default:
		r.Result = "Upgrade did not complete: " + st.LastError
	}
	return r
}

// Write writes report.md and report.json into dir and returns their paths.
func Write(r *Report, dir string) (mdPath, jsonPath string, err error) {
	if err := os.MkdirAll(dir, 0o750); err != nil {
		return "", "", err
	}
	mdPath = filepath.Join(dir, "report.md")
	jsonPath = filepath.Join(dir, "report.json")

	md := RenderMarkdown(r)
	if err := os.WriteFile(mdPath, []byte(md), 0o640); err != nil {
		return "", "", fmt.Errorf("write markdown report: %w", err)
	}
	data, err := json.MarshalIndent(r, "", "  ")
	if err != nil {
		return "", "", err
	}
	if err := os.WriteFile(jsonPath, data, 0o640); err != nil {
		return "", "", fmt.Errorf("write json report: %w", err)
	}
	return mdPath, jsonPath, nil
}
