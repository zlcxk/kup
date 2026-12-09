package state

import (
	"fmt"
	"strings"
	"sync"
	"time"
)

type Manager struct {
	mu    sync.Mutex
	store *Store
	stage *StageState
}

func NewManager(store *Store, stage *StageState) *Manager {
	if stage != nil {
		normalizeStage(stage)
	}
	return &Manager{store: store, stage: stage}
}

func (m *Manager) Stage() *StageState {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.stage
}

func (m *Manager) Update(fn func(*StageState)) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.stage == nil { return fmt.Errorf("state manager has no stage") }
	fn(m.stage)
	m.stage.UpdatedAt = time.Now().UTC()
	if m.store == nil { return fmt.Errorf("state manager has no store") }
	return m.store.Save(m.stage)
}

func (m *Manager) SetStage(status StageStatus, phase string) error {
	return m.Update(func(s *StageState) { s.Status, s.Phase = status, phase })
}

func (m *Manager) SetStageError(status StageStatus, message string) error {
	return m.Update(func(s *StageState) { s.Status, s.LastError = status, message })
}

func (m *Manager) step(node string, id StepID) (*NodeState, *StepState, error) {
	n := m.stage.Node(node)
	if n == nil { return nil, nil, fmt.Errorf("node %s is missing from upgrade state", node) }
	s := n.Steps[id]
	if s == nil {
		s = &StepState{Status: StepPending}
		n.Steps[id] = s
	}
	return n, s, nil
}

func (m *Manager) mutateStep(node string, id StepID, fn func(*NodeState, *StepState)) error {
	return m.Update(func(stage *StageState) {
		n := stage.Node(node)
		if n == nil { return }
		s := n.Steps[id]
		if s == nil { s = &StepState{Status: StepPending}; n.Steps[id] = s }
		fn(n, s)
		n.Status = DeriveNodeStatus(n)
	})
}

func (m *Manager) BeginStep(node string, id StepID) error {
	now := time.Now().UTC()
	return m.mutateStep(node, id, func(n *NodeState, s *StepState) {
		s.Status, s.StartedAt, s.EndedAt = StepRunning, &now, nil
		s.Error, s.Evidence = "", ""
		n.Status, n.CurrentStep, n.LastError = NodeRunning, id, ""
		if n.StartedAt == nil { n.StartedAt = &now }
	})
}

func (m *Manager) CompleteStep(node string, id StepID, evidence string) error {
	now := time.Now().UTC()
	return m.mutateStep(node, id, func(n *NodeState, s *StepState) {
		if s.StartedAt == nil { s.StartedAt = &now }
		s.Status, s.EndedAt, s.Error, s.Evidence = StepSucceeded, &now, "", evidence
		n.CurrentStep, n.Status = id, DeriveNodeStatus(n)
		if n.Status == NodeSucceeded { n.EndedAt = &now }
	})
}

func (m *Manager) MarkStepVerified(node string, id StepID, evidence string) error {
	return m.CompleteStep(node, id, evidence)
}

func (m *Manager) FailStep(node string, id StepID, message string) error {
	now := time.Now().UTC()
	return m.mutateStep(node, id, func(n *NodeState, s *StepState) {
		if s.StartedAt == nil { s.StartedAt = &now }
		s.Status, s.EndedAt, s.Error = StepFailed, &now, message
		n.CurrentStep, n.Status, n.LastError = id, NodeFailed, message
	})
}

func (m *Manager) InterruptStep(node string, id StepID, message string) error {
	now := time.Now().UTC()
	return m.mutateStep(node, id, func(n *NodeState, s *StepState) {
		if s.StartedAt == nil { s.StartedAt = &now }
		s.Status, s.EndedAt, s.Error = StepInterrupted, &now, message
		n.CurrentStep, n.Status, n.LastError = id, NodeInterrupted, message
	})
}

// ReconcileStep acknowledges an uncertain operation only after an operator
// has independently confirmed that the remote process has exited and inspected
// the actual node state. It resets this step and all later steps so Resume must
// re-verify their postconditions before making further changes.
func (m *Manager) ReconcileStep(node string, id StepID, note string) error {
	note = strings.TrimSpace(note)
	if note == "" {
		return fmt.Errorf("a reconciliation note is required")
	}
	if !IsMutationStep(id) {
		return fmt.Errorf("step %s is read-only and cannot be manually reconciled", id)
	}

	m.mu.Lock()
	defer m.mu.Unlock()
	if m.stage == nil {
		return fmt.Errorf("state manager has no stage")
	}
	if m.store == nil {
		return fmt.Errorf("state manager has no store")
	}
	if m.stage.Status == StatusCompleted {
		return fmt.Errorf("stage %s is already completed", m.stage.Stage)
	}

	n := m.stage.Node(node)
	if n == nil {
		return fmt.Errorf("node %s is missing from upgrade state", node)
	}
	s := n.Steps[id]
	if s == nil {
		return fmt.Errorf("step %s has no saved state for node %s", id, node)
	}
	uncertain := strings.Contains(strings.ToLower(s.Error), "remote execution outcome uncertain:")
	if s.Status != StepRunning && !((s.Status == StepFailed || s.Status == StepInterrupted) && uncertain) {
		return fmt.Errorf("step %s on %s is %s and is not an unreconciled uncertain operation", id, node, s.Status)
	}

	index := len(AllSteps)
	for i, candidate := range AllSteps {
		if candidate == id {
			index = i
			break
		}
	}
	if index == len(AllSteps) {
		return fmt.Errorf("unknown step %q", id)
	}

	now := time.Now().UTC()
	for _, later := range AllSteps[index+1:] {
		n.Steps[later] = &StepState{Status: StepPending}
	}
	s.Status = StepPending
	s.StartedAt = nil
	s.EndedAt = nil
	s.Error = ""
	s.Evidence = "operator reconciled; resume will verify the postcondition"
	s.ReconciledAt = &now
	s.ReconciliationNote = note
	n.CurrentStep = id
	n.Status = NodePending
	n.LastError = ""
	n.EndedAt = nil
	m.stage.Status = StatusPaused
	m.stage.Phase = "OperatorReconciled"
	m.stage.LastError = ""
	m.stage.UpdatedAt = now
	return m.store.Save(m.stage)
}

func (m *Manager) SkipStep(node string, id StepID, evidence string) error {
	now := time.Now().UTC()
	return m.mutateStep(node, id, func(n *NodeState, s *StepState) {
		s.Status, s.EndedAt, s.Error, s.Evidence = StepSkipped, &now, "", evidence
		if s.StartedAt == nil { s.StartedAt = &now }
		n.CurrentStep, n.Status = id, DeriveNodeStatus(n)
	})
}

func (m *Manager) ResetStep(node string, id StepID, evidence string) error {
	return m.Update(func(stage *StageState) {
		n := stage.Node(node)
		if n == nil { return }
		start := len(AllSteps)
		for i, stepID := range AllSteps { if stepID == id { start = i; break } }
		if start == len(AllSteps) { return }
		for _, stepID := range AllSteps[start:] {
			n.Steps[stepID] = &StepState{Status: StepPending}
		}
		n.CurrentStep, n.Status, n.LastError = id, NodePending, ""
		n.EndedAt = nil
		if id == StepDrained {
			n.DrainedByTool = false
			n.CordonedByTool = false
		}
		if evidence != "" {
			n.Steps[id].Evidence = "reset: " + evidence
		}
	})
}
