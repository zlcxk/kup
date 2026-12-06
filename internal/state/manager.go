package state

import (
	"fmt"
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
