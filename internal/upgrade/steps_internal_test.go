package upgrade

import (
	"testing"

	"k8s-upgrade/internal/state"
)

func TestStepMutationMetadataMatchesReconciliationAllowlist(t *testing.T) {
	steps := append([]Step{}, RepoSteps()...)
	steps = append(steps, ControlPlaneSteps()...)
	steps = append(steps, KubeletSteps()...)
	steps = append(steps, WorkerSteps()...)

	seen := make(map[state.StepID]bool, len(state.AllSteps))
	for _, step := range steps {
		seen[step.ID] = true
		if step.Mutation != state.IsMutationStep(step.ID) {
			t.Errorf("step %s Mutation=%t but state reconciliation allowlist=%t",
				step.ID, step.Mutation, state.IsMutationStep(step.ID))
		}
	}
	for _, id := range state.AllSteps {
		if !seen[id] {
			t.Errorf("step %s has no executable definition", id)
		}
	}
	for _, id := range state.MutationSteps {
		if !seen[id] {
			t.Errorf("mutation step %s has no executable definition", id)
		}
	}
}
