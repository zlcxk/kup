package upgrade

import (
	"context"
	"fmt"
)

// runWorkers upgrades workers strictly one at a time. Each worker must pass
// all of its steps, including Ready and the cluster gate, before the next one
// starts.
func (o *Orchestrator) runWorkers(ctx context.Context) error {
	workers := o.RT.Workers()
	if o.RT.Config.Worker.Parallelism != 1 {
		return errUnsupportedParallelism
	}
	for _, n := range workers {
		o.Log.Info("upgrading worker", "node", n.Name)
		if err := o.runNode(ctx, n, WorkerSteps()); err != nil {
			return err
		}
		if err := o.waitForNodeRecovery(ctx, n.Name, "worker upgrade and Pod eviction", o.RT.Config.Cooldown.Worker); err != nil {
			return fmt.Errorf("post-upgrade recovery after worker %s: %w", n.Name, err)
		}
	}
	return nil
}

type unsupportedParallelismError struct{}

func (unsupportedParallelismError) Error() string {
	return "worker parallelism other than 1 is not implemented in v1"
}

var errUnsupportedParallelism = unsupportedParallelismError{}
