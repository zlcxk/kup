package upgrade

import (
	"context"
	"fmt"
)

// runControlPlanePhaseA upgrades the API server static pods. Only the first
// control plane runs kubeadm upgrade apply; the others run upgrade node.
// kubelets are intentionally left untouched until every API server is done.
func (o *Orchestrator) runControlPlanePhaseA(ctx context.Context) error {
	for _, n := range o.RT.ControlPlanes() {
		if err := o.verifyEtcdAndAPI(ctx, n.Name, "before upgrading "+n.Name); err != nil {
			return err
		}
		o.Log.Info("upgrading control plane API server", "node", n.Name, "first", n.IsFirstControlPlane())
		if err := o.runNode(ctx, n, ControlPlaneSteps()); err != nil {
			return err
		}
		if err := o.waitForNodeRecovery(ctx, n.Name, "control-plane API upgrade", o.RT.Config.Cooldown.ControlPlane); err != nil {
			return fmt.Errorf("post-upgrade recovery after control-plane API upgrade on %s: %w", n.Name, err)
		}
	}
	return nil
}

// runControlPlanePhaseB upgrades control plane kubelets one node at a time.
func (o *Orchestrator) runControlPlanePhaseB(ctx context.Context) error {
	for _, n := range o.RT.ControlPlanes() {
		o.Log.Info("upgrading control plane kubelet", "node", n.Name)
		if err := o.runNode(ctx, n, KubeletSteps()); err != nil {
			return err
		}
		if err := o.waitForNodeRecovery(ctx, n.Name, "control-plane kubelet upgrade and drain", o.RT.Config.Cooldown.ControlPlane); err != nil {
			return fmt.Errorf("post-upgrade recovery after control-plane kubelet upgrade on %s: %w", n.Name, err)
		}
	}
	return nil
}

// assertControlPlaneCount guards against an inventory that would leave the
// cluster without quorum.
func (o *Orchestrator) assertControlPlaneCount() error {
	cps := o.RT.ControlPlanes()
	if len(cps) == 0 {
		return fmt.Errorf("no control plane nodes in inventory")
	}
	if len(cps) == 1 {
		o.Log.Warn("single control plane node: there is no HA redundancy during the upgrade")
	}
	return nil
}
