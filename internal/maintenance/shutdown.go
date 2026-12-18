package maintenance

import (
	"context"
	"errors"
	"fmt"

	"github.com/vprashar2929/kubectl-turnaround/internal/discover"
)

// One invocation either requests one halt or records the independent
// confirmation. Retrying a lost response must never send another request.
func (m *maintenance) shutdown(ctx context.Context) error {
	r, o := m.record, m.opts
	order, err := m.powerOrder()
	if err != nil {
		return err
	}
	if o.ClusterUID == "" || o.ClusterUID != m.plan.ClusterUID {
		return errors.New("review the displayed hosts and supply the exact kube-system UID with --confirm-cluster")
	}
	if o.ConfirmOff != "" || r.Pending != "" {
		if err = m.confirmOff(order); err != nil {
			return err
		}
		return m.save()
	}
	i := len(r.Confirmations)
	if i >= len(order) || o.PowerKey == "" || o.PowerKey == o.Access.Key {
		return errors.New("expected the next approved host and a separate --power-identity")
	}
	for _, op := range r.Execution.Operations {
		if op.Kind == "Pod" && op.State != "Evicted" || op.Kind != "Pod" && op.State != "Applied" {
			return fmt.Errorf("incomplete preparation of %s", op.Key())
		}
	}
	// These local limits still apply after the API and quorum are gone.
	if err = m.fresh(); err != nil {
		if i > 0 {
			r.Next = "The reviewed window or backup has expired. Run recover to end this partial shutdown."
		} else {
			r.Next = "Run abort to restore the cluster before creating a new plan."
		}
		return err
	}
	n := order[i]
	// The first control plane is the last point where all three members,
	// the API and the drain can be required. Never open an API client later.
	if i <= len(m.plan.Inventory.Workers) {
		if err = m.snapshot(ctx); err != nil {
			return err
		}
		if err = m.checkDrain(ctx, r.Confirmations...); err != nil {
			return err
		}
	}
	err = discover.PowerOff(ctx, m.plan, n, o.PowerKey, func() error {
		if err := m.fresh(); err != nil {
			return err
		}
		m.decision("approved cluster " + o.ClusterUID + " poweroff " + n.Name)
		r.Phase = "ShuttingDown"
		r.Pending = "poweroff " + n.Name
		r.Next = "Check the independent VM console. Only when off, use shutdown --confirm-off " + n.Name + " to record it, or recover --confirm-off " + n.Name + " to end shutdown."
		return m.save()
	})
	if err != nil {
		if r.Pending != "" {
			return fmt.Errorf("power-off delivery uncertain for %s, do not retry without console evidence", n.Name)
		}
		return fmt.Errorf("%s: power helper unavailable or identity mismatch, no request sent: %w", n.Name, err)
	}
	// An acknowledgement is not evidence of power state.
	return nil
}
