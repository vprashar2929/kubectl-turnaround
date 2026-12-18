package maintenance

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strconv"
	"time"

	"github.com/vprashar2929/kubectl-turnaround/internal/discover"
	"github.com/vprashar2929/kubectl-turnaround/internal/planner"
	"github.com/vprashar2929/kubectl-turnaround/internal/run"
	meta "k8s.io/apimachinery/pkg/apis/meta/v1"
)

// Read the field and ownership marker from the very same resourceVersion
// used as the patch precondition.
func current(s discover.State, t run.Target) (meta.Object, string) {
	switch t.Kind {
	case "Node":
		for i := range s.Nodes {
			n := &s.Nodes[i]
			if string(n.UID) == t.UID && n.Name == t.Name {
				return n, strconv.FormatBool(n.Spec.Unschedulable)
			}
		}
	case "Deployment":
		for i := range s.Deployments {
			d := &s.Deployments[i]
			if string(d.UID) == t.UID && d.Name == t.Name && d.Namespace == t.Namespace && d.Spec.Replicas != nil {
				return d, fmt.Sprint(*d.Spec.Replicas)
			}
		}
	case "CronJob":
		for i := range s.CronJobs {
			c := &s.CronJobs[i]
			if string(c.UID) == t.UID && c.Name == t.Name && c.Namespace == t.Namespace {
				return c, strconv.FormatBool(c.Spec.Suspend != nil && *c.Spec.Suspend)
			}
		}
	}
	return nil, ""
}

// Only a pending intent may be on either side of its write after restart.
func validateOwnership(id string, s discover.State, ops []run.Operation) error {
	for _, op := range ops {
		if op.Kind == "Pod" {
			continue
		}
		obj, value := current(s, op.Target)
		if obj == nil || obj.GetDeletionTimestamp() != nil {
			return fmt.Errorf("%s missing or replaced", op.Key())
		}
		marker, exists := obj.GetAnnotations()[run.Marker]
		original := !exists && value == op.Before
		owned := marker == id && value == op.After
		switch op.State {
		case "", "Restored":
			if original {
				continue
			}
		case "Applied":
			if owned {
				continue
			}
		case "Cancelling":
			if original || owned || marker == id && value == op.Before {
				continue
			}
		case "Applying", "Restoring":
			if owned || original {
				continue
			}
		}
		return fmt.Errorf("%s ownership or desired value changed, inspect before retrying", op.Key())
	}
	return nil
}

func (m *maintenance) step(op *run.Operation, state string, pending bool) error {
	op.State = state
	op.Updated = time.Now().UTC()
	if pending {
		op.Attempts++
		m.record.Pending = state + " " + op.Key()
	} else {
		m.record.Checkpoint = state + " " + op.Key()
		m.record.Pending = ""
	}
	return m.save()
}

// When abort sees the original value, the request may still be in flight.
// Fence its exact resourceVersion before recording cancellation. An interrupted
// fence is itself resumable and never changes the workload or scheduling bit.
func (m *maintenance) cancelPending(ctx context.Context, op *run.Operation, obj meta.Object) error {
	if obj.GetAnnotations()[run.Marker] == "" {
		if op.ApplyVersion != "" && obj.GetResourceVersion() != op.ApplyVersion {
			return nil
		}
		if err := m.step(op, "Cancelling", true); err != nil {
			return err
		}
		if err := m.writer.PatchMarker(ctx, op.Target, obj.GetResourceVersion(), m.record.ID, false); err != nil {
			return err
		}
		s, err := m.observe(ctx)
		if err != nil {
			return err
		}
		var value string
		obj, value = current(s, op.Target)
		if obj.GetAnnotations()[run.Marker] != m.record.ID || value != op.Before {
			return errors.New("could not confirm cancellation marker")
		}
	}
	if err := m.step(op, "Cancelling", true); err != nil {
		return err
	}
	if err := m.writer.PatchMarker(ctx, op.Target, obj.GetResourceVersion(), m.record.ID, true); err != nil {
		return err
	}
	s, err := m.observe(ctx)
	if err != nil {
		return err
	}
	obj, value := current(s, op.Target)
	if _, exists := obj.GetAnnotations()[run.Marker]; exists || value != op.Before {
		return errors.New("cancellation marker removal unconfirmed")
	}
	return nil
}

func (m *maintenance) patches(ctx context.Context, kind string, undo bool) error {
	return m.patchGroup(ctx, kind, undo, false)
}

func (m *maintenance) patchGroup(ctx context.Context, kind string, undo, controlPlane bool) error {
	ops := m.record.Execution.Operations
	for i := range ops {
		op := &ops[i]
		if op.Kind != kind || (!undo && op.State == "Applied") || (undo && (op.State == "" || op.State == "Restored")) {
			continue
		}
		if _, cp := m.plan.Inventory.ControlPlanes[op.Name]; undo && kind == "Node" && cp != controlPlane {
			continue
		}
		s, err := m.observe(ctx)
		if err != nil {
			return err
		}
		obj, value := current(s, op.Target)
		pending, done, want := "Applying", "Applied", op.After
		if undo {
			pending, done, want = "Restoring", "Restored", op.Before
		}
		if undo && value == want && (op.State == "Applying" || op.State == "Cancelling") {
			if err := m.cancelPending(ctx, op, obj); err != nil {
				return err
			}
		}
		if value != want && (kind == "Deployment" || (undo && kind == "CronJob")) {
			// Check the currently desired counts (including zero), competing
			// writers and mount ownership before changing replica counts or schedules.
			err = m.wait(ctx, "writer isolation and expected mounts", func(fresh discover.State) (bool, error) {
				s = fresh
				return m.restored(s)
			})
			if err != nil {
				return err
			}
			obj, value = current(s, op.Target)
		}
		if value != want {
			if undo && kind == "CronJob" {
				if !m.opts.ResumeSchedules {
					m.record.Next = "Suspended CronJobs may start missed Jobs immediately. Review missed schedules and repeat abort with --resume-schedules to accept this."
					return errors.New("explicit schedule decision required")
				}
				if m.record.Phase == "AwaitingData" {
					if err := m.releaseChecks(ctx, s); err != nil {
						return err
					}
				}
				m.decision("accept possible missed Jobs and resume " + op.Key())
			}
			if !undo && kind == "Deployment" {
				if planner.BudgetHash(s) != m.plan.BudgetHash {
					return errors.New("disruption budgets changed before scale-down, abort and re-plan")
				}
				// Health is expected to fail once the first writer is down.
				if url := m.plan.Inventory.HealthCheck; url != "" && !slices.ContainsFunc(ops, func(op run.Operation) bool { return op.Kind == "Deployment" && op.State == "Applied" }) {
					if discover.Health(ctx, url)/100 != 2 {
						return errors.New("application HTTPS check failed before scale-down")
					}
				}
				if ready, err := m.jobsCleared(s); err != nil {
					return err
				} else if !ready {
					return errors.New("a Job started during preparation, wait and retry")
				}
			}
			if !undo && kind == "Node" {
				if ok, e := m.released(s); e != nil {
					return e
				} else if !ok {
					return errors.New("writer or volume still active")
				}
			}
			if !undo {
				op.ApplyVersion = obj.GetResourceVersion()
			}
			if err = m.step(op, pending, true); err != nil {
				return err
			}
			if err = m.writer.Patch(ctx, op.Target, obj.GetResourceVersion(), m.record.ID, undo); err != nil {
				return err
			}
			s, err = m.observe(ctx)
			if err != nil {
				return err
			}
			_, value = current(s, op.Target)
			if value != want {
				return fmt.Errorf("%s patch outcome unconfirmed", op.Key())
			}
		}
		if err = m.step(op, done, false); err != nil {
			return err
		}
	}
	return nil
}
