package maintenance

import (
	"context"
	"errors"
	"fmt"

	"github.com/vprashar2929/kubectl-turnaround/internal/discover"
	"github.com/vprashar2929/kubectl-turnaround/internal/planner"
	"github.com/vprashar2929/kubectl-turnaround/internal/run"
	core "k8s.io/api/core/v1"
)

// A retry may only address the original UID. New Pending replicas can wait
// for abort to restore capacity. A new bound Pod is never an eviction target.
func bound(s discover.State, t run.Target) (*core.Pod, error) {
	for i := range s.Pods {
		p := &s.Pods[i]
		if p.Name == t.Name && p.Namespace == t.Namespace {
			if string(p.UID) != t.UID || p.Spec.NodeName != t.Node || planner.PodHash(*p) != t.PodHash {
				return nil, fmt.Errorf("%s identity, placement or spec changed", t.Key())
			}
			return p, nil
		}
	}
	return nil, nil
}

func (m *maintenance) drain(ctx context.Context) error {
	x := m.record.Execution
	for i := range x.Operations {
		op := &x.Operations[i]
		if op.Kind != "Pod" || op.State == "Evicted" {
			continue
		}
		s, err := m.observe(ctx)
		if err != nil {
			return err
		}
		if ok, e := m.released(s); e != nil {
			return e
		} else if !ok {
			return errors.New("writer or volume still in use")
		}
		pod, err := bound(s, op.Target)
		if err != nil {
			return err
		}
		if pod != nil && !disrupting(pod) {
			priorUnknown := op.State == "Evicting" && op.ApplyVersion == pod.ResourceVersion
			op.ApplyVersion = pod.ResourceVersion
			if err = m.step(op, "Evicting", true); err != nil {
				return err
			}
			if err = m.writer.Evict(ctx, op.Target, op.ApplyVersion); err != nil {
				if !priorUnknown && errors.Is(err, discover.ErrRefused) {
					return errors.Join(err, m.step(op, "Denied", false))
				}
				return err
			}
		}
		if err = m.wait(ctx, "eviction of "+op.Key(), func(s discover.State) (bool, error) {
			p, e := bound(s, op.Target)
			return p == nil, e
		}); err != nil {
			return err
		}
		if err = m.step(op, "Evicted", false); err != nil {
			return err
		}
	}
	return m.checkDrain(ctx)
}

func (m *maintenance) checkDrain(ctx context.Context, offline ...string) error {
	s, err := m.observe(ctx, offline...)
	if err != nil {
		return err
	}
	if ok, e := m.released(s); e != nil {
		return e
	} else if !ok {
		return errors.New("volume release or active work unresolved")
	}
	for _, n := range s.Nodes {
		if !n.Spec.Unschedulable {
			return fmt.Errorf("node %s is schedulable", n.Name)
		}
	}
	for _, pod := range s.Pods {
		if pod.Spec.NodeName != "" && podOwner(s, pod) != "system" {
			return fmt.Errorf("remaining bound Pod %s/%s", pod.Namespace, pod.Name)
		}
	}
	return nil
}

// The API can mark a Pod for disruption before setting its deletion timestamp.
func disrupting(p *core.Pod) bool {
	if p.DeletionTimestamp != nil {
		return true
	}
	for _, c := range p.Status.Conditions {
		if c.Type == core.DisruptionTarget && c.Status == core.ConditionTrue {
			return true
		}
	}
	return false
}

// On abort, resolve a pending eviction without sending another request.
func (m *maintenance) reconcileEvictions(s discover.State) (bool, error) {
	if ok, err := systemReady(s); !ok || err != nil {
		return ok, err
	}
	for i := range m.record.Execution.Operations {
		op := &m.record.Execution.Operations[i]
		if op.State == "Evicting" {
			pod, err := bound(s, op.Target)
			if err != nil {
				return false, err
			}
			state := "Evicted"
			if pod != nil {
				if disrupting(pod) {
					return false, nil
				}
				if op.ApplyVersion == "" || pod.ResourceVersion == op.ApplyVersion {
					return false, fmt.Errorf("%s eviction outcome unknown, keep workloads held and retry abort after the Pod changes", op.Key())
				}
				state = "Cancelled"
			}
			if err := m.step(op, state, false); err != nil {
				return false, err
			}
		}
	}
	return true, nil
}
