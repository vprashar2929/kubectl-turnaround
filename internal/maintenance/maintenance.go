// Package maintenance coordinates one approved outage from its local journal.
package maintenance

import (
	"context"
	"encoding/hex"
	"errors"
	"fmt"
	"os"
	"reflect"
	"slices"
	"strings"
	"time"

	"github.com/vprashar2929/kubectl-turnaround/internal/discover"
	"github.com/vprashar2929/kubectl-turnaround/internal/journal"
	"github.com/vprashar2929/kubectl-turnaround/internal/planner"
	"github.com/vprashar2929/kubectl-turnaround/internal/run"
)

type Options struct {
	ClusterUID, PowerKey                     string
	ConfirmOff                               string
	ConfirmData, ConfirmExternal             bool
	Journal, ID, Actor, Approve, SnapshotKey string
	Downtime                                 []string
	Encrypted, Isolated, ResumeSchedules     bool
	Evidence                                 run.Evidence
	Access                                   discover.Options
}

type maintenance struct {
	opts   Options
	record *run.Record
	plan   run.Plan
	store  *journal.Store
	access *discover.Session
	writer *discover.Writer
}

func (m *maintenance) save() error {
	m.record.Execution.Updated = time.Now().UTC()
	return m.store.Checkpoint(m.record)
}

func (m *maintenance) decision(action string) {
	x := m.record.Execution
	x.Decisions = append(x.Decisions, run.Decision{Actor: m.opts.Actor, Action: action, At: time.Now().UTC()})
}

// Run keeps one cluster lock from the fresh journal read through the final
// observation. A paused run retains its last checkpoint and pending operation.
func Run(ctx context.Context, mode string, o Options) (*run.Record, error) {
	if id, err := hex.DecodeString(o.ID); err != nil || len(id) != 12 {
		return nil, errors.New("valid --run required")
	}
	if _, err := os.Stat(o.Journal); err != nil {
		return nil, err
	}
	j, err := journal.Open(o.Journal, false)
	if err != nil {
		return nil, err
	}
	defer func() { _ = j.Close() }()
	r, unlock, err := j.Begin(o.ID)
	if err != nil {
		return nil, err
	}
	defer unlock()
	p := r.Report.Plan
	if p.Fixed == "" || p.Inventory.Kubernetes.APIEndpoint == "" || p.Inventory.Validate() != nil || r.Report.Digest == "" || len(r.Report.Blockers) != 0 {
		return nil, errors.New("a new unblocked plan is required")
	}
	check := r.Report
	check.Finish()
	if check.Digest != r.Report.Digest {
		return nil, errors.New("saved plan digest mismatch")
	}
	if r.Execution != nil {
		if len(r.Execution.Operations) != len(p.Targets) {
			return nil, errors.New("inconsistent operation journal")
		}
		for i, op := range r.Execution.Operations {
			if op.State != "" && r.Execution.Snapshot == nil {
				return nil, errors.New("missing snapshot record for started operation")
			}
			if op.Target != p.Targets[i] {
				return nil, errors.New("operation target differs from approved plan")
			}
		}
	} else if r.Phase != "Planned" {
		return nil, errors.New("missing execution state")
	}
	m := maintenance{opts: o, record: r, plan: p, store: j, access: discover.NewSession(p.Inventory, o.Access)}
	switch mode {
	case "prepare":
		if r.Phase != "Planned" && r.Phase != "Preparing" && r.Phase != "ReadyForShutdown" {
			return nil, errors.New("cannot prepare in this phase")
		}
		if err = m.approvals(); err != nil {
			return nil, err
		}
	case "abort":
		if r.Phase != "Preparing" && r.Phase != "ReadyForShutdown" && r.Phase != "Aborting" {
			return nil, errors.New("abort requires an ongoing rehearsal before shutdown")
		}
	case "shutdown", "recover", "verify":
		if r.Execution == nil || r.Execution.Snapshot == nil {
			return nil, errors.New("no prepared outage to recover or verify")
		}
		if mode == "shutdown" && r.Phase != "ReadyForShutdown" && r.Phase != "ShuttingDown" {
			return nil, errors.New("shutdown requires a verified drain and no recovery decision")
		}
		if mode == "recover" && (r.Verified() || r.Phase == "Recovered") {
			return r, nil
		}
	default:
		return nil, errors.New("unsupported operation")
	}
	if mode == "prepare" || mode == "abort" {
		m.writer, err = m.access.OpenWriter(ctx, p)
		if err != nil {
			return nil, err
		}
	}
	if r.Execution != nil {
		r.Execution.LastError = ""
		if !r.Verified() {
			r.Execution.Verification = nil
		}
	}
	switch mode {
	case "prepare":
		err = m.prepare(ctx)
	case "abort":
		err = m.abort(ctx)
	case "recover":
		err = m.recover(ctx)
	case "shutdown":
		err = m.shutdown(ctx)
	case "verify":
		err = m.verify(ctx)
	}
	if err != nil && r.Execution != nil {
		r.Execution.LastError = err.Error()
		if saveErr := m.save(); saveErr != nil {
			return nil, errors.Join(err, saveErr)
		}
	}
	return r, err
}

func (m *maintenance) approvals() error {
	o := m.opts
	if o.Approve != m.record.Report.Digest || o.Approve == "" {
		return errors.New("--approve must match the saved plan digest")
	}
	slices.Sort(o.Downtime)
	if !slices.Equal(o.Downtime, m.plan.Downtime) {
		return errors.New("--approve-downtime required exactly once for each listed Deployment")
	}
	if !o.Isolated || !o.Encrypted {
		return errors.New("confirm traffic, writer and reconciler isolation and encrypted storage")
	}
	if o.SnapshotKey == "" || o.SnapshotKey == o.Access.Key {
		return errors.New("use a separate --snapshot-identity")
	}
	slices.SortFunc(o.Evidence.Backups, func(a, b run.Backup) int { return strings.Compare(a.Claim, b.Claim) })
	if !reflect.DeepEqual(m.plan.Evidence, o.Evidence) {
		return errors.New("backup evidence changed, create a new plan")
	}
	return m.fresh()
}

func (m *maintenance) fresh() error {
	now := time.Now()
	if !m.plan.RestartBy.After(now) {
		return errors.New("reviewed restart deadline passed")
	}
	for _, b := range m.plan.Evidence.Backups {
		if b.Finished.After(now) || now.Sub(b.Finished) > m.plan.Inventory.MaxDataBackupAge {
			return fmt.Errorf("stale data backup for %s", b.Claim)
		}
	}
	return nil
}

func (m *maintenance) replan(ctx context.Context) error {
	p := m.plan
	s := m.access.Collect(ctx)
	r := planner.Build(p.Inventory, s, m.opts.Evidence, time.Now(), p.RestartBy)
	if len(r.Blockers) > 0 {
		return fmt.Errorf("%s: %s", r.Blockers[0].Resource, r.Blockers[0].Reason)
	}
	if r.Digest != m.record.Report.Digest {
		return errors.New("live plan changed, no patch permitted")
	}
	if err := validateOwnership(m.record.ID, s, m.record.Execution.Operations); err != nil {
		return err
	}
	return checkMounts(s, false)
}

func (m *maintenance) prepare(ctx context.Context) error {
	r := m.record
	if r.Phase == "ReadyForShutdown" {
		r.Phase = "Preparing"
		r.Next = "Recheck the drain or abort before any further action."
		if err := m.save(); err != nil {
			return err
		}
	}
	if r.Phase == "Planned" {
		if err := checkStore(m.opts.Journal, m.plan.Inventory.SnapshotStore); err != nil {
			return err
		}
		x := &run.Execution{}
		for _, target := range m.plan.Targets {
			x.Operations = append(x.Operations, run.Operation{Target: target})
		}
		r.Execution = x
		if err := m.replan(ctx); err != nil {
			r.Execution = nil
			return err
		}
		m.decision("approved " + m.opts.Approve + " and downtime for " + strings.Join(m.opts.Downtime, ", ") + "; confirmed encrypted store")
		r.Phase = "Preparing"
		r.Next = "Resolve any blocker and repeat prepare or abort. Keep hosts running."
		if err := m.save(); err != nil {
			return err
		}
	} else if r.Execution.Snapshot == nil {
		if err := m.replan(ctx); err != nil {
			return err
		}
	}
	if err := m.snapshot(ctx); err != nil {
		return err
	}
	// A durable intent alone does not prove that the first write landed.
	// If it did not, the complete preflight still applies on retry.
	started := false
	for _, op := range r.Execution.Operations {
		if op.State == "" {
			continue
		}
		started = true
		if op.State == "Applying" {
			s, err := m.observe(ctx)
			if err != nil {
				return err
			}
			_, value := current(s, op.Target)
			started = value == op.After
		}
		break
	}
	if !started {
		if err := m.replan(ctx); err != nil {
			return err
		}
		m.decision("confirmed isolation of traffic, writers and reconcilers")
		if err := m.save(); err != nil {
			return err
		}
	}
	if err := m.patches(ctx, "CronJob", false); err != nil {
		return err
	}
	if err := m.wait(ctx, "active Jobs and Pod cleanup", m.jobsCleared); err != nil {
		return err
	}
	if err := m.patches(ctx, "Deployment", false); err != nil {
		return err
	}
	if err := m.wait(ctx, "writer exit, Job cleanup and NFS release", m.released); err != nil {
		return err
	}
	if err := m.patches(ctx, "Node", false); err != nil {
		return err
	}
	if err := m.drain(ctx); err != nil {
		return err
	}
	r.Phase = "ReadyForShutdown"
	r.Checkpoint = "all drains verified"
	r.Next = "Review the listed hosts. Run abort to cancel or shutdown --confirm-cluster with the exact cluster UID."
	return m.save()
}

func (m *maintenance) abort(ctx context.Context) error {
	r := m.record
	if r.Phase != "Aborting" {
		m.decision("cancel preparation")
		r.Phase = "Aborting"
		r.Next = "Resolve conflicts and repeat abort. Keep external traffic and writers isolated."
		if err := m.save(); err != nil {
			return err
		}
	}
	if !slices.ContainsFunc(r.Execution.Operations, func(op run.Operation) bool { return op.State != "" }) {
		// No write was ever issued. In particular a bad snapshot cannot
		// strand this cluster behind an unfinishable active run.
		if strings.HasPrefix(r.Pending, "snapshot ") {
			if err := checkStore(m.opts.Journal, m.plan.Inventory.SnapshotStore); err != nil {
				return err
			}
			if err := os.Remove(m.snapshotPath() + ".partial"); err != nil && !os.IsNotExist(err) {
				return err
			}
			r.Execution.Snapshot = nil
		}
		r.Phase, r.Checkpoint, r.Pending = "Aborted", "cancelled before Kubernetes writes", ""
		r.Next = "Review any snapshot artifacts and create a fresh plan."
		return m.save()
	}
	if err := m.restoreWorkloads(ctx); err != nil {
		return err
	}
	if err := m.restoreSchedules(ctx); err != nil {
		return err
	}
	r.Phase = "Aborted"
	r.Checkpoint = "restored baseline verified"
	r.Pending = ""
	r.Next = "Verify application data before manually restoring traffic and reconcilers."
	return m.save()
}

func (m *maintenance) restoreWorkloads(ctx context.Context) error {
	// The approved targets are sorted by name, not role.
	for _, cp := range []bool{true, false} {
		if err := m.patchGroup(ctx, "Node", true, cp); err != nil {
			return err
		}
	}
	if err := m.wait(ctx, "system dependencies", m.reconcileEvictions); err != nil {
		return err
	}
	if err := m.patches(ctx, "Deployment", true); err != nil {
		return err
	}
	if err := m.wait(ctx, "workloads, health and remount", m.restored); err != nil {
		return err
	}
	return m.health(ctx)
}

func (m *maintenance) health(ctx context.Context) error {
	if url := m.plan.Inventory.HealthCheck; url != "" && discover.Health(ctx, url)/100 != 2 {
		return errors.New("application HTTPS health failed or unknown")
	}
	return nil
}

func (m *maintenance) releaseChecks(ctx context.Context, s discover.State) error {
	var budgetErr error
	if planner.BudgetHash(s) != m.plan.BudgetHash {
		budgetErr = errors.New("disruption budgets differ from the approved baseline")
	}
	return errors.Join(budgetErr, m.health(ctx))
}

func (m *maintenance) restoreSchedules(ctx context.Context) error {
	if err := m.patches(ctx, "CronJob", true); err != nil {
		return err
	}
	// A resumed schedule may immediately run a missed Job. Use the fresh
	// observation after Jobs settle before asking anyone to reopen traffic.
	return m.wait(ctx, "restored baseline", func(s discover.State) (bool, error) {
		ok, err := m.restored(s)
		if !ok || err != nil || m.record.Phase == "Aborting" {
			return ok, err
		}
		return true, m.checkBaseline(ctx, s)
	})
}
