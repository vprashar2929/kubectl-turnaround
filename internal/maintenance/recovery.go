package maintenance

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/vprashar2929/kubectl-turnaround/internal/discover"
	"github.com/vprashar2929/kubectl-turnaround/internal/planner"
	"github.com/vprashar2929/kubectl-turnaround/internal/run"
)

// The plan is sorted by name. Confirmations must be an exact prefix of
// workers followed by control planes, one outstanding request at most.
func (m *maintenance) powerOrder() ([]run.Node, error) {
	var order []run.Node
	for _, cp := range []bool{false, true} {
		for _, n := range m.plan.Nodes {
			if n.ControlPlane == cp {
				order = append(order, n)
			}
		}
	}
	r := m.record
	if len(order) != 5 || len(r.Confirmations) > len(order) || (r.Phase == "Offline" && len(r.Confirmations) != len(order)) {
		return nil, errors.New("incomplete or inconsistent power journal")
	}
	for i, name := range r.Confirmations {
		if order[i].Name != name {
			return nil, errors.New("power confirmations out of order")
		}
	}
	return order, nil
}

func (m *maintenance) confirmOff(order []run.Node) error {
	r := m.record
	i := len(r.Confirmations)
	if r.Phase != "ShuttingDown" || i >= len(order) || r.Pending != "poweroff "+order[i].Name || m.opts.ConfirmOff != order[i].Name {
		return errors.New("confirm only the pending host with --confirm-off NAME after the independent console shows it off")
	}
	r.Confirmations = append(r.Confirmations, order[i].Name)
	m.decision("console confirmed off " + order[i].Name)
	r.Pending = ""
	r.Checkpoint = "confirmed off " + order[i].Name
	if len(r.Confirmations) == len(order) {
		r.Phase = "Offline"
		r.Next = "All hosts confirmed off. After maintenance run recover before powering on."
	} else {
		r.Next = "Keep confirmed hosts off. Continue shutdown or choose recover for this partial outage."
	}
	return nil
}

func (m *maintenance) startPrompt(cp bool) string {
	var names []string
	role := "workers"
	if cp {
		role = "control planes"
	}
	for _, n := range m.plan.Nodes {
		if n.ControlPlane == cp && slices.Contains(m.record.Confirmations, n.Name) {
			names = append(names, n.Name)
		}
	}
	if len(names) == 0 {
		return "Keep " + role + " running. Repeat recover to verify them."
	}
	return "Manually start all stopped " + role + " (" + strings.Join(names, ", ") + ") before repeating recover. Keep traffic isolated."
}

// Use a copy of the approved identities. Only confirmed-off machines must
// change boot, and each new boot is pinned across retries and verification.
func (m *maintenance) checkBoots(s discover.State, offline []string) (run.Plan, error) {
	p := m.record.Report.Plan
	p.Nodes = slices.Clone(p.Nodes)
	var problems []error
	for i, n := range p.Nodes {
		if !slices.Contains(m.record.Confirmations, n.Name) || slices.Contains(offline, n.Name) {
			continue
		}
		boot := m.record.Execution.Boots[n.Name]
		if boot == "" {
			boot = s.Hosts[n.Name].BootID
		}
		if boot == "" || boot == n.BootID {
			problems = append(problems, fmt.Errorf("%s: missing new boot after confirmed shutdown", n.Name))
		}
		p.Nodes[i].BootID = boot
	}
	return p, errors.Join(append(problems, planner.CheckHosts(p, s, time.Now(), true, offline...))...)
}

func (m *maintenance) recover(ctx context.Context) error {
	r, o := m.record, m.opts
	order, err := m.powerOrder()
	if err != nil {
		return err
	}
	if o.ConfirmOff != "" || r.Phase == "ShuttingDown" && r.Pending != "" {
		if err = m.confirmOff(order); err != nil {
			return err
		}
	}
	x := r.Execution
	switch r.Phase {
	case "Offline", "ShuttingDown":
		if len(r.Confirmations) == 0 || r.Pending != "" {
			return errors.New("unresolved power state")
		}
		// Commit the irreversible choice before doing any network I/O.
		m.decision("begin recovery and cancel all unsent shutdowns")
		r.Phase = "Recovering"
		r.Checkpoint = "recovery chosen"
		r.Next = "Check external networking, load balancer and storage. " + m.startPrompt(true)
		return m.save()
	case "Recovering", "AwaitingData", "AwaitingExternal":
	default:
		return errors.New("recover requires a full or interrupted shutdown")
	}
	if o.Access.Kubeconfig == "" || o.Access.Key == "" {
		return errors.New("supply --kubeconfig and --identity for live recovery")
	}
	// Do not contact workers or wait for their Leases before the original
	// three control planes and the load-balanced API are healthy.
	var offline []string
	if len(x.Boots) == 0 {
		for _, n := range order {
			if !n.ControlPlane && slices.Contains(r.Confirmations, n.Name) {
				offline = append(offline, n.Name)
			}
		}
	}
	s := discover.Observe(ctx, m.plan.Inventory, o.Access, offline...)
	m.plan, err = m.checkBoots(s, offline)
	if err != nil {
		return err
	}
	if len(x.Boots) < len(order) {
		x.Boots = map[string]string{}
		for _, n := range m.plan.Nodes {
			if !slices.Contains(offline, n.Name) {
				x.Boots[n.Name] = n.BootID
			}
		}
		if len(offline) > 0 {
			r.Checkpoint = "original control planes, etcd and API verified"
			r.Next = m.startPrompt(false)
			return m.save()
		}
		r.Checkpoint = "all hosts and boots verified"
		r.Next = "Repeat recover to restore owned changes. Keep traffic and reconcilers isolated."
		if err = m.save(); err != nil {
			return err
		}
	}
	if r.Phase == "AwaitingExternal" {
		if !o.ConfirmExternal {
			return errors.New("confirm external traffic and reconcilers with --confirm-external")
		}
		if err = m.checkBaseline(ctx, s); err != nil {
			return err
		}
		m.decision("confirmed approved external traffic and reconciler state")
		r.Phase, r.Checkpoint, r.Next = "Recovered", "operator decisions resolved", "Run verify with read-only access."
		return m.save()
	}
	m.writer, err = discover.OpenWriter(ctx, m.plan, o.Access.ExecutionConfig)
	if err != nil {
		return err
	}
	if r.Phase == "Recovering" {
		if err = m.restoreWorkloads(ctx); err != nil {
			return err
		}
		r.Phase = "AwaitingData"
		r.Checkpoint = "workloads, health and mounts restored"
		r.Next = "Verify the original application data. Missed Jobs may run immediately. Review them before recover --confirm-data --resume-schedules."
		return m.save()
	}
	if !o.ConfirmData || !o.ResumeSchedules {
		return errors.New("confirm data and missed schedule review before release")
	}
	if err = m.wait(ctx, "workloads and mounts before schedule release", m.restored); err != nil {
		return err
	}
	if err = m.health(ctx); err != nil {
		return err
	}
	if err = m.restoreSchedules(ctx); err != nil {
		return err
	}
	m.decision("confirmed application data and reviewed missed schedules")
	r.Phase = "AwaitingExternal"
	r.Checkpoint = "schedules and workload baseline restored"
	r.Next = "Restore external traffic and reconcilers to their approved state, then run recover --confirm-external."
	return m.save()
}

// Compare with the saved baseline, never the intermediate desired values.
// Report independent differences together. No writer is used by verify.
func (m *maintenance) checkBaseline(ctx context.Context, s discover.State) error {
	var problems []error
	if err := m.fixed(s); err != nil {
		problems = append(problems, err)
	}
	if planner.BudgetHash(s) != m.plan.BudgetHash {
		problems = append(problems, errors.New("disruption budgets differ from the approved baseline"))
	}
	for _, op := range m.record.Execution.Operations {
		if op.Kind == "Pod" {
			continue
		}
		obj, value := current(s, op.Target)
		if obj == nil {
			problems = append(problems, fmt.Errorf("%s missing or replaced", op.Key()))
			continue
		}
		if _, owned := obj.GetAnnotations()[run.Marker]; owned || value != op.Before || obj.GetDeletionTimestamp() != nil {
			problems = append(problems, fmt.Errorf("%s expected %s without maintenance ownership, observed %s", op.Key(), op.Before, value))
		}
	}
	if ok, err := systemReady(s); err != nil {
		problems = append(problems, err)
	} else if !ok {
		problems = append(problems, errors.New("system Pods, DNS or DaemonSets are not ready"))
	}
	if ok, err := jobsFinished(s); err != nil {
		problems = append(problems, err)
	} else if !ok {
		problems = append(problems, errors.New("active Jobs or unfinished Job Pods remain"))
	}
	if ok, err := replicasReady(s); err != nil {
		problems = append(problems, err)
	} else if !ok {
		problems = append(problems, errors.New("one or more Deployment replicas are not ready"))
	}
	problems = append(problems, checkMounts(s, false))
	if url := m.plan.Inventory.HealthCheck; url != "" && discover.Health(ctx, url)/100 != 2 {
		problems = append(problems, errors.New("application HTTPS health failed or unknown"))
	}
	return errors.Join(problems...)
}

func (m *maintenance) verify(ctx context.Context) error {
	r := m.record
	if _, err := m.powerOrder(); err != nil {
		return err
	}
	s := discover.Observe(ctx, m.plan.Inventory, m.opts.Access)
	_, hosts := m.checkBoots(s, nil)
	err := hosts
	if s.CAHash != m.plan.CAHash || string(s.Namespace.UID) != m.plan.ClusterUID {
		err = errors.Join(err, errors.New("baseline unknown without the original cluster identity"))
	} else {
		err = errors.Join(err, m.checkBaseline(ctx, s))
	}
	if (!r.Verified() && r.Phase != "Recovered") || r.Pending != "" || len(r.Execution.Boots) != len(m.plan.Nodes) {
		err = errors.Join(err, errors.New("recovery or operator decisions incomplete: "+r.Next))
	}
	v := &run.Verification{At: time.Now().UTC(), Passed: err == nil}
	r.Execution.Verification = v
	if err != nil {
		v.Differences = strings.Split(err.Error(), "\n")
		return err
	}
	if !r.Verified() {
		r.Phase = "PartialRecovery"
		if len(r.Confirmations) == len(m.plan.Nodes) {
			r.Phase = "Completed"
		}
		r.Checkpoint = "fresh baseline verified"
		r.Next = "No changes pending. Repeat verify for a fresh comparison."
	}
	return m.save()
}
