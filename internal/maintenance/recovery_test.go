package maintenance

import (
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/vprashar2929/kubectl-turnaround/internal/inventory"
	"github.com/vprashar2929/kubectl-turnaround/internal/journal"
	"github.com/vprashar2929/kubectl-turnaround/internal/run"
)

func TestShutdownAfterQuorumLoss(t *testing.T) {
	p := run.Plan{ClusterUID: "cluster", Nodes: []run.Node{
		{Name: "w1"}, {Name: "w2"}, {Name: "cp1", ControlPlane: true},
		{Name: "cp2", ControlPlane: true}, {Name: "cp3", ControlPlane: true},
	}}
	p.Inventory.Workers = map[string]string{"w1": "", "w2": ""}
	r := run.Record{Phase: "ShuttingDown", Confirmations: []string{"w1", "w2", "cp1", "cp2"}, Execution: &run.Execution{}}
	m := maintenance{record: &r, plan: p, opts: Options{ClusterUID: p.ClusterUID, PowerKey: "unused"}}
	if err := m.shutdown(t.Context()); err == nil || !strings.Contains(err.Error(), "deadline passed") {
		t.Fatal(err)
	}
	m.plan.RestartBy = time.Now().Add(time.Hour)
	m.plan.Inventory.MaxDataBackupAge = time.Hour
	m.plan.Evidence.Backups = []run.Backup{{Finished: time.Now().Add(-2 * time.Hour)}}
	if err := m.shutdown(t.Context()); err == nil || !strings.Contains(err.Error(), "stale data backup") {
		t.Fatal(err)
	}
}

// Simulate losing the process after persisting a halt intent. The second
// operator starts with no credentials, no API and only the saved journal.
func TestInterruptedShutdown(t *testing.T) {
	inv, err := inventory.Read("../../examples/inventory.yaml")
	if err != nil {
		t.Fatal(err)
	}
	o := Options{ID: "000000000000000000000001", Journal: filepath.Join(t.TempDir(), "run.db"), Actor: "second", ClusterUID: "original"}
	r := run.Record{ID: o.ID, Phase: "ShuttingDown", Observed: time.Now(), Pending: "poweroff worker-1", Execution: &run.Execution{Snapshot: &run.Snapshot{Revision: 1}}}
	p := &r.Report.Plan
	p.Inventory, p.ClusterUID, p.Fixed = inv, o.ClusterUID, "hash"
	for name, ip := range inv.Hosts() {
		_, cp := inv.ControlPlanes[name]
		p.Nodes = append(p.Nodes, run.Node{Name: name, ControlPlane: cp, Address: ip})
	}
	r.Report.Finish()
	j, err := journal.Open(o.Journal, false)
	if err != nil {
		t.Fatal(err)
	}
	if err = j.Save(r); err != nil {
		t.Fatal(err)
	}
	if err = j.Close(); err != nil {
		t.Fatal(err)
	}
	for _, cmd := range []string{"abort", "shutdown", "recover"} {
		if _, err := Run(t.Context(), cmd, o); err == nil {
			t.Errorf("%s ignored uncertain delivery", cmd)
		}
	}
	o.ConfirmOff = "cp-1"
	if _, err := Run(t.Context(), "recover", o); err == nil {
		t.Fatal("accepted wrong console target")
	}
	o.ConfirmOff = "worker-1"
	got, err := Run(t.Context(), "recover", o)
	if err != nil || got.Phase != "Recovering" || got.Pending != "" || len(got.Confirmations) != 1 || got.Execution.Decisions[0].Actor != "second" {
		t.Fatalf("recovery decision: %+v %v", got, err)
	}
	o.ConfirmOff = ""
	if _, err = Run(t.Context(), "shutdown", o); err == nil || !strings.Contains(err.Error(), "recovery decision") {
		t.Fatal("unsent shutdown still permitted", err)
	}
}
