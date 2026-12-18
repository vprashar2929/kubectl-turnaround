package main

import (
	"bytes"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/vprashar2929/kubectl-turnaround/internal/journal"
	"github.com/vprashar2929/kubectl-turnaround/internal/run"
)

func TestOfflineHandoff(t *testing.T) {
	dir := t.TempDir()
	t.Setenv("HOME", dir)
	t.Setenv("KUBECONFIG", dir+"/invalid")
	path := dir + "/journal"
	j, e := journal.Open(path, false)
	if e != nil {
		t.Fatal(e)
	}
	r := run.Record{ID: "handoff", Phase: "Offline", Observed: time.Now(), Checkpoint: "workers off", Pending: "cp3", Confirmations: []string{"worker1"}, Actor: "A", Next: "inspect"}
	r.Report.Plan.ClusterUID = "target"
	r.Report.Block("cp3", "pending console check", "verify")
	if e = j.Save(r); e != nil {
		t.Fatal(e)
	}
	if e = j.Close(); e != nil {
		t.Fatal(e)
	}
	_ = os.Chmod(path, 0400)
	for _, args := range [][]string{{"status", "--offline"}, {"status", "--offline", "--run", "handoff"}} {
		var b bytes.Buffer
		code, e := execute(t.Context(), append(args, "--journal", path), &b, &b)
		if e != nil || code != 0 || !strings.Contains(b.String(), "handoff") {
			t.Fatal(e, b.String())
		}
		if len(args) > 2 {
			for _, want := range []string{"workers off", "pending console check", "worker1", "inspect", "cp3", "by A"} {
				if !strings.Contains(b.String(), want) {
					t.Error(want, b.String())
				}
			}
		}
	}
}

func TestPowerAndRecoveryUnavailable(t *testing.T) {
	for _, cmd := range []string{"shutdown", "recover", "verify"} {
		var b bytes.Buffer
		if _, e := execute(t.Context(), []string{cmd, "--help"}, &b, &b); e == nil {
			t.Error(cmd)
		}
	}
}
