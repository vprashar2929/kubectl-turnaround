package journal

import (
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/vprashar2929/kubectl-turnaround/internal/run"
)

func TestImmutableReopen(t *testing.T) {
	path := filepath.Join(t.TempDir(), "a space #1.db")
	writer, err := Open(path, false)
	if err != nil {
		t.Fatal(err)
	}
	r := run.Record{ID: "first", Observed: time.Now(), Phase: "Planned", Pending: "pending", Confirmations: []string{"cp1"}}
	r.Report.Plan.ClusterUID = "stable"
	if err = writer.Save(r); err != nil {
		t.Fatal(err)
	}
	if writer.Save(r) == nil {
		t.Fatal("overwrote existing plan")
	}
	if err = writer.Close(); err != nil {
		t.Fatal(err)
	}
	reader, err := Open(path, true)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = reader.Close() }()
	records, err := reader.Read("")
	if err != nil || len(records) != 1 || records[0].Pending != "pending" || records[0].Confirmations[0] != "cp1" {
		t.Fatal(records, err)
	}
	if _, err = reader.Read("missing"); err == nil {
		t.Fatal("missing record accepted")
	}
	if reader.Save(r) == nil {
		t.Fatal("read-only write")
	}
}

func TestBadJournal(t *testing.T) {
	path := filepath.Join(t.TempDir(), "runs.db")
	if _, e := Open(path, true); e == nil {
		t.Fatal("created missing journal")
	}
	db, e := Open(path, false)
	if e != nil {
		t.Fatal(e)
	}
	if _, e = db.db.Exec("INSERT INTO runs VALUES('bad','cluster','time','{}','oops')"); e != nil {
		t.Fatal(e)
	}
	if _, e = db.Read("bad"); e == nil {
		t.Fatal("tampered record accepted")
	}
	if _, e = db.db.Exec("PRAGMA user_version=33"); e != nil {
		t.Fatal(e)
	}
	if e = db.Close(); e != nil {
		t.Fatal(e)
	}
	if _, e = Open(path, false); e == nil {
		t.Fatal("newer schema accepted")
	}
	if e = os.WriteFile(path, []byte("invalid file"), 0600); e != nil {
		t.Fatal(e)
	}
	if _, e = Open(path, true); e == nil {
		t.Fatal("corrupt journal accepted")
	}
}

// Use a fresh process so a passing lock test cannot rely on Go process state.
// Both contexts have discovered the same kube-system UID.
func TestWriterAcrossProcesses(t *testing.T) {
	if path := os.Getenv("MAINTENANCE_TEST_LOCK_PATH"); path != "" {
		j, err := Open(path, false)
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = j.Close() }()
		r := run.Record{ID: "other", Observed: time.Now(), Phase: "Planned"}
		r.Report.Plan.ClusterUID = "same-uid"
		r.Report.Plan.Inventory.Kubernetes.Context = "another-context"
		if err := j.Save(r); err == nil || !strings.Contains(err.Error(), "cluster writer lock unavailable") {
			t.Fatalf("second writer: %v", err)
		}
		return
	}
	path := filepath.Join(t.TempDir(), "journal.db")
	j, err := Open(path, false)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = j.Close() }()
	release, err := j.Lock("same-uid")
	if err != nil {
		t.Fatal(err)
	}
	defer release()
	cmd := exec.CommandContext(t.Context(), os.Args[0], "-test.run=^TestWriterAcrossProcesses$")
	cmd.Env = append(os.Environ(), "MAINTENANCE_TEST_LOCK_PATH="+path)
	if b, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("%v: %s", err, b)
	}
	records, err := j.Read("")
	if err != nil || len(records) != 0 {
		t.Fatalf("unexpected writes: %v, %v", records, err)
	}
}

func TestIndexCorruption(t *testing.T) {
	for _, col := range []string{"identity", "stamp"} {
		t.Run(col, func(t *testing.T) {
			j, err := Open(filepath.Join(t.TempDir(), "runs.db"), false)
			if err != nil {
				t.Fatal(err)
			}
			defer func() { _ = j.Close() }()
			r := run.Record{ID: "record", Phase: "Planned", Observed: time.Now()}
			r.Report.Plan.ClusterUID = "stable"
			if err = j.Save(r); err != nil {
				t.Fatal(err)
			}
			if _, err = j.db.Exec("UPDATE runs SET " + col + "='corrupt'"); err != nil {
				t.Fatal(err)
			}
			if _, err = j.Read(""); err == nil {
				t.Fatal("accepted inconsistent journal index")
			}
		})
	}
}

// Releasing the OS lock after process death must not let a competing plan
// take over an unfinished rehearsal for the same cluster.
func TestUnfinishedRun(t *testing.T) {
	j, err := Open(filepath.Join(t.TempDir(), "runs.db"), false)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = j.Close() }()
	for _, id := range []string{"first", "second"} {
		r := run.Record{ID: id, Observed: time.Now(), Phase: "Planned"}
		r.Report.Plan.ClusterUID = "one"
		if err = j.Save(r); err != nil {
			t.Fatal(err)
		}
	}
	r, unlock, err := j.Begin("first")
	if err != nil {
		t.Fatal(err)
	}
	r.Phase, r.Pending = "Preparing", "Applying orders/Deployment/web"
	err = j.Checkpoint(r)
	unlock()
	if err != nil {
		t.Fatal(err)
	}
	if _, release, err := j.Begin("second"); err == nil {
		release()
		t.Fatal("competing plan started")
	}
	resumed, release, err := j.Begin("first")
	if err != nil {
		t.Fatal(err)
	}
	defer release()
	if resumed.Pending != r.Pending {
		t.Fatalf("lost intent: %q", resumed.Pending)
	}
}
