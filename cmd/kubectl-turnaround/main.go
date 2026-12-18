// kubectl-turnaround plans and rehearses whole-cluster maintenance.
package main

import (
	"bufio"
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"os/signal"
	"os/user"
	"path/filepath"
	"strings"
	"time"

	"github.com/vprashar2929/kubectl-turnaround/internal/discover"
	"github.com/vprashar2929/kubectl-turnaround/internal/inventory"
	"github.com/vprashar2929/kubectl-turnaround/internal/journal"
	"github.com/vprashar2929/kubectl-turnaround/internal/maintenance"
	"github.com/vprashar2929/kubectl-turnaround/internal/planner"
	"github.com/vprashar2929/kubectl-turnaround/internal/run"
)

func main() {
	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt)
	code, err := execute(ctx, os.Args[1:], os.Stdout, os.Stderr)
	cancel()
	if err != nil {
		fmt.Fprintln(os.Stderr, "turnaround:", err)
		os.Exit(1)
	}
	os.Exit(code)
}

func execute(ctx context.Context, args []string, out, stderr io.Writer) (int, error) {
	if len(args) == 0 || args[0] == "--help" || args[0] == "help" || args[0] == "-h" {
		_, err := fmt.Fprintln(out, `Turnaround rehearses planned maintenance on a disposable kubeadm cluster.

Usage
  kubectl turnaround plan     -f FILE --evidence FILE --restart-by RFC3339
  kubectl turnaround status   --offline [--run ID]
  kubectl turnaround prepare  --run ID --approve DIGEST --evidence FILE
                              --snapshot-identity FILE --confirm-isolation
                              --confirm-encrypted-store [--approve-downtime NS/Deployment/NAME]
  kubectl turnaround abort    --run ID [--resume-schedules]

Prepare interrupts application traffic and cluster DNS. Keep every host running.
Use abort to reverse changes made by this run. Host shutdown and cold recovery
are unavailable.

Plan, prepare and abort require --kubeconfig, --execution-kubeconfig and --identity.
All commands accept --journal PATH and --json. Run a command with --help for flags.`)
		return 0, err
	}
	mode := args[0]
	mutating := mode == "prepare" || mode == "abort"
	if !mutating && mode != "plan" && mode != "status" {
		return 1, errors.New("supported commands are plan, status, prepare and abort")
	}
	f := flag.NewFlagSet("kubectl turnaround "+mode, flag.ContinueOnError)
	f.SetOutput(stderr)
	path := f.String("journal", "", "local SQLite journal (default ~/.kube-maintenance/runs.db)")
	machine := f.Bool("json", false, "JSON output")
	var offline bool
	var id, file, by, proof string
	var o discover.Options
	var opts maintenance.Options
	var timeout time.Duration
	if mode == "status" {
		f.BoolVar(&offline, "offline", false, "read the local journal only (always true)")
		f.StringVar(&id, "run", "", "show one run instead of the active list")
	} else {
		if mode == "plan" {
			f.StringVar(&file, "f", "", "inventory YAML")
			f.StringVar(&by, "restart-by", "", "latest planned restart, RFC3339")
		} else {
			f.StringVar(&id, "run", "", "saved run ID")
			f.DurationVar(&timeout, "timeout", 5*time.Minute, "deadline for this invocation")
		}
		if mode == "abort" {
			f.BoolVar(&opts.ResumeSchedules, "resume-schedules", false, "resume owned schedules and accept possible missed Jobs after restoration")
		} else {
			f.StringVar(&proof, "evidence", "", "operator attestation and backup JSON")
		}
		if mode == "prepare" {
			f.StringVar(&opts.Approve, "approve", "", "exact saved plan digest")
			f.Func("approve-downtime", "approved namespace/Deployment/name (repeatable)", func(v string) error { opts.Downtime = append(opts.Downtime, v); return nil })
			f.BoolVar(&opts.Encrypted, "confirm-encrypted-store", false, "confirm encryption on the mounted snapshot volume")
			f.BoolVar(&opts.Isolated, "confirm-isolation", false, "confirm isolation of external traffic, writers and reconcilers")
			f.StringVar(&opts.SnapshotKey, "snapshot-identity", "", "dedicated forced-command snapshot SSH key")
		}
		f.StringVar(&o.Key, "identity", "", "dedicated SSH private key file")
		f.StringVar(&o.Kubeconfig, "kubeconfig", "", "explicit read-only kubeconfig")
		f.StringVar(&o.ExecutionConfig, "execution-kubeconfig", "", "kubeconfig for access reviews and approved changes")
	}
	if err := f.Parse(args[1:]); err != nil {
		if err == flag.ErrHelp {
			return 0, nil
		}
		return 1, err
	}
	if f.NArg() != 0 {
		return 1, errors.New("unexpected positional argument")
	}
	if *path == "" {
		dir, err := os.UserHomeDir()
		if err != nil {
			return 1, err
		}
		*path = filepath.Join(dir, ".kube-maintenance", "runs.db")
	}
	if mode == "status" {
		j, err := journal.Open(*path, true)
		if err != nil {
			return 1, err
		}
		defer func() { _ = j.Close() }()
		records, err := j.Read(id)
		if err != nil {
			return 1, err
		}
		if id != "" {
			return 0, printRecord(out, records[0], *machine)
		}
		if *machine {
			return 0, json.NewEncoder(out).Encode(records)
		}
		writer := bufio.NewWriter(out)
		if len(records) == 0 {
			_, _ = fmt.Fprintln(writer, "No active local runs.")
		}
		for _, r := range records {
			_, _ = fmt.Fprintf(writer, "%s  %s (%s)  %s  %s\n", r.ID, r.Report.Plan.Inventory.Cluster, r.Report.Plan.ClusterUID, r.Phase, r.Observed.Format(time.RFC3339))
		}
		return 0, writer.Flush()
	}
	if o.Kubeconfig == "" || o.ExecutionConfig == "" || o.Key == "" {
		return 1, errors.New("explicit --kubeconfig, --execution-kubeconfig and --identity required")
	}
	actor := fmt.Sprint(os.Getuid())
	if u, err := user.Current(); err == nil {
		actor = u.Username
	}
	var e run.Evidence
	if mode != "abort" {
		if proof == "" {
			return 1, errors.New("--evidence is required")
		}
		ef, err := os.Open(proof)
		if err != nil {
			return 1, err
		}
		defer func() { _ = ef.Close() }()
		d := json.NewDecoder(ef)
		d.DisallowUnknownFields()
		if d.Decode(&e) != nil || d.Decode(new(any)) != io.EOF {
			return 1, errors.New("invalid evidence JSON")
		}
		for _, b := range e.Backups {
			if strings.ContainsAny(b.Reference, "?@\r\n") {
				return 1, errors.New("use opaque backup references without credentials")
			}
		}
	}
	if mutating {
		if timeout <= 0 {
			return 1, errors.New("--timeout must be positive")
		}
		opts.ID, opts.Journal, opts.Actor, opts.Access, opts.Evidence = id, *path, actor, o, e
		ctx, cancel := context.WithTimeout(ctx, timeout)
		defer cancel()
		record, err := maintenance.Run(ctx, mode, opts)
		if record != nil {
			if printErr := printRecord(out, *record, *machine); printErr != nil {
				return 1, printErr
			}
		}
		if err != nil {
			return 1, err
		}
		return 0, nil
	}
	inv, err := inventory.Read(file)
	if err != nil {
		return 1, err
	}
	restart, err := time.Parse(time.RFC3339, by)
	if err != nil {
		return 1, errors.New("expected --restart-by in RFC3339 format")
	}
	ctx, cancel := context.WithTimeout(ctx, 90*time.Second)
	defer cancel()
	state := discover.Collect(ctx, inv, o)
	now := time.Now().UTC()
	record := run.Record{ID: fmt.Sprintf("%x", randomID()), Actor: actor, Observed: now, Report: planner.Build(inv, state, e, now, restart), Phase: "Planned", Checkpoint: "inspection", Next: "Review plan and downtime before prepare."}
	code := 0
	if len(record.Report.Blockers) != 0 || record.Report.Digest == "" {
		record.Phase = "Blocked"
		record.Next = "Resolve blockers and create a new plan."
		code = 2
	}
	j, err := journal.Open(*path, false)
	if err != nil {
		return 1, err
	}
	defer func() { _ = j.Close() }()
	if err = j.Save(record); err != nil {
		return 1, err
	}
	return code, printRecord(out, record, *machine)
}

func randomID() []byte { var b [12]byte; rand.Read(b[:]); return b[:] }
func printRecord(out io.Writer, r run.Record, machine bool) error {
	if machine {
		return json.NewEncoder(out).Encode(r)
	}
	writer := bufio.NewWriter(out)
	if r.Pending == "" {
		r.Pending = "none"
	}
	p := r.Report.Plan
	_, _ = fmt.Fprintf(writer, "Run %s  %s  %s (%s)\nObserved %s by %s  •  Last checkpoint: %s\n", r.ID, r.Phase, p.Inventory.Cluster, p.ClusterUID, r.Observed.Format(time.RFC3339), r.Actor, r.Checkpoint)
	_, _ = fmt.Fprintf(writer, "Restart by %s  •  Pending intent: %s  •  Confirmations: %d\n", p.RestartBy.Format(time.RFC3339), r.Pending, len(r.Confirmations))
	if x := r.Execution; x != nil {
		_, _ = fmt.Fprintln(writer, "Last update", x.Updated.Format(time.RFC3339))
		if a := x.Snapshot; a != nil {
			_, _ = fmt.Fprintf(writer, "Snapshot %s from %s at %s revision=%d sha256=%s\n", a.Path, a.Source, a.At.Format(time.RFC3339), a.Revision, a.SHA256)
		}
		for _, op := range x.Operations {
			if op.State != "" {
				_, _ = fmt.Fprintln(writer, " ", op.State, op.Key())
			}
		}
		if x.LastError != "" {
			_, _ = fmt.Fprintln(writer, "Stopped:", x.LastError)
		}
	}
	for _, v := range r.Confirmations {
		_, _ = fmt.Fprintln(writer, "  confirmed", v)
	}
	if r.Report.EtcdLeader != "" {
		_, _ = fmt.Fprintln(writer, "Observed etcd leader", r.Report.EtcdLeader)
	}
	for _, n := range p.Nodes {
		_, _ = fmt.Fprintf(writer, "  %-24s %-16s cordoned=%t  member=%s\n", n.Name, n.Address, n.Cordoned, n.MemberID)
	}
	for _, b := range r.Report.Blockers {
		_, _ = fmt.Fprintf(writer, "BLOCK  %s  %s  → %s\n", b.Resource, b.Reason, b.Remedy)
	}
	for _, v := range p.Baseline {
		if strings.Contains(v, "/PDB/") {
			_, _ = fmt.Fprintln(writer, v)
		}
	}
	for _, x := range []struct {
		title string
		items []string
	}{{"Proposed changes", p.Changes}, {"Downtime approval required", p.Downtime}, {"Shutdown", p.Shutdown}, {"Recovery", p.Recovery}, {"Operator decisions", p.Manual}} {
		if len(x.items) > 0 {
			_, _ = fmt.Fprintln(writer, x.title)
			for _, v := range x.items {
				_, _ = fmt.Fprintln(writer, "  -", v)
			}
		}
	}
	if r.Report.Digest != "" {
		_, _ = fmt.Fprintln(writer, "Review digest", r.Report.Digest)
	}
	_, _ = fmt.Fprintln(writer, "Next:", r.Next)
	return writer.Flush()
}
