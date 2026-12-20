// kubectl-turnaround orchestrates planned whole-cluster maintenance.
package main

import (
	"bufio"
	"cmp"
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
		_, err := fmt.Fprintln(out, `Turnaround orchestrates safe, planned, whole-cluster shutdowns
and verified recovery for Kubernetes clusters.

Experimental. Currently validated on kubeadm-based lab clusters only.
Production use is not yet recommended.

Usage
  kubectl turnaround plan     [--kubeconfig FILE] [--context NAME]
                              [-f FILE --identity FILE --evidence FILE --restart-by RFC3339]
  kubectl turnaround status   --offline [--run ID]
  kubectl turnaround prepare  --run ID --approve DIGEST --evidence FILE
                              --snapshot-identity FILE --confirm-isolation
                              --confirm-encrypted-store [--approve-downtime NS/Deployment/NAME]
  kubectl turnaround abort    --run ID [--resume-schedules]
  kubectl turnaround shutdown --run ID --confirm-cluster UID
                              (--power-identity FILE | --confirm-off NODE)
  kubectl turnaround recover  --run ID [--confirm-off NODE]
  kubectl turnaround verify   --run ID --identity FILE

Prepare interrupts applications and DNS. Abort is only available before the
first power request. Shutdown powers off one VM per request. Check its console
before confirming. Start recovery from the journal before manual power-on.

Start with plan to inspect the current context. Missing inputs block approval.
Live commands use --kubeconfig, KUBECONFIG or ~/.kube/config and accept --context.
Use --execution-kubeconfig for a separate execution identity if needed.
All commands accept --journal PATH and --json. Run a command with --help for flags.`)
		return 0, err
	}
	mode := args[0]
	switch mode {
	case "plan", "status", "prepare", "abort", "shutdown", "recover", "verify":
	default:
		return 1, errors.New("unknown command, see kubectl turnaround --help")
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
		switch mode {
		case "abort", "recover":
			f.BoolVar(&opts.ResumeSchedules, "resume-schedules", false, "resume owned schedules and accept possible missed Jobs after restoration")
		case "prepare", "plan":
			f.StringVar(&proof, "evidence", "", "operator attestation and backup JSON")
		}
		if mode == "shutdown" {
			f.StringVar(&opts.ClusterUID, "confirm-cluster", "", "reviewed kube-system UID")
			f.StringVar(&opts.PowerKey, "power-identity", "", "dedicated forced-command power-off SSH key")
		}
		if mode == "recover" || mode == "shutdown" {
			f.StringVar(&opts.ConfirmOff, "confirm-off", "", "independently confirmed pending VM off in the console")
		}
		if mode == "recover" {
			f.BoolVar(&opts.ConfirmData, "confirm-data", false, "confirmed original application data after recovery")
			f.BoolVar(&opts.ConfirmExternal, "confirm-external", false, "confirmed approved traffic and reconciler state")
		}
		if mode == "prepare" {
			f.StringVar(&opts.Approve, "approve", "", "exact saved plan digest")
			f.Func("approve-downtime", "approved namespace/Deployment/name (repeatable)", func(v string) error { opts.Downtime = append(opts.Downtime, v); return nil })
			f.BoolVar(&opts.Encrypted, "confirm-encrypted-store", false, "confirm encryption on the mounted snapshot volume")
			f.BoolVar(&opts.Isolated, "confirm-isolation", false, "confirm isolation of external traffic, writers and reconcilers")
			f.StringVar(&opts.SnapshotKey, "snapshot-identity", "", "dedicated forced-command snapshot SSH key")
		}
		f.StringVar(&o.Key, "identity", "", "dedicated SSH private key file")
		f.StringVar(&o.Kubeconfig, "kubeconfig", "", "use only this file (default KUBECONFIG or ~/.kube/config)")
		f.StringVar(&o.Context, "context", "", "select a context for this command (default current-context)")
		if mode != "verify" && mode != "shutdown" {
			f.StringVar(&o.ExecutionConfig, "execution-kubeconfig", "", "use this file's current context for reviews and approved changes (default selected credentials)")
		}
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
	var empty string
	f.Visit(func(v *flag.Flag) {
		if v.Value.String() == "" && (v.Name == "context" || v.Name == "kubeconfig" || v.Name == "execution-kubeconfig") {
			empty = v.Name
		}
	})
	if empty != "" {
		return 1, fmt.Errorf("--%s must not be empty", empty)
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
			target := r.Report.Plan.Inventory.Cluster
			if target == "" {
				target = fmt.Sprintf("context %q", cmp.Or(r.Report.Context, "unknown"))
			}
			_, _ = fmt.Fprintf(writer, "%s  %s (%s)  %s  %s\n", r.ID, target, cmp.Or(r.Report.Plan.ClusterUID, "unknown"), r.Phase, r.Observed.Format(time.RFC3339))
		}
		return 0, writer.Flush()
	}
	if (mode == "verify" || mode == "prepare" || mode == "abort") && o.Key == "" {
		return 1, fmt.Errorf("%s requires --identity", mode)
	}
	actor := fmt.Sprint(os.Getuid())
	if u, err := user.Current(); err == nil {
		actor = u.Username
	}
	var e run.Evidence
	if mode == "prepare" && proof == "" {
		return 1, errors.New("--evidence is required")
	}
	if proof != "" {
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
	if mode != "plan" {
		if timeout <= 0 {
			return 1, errors.New("--timeout must be positive")
		}
		opts.ID, opts.Journal, opts.Actor, opts.Access, opts.Evidence = id, *path, actor, o, e
		ctx, cancel := context.WithTimeout(ctx, timeout)
		defer cancel()
		record, err := maintenance.Run(ctx, mode, opts)
		if record != nil {
			var printErr error
			if mode == "verify" {
				printErr = printVerification(out, *record, *machine)
			} else {
				printErr = printRecord(out, *record, *machine)
			}
			if printErr != nil {
				return 1, printErr
			}
		}
		if err != nil {
			return 1, err
		}
		return 0, nil
	}
	var inv inventory.Inventory
	var restart time.Time
	var err error
	if file != "" {
		inv, err = inventory.Read(file)
		if err != nil {
			return 1, err
		}
	}
	if by != "" {
		restart, err = time.Parse(time.RFC3339, by)
		if err != nil {
			return 1, errors.New("expected --restart-by in RFC3339 format")
		}
	}
	ctx, cancel := context.WithTimeout(ctx, 90*time.Second)
	defer cancel()
	state := discover.NewSession(inv, o).Collect(ctx)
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

// Verification is a shareable comparison. Keep addresses, boot IDs, backup
// locations, key paths and operator identities in the private journal.
func printVerification(out io.Writer, r run.Record, machine bool) error {
	v := r.Execution.Verification
	if v == nil {
		return errors.New("verification unavailable")
	}
	if machine {
		return json.NewEncoder(out).Encode(struct {
			ID, Phase string
			*run.Verification
		}{r.ID, r.Phase, v})
	}
	_, err := fmt.Fprintf(out, "Run %s  %s  checked at %s  passed=%t  differences=%d\n", r.ID, r.Phase, v.At.Format(time.RFC3339), v.Passed, len(v.Differences))
	return err
}
func printRecord(out io.Writer, r run.Record, machine bool) error {
	if machine {
		return json.NewEncoder(out).Encode(r)
	}
	writer := bufio.NewWriter(out)
	if r.Pending == "" {
		r.Pending = "none"
	}
	p := r.Report.Plan
	_, _ = fmt.Fprintf(writer, "Run %s  %s  %s (kube-system UID %s)\nObserved %s by %s  •  Last checkpoint: %s\n", r.ID, r.Phase, cmp.Or(p.Inventory.Cluster, "Kubernetes"), cmp.Or(p.ClusterUID, "unknown"), r.Observed.Format(time.RFC3339), r.Actor, r.Checkpoint)
	if r.Report.Context != "" {
		_, _ = fmt.Fprintf(writer, "Context %q  API %s\n", r.Report.Context, p.Inventory.Kubernetes.APIEndpoint)
	}
	restart := "unspecified"
	if !p.RestartBy.IsZero() {
		restart = p.RestartBy.Format(time.RFC3339)
	}
	_, _ = fmt.Fprintf(writer, "Restart by %s  •  Pending intent: %s  •  Confirmations: %d\n", restart, r.Pending, len(r.Confirmations))
	if x := r.Execution; x != nil {
		if v := x.Verification; v != nil {
			_, _ = fmt.Fprintf(writer, "Verification %s  differences=%d\n", v.At.Format(time.RFC3339), len(v.Differences))
			for _, d := range v.Differences {
				_, _ = fmt.Fprintln(writer, " ", d)
			}
		}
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
		role := "worker"
		if n.ControlPlane {
			role = "control-plane"
		}
		host := cmp.Or(n.Address, "host unverified")
		if n.MemberID != "" {
			host += "  member=" + n.MemberID
		}
		_, _ = fmt.Fprintf(writer, "  %-24s %-13s cordoned=%t  %s\n", n.Name, role, n.Cordoned, host)
	}
	if len(r.Report.Impact) != 0 {
		_, _ = fmt.Fprintln(writer, "A whole-cluster shutdown interrupts workloads and access to their volumes")
		for _, v := range r.Report.Impact {
			_, _ = fmt.Fprintln(writer, " ", v)
		}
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
