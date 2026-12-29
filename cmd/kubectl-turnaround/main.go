// kubectl-turnaround checks a Kubernetes cluster before and after a full shutdown.
package main

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"maps"
	"os"
	"os/signal"
	"slices"
	"strings"
	"time"

	"github.com/vprashar2929/kubectl-turnaround/internal/cluster"
	"github.com/vprashar2929/kubectl-turnaround/internal/report"
)

const usage = `Turnaround helps you shut down a whole Kubernetes cluster and check that it
came back. It only reads the cluster. You stay in control of the shutdown.

Usage
  kubectl turnaround plan   [-o FILE]   Warn about restart problems and save the current state
  kubectl turnaround verify -f FILE     Compare the cluster with the saved state

Both accept --kubeconfig FILE and --context NAME.
verify exits 0 if nothing got worse or changed, 2 if something did or could not
be compared, 1 on errors.`

// settle is how long a clean result has to hold. Just after a restart, a node
// can be back while the API still shows the old state of its Pods.
var settle = 15 * time.Second

func main() {
	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt)
	defer cancel()
	code, err := execute(ctx, os.Args[1:], os.Stdout, os.Stderr)
	if err != nil && !errors.Is(err, flag.ErrHelp) {
		fmt.Fprintln(os.Stderr, "turnaround:", err)
	}
	os.Exit(code)
}

func execute(ctx context.Context, args []string, out, stderr io.Writer) (int, error) {
	if len(args) == 0 || slices.Contains([]string{"help", "-h", "--help"}, args[0]) {
		_, err := fmt.Fprintln(out, usage)
		return 0, err
	}
	mode := args[0]
	if mode != "plan" && mode != "verify" {
		return 1, fmt.Errorf("unknown command %q, see kubectl turnaround --help", mode)
	}
	var file, kubeconfig, contextName string
	f := flag.NewFlagSet("kubectl turnaround "+mode, flag.ContinueOnError)
	f.SetOutput(stderr)
	f.StringVar(&kubeconfig, "kubeconfig", "", "kubeconfig `file` (default KUBECONFIG or ~/.kube/config)")
	f.StringVar(&contextName, "context", "", "kubeconfig context `name` (default current context)")
	if mode == "plan" {
		f.StringVar(&file, "o", "", "`file` to create (default turnaround-DATE-TIME.json)")
	} else {
		f.StringVar(&file, "f", "", "`file` saved by plan (required)")
	}
	if err := f.Parse(args[1:]); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return 0, nil
		}
		return 1, err
	}
	if f.NArg() > 0 {
		return 1, fmt.Errorf("unexpected argument %q", f.Arg(0))
	}
	if mode == "plan" {
		return plan(ctx, cmp.Or(file, time.Now().Format("turnaround-20060102-150405.json")), kubeconfig, contextName, out)
	}
	return verify(ctx, file, kubeconfig, contextName, out)
}

func plan(ctx context.Context, file, kubeconfig, contextName string, out io.Writer) (int, error) {
	s, err := cluster.Read(ctx, kubeconfig, contextName)
	if err != nil {
		return 1, err
	}
	saved := report.Save(s)
	data, err := json.MarshalIndent(saved, "", "  ")
	if err != nil {
		return 1, err
	}
	// Never overwrite: an earlier file may be the only record of a healthy cluster.
	w, err := os.OpenFile(file, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o600)
	if err != nil {
		return 1, err
	}
	_, err = w.Write(append(data, '\n'))
	if err = errors.Join(err, w.Close()); err != nil {
		return 1, err
	}
	printPlan(out, saved, file)
	return 0, nil
}

func verify(ctx context.Context, file, kubeconfig, contextName string, out io.Writer) (int, error) {
	if file == "" {
		return 1, errors.New("verify needs -f with the file saved by plan")
	}
	data, err := os.ReadFile(file)
	if err != nil {
		return 1, err
	}
	var saved report.Saved
	if err = json.Unmarshal(data, &saved); err != nil {
		return 1, fmt.Errorf("%s is not a file saved by plan: %w", file, err)
	}
	compare := func() (c report.Comparison, err error) {
		s, err := cluster.Read(ctx, kubeconfig, contextName)
		if err != nil {
			return c, err
		}
		return report.Compare(saved, s)
	}
	c, err := compare()
	if err == nil && c.Clean() {
		_, _ = fmt.Fprintf(out, "No differences yet. Checking again in %s.\n", settle)
		select {
		case <-ctx.Done():
			return 1, ctx.Err()
		case <-time.After(settle):
		}
		c, err = compare()
	}
	if err != nil {
		return 1, err
	}
	printComparison(out, saved, c)
	if !c.Clean() {
		return 2, nil
	}
	return 0, nil
}

func printPlan(out io.Writer, s report.Saved, file string) {
	p := func(format string, a ...any) { _, _ = fmt.Fprintf(out, format+"\n", a...) }
	p("Context %s, cluster %s", s.Context, s.ClusterUID)
	for _, serious := range []bool{true, false} {
		title := "Could stop the restart or lose data"
		if !serious {
			title = "Decide before the shutdown"
		}
		for _, f := range s.Findings {
			if f.Serious != serious {
				continue
			}
			if title != "" {
				p("\n%s", title)
				title = ""
			}
			p("  %s\n    %s\n    -> %s", f.Subject, f.Why, f.Action)
		}
	}
	if len(s.Unread) > 0 {
		p("\nCould not check")
		for _, kind := range slices.Sorted(maps.Keys(s.Unread)) {
			p("  %s: %s", kind, s.Unread[kind])
		}
	}
	title := "\nAlready unhealthy"
	for _, i := range s.Items {
		if !i.Healthy {
			if title != "" {
				p("%s", title)
				title = ""
			}
			p("  %s: %s", i, i.State)
		}
	}
	p("\nTurnaround cannot check backups, etcd, DNS, load balancers, storage servers or GitOps tools.")
	p("Saved to %s. Keep a copy somewhere that stays on during the outage.", file)
}

func printComparison(out io.Writer, old report.Saved, c report.Comparison) {
	p := func(format string, a ...any) { _, _ = fmt.Fprintf(out, format+"\n", a...) }
	p("Compared with %s, saved %s", old.Context, old.SavedAt.Format("2 Jan 2006 15:04 UTC"))
	p("Nodes restarted since then: %d of %d", len(c.Restarted), len(c.Restarted)+len(c.NotRestarted))
	if len(c.Restarted) > 0 && len(c.NotRestarted) > 0 {
		p("  Not restarted: %s", strings.Join(c.NotRestarted, ", "))
	}
	for _, group := range []struct {
		title   string
		changes []report.Change
	}{{"Worse", c.Worse}, {"Changed", c.Changed}, {"Already unhealthy before", c.AlreadyBad}} {
		if len(group.changes) == 0 {
			continue
		}
		p("\n%s", group.title)
		for _, x := range group.changes {
			p("  %s: was %q, now %q", x.Item, x.Was, x.State)
			if x.Note != "" {
				p("    %s", x.Note)
			}
		}
	}
	if len(c.Unknown) > 0 {
		p("\nCould not compare: %s", strings.Join(c.Unknown, ", "))
	}
	p("\nSame as before: %d", c.Same)
	p("This does not check your application data.")
}
