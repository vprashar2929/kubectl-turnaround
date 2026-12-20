package run

import (
	"cmp"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/vprashar2929/kubectl-turnaround/internal/inventory"
)

type Backup struct {
	Claim, VolumeUID, Reference string
	Finished                    time.Time
}

type Evidence struct {
	ClusterUID                                             string
	ConsoleChecked, FixedMembership, NoExternalReconcilers bool
	Backups                                                []Backup
}

type Node struct {
	Name, UID, MachineID, BootID, Address, SSHKey, MemberID string
	ControlPlane, Cordoned                                  bool
}

// Target contains the original value and identity reviewed by the operator.
// The only mutable fields are replicas, suspend and unschedulable.
type Target struct {
	Kind, Namespace, Name, UID string
	Before, After              string
	Node                       string // placement for an eviction
	PodHash                    string `json:",omitempty"`
}

func (t Target) Key() string {
	if t.Namespace == "" {
		return t.Kind + "/" + t.Name
	}
	return t.Namespace + "/" + t.Kind + "/" + t.Name
}

type Plan struct {
	BudgetHash                 string            `json:",omitempty"`
	Fixed                      string            `json:",omitempty"`
	Writers                    map[string]string `json:",omitempty"`
	Targets                    []Target          `json:",omitempty"`
	Preserved                  []Target          `json:",omitempty"` // verify only, never patched
	Inventory                  inventory.Inventory
	ClusterUID, CAHash, EtcdID string
	RestartBy                  time.Time
	Evidence                   Evidence
	Nodes                      []Node
	// Stable summaries only. Never store pod bodies, secrets or kubeconfigs.
	Baseline, Changes, Downtime, Shutdown, Recovery, Manual []string
}

type Issue struct{ Resource, Reason, Remedy string }
type Report struct {
	Plan     Plan
	Context  string   `json:",omitempty"`
	Impact   []string `json:",omitempty"`
	Blockers []Issue
	Digest   string
	// The current leader is evidence for the operator, not a fixed target.
	EtcdLeader string `json:",omitempty"`
}

func (r *Report) Block(resource, reason, remedy string) {
	r.Blockers = append(r.Blockers, Issue{resource, reason, remedy})
}

func (r *Report) Finish() {
	p := &r.Plan
	slices.SortFunc(p.Inventory.Workloads, func(a, b inventory.Workload) int { return cmp.Compare(a.Key(), b.Key()) })
	slices.SortFunc(p.Evidence.Backups, func(a, b Backup) int { return cmp.Compare(a.Claim, b.Claim) })
	slices.SortFunc(p.Nodes, func(a, b Node) int { return cmp.Compare(a.Name, b.Name) })
	slices.SortFunc(p.Preserved, func(a, b Target) int { return cmp.Compare(a.Key(), b.Key()) })
	for _, set := range [][]string{p.Baseline, p.Downtime} {
		slices.Sort(set)
	}
	// Order peers within a phase by name without reordering the phases.
	rank := func(v string) int {
		op, _, _ := strings.Cut(v, " ")
		return slices.Index([]string{"suspend", "scale", "cordon", "evict-worker", "evict-control-plane"}, op)
	}
	slices.SortFunc(p.Targets, func(a, b Target) int {
		order := func(t Target) int {
			if t.Kind == "Pod" {
				if _, ok := p.Inventory.ControlPlanes[t.Node]; ok {
					return 4
				}
				return 3
			}
			return slices.Index([]string{"CronJob", "Deployment", "Node"}, t.Kind)
		}
		return cmp.Or(cmp.Compare(order(a), order(b)), cmp.Compare(a.Key(), b.Key()))
	})
	slices.SortFunc(p.Changes, func(a, b string) int { return cmp.Or(cmp.Compare(rank(a), rank(b)), cmp.Compare(a, b)) })
	slices.SortFunc(r.Blockers, func(a, b Issue) int { return cmp.Compare(a.Resource+a.Reason+a.Remedy, b.Resource+b.Reason+b.Remedy) })
	r.Digest = ""
	if len(r.Blockers) == 0 {
		data, err := json.Marshal(p)
		if err == nil {
			r.Digest = fmt.Sprintf("sha256:%x", sha256.Sum256(data))
		}
	}
}

const Marker = "maintenance.kubernetes.local/run"

type Snapshot struct {
	Source, Path, SHA256 string
	Revision             int64
	At                   time.Time
}

type Operation struct {
	Target
	State        string
	ApplyVersion string `json:",omitempty"` // precondition of the last forward request
	Attempts     int
	Updated      time.Time
}

type Decision struct {
	Actor, Action string
	At            time.Time
}

type Execution struct {
	Boots        map[string]string `json:",omitempty"` // verified post-outage boot IDs
	Verification *Verification     `json:",omitempty"`
	Snapshot     *Snapshot
	Decisions    []Decision
	Operations   []Operation
	LastError    string
	Updated      time.Time
}

type Verification struct {
	Passed      bool
	At          time.Time
	Differences []string
}

func (r Record) Verified() bool {
	return r.Phase == "Completed" || r.Phase == "PartialRecovery"
}

type Record struct {
	ID, Actor, Phase, Checkpoint, Pending, Next string
	Observed                                    time.Time
	Confirmations                               []string
	Execution                                   *Execution `json:",omitempty"`
	Report                                      Report
}
