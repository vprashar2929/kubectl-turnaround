package planner

import (
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/vprashar2929/kubectl-turnaround/internal/discover"
	"github.com/vprashar2929/kubectl-turnaround/internal/run"
	core "k8s.io/api/core/v1"
	meta "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
)

// Compare the parts of the approved configuration that must remain fixed
// while owned fields, controller status and ordinary Pod counts change.
func Fixed(s discover.State, targets []run.Target) string {
	mutable := map[types.UID]bool{}
	for _, t := range targets {
		mutable[types.UID(t.UID)] = true
	}
	var parts []string
	add := func(m meta.Object, spec any) {
		parts = append(parts, fmt.Sprintf("%s/%s %s %v %v %s", m.GetNamespace(), m.GetName(), m.GetUID(), m.GetDeletionTimestamp(), fingerprint(m.GetOwnerReferences()), fingerprint(spec)))
	}
	for _, d := range s.Deployments {
		if mutable[d.UID] {
			d.Spec.Replicas = nil
		}
		add(&d, d.Spec)
	}
	for _, c := range s.CronJobs {
		if mutable[c.UID] {
			c.Spec.Suspend = nil
		}
		add(&c, c.Spec)
	}
	for _, d := range s.DaemonSets {
		add(&d, d.Spec)
	}
	for _, rs := range s.ReplicaSets {
		rs.Spec.Replicas = nil
		add(&rs, rs.Spec)
	}
	for _, v := range s.PVs {
		add(&v, []any{v.Spec, v.Status.Phase})
	}
	for _, v := range s.PVCs {
		add(&v, []any{v.Spec, v.Status.Phase})
	}
	for _, n := range s.Nodes {
		if !mutable[n.UID] {
			add(&n, n.Spec.Unschedulable)
		}
	}
	for _, pod := range s.Pods {
		o := meta.GetControllerOf(&pod)
		if o == nil {
			continue
		}
		switch o.Kind {
		case "Node":
			add(&pod, []any{pod.Spec, pod.Annotations[core.MirrorPodAnnotationKey]})
		case "DaemonSet":
			// The approved controller owns one Pod per node. A replacement
			// gets a new UID, name and generated service-account volume name.
			spec := daemonPodSpec(pod)
			parts = append(parts, fingerprint([]any{pod.Namespace, pod.OwnerReferences, pod.Labels, pod.DeletionTimestamp, spec}))
		}
	}
	for _, v := range s.Validating {
		add(&v, v.Webhooks)
	}
	for _, v := range s.Mutating {
		add(&v, v.Webhooks)
	}
	slices.Sort(parts)
	return fingerprint(parts)
}

// CheckHosts always requires the original membership. Only the listed
// stopped workers may lack a fresh Lease and SSH inspection.
func CheckHosts(p run.Plan, s discover.State, now time.Time, restoring bool, offline ...string) error {
	var problems []error
	for _, issue := range s.Issues {
		problems = append(problems, fmt.Errorf("%s: %s", issue.Resource, issue.Reason))
	}
	if string(s.Namespace.UID) != p.ClusterUID || s.CAHash != p.CAHash {
		return errors.Join(append(problems, errors.New("cluster identity unknown or changed"))...)
	}
	r := run.Report{Plan: run.Plan{Inventory: p.Inventory, RestartBy: p.RestartBy}}
	if restoring {
		r.Plan.RestartBy = now
	}
	inspectNodes(&r, s, now, false, offline...)
	for _, b := range r.Blockers {
		problems = append(problems, fmt.Errorf("%s: %s", b.Resource, b.Reason))
	}
	if r.Plan.EtcdID != p.EtcdID || len(p.Nodes) != len(r.Plan.Nodes) {
		problems = append(problems, errors.New("cluster membership changed or unknown"))
	}
	for _, n := range r.Plan.Nodes {
		idx := slices.IndexFunc(p.Nodes, func(old run.Node) bool { return n.Name == old.Name })
		if idx < 0 {
			return fmt.Errorf("unplanned node %s", n.Name)
		}
		expected := p.Nodes[idx]
		n.Cordoned = expected.Cordoned
		if !expected.ControlPlane && slices.Contains(offline, n.Name) {
			n.SSHKey = expected.SSHKey
			if restoring {
				// A worker may already have restarted. Verify its new boot
				// with SSH and a fresh Lease in the worker stage.
				n.BootID = expected.BootID
			}
		}
		if n != expected {
			problems = append(problems, fmt.Errorf("host %s identity or boot differs", n.Name))
		}
	}
	return errors.Join(problems...)
}

func PodHash(pod core.Pod) string {
	return fingerprint([]any{pod.Spec, pod.Labels, pod.OwnerReferences})
}

func daemonPodSpec(pod core.Pod) *core.PodSpec {
	spec := pod.Spec.DeepCopy()
	for i, v := range spec.Volumes {
		if v.Projected == nil || !strings.HasPrefix(v.Name, "kube-api-access-") {
			continue
		}
		const canonical = "kube-api-access"
		spec.Volumes[i].Name = canonical
		for _, group := range [][]core.Container{spec.InitContainers, spec.Containers} {
			for _, c := range group {
				for j, m := range c.VolumeMounts {
					if m.Name == v.Name {
						c.VolumeMounts[j].Name = canonical
					}
				}
			}
		}
	}
	return spec
}

// Direct scale-down bypasses eviction protection. Recheck the reviewed
// budget rules before doing so, ignoring changing status counters.
func BudgetHash(s discover.State) string {
	var parts []string
	for _, b := range s.Budgets {
		parts = append(parts, fingerprint([]any{b.Namespace, b.Name, b.UID, b.Spec, b.DeletionTimestamp}))
	}
	slices.Sort(parts)
	return fingerprint(parts)
}
