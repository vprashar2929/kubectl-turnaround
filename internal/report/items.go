// Package report turns cluster state into warnings, a saved record and a comparison.
package report

import (
	"cmp"
	"fmt"
	"slices"
	"strings"
	"time"
	"unicode"

	"github.com/vprashar2929/kubectl-turnaround/internal/cluster"
	apps "k8s.io/api/apps/v1"
	core "k8s.io/api/core/v1"
	meta "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
)

// Item is one thing that should look the same after the outage.
type Item struct {
	Kind      string `json:"kind"`
	Namespace string `json:"namespace,omitempty"`
	Name      string `json:"name"`
	State     string `json:"state"`
	Healthy   bool   `json:"healthy"`
	BootID    string `json:"bootID,omitempty"` // nodes only, changes on every restart
	Scope     string `json:"scope,omitempty"`  // webhooks only, a hash of what they cover
	Note      string `json:"-"`
}

func (i Item) String() string {
	return i.Kind + " " + strings.TrimPrefix(i.Namespace+"/"+i.Name, "/")
}

const cordoned = ", cordoned"

func Items(s *cluster.State) []Item {
	items := slices.Concat(nodes(s), workloads(s), loosePods(s), hookItems(s))
	for _, c := range s.CronJobs {
		state := "active"
		if c.Spec.Suspend != nil && *c.Spec.Suspend {
			state = "suspended"
		}
		items = append(items, Item{Kind: "CronJob", Namespace: c.Namespace, Name: c.Name, State: state, Healthy: true})
	}
	for _, c := range s.Claims {
		i := Item{Kind: "PersistentVolumeClaim", Namespace: c.Namespace, Name: c.Name, State: string(c.Status.Phase)}
		if c.Status.Phase == core.ClaimBound {
			i.State, i.Healthy = "Bound to "+c.Spec.VolumeName, true
		}
		if c.DeletionTimestamp != nil { // it stays Bound until its last Pod stops
			i.State, i.Healthy = "being deleted", false
		}
		items = append(items, i)
	}
	// Webhooks and nodes come first because they explain problems further down.
	rank := func(i Item) int {
		return slices.Index([]string{"Node", "ValidatingWebhook", "MutatingWebhook"}, i.Kind)
	}
	slices.SortFunc(items, func(a, b Item) int {
		return cmp.Or(cmp.Compare(rank(b), rank(a)), cmp.Compare(a.String(), b.String()))
	})
	return items
}

func nodes(s *cluster.State) (items []Item) {
	expires := map[string]time.Time{}
	for _, l := range s.Leases {
		if l.Spec.RenewTime != nil && l.Spec.LeaseDurationSeconds != nil {
			expires[l.Name] = l.Spec.RenewTime.Add(time.Duration(*l.Spec.LeaseDurationSeconds) * time.Second)
		}
	}
	for _, n := range s.Nodes {
		i := Item{Kind: "Node", Name: n.Name, State: "NotReady", BootID: n.Status.NodeInfo.BootID}
		for _, c := range n.Status.Conditions {
			if c.Type == core.NodeReady && c.Status == core.ConditionTrue {
				i.State, i.Healthy = "Ready", true
			}
		}
		// Right after a cold start the API still repeats what it knew before
		// the outage, so Ready only counts while the node's Lease is valid.
		if i.Healthy && s.Unread["Lease"] == "" && s.Now.After(expires[n.Name]) {
			i.State, i.Healthy = "no recent heartbeat", false
			i.Note = "Kubernetes still lists this node as Ready, but that may be left over from before the outage."
		}
		if n.Spec.Unschedulable {
			i.State += cordoned
		}
		items = append(items, i)
	}
	return items
}

func workloads(s *cluster.State) (items []Item) {
	autoscaled := map[string]bool{}
	for _, h := range s.Autoscalers {
		autoscaled[h.Namespace+"/"+h.Spec.ScaleTargetRef.Kind+"/"+h.Spec.ScaleTargetRef.Name] = true
	}
	running := readyPods(s)
	add := func(kind string, m meta.ObjectMeta, replicas *int32, ready int32, note string) {
		known := s.Unread["Pod"] == "" && (kind != "Deployment" || s.Unread["ReplicaSet"] == "")
		if n := running[m.UID]; known && n < ready {
			note = cmp.Or(note, fmt.Sprintf("Kubernetes still reports %d ready, but that may be left over from before the outage.", ready))
			ready = n
		}
		want := int32(1)
		if replicas != nil {
			want = *replicas
		}
		i := Item{Kind: kind, Namespace: m.Namespace, Name: m.Name, State: fmt.Sprintf("%d/%d ready", ready, want), Healthy: ready >= want, Note: note}
		if i.Healthy && want > 0 && autoscaled[m.Namespace+"/"+kind+"/"+m.Name] {
			i.State = "ready, autoscaled" // the count is expected to move
		}
		items = append(items, i)
	}
	for _, d := range s.Deployments {
		note := ""
		for _, c := range d.Status.Conditions {
			if c.Type == apps.DeploymentReplicaFailure && c.Status == core.ConditionTrue {
				note = "Kubernetes reports: " + printable(c.Message)
			}
		}
		add("Deployment", d.ObjectMeta, d.Spec.Replicas, d.Status.ReadyReplicas, note)
	}
	for _, r := range s.ReplicaSets {
		// Deployments cover their own. Others belong to tools such as Argo Rollouts.
		owner := meta.GetControllerOf(&r)
		if (owner == nil || owner.Kind != "Deployment") && (r.Spec.Replicas == nil || *r.Spec.Replicas > 0) {
			add("ReplicaSet", r.ObjectMeta, r.Spec.Replicas, r.Status.ReadyReplicas, "")
		}
	}
	for _, d := range s.StatefulSets {
		add("StatefulSet", d.ObjectMeta, d.Spec.Replicas, d.Status.ReadyReplicas, "")
	}
	for _, d := range s.DaemonSets {
		add("DaemonSet", d.ObjectMeta, &d.Status.DesiredNumberScheduled, d.Status.NumberReady, "")
	}
	return items
}

// readyPods counts the Ready Pods behind each controller. After a cold start,
// or when the controller manager stalls, a workload's own status can be old.
func readyPods(s *cluster.State) map[types.UID]int32 {
	n := map[types.UID]int32{}
	for _, p := range s.Pods {
		if o := meta.GetControllerOf(&p); o != nil && podReady(p) {
			n[o.UID]++
		}
	}
	for _, r := range s.ReplicaSets {
		if o := meta.GetControllerOf(&r); o != nil {
			n[o.UID] += n[r.UID]
		}
	}
	return n
}

// loosePods covers Pods that no built-in workload reports on: static
// control-plane Pods, standalone Pods and Pods run directly by an operator.
// It skips Pods that are meant to finish, such as builds and workflow steps.
func loosePods(s *cluster.State) (items []Item) {
	type count struct{ ready, total int }
	counts := map[Item]count{}
	for _, p := range s.Pods {
		if finished(p) || p.Spec.RestartPolicy == core.RestartPolicyNever || p.Spec.RestartPolicy == core.RestartPolicyOnFailure {
			continue
		}
		key := Item{Kind: "Pod", Namespace: p.Namespace, Name: p.Name}
		if o := meta.GetControllerOf(&p); o != nil {
			switch o.APIVersion + "/" + o.Kind {
			case "apps/v1/ReplicaSet", "apps/v1/StatefulSet", "apps/v1/DaemonSet", "batch/v1/Job":
				continue
			case "v1/Node": // static Pod
			default:
				key.Kind, key.Name = o.Kind, o.Name
			}
		}
		c := counts[key]
		c.total++
		if podReady(p) {
			c.ready++
		}
		counts[key] = c
	}
	for i, c := range counts {
		i.State, i.Healthy = fmt.Sprintf("%d/%d ready", c.ready, c.total), c.ready == c.total
		items = append(items, i)
	}
	return items
}

func finished(p core.Pod) bool {
	return p.Status.Phase == core.PodSucceeded || p.Status.Phase == core.PodFailed
}

func podReady(p core.Pod) bool {
	return p.DeletionTimestamp == nil && !finished(p) && slices.ContainsFunc(p.Status.Conditions, func(c core.PodCondition) bool {
		return c.Type == core.PodReady && c.Status == core.ConditionTrue
	})
}

// printable keeps text from the cluster on one line and free of terminal codes.
func printable(s string) string {
	return strings.Map(func(r rune) rune {
		if unicode.IsControl(r) {
			return ' '
		}
		return r
	}, s)
}
