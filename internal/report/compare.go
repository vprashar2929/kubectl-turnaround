package report

import (
	"errors"
	"slices"
	"strings"
	"time"

	"github.com/vprashar2929/kubectl-turnaround/internal/cluster"
	core "k8s.io/api/core/v1"
)

const format = 1

// Saved is the record that plan writes and verify reads. It holds names and
// states only, never Pod specs, Secrets or credentials.
type Saved struct {
	Format     int               `json:"format"`
	SavedAt    time.Time         `json:"savedAt"`
	Context    string            `json:"context"`
	ClusterUID string            `json:"clusterUID"`
	Findings   []Finding         `json:"findings"`
	Unread     map[string]string `json:"unread,omitempty"`
	Items      []Item            `json:"items"`
}

func Save(s *cluster.State) Saved {
	return Saved{format, s.Now.UTC(), s.Context, s.UID, Findings(s), s.Unread, Items(s)}
}

type Change struct {
	Item
	Was string
}

type Comparison struct {
	Worse, Changed, AlreadyBad []Change
	Unknown                    []string // kinds that could not be compared
	Same                       int
	Restarted, NotRestarted    []string
}

func (c Comparison) Clean() bool { return len(c.Worse)+len(c.Changed)+len(c.Unknown) == 0 }

func Compare(old Saved, s *cluster.State) (Comparison, error) {
	var c Comparison
	if old.Format != format {
		return c, errors.New("this file was not saved by a compatible version of plan")
	}
	if old.ClusterUID == "" || old.ClusterUID != s.UID {
		return c, errors.New("this is a different cluster from the one in the file")
	}
	unknown := func(kind string) bool { return old.Unread[kind] != "" || s.Unread[kind] != "" }
	for _, kind := range []string{"Node", "Lease", "Pod", "Deployment", "ReplicaSet", "StatefulSet", "DaemonSet", "CronJob", "PersistentVolumeClaim", "HorizontalPodAutoscaler", "Service", "MutatingWebhook", "ValidatingWebhook"} {
		if unknown(kind) {
			c.Unknown = append(c.Unknown, kind)
		}
	}
	dropStale(old, s)
	items, current := Items(s), map[string]Item{}
	for _, i := range items {
		current[i.String()] = i
	}
	known := map[string]bool{}
	for _, was := range old.Items {
		known[was.String()] = true
		now, found := current[was.String()]
		if unknown(source(was.Kind)) {
			continue
		}
		if !found {
			now = Item{Kind: was.Kind, Namespace: was.Namespace, Name: was.Name, State: "missing"}
			if source(was.Kind) == "Pod" { // it may still be listed as Failed
				now.State = "not running"
			}
		} else if was.Scope != now.Scope {
			now.State += ", with different rules or selectors"
		}
		change := Change{now, was.State}
		if was.Kind == "Node" && found {
			if was.BootID != now.BootID {
				c.Restarted = append(c.Restarted, was.Name)
			} else {
				c.NotRestarted = append(c.NotRestarted, was.Name)
			}
			if strings.HasSuffix(now.State, cordoned) && !strings.HasSuffix(was.State, cordoned) {
				change.Note = strings.TrimSpace(now.Note + " To let Pods run here again: kubectl uncordon " + was.Name)
			}
		}
		switch {
		case was.Healthy && !now.Healthy:
			c.Worse = append(c.Worse, change)
		case was.State != now.State:
			c.Changed = append(c.Changed, change)
		case !now.Healthy:
			c.AlreadyBad = append(c.AlreadyBad, change)
		default:
			c.Same++
		}
	}
	for _, now := range items {
		if !known[now.String()] && !unknown(source(now.Kind)) {
			c.Changed = append(c.Changed, Change{now, "absent"})
		}
	}
	return c, nil
}

// dropStale clears the readiness of Pods that the API has not updated yet. No
// container survives a reboot, so on a node that rebooted since the file was
// saved, one that started before that time is no longer running.
func dropStale(old Saved, s *cluster.State) {
	rebooted := map[string]bool{}
	for _, n := range s.Nodes {
		rebooted[n.Name] = slices.ContainsFunc(old.Items, func(i Item) bool {
			return i.Kind == "Node" && i.Name == n.Name && i.BootID != n.Status.NodeInfo.BootID
		})
	}
	for i, p := range s.Pods {
		if rebooted[p.Spec.NodeName] && slices.ContainsFunc(p.Status.ContainerStatuses, func(c core.ContainerStatus) bool {
			return c.State.Running != nil && c.State.Running.StartedAt.Time.Before(old.SavedAt)
		}) {
			s.Pods[i].Status.Conditions = nil
		}
	}
}

// source names the list an item came from. Custom owners are found through Pods.
func source(kind string) string {
	if slices.Contains([]string{"Node", "Deployment", "ReplicaSet", "StatefulSet", "DaemonSet", "CronJob", "PersistentVolumeClaim", "MutatingWebhook", "ValidatingWebhook"}, kind) {
		return kind
	}
	return "Pod"
}
