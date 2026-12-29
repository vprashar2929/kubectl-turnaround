package report

import (
	"fmt"
	"net/url"
	"slices"
	"strings"
	"time"

	"github.com/vprashar2929/kubectl-turnaround/internal/cluster"
	admission "k8s.io/api/admissionregistration/v1"
	apps "k8s.io/api/apps/v1"
	meta "k8s.io/apimachinery/pkg/apis/meta/v1"
)

// Finding is something the operator should act on before the shutdown.
type Finding struct {
	Serious bool   `json:"serious"` // can stop the restart or lose data
	Subject string `json:"subject"`
	Why     string `json:"why"`
	Action  string `json:"action"`
}

const certWarning = 30 * 24 * time.Hour

func Findings(s *cluster.State) (found []Finding) {
	add := func(serious bool, subject, why, action string) {
		found = append(found, Finding{serious, subject, why, action})
	}
	for _, h := range hooks(s) {
		if !h.failClosed {
			continue
		}
		caveat := ""
		if h.conditions {
			caveat = " Its matchConditions may exclude some of these. Turnaround does not evaluate them."
		}
		subject := h.kind + " " + h.name
		if h.client.Service == nil {
			if h.matches("", "pods", admission.Create) {
				add(false, subject, "New Pods need approval from "+host(h.client.URL)+"."+caveat, "Make sure it is reachable before you restart the cluster.")
			}
			continue
		}
		pods, _ := h.backend(s)
		if blocks := h.blocks(s, pods); len(blocks) > 0 {
			add(true, subject, "While "+h.service()+" is down, it blocks "+strings.Join(blocks, " and ")+". A drain or node shutdown can remove that service's Pods, and then the cluster may not recover by itself."+caveat,
				"Exclude kube-system and the webhook's own namespace, or plan to set its failurePolicy to Ignore during recovery and back to Fail afterwards.")
		} else if h.matches("", "pods", admission.Create) {
			add(false, subject, "Some new Pods cannot be created until "+h.service()+" is running."+caveat, "Start "+h.service()+" before the applications that depend on it.")
		}
	}

	var deletes, budgets, alone, jobs, schedules []string
	for _, x := range s.StatefulSets {
		if p := x.Spec.PersistentVolumeClaimRetentionPolicy; p != nil && p.WhenScaled == apps.DeletePersistentVolumeClaimRetentionPolicyType {
			deletes = append(deletes, x.Namespace+"/"+x.Name)
		}
	}
	for _, x := range s.Budgets {
		if x.Status.DesiredHealthy > 0 && x.Status.ExpectedPods > 0 {
			budgets = append(budgets, x.Namespace+"/"+x.Name)
		}
	}
	for _, x := range s.Pods {
		if meta.GetControllerOf(&x) == nil && !finished(x) {
			alone = append(alone, x.Namespace+"/"+x.Name)
		}
	}
	for _, x := range s.Jobs {
		if x.Status.Active > 0 {
			jobs = append(jobs, x.Namespace+"/"+x.Name)
		}
	}
	for _, x := range s.CronJobs {
		if x.Spec.Suspend == nil || !*x.Spec.Suspend {
			schedules = append(schedules, x.Namespace+"/"+x.Name)
		}
	}
	group := func(serious bool, kind string, names []string, why, action string) {
		if len(names) > 0 {
			slices.Sort(names)
			add(serious, kind+" "+strings.Join(names, ", "), why, action)
		}
	}
	group(true, "StatefulSet", deletes, "Scaling down deletes the volume claims, and can delete the data with them.", "Do not scale these to zero unless you first set whenScaled to Retain.")
	group(false, "PodDisruptionBudget", budgets, "These keep some Pods running, so draining every node will hang on the last ones.", "Stop these applications yourself before the final drain, then start them again afterwards.")
	group(false, "Pod", alone, "Nothing recreates these Pods if a drain deletes them.", "Save their manifests.")
	group(false, "Job", jobs, "A shutdown interrupts these running Jobs.", "Let them finish, or check that they are safe to run again.")
	group(false, "CronJob", schedules, "A missed run can start as soon as the cluster is back, before you have checked your data.", "Suspend any that must wait. verify lists the ones you forget to resume.")
	if left := s.CertExpiry.Sub(s.Now); !s.CertExpiry.IsZero() && left < certWarning {
		add(false, "API server certificate", fmt.Sprintf("It expires on %s.", s.CertExpiry.UTC().Format("2 Jan 2006 15:04 UTC")), "Renew it before the shutdown. Other cluster certificates may expire at the same time.")
	}
	slices.SortStableFunc(found, func(a, b Finding) int {
		if a.Serious == b.Serious {
			return 0
		}
		if a.Serious {
			return -1
		}
		return 1
	})
	return found
}

// host hides the rest of the URL, which can carry a token.
func host(raw *string) string {
	if raw != nil {
		if u, err := url.Parse(*raw); err == nil && u.Host != "" {
			return u.Host
		}
	}
	return "an external address"
}
