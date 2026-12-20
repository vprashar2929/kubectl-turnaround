package planner

import (
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/vprashar2929/kubectl-turnaround/internal/discover"
	"github.com/vprashar2929/kubectl-turnaround/internal/run"
	adm "k8s.io/api/admissionregistration/v1"
	core "k8s.io/api/core/v1"
	meta "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/types"
)

// Fingerprint specs without retaining environment variables or pod bodies.
func fingerprint(obj any) string {
	b, _ := json.Marshal(obj)
	return fmt.Sprintf("%x", sha256.Sum256(b))
}

// Require the full controller identity at each step. A UID lookup alone
// would let a conflicting name, namespace or kind bypass classification.
type controllerID struct {
	namespace, api, kind, name string
	uid                        types.UID
}

func controller(obj meta.Object) controllerID {
	o := meta.GetControllerOf(obj)
	if o == nil {
		return controllerID{}
	}
	return controllerID{obj.GetNamespace(), o.APIVersion, o.Kind, o.Name, o.UID}
}

// Compare only the named image references. Pod admission adds other fields
// such as generated service account mounts.
func ImagesMatch(pod, template core.PodSpec) bool {
	same := func(a, b core.Container) bool { return a.Name == b.Name && a.Image == b.Image }
	return slices.EqualFunc(pod.Containers, template.Containers, same) &&
		slices.EqualFunc(pod.InitContainers, template.InitContainers, same)
}

func inspectWorkloads(r *run.Report, s discover.State, now time.Time) {
	p := &r.Plan
	wanted := map[string]bool{}
	for _, w := range p.Inventory.Workloads {
		wanted[w.Key()] = true
	}
	unsupported := func(name string) {
		r.Block(name, "unclassified or unsupported workload", "review dependencies and update the explicit inventory")
	}
	for _, x := range s.HPAs {
		r.Block(x.Namespace+"/HPA/"+x.Name, "replicas may be reconciled", "resolve competing autoscaler before planning")
	}
	for _, x := range s.StatefulSets {
		unsupported(x.Namespace + "/StatefulSet/" + x.Name)
	}
	for _, x := range s.Controllers {
		unsupported(x.Namespace + "/ReplicationController/" + x.Name)
	}
	for _, x := range s.CRDs {
		r.Block(x.Name, "custom reconciliation unknown", "verify compatibility outside this limited pilot")
	}
	required := map[string]bool{
		"kube-system/Deployment/coredns":         true,
		"kube-system/DaemonSet/kube-proxy":       true,
		"kube-system/DaemonSet/csi-nfs-node":     true,
		"kube-flannel/DaemonSet/kube-flannel-ds": true,
	}
	requiredMirrors := map[string]string{}
	for name := range p.Inventory.ControlPlanes {
		for _, component := range []string{"etcd", "kube-apiserver", "kube-controller-manager", "kube-scheduler"} {
			requiredMirrors["kube-system/Pod/"+component+"-"+name] = name
		}
	}
	claims := volumes(r, s, now)
	owners := map[controllerID]string{}
	// Include both the intended template and the actual labels after admission.
	scaled := map[string][]labels.Set{}
	expectedPods := map[string]int32{}
	templates := map[string]core.PodSpec{}
	observedPods := map[string]int32{}
	daemons := map[string]map[string]bool{}
	nodes := map[string]types.UID{}
	for _, n := range s.Nodes {
		nodes[n.Name] = n.UID
	}
	for _, d := range s.Deployments {
		k := d.Namespace + "/Deployment/" + d.Name
		system := k == "kube-system/Deployment/coredns"
		if (!system && !wanted[k]) || (system && wanted[k]) || meta.GetControllerOf(&d) != nil || d.Spec.Replicas == nil || d.UID == "" {
			unsupported(k)
			continue
		}
		delete(wanted, k)
		n := *d.Spec.Replicas
		if system && n > 0 {
			delete(required, k)
		}

		if d.DeletionTimestamp != nil || d.Status.ObservedGeneration != d.Generation || d.Status.ReadyReplicas != n || d.Status.UpdatedReplicas != n || d.Status.Replicas != n {
			r.Block(k, "rollout or readiness incomplete", "wait for a stable Deployment")
		}
		owners[controllerID{d.Namespace, "apps/v1", "Deployment", d.Name, d.UID}] = k
		expectedPods[k] = n
		templates[k] = d.Spec.Template.Spec
		inspectVolumes(r, k, d.Namespace, d.Spec.Template.Spec.Volumes, claims)
		p.Baseline = append(p.Baseline, fmt.Sprintf("%s uid=%s replicas=%d spec=%s", k, d.UID, n, fingerprint(d.Spec)))
		if !system && n > 0 {
			scaled[k] = []labels.Set{d.Spec.Template.Labels}
			p.Targets = append(p.Targets, run.Target{Kind: "Deployment", Namespace: d.Namespace, Name: d.Name, UID: string(d.UID), Before: fmt.Sprint(n), After: "0"})
			p.Downtime = append(p.Downtime, k)
			p.Changes = append(p.Changes, fmt.Sprintf("scale %s %d -> 0 (unavailable, bypasses eviction protection)", k, n))
		} else {
			p.Preserved = append(p.Preserved, run.Target{Kind: "Deployment", Namespace: d.Namespace, Name: d.Name, UID: string(d.UID), Before: fmt.Sprint(n)})
		}
	}
	for _, d := range s.DaemonSets {
		k := d.Namespace + "/DaemonSet/" + d.Name
		switch k {
		case "kube-system/DaemonSet/kube-proxy", "kube-system/DaemonSet/csi-nfs-node", "kube-flannel/DaemonSet/kube-flannel-ds":
		default:
			unsupported(k)
			continue
		}
		delete(required, k)
		if d.UID == "" || meta.GetControllerOf(&d) != nil || d.DeletionTimestamp != nil || d.Status.ObservedGeneration != d.Generation || d.Status.UpdatedNumberScheduled != d.Status.NumberReady || d.Status.NumberReady != int32(len(s.Nodes)) || d.Status.DesiredNumberScheduled != d.Status.NumberReady {
			r.Block(k, "system DaemonSet incomplete", "verify readiness on every host")
		}
		owners[controllerID{d.Namespace, "apps/v1", "DaemonSet", d.Name, d.UID}] = k
		daemons[k] = map[string]bool{}
		p.Baseline = append(p.Baseline, k+" uid="+string(d.UID)+" spec="+fingerprint(d.Spec))
	}
	for _, c := range s.CronJobs {
		k := c.Namespace + "/CronJob/" + c.Name
		if !wanted[k] || meta.GetControllerOf(&c) != nil || c.UID == "" || c.DeletionTimestamp != nil {
			unsupported(k)
			continue
		}
		delete(wanted, k)
		owners[controllerID{c.Namespace, "batch/v1", "CronJob", c.Name, c.UID}] = k
		inspectVolumes(r, k, c.Namespace, c.Spec.JobTemplate.Spec.Template.Spec.Volumes, claims)
		paused := c.Spec.Suspend != nil && *c.Spec.Suspend
		if !paused {
			p.Targets = append(p.Targets, run.Target{Kind: "CronJob", Namespace: c.Namespace, Name: c.Name, UID: string(c.UID), Before: "false", After: "true"})
			p.Changes = append(p.Changes, "suspend "+k)
		} else {
			p.Preserved = append(p.Preserved, run.Target{Kind: "CronJob", Namespace: c.Namespace, Name: c.Name, UID: string(c.UID), Before: "true"})
		}
		if len(c.Status.Active) > 0 {
			r.Block(k, "active Jobs", "wait for Jobs and re-plan")
		}
		p.Baseline = append(p.Baseline, fmt.Sprintf("%s uid=%s suspended=%t spec=%s", k, c.UID, paused, fingerprint(c.Spec)))
	}
	for k := range wanted {
		r.Block(k, "configured workload missing", "check namespace and name")
	}
	for _, rs := range s.ReplicaSets {
		o := controller(&rs)
		if o.kind != "Deployment" || owners[o] == "" || rs.UID == "" || rs.DeletionTimestamp != nil {
			unsupported(rs.Namespace + "/ReplicaSet/" + rs.Name)
			continue
		}
		owners[controllerID{rs.Namespace, "apps/v1", "ReplicaSet", rs.Name, rs.UID}] = owners[o]
		p.Baseline = append(p.Baseline, fmt.Sprintf("%s/ReplicaSet/%s uid=%s owner=%s spec=%s", rs.Namespace, rs.Name, rs.UID, o.uid, fingerprint(rs.Spec)))
	}
	for _, j := range s.Jobs {
		o := controller(&j)
		if o.kind != "CronJob" || owners[o] == "" || j.UID == "" || j.Status.CompletionTime == nil || j.Status.Active != 0 || j.DeletionTimestamp != nil {
			unsupported(j.Namespace + "/Job/" + j.Name)
			continue
		}
		owners[controllerID{j.Namespace, "batch/v1", "Job", j.Name, j.UID}] = owners[o]
		p.Baseline = append(p.Baseline, fmt.Sprintf("%s/Job/%s uid=%s owner=%s completed", j.Namespace, j.Name, j.UID, o.uid))
	}

	var remaining []core.Pod
	for _, pod := range s.Pods {
		k := pod.Namespace + "/Pod/" + pod.Name
		o := controller(&pod)
		node := pod.Spec.NodeName
		if pod.UID == "" || nodes[node] == "" || o.uid == "" {
			unsupported(k)
			continue
		}
		completed := o.kind == "Job" && pod.Status.Phase == core.PodSucceeded
		ready := false
		for _, cond := range pod.Status.Conditions {
			if cond.Type == core.PodReady && cond.Status == core.ConditionTrue {
				ready = true
			}
		}
		if pod.DeletionTimestamp != nil || (!completed && (!ready || pod.Status.Phase != core.PodRunning)) {
			r.Block(k, "Pod unready or terminating", "wait for readiness and re-plan")
		}
		hash := PodHash(pod)
		p.Baseline = append(p.Baseline, fmt.Sprintf("%s uid=%s owner=%s/%s uid=%s node=%s ready=%t phase=%s spec=%s", k, pod.UID, o.kind, o.name, o.uid, node, ready, pod.Status.Phase, hash))

		if o.kind == "Node" {
			if requiredMirrors[k] != node || o.api != "v1" || o.name != node || o.uid != nodes[node] ||
				pod.Annotations[core.MirrorPodAnnotationKey] == "" {
				unsupported(k)
				continue
			}
			delete(requiredMirrors, k)
			continue
		}
		parent := owners[o]
		if parent == "" {
			unsupported(k)
			continue
		}
		switch o.kind {
		case "DaemonSet":
			if daemons[parent][node] {
				r.Block(k, "duplicate DaemonSet coverage", "wait for one ready Pod per host")
			}
			daemons[parent][node] = true
			continue
		case "Job":
			if !completed {
				unsupported(k)
				continue
			}
			// A finished Job can still leave a bound Pod. Include its UID
			// in the reviewed eviction list before attempting a full drain.
		case "ReplicaSet":
			observedPods[parent]++
			if !ImagesMatch(pod.Spec, templates[parent]) {
				r.Block(k, "container images differ from Deployment template", "resolve the image mismatch before maintenance")
			}
			if ClaimLayout(pod.Spec) != ClaimLayout(templates[parent]) {
				r.Block(k, "claim mounts differ from Deployment template", "check admission changes and restore approved storage")
			}
		default:
			unsupported(k)
			continue
		}
		inspectVolumes(r, k, pod.Namespace, pod.Spec.Volumes, claims)
		if _, ok := scaled[parent]; ok {
			if p.Writers == nil {
				p.Writers = map[string]string{}
			}
			p.Writers[string(pod.UID)] = hash
			scaled[parent] = append(scaled[parent], pod.Labels)
			continue
		}
		remaining = append(remaining, pod)
		role := "worker"
		if _, ok := p.Inventory.ControlPlanes[node]; ok {
			role = "control-plane"
		}
		p.Targets = append(p.Targets, run.Target{Kind: "Pod", Namespace: pod.Namespace, Name: pod.Name, UID: string(pod.UID), Node: node, PodHash: hash, Before: "bound", After: "absent"})
		p.Changes = append(p.Changes, fmt.Sprintf("evict-%s %s uid=%s node=%s", role, k, pod.UID, node))
	}
	// Object lists come from separate reads. Never infer full coverage from
	// the controller's status when individual Pods disagree.
	for k, n := range expectedPods {
		if observedPods[k] != n {
			r.Block(k, "Pod count disagrees with desired replicas", "wait for a stable rollout and re-plan")
		}
	}
	for k, hosts := range daemons {
		if len(hosts) != len(nodes) {
			r.Block(k, "incomplete DaemonSet coverage", "verify one ready Pod per host")
		}
	}
	for k := range requiredMirrors {
		required[k] = true
	}
	for k := range required {
		r.Block(k, "required system component absent", "check the supported kubeadm lab profile")
	}
	inspectBudgets(r, s, scaled, remaining)
}

func inspectBudgets(r *run.Report, s discover.State, scaled map[string][]labels.Set, remaining []core.Pod) {
	p := &r.Plan
	matched := map[types.UID][]string{}
	for _, b := range s.Budgets {
		key := b.Namespace + "/PDB/" + b.Name
		selector, err := meta.LabelSelectorAsSelector(b.Spec.Selector)
		if err != nil || b.DeletionTimestamp != nil || b.Generation != b.Status.ObservedGeneration {
			r.Block(key, "invalid or stale disruption budget", "wait for current status")
			continue
		}
		p.Baseline = append(p.Baseline, fmt.Sprintf("%s uid=%s spec=%s minimum=%d", key, b.UID, fingerprint(b.Spec), b.Status.DesiredHealthy))
		for k, sets := range scaled {
			if !strings.HasPrefix(k, b.Namespace+"/") {
				continue
			}
			for _, set := range sets {
				if selector.Matches(set) {
					p.Baseline = append(p.Baseline, key+" does not protect direct scaling of "+k)
					break
				}
			}
		}
		for _, pod := range remaining {
			if pod.Namespace != b.Namespace || !selector.Matches(labels.Set(pod.Labels)) {
				continue
			}
			matched[pod.UID] = append(matched[pod.UID], key)
			if b.Status.DesiredHealthy > 0 || b.Status.DisruptionsAllowed < 1 {
				r.Block(key, "final eviction would be blocked for "+pod.Name, "review service availability with its owner before the outage")
			}
		}
	}
	for _, pod := range remaining {
		if names := matched[pod.UID]; len(names) > 1 {
			slices.Sort(names)
			r.Block(pod.Namespace+"/Pod/"+pod.Name, "multiple disruption budgets match the same eviction: "+strings.Join(names, ", "), "review overlapping selectors with the workload owner")
		}
	}
}

func inspectHooks(r *run.Report, s discover.State) {
	check := func(name string, f *adm.FailurePolicyType, c adm.WebhookClientConfig, rules []adm.RuleWithOperations) {
		if f != nil && *f == adm.Ignore {
			return
		}
		target := "unverified external backend"
		if c.Service != nil {
			target = c.Service.Namespace + "/" + c.Service.Name
		}
		for _, rule := range rules {
			for _, op := range rule.Operations {
				if op != adm.OperationAll && op != adm.Create && op != adm.Update && op != adm.Delete {
					continue
				}
				for _, res := range rule.Resources {
					switch strings.Split(res, "/")[0] {
					case "*", "pods", "nodes", "deployments", "cronjobs", "replicasets", "leases", "jobs", "daemonsets", "persistentvolumeclaims", "persistentvolumes":
						r.Block("webhook/"+name, fmt.Sprintf("cannot prove %s %s works while %s is unavailable", op, res, target), "verify recovery dependencies before attempting maintenance")
						return
					}
				}
			}
		}
	}
	for _, v := range s.Mutating {
		r.Plan.Baseline = append(r.Plan.Baseline, "mutating/"+v.Name+" "+fingerprint(v.Webhooks))
		for _, h := range v.Webhooks {
			check(h.Name, h.FailurePolicy, h.ClientConfig, h.Rules)
		}
	}
	for _, v := range s.Validating {
		r.Plan.Baseline = append(r.Plan.Baseline, "validating/"+v.Name+" "+fingerprint(v.Webhooks))
		for _, h := range v.Webhooks {
			check(h.Name, h.FailurePolicy, h.ClientConfig, h.Rules)
		}
	}
}
