// Package planner is pure. No preflight path can modify the cluster or hosts.
package planner

import (
	"fmt"
	"maps"
	"slices"
	"strings"
	"time"

	"github.com/vprashar2929/kubectl-turnaround/internal/discover"
	"github.com/vprashar2929/kubectl-turnaround/internal/inventory"
	"github.com/vprashar2929/kubectl-turnaround/internal/run"
	core "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/types"
)

func Build(i inventory.Inventory, s discover.State, e run.Evidence, now, restart time.Time) run.Report {
	r := run.Report{Context: s.Context, Blockers: slices.Clone(s.Issues)}
	p := &r.Plan
	*p = run.Plan{Inventory: i, ClusterUID: string(s.Namespace.UID), CAHash: s.CAHash, Evidence: e, RestartBy: restart.UTC()}
	// Bind the reviewed endpoint even when the inventory has no constraint.
	if s.APIEndpoint != "" {
		p.Inventory.Kubernetes.APIEndpoint = s.APIEndpoint
	}
	p.Inventory.Workloads = slices.Clone(i.Workloads)
	p.Evidence.Backups = slices.Clone(e.Backups)
	if p.ClusterUID == "" && len(s.Issues) > 0 {
		// Resolve the target first. SSH and backup checks have not run.
		r.Impact = inspection(p, s)
		r.Finish()
		return r
	}
	if restart.IsZero() {
		r.Block("restart", "restart window unknown", "supply --restart-by with the latest expected restart in RFC3339")
	} else if !restart.After(now) {
		r.Block("restart", "planned restart is past", "set a future --restart-by")
	}
	if e.ClusterUID == "" {
		r.Block("evidence", "operator checks and volume backups unverified", "supply --evidence for this cluster")
	} else if p.ClusterUID == "" || p.CAHash == "" || e.ClusterUID != p.ClusterUID {
		r.Block("cluster", "cannot bind evidence to kube-system UID", "verify context and supply matching --evidence")
	}
	if e.ClusterUID != "" && (!e.ConsoleChecked || !e.FixedMembership || !e.NoExternalReconcilers) {
		r.Block("operators", "console, fixed membership or external reconciliation unknown", "confirm independent access, disable replacement and isolate external reconcilers")
	}
	if len(i.ControlPlanes) == 0 || len(s.Hosts) == 0 {
		if len(i.ControlPlanes) == 0 {
			r.Block("inventory", "host mappings, workload scope and execution permissions unverified", "supply -f with trusted hosts and explicit workload actions")
		}
		if len(s.Issues) == 0 {
			r.Block("SSH", "host identities and etcd health unverified", "verify SSH inspection access to the inventory hosts")
		}
		r.Impact = inspection(p, s)
		r.Finish()
		return r
	}
	if i.HealthCheck != "" {
		switch {
		case s.HealthStatus == 0:
			r.Block("health check", "unknown: no trusted HTTPS response", "verify the URL, network path and certificate trust on the management host")
		case s.HealthStatus/100 != 2:
			r.Block("health check", fmt.Sprintf("HTTP %d", s.HealthStatus), "restore application health and confirm a direct HTTPS 2xx response")
		default:
			p.Baseline = append(p.Baseline, "health check passed: HTTPS 2xx")
		}
	}
	checkMarker := func(key string, annotations map[string]string) {
		if _, found := annotations[run.Marker]; found {
			r.Block(key, "existing maintenance ownership", "inspect the original run before starting another")
		}
	}
	for _, n := range s.Nodes {
		checkMarker(n.Name, n.Annotations)
	}
	for _, d := range s.Deployments {
		checkMarker(d.Namespace+"/Deployment/"+d.Name, d.Annotations)
	}
	for _, c := range s.CronJobs {
		checkMarker(c.Namespace+"/CronJob/"+c.Name, c.Annotations)
	}
	inspectNodes(&r, s, now, true)
	inspectWorkloads(&r, s, now)
	inspectHooks(&r, s)
	p.Fixed = Fixed(s, p.Targets)
	p.BudgetHash = BudgetHash(s)
	workers := slices.Sorted(maps.Keys(i.Workers))
	cps := slices.Sorted(maps.Keys(i.ControlPlanes))
	p.Shutdown = []string{"Confirm worker shutdown: " + strings.Join(workers, ", "), "Recheck API and etcd, then power off in order: " + strings.Join(cps, ", "), "Require independent confirmation of all five VMs off"}
	p.Recovery = []string{"Manually start all control planes: " + strings.Join(cps, ", "), "Verify all original members and API before starting workers: " + strings.Join(workers, ", "), "Reverse owned cordons, verify DNS and storage, restore original replicas, check health", "Resolve missed schedules and traffic, then verify the saved baseline"}
	p.Manual = []string{"Review plan and approve downtime per listed Deployment", "Isolate inbound traffic, writers and reconcilers", "Confirm every power state in the console and power on manually", "Verify application data before reopening traffic and schedules"}
	r.Finish()
	return r
}

func observedNode(n *core.Node) run.Node {
	_, cp := n.Labels["node-role.kubernetes.io/control-plane"]
	return run.Node{Name: n.Name, UID: string(n.UID), ControlPlane: cp, Cordoned: n.Spec.Unschedulable}
}

// Keep API observations separate from approved workload actions and SSH targets.
func inspection(p *run.Plan, s discover.State) []string {
	for i := range s.Nodes {
		p.Nodes = append(p.Nodes, observedNode(&s.Nodes[i]))
	}
	desired := func(replicas *int32) string {
		if replicas == nil {
			return "unknown"
		}
		return fmt.Sprint(*replicas)
	}
	var impact []string
	for _, d := range s.Deployments {
		impact = append(impact, fmt.Sprintf("%s/Deployment/%s ready=%d/%s", d.Namespace, d.Name, d.Status.ReadyReplicas, desired(d.Spec.Replicas)))
	}
	for _, d := range s.DaemonSets {
		impact = append(impact, fmt.Sprintf("%s/DaemonSet/%s ready=%d/%d", d.Namespace, d.Name, d.Status.NumberReady, d.Status.DesiredNumberScheduled))
	}
	for _, d := range s.StatefulSets {
		impact = append(impact, fmt.Sprintf("%s/StatefulSet/%s ready=%d/%s", d.Namespace, d.Name, d.Status.ReadyReplicas, desired(d.Spec.Replicas)))
	}
	for _, c := range s.CronJobs {
		impact = append(impact, fmt.Sprintf("%s/CronJob/%s suspended=%t activeJobs=%d", c.Namespace, c.Name, c.Spec.Suspend != nil && *c.Spec.Suspend, len(c.Status.Active)))
	}
	for _, j := range s.Jobs {
		if j.Status.Active > 0 {
			impact = append(impact, fmt.Sprintf("%s/Job/%s activePods=%d", j.Namespace, j.Name, j.Status.Active))
		}
	}
	for i := range s.Pods {
		pod := &s.Pods[i]
		if controller(pod).kind == "" && pod.Annotations[core.MirrorPodAnnotationKey] == "" {
			impact = append(impact, fmt.Sprintf("%s/Pod/%s standalone phase=%s", pod.Namespace, pod.Name, pod.Status.Phase))
		}
	}
	for _, v := range s.PVCs {
		impact = append(impact, fmt.Sprintf("%s/PVC/%s %s volume=%s", v.Namespace, v.Name, v.Status.Phase, v.Spec.VolumeName))
	}
	return impact
}

func inspectNodes(r *run.Report, s discover.State, now time.Time, checkSpace bool, offline ...string) {
	p := &r.Plan
	expected := p.Inventory.Hosts()
	seen := map[string]bool{}
	machines := map[string]bool{}
	boots := map[string]bool{}
	keys := map[string]bool{}
	leaseOwner := map[string]types.UID{}
	leases := map[string]time.Time{}
	for _, l := range s.Leases {
		if l.Spec.RenewTime == nil || l.Spec.HolderIdentity == nil || *l.Spec.HolderIdentity != l.Name ||
			l.DeletionTimestamp != nil || len(l.OwnerReferences) != 1 {
			continue
		}
		// A recent timestamp alone could belong to a replaced node of the same name.
		ref := l.OwnerReferences[0]
		if ref.APIVersion == "v1" && ref.Kind == "Node" && ref.Name == l.Name {
			leaseOwner[l.Name] = ref.UID
			leases[l.Name] = l.Spec.RenewTime.Time
		}
	}
	var cluster, leader uint64
	healthyMembers := 0
	consistent := true
	var members map[uint64]string
	for _, n := range s.Nodes {
		name := n.Name
		_, cp := p.Inventory.ControlPlanes[name]
		_, actual := n.Labels["node-role.kubernetes.io/control-plane"]
		if expected[name] == "" || seen[name] || cp != actual || n.UID == "" || n.DeletionTimestamp != nil {
			p.Nodes = append(p.Nodes, observedNode(&n))
			r.Block(name, "unexpected node, identity or role", "correct the inventory and check for replacement")
			continue
		}
		seen[name] = true
		if slices.Contains(offline, name) {
			// Keep checking node identity and role even when SSH and
			// Lease renewal are deliberately unavailable.
			p.Nodes = append(p.Nodes, run.Node{Name: name, UID: string(n.UID), Address: expected[name], ControlPlane: cp, MachineID: n.Status.NodeInfo.MachineID, BootID: n.Status.NodeInfo.BootID})
			continue
		}
		ready := false
		for _, c := range n.Status.Conditions {
			if c.Type == core.NodeReady && c.Status == core.ConditionTrue {
				ready = true
			}
		}
		if dt := now.Sub(leases[name]); !ready || leaseOwner[name] != n.UID || dt > time.Minute || dt < -5*time.Second {
			r.Block(name, "not Ready or stale Lease", "restore the node and check clock synchronization")
		}
		h, ok := s.Hosts[name]
		if !ok {
			p.Nodes = append(p.Nodes, observedNode(&n))
			if !slices.ContainsFunc(s.Issues, func(b run.Issue) bool { return b.Resource == name }) {
				r.Block(name, "no authenticated inspection", "verify pinned key and helper access")
			}
			continue
		}
		info := n.Status.NodeInfo
		if h.MachineID == "" || h.BootID == "" || h.MachineID != info.MachineID || h.BootID != info.BootID || machines[h.MachineID] || boots[h.BootID] || s.Keys[name] == "" || keys[s.Keys[name]] {
			r.Block(name, "duplicate or mismatched host identity", "reconcile the VM console, host keys and Kubernetes identity")
		}
		machines[h.MachineID] = true
		boots[h.BootID] = true
		keys[s.Keys[name]] = true
		if h.OS != "ubuntu-24.04" || h.Runtime != "containerd" || !h.Services || !strings.HasPrefix(info.ContainerRuntimeVersion, "containerd://") || !strings.HasPrefix(info.OSImage, "Ubuntu 24.04") {
			r.Block(name, "unsupported host or disabled services", "verify Ubuntu 24.04, containerd and kubelet at boot")
		}
		if h.Critical <= 0 || h.Grace <= h.Critical || h.Delay < h.Grace {
			r.Block(name, "unsafe shutdown timers", "check kubelet grace periods and systemd delay")
		}
		if !h.ManifestsChecked {
			r.Block(name, "static Pod manifest set unknown", "check the installed helper version and the kubeadm manifests directory")
		}
		if !h.ValidUntil.After(p.RestartBy) {
			r.Block(name, "certificate validity unknown or too short", "check host certificates through restart")
		}
		node := run.Node{Name: name, UID: string(n.UID), Address: expected[name], MachineID: h.MachineID, BootID: h.BootID, SSHKey: s.Keys[name], ControlPlane: cp, Cordoned: n.Spec.Unschedulable}
		if !node.Cordoned {
			p.Targets = append(p.Targets, run.Target{Kind: "Node", Name: name, UID: string(n.UID), Before: "false", After: "true"})
			p.Changes = append(p.Changes, "cordon "+name)
		} else {
			p.Preserved = append(p.Preserved, run.Target{Kind: "Node", Name: name, UID: node.UID, Before: "true"})
		}
		e := h.Etcd
		if cp {
			if !h.StaticPods || e == nil || !e.Healthy || e.Cluster == 0 || e.Member == 0 || e.Leader == 0 || len(e.Members) != 3 || e.Members[e.Member] != name || e.Members[e.Leader] == "" {
				r.Block(name, "static Pods or voting etcd membership unhealthy", "verify manifests, certificates, etcdctl and all three endpoints")
			} else {
				if cluster != 0 && (cluster != e.Cluster || leader != e.Leader || !maps.Equal(members, e.Members)) {
					consistent = false
					r.Block(name, "etcd views disagree", "recheck membership and leadership")
				}
				cluster = e.Cluster
				leader = e.Leader
				members = e.Members
				p.EtcdID = fmt.Sprintf("%x", cluster)
				healthyMembers++
				node.MemberID = fmt.Sprintf("%x", e.Member)
				if checkSpace && (e.DBBytes <= 0 || uint64(e.DBBytes) > h.FreeBytes/2 || uint64(e.DBBytes) > s.SnapshotSpace/2) {
					r.Block(name, "insufficient or unknown snapshot space", "reserve twice the reported database size locally and off-cluster")
				}
			}
		} else if e != nil || h.StaticPods {
			r.Block(name, "worker reports control-plane components", "check for inventory drift")
		}
		p.Nodes = append(p.Nodes, node)
		p.Baseline = append(p.Baseline, fmt.Sprintf("%s %s valid through %s grace %s critical %s delay %s", name, info.KubeletVersion, h.ValidUntil.UTC().Format(time.RFC3339), h.Grace, h.Critical, h.Delay))
	}
	if consistent && healthyMembers == 3 {
		r.EtcdLeader = fmt.Sprintf("%s (%x)", members[leader], leader)
	}
	for name := range expected {
		if !seen[name] {
			r.Block(name, "expected node missing", "check live inventory")
		}
	}
}
