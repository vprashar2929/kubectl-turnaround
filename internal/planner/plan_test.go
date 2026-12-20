package planner

import (
	"fmt"
	"maps"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/vprashar2929/kubectl-turnaround/internal/discover"
	"github.com/vprashar2929/kubectl-turnaround/internal/host"
	"github.com/vprashar2929/kubectl-turnaround/internal/inventory"
	"github.com/vprashar2929/kubectl-turnaround/internal/run"
	adm "k8s.io/api/admissionregistration/v1"
	apps "k8s.io/api/apps/v1"
	batch "k8s.io/api/batch/v1"
	coord "k8s.io/api/coordination/v1"
	core "k8s.io/api/core/v1"
	policy "k8s.io/api/policy/v1"
	meta "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
)

var now = time.Date(2026, 12, 17, 12, 0, 0, 0, time.UTC)

func owner(kind, name string) meta.OwnerReference {
	api := "apps/v1"
	switch kind {
	case "Node":
		api = "v1"
	case "CronJob", "Job":
		api = "batch/v1"
	}
	return meta.OwnerReference{APIVersion: api, Name: name, UID: types.UID(name), Kind: kind, Controller: new(true)}
}

func fixture() (inventory.Inventory, discover.State, run.Evidence) {
	i := inventory.Inventory{ControlPlanes: map[string]string{}, Workers: map[string]string{}, MaxDataBackupAge: time.Hour}
	s := discover.State{CAHash: "trusted", Hosts: map[string]host.Observation{}, Keys: map[string]string{}, SnapshotSpace: 500}
	s.Namespace.UID = "cluster"
	e := run.Evidence{ClusterUID: "cluster", ConsoleChecked: true, FixedMembership: true, NoExternalReconcilers: true}
	members := map[uint64]string{1: "n1", 2: "n2", 3: "n3"}
	for id := uint64(1); id <= 5; id++ {
		name := fmt.Sprintf("n%d", id)
		n := core.Node{ObjectMeta: meta.ObjectMeta{Name: name, UID: types.UID(name)}}
		n.Status.NodeInfo = core.NodeSystemInfo{MachineID: name, BootID: name, OSImage: "Ubuntu 24.04", ContainerRuntimeVersion: "containerd://2"}
		n.Status.Conditions = []core.NodeCondition{{Type: core.NodeReady, Status: core.ConditionTrue}}
		h := host.Observation{MachineID: name, BootID: name, OS: "ubuntu-24.04", Runtime: "containerd", Critical: 1, Grace: 3, Delay: 4, Services: true, ManifestsChecked: true, FreeBytes: 500, ValidUntil: now.Add(3 * time.Hour)}
		if id <= 3 {
			i.ControlPlanes[name] = name
			n.Labels = map[string]string{"node-role.kubernetes.io/control-plane": ""}
			h.StaticPods = true
			h.Etcd = &host.Etcd{Cluster: 22, Member: id, Leader: 1, Members: maps.Clone(members), Healthy: true, DBBytes: 100}
			for _, component := range []string{"kube-apiserver", "etcd", "kube-controller-manager", "kube-scheduler"} {
				p := core.Pod{ObjectMeta: meta.ObjectMeta{Name: component + "-" + name, Namespace: "kube-system", OwnerReferences: []meta.OwnerReference{owner("Node", name)}, Annotations: map[string]string{core.MirrorPodAnnotationKey: "static"}}}
				p.Status.Conditions = []core.PodCondition{{Type: core.PodReady, Status: core.ConditionTrue}}
				p.UID = types.UID(p.Name)
				p.Status.Phase = core.PodRunning
				p.Spec.NodeName = name
				s.Pods = append(s.Pods, p)
			}
		} else {
			i.Workers[name] = name
		}
		s.Hosts[name] = h
		s.Keys[name] = name
		s.Nodes = append(s.Nodes, n)
		s.Leases = append(s.Leases, coord.Lease{ObjectMeta: meta.ObjectMeta{Name: name, OwnerReferences: []meta.OwnerReference{owner("Node", name)}}, Spec: coord.LeaseSpec{HolderIdentity: &name, RenewTime: &meta.MicroTime{Time: now}}})
	}
	for _, name := range []string{"kube-proxy", "csi-nfs-node", "kube-flannel-ds"} {
		ns := "kube-system"
		if name == "kube-flannel-ds" {
			ns = "kube-flannel"
		}
		s.DaemonSets = append(s.DaemonSets, apps.DaemonSet{ObjectMeta: meta.ObjectMeta{Name: name, Namespace: ns, UID: types.UID(name)}, Status: apps.DaemonSetStatus{DesiredNumberScheduled: 5, NumberReady: 5, UpdatedNumberScheduled: 5}})
		for _, node := range s.Nodes {
			id := name + "-" + node.Name
			p := core.Pod{ObjectMeta: meta.ObjectMeta{Name: id, Namespace: ns, UID: types.UID(id), OwnerReferences: []meta.OwnerReference{owner("DaemonSet", name)}}}
			p.Spec.NodeName = node.Name
			p.Status.Phase = core.PodRunning
			p.Status.Conditions = []core.PodCondition{{Type: core.PodReady, Status: core.ConditionTrue}}
			s.Pods = append(s.Pods, p)
		}
	}
	for _, name := range []string{"coredns", "web"} {
		ns := "kube-system"
		if name == "web" {
			ns = "orders"
			i.Workloads = []inventory.Workload{{Namespace: ns, Name: name, Kind: "Deployment", Action: "scaleToZero"}}
		}
		d := apps.Deployment{ObjectMeta: meta.ObjectMeta{Namespace: ns, Name: name, UID: types.UID(name)}, Status: apps.DeploymentStatus{ReadyReplicas: 1, UpdatedReplicas: 1, Replicas: 1}}
		d.Spec.Replicas = new(int32(1))
		d.Spec.Template.Labels = map[string]string{"app": name}
		s.Deployments = append(s.Deployments, d)
		rs := apps.ReplicaSet{ObjectMeta: meta.ObjectMeta{Namespace: ns, Name: name + "-rs", UID: types.UID(name + "-rs"), OwnerReferences: []meta.OwnerReference{owner("Deployment", name)}}}
		s.ReplicaSets = append(s.ReplicaSets, rs)
		pod := core.Pod{ObjectMeta: meta.ObjectMeta{UID: types.UID(name + "-pod"), Name: name + "-pod", Namespace: ns, OwnerReferences: []meta.OwnerReference{owner("ReplicaSet", rs.Name)}, Labels: maps.Clone(d.Spec.Template.Labels)}}
		pod.Spec.NodeName = "n5"
		pod.Status.Phase = core.PodRunning
		pod.Status.Conditions = []core.PodCondition{{Type: core.PodReady, Status: core.ConditionTrue}}
		s.Pods = append(s.Pods, pod)
	}
	return i, s, e
}

func evaluate(i inventory.Inventory, s discover.State, e run.Evidence) run.Report {
	return Build(i, s, e, now, now.Add(time.Hour))
}

func TestInspectionWithoutHosts(t *testing.T) {
	i, s, e := fixture()
	delete(s.Hosts, "n4")
	partial := evaluate(i, s, e)
	if partial.Digest != "" || len(partial.Plan.Nodes) != 5 || partial.Plan.Nodes[3].Address != "" || partial.Plan.Nodes[4].Address == "" {
		t.Fatal("a missing host inspection must keep the node visible and unverified")
	}
	s.Hosts = nil
	s.Deployments[1].Spec.Replicas = new(int32(3))
	s.Pods = append(s.Pods, core.Pod{ObjectMeta: meta.ObjectMeta{Namespace: "orders", Name: "manual"}, Status: core.PodStatus{Phase: core.PodRunning}})
	s.Jobs = []batch.Job{{ObjectMeta: meta.ObjectMeta{Namespace: "orders", Name: "export"}, Status: batch.JobStatus{Active: 1}}}
	s.Context, s.APIEndpoint = "lab", "https://lab.example"
	for _, inv := range []inventory.Inventory{{}, i} {
		r := Build(inv, s, e, now, now.Add(time.Hour))
		if r.Digest != "" || len(r.Blockers) == 0 || len(r.Plan.Targets) != 0 {
			t.Fatal("unverified hosts allowed a maintenance plan")
		}
		if len(r.Plan.Nodes) != 5 || r.Plan.Nodes[0].Address != "" || r.Plan.Inventory.Kubernetes.APIEndpoint != s.APIEndpoint {
			t.Fatal("expected API observations without inferred SSH addresses")
		}
		for _, want := range []string{"orders/Deployment/web ready=1/3", "orders/Job/export activePods=1", "orders/Pod/manual standalone phase=Running"} {
			if !slices.Contains(r.Impact, want) {
				t.Error("missing from inspection", want)
			}
		}
	}
}

func TestDeterministicReview(t *testing.T) {
	i, s, e := fixture()
	first := evaluate(i, s, e)
	if first.Digest == "" || !slices.Equal(first.Plan.Downtime, []string{"orders/Deployment/web"}) {
		t.Fatal(first.Blockers)
	}
	slices.Reverse(s.Nodes)
	slices.Reverse(s.Pods)
	slices.Reverse(s.Deployments)
	s.Leases[0].Spec.RenewTime.Time = now.Add(-10 * time.Second)
	if evaluate(i, s, e).Digest != first.Digest {
		t.Fatal("nonmaterial drift changed digest")
	}
	s.Nodes[0].Spec.Unschedulable = true
	if p := evaluate(i, s, e); p.Digest == first.Digest || p.Digest == "" || slices.Contains(p.Plan.Changes, "cordon n5") {
		t.Fatal("lost baseline or digest", p.Blockers)
	}
	s.Nodes[0].Spec.Unschedulable = false
	s.Deployments[0].Spec.Template.Labels["rev"] = "changed"
	if evaluate(i, s, e).Digest == first.Digest {
		t.Fatal("changed workload accepted")
	}
}

func webPod(s *discover.State) *core.Pod {
	for i := range s.Pods {
		if s.Pods[i].Name == "web-pod" {
			return &s.Pods[i]
		}
	}
	panic("missing web pod in fixture")
}

func TestBlockers(t *testing.T) {
	local := []core.Volume{{Name: "data", VolumeSource: core.VolumeSource{EmptyDir: &core.EmptyDirVolumeSource{}}}}
	webhook := func(op adm.OperationType, resource string) func(*discover.State) {
		return func(s *discover.State) {
			rule := adm.RuleWithOperations{Operations: []adm.OperationType{op}, Rule: adm.Rule{Resources: []string{resource}}}
			s.Validating = []adm.ValidatingWebhookConfiguration{{Webhooks: []adm.ValidatingWebhook{{Name: "gate", Rules: []adm.RuleWithOperations{rule}}}}}
		}
	}
	cases := []struct {
		name, resource string
		change         func(*discover.State)
	}{
		{"unexpected node", "extra", func(s *discover.State) {
			s.Nodes = append(s.Nodes, core.Node{ObjectMeta: meta.ObjectMeta{Name: "extra"}})
		}},
		{"stale Lease", "n1", func(s *discover.State) { s.Leases[0].Spec.RenewTime.Time = now.Add(-time.Hour) }},
		{"Lease from replaced Node", "n1", func(s *discover.State) { s.Leases[0].OwnerReferences[0].UID = "old" }},
		{"mismatched boot", "n1", func(s *discover.State) { s.Nodes[0].Status.NodeInfo.BootID = "old" }},
		{"duplicate SSH key", "n5", func(s *discover.State) { s.Keys["n5"] = s.Keys["n4"] }},
		{"unhealthy etcd member", "n1", func(s *discover.State) { s.Hosts["n1"].Etcd.Healthy = false }},
		{"membership disagreement", "n2", func(s *discover.State) { s.Hosts["n2"].Etcd.Members[3] = "other" }},
		{"certificate expires before restart", "n3", func(s *discover.State) { h := s.Hosts["n3"]; h.ValidUntil = now.Add(time.Minute); s.Hosts["n3"] = h }},
		{"manifest set unknown", "n4", func(s *discover.State) { h := s.Hosts["n4"]; h.ManifestsChecked = false; s.Hosts["n4"] = h }},
		{"unsafe timers", "n4", func(s *discover.State) { h := s.Hosts["n4"]; h.Delay = 0; s.Hosts["n4"] = h }},
		{"snapshot space", "n1", func(s *discover.State) { s.SnapshotSpace = 1 }},
		{"missing mirror Pod", "kube-system/Pod/kube-apiserver-n1", func(s *discover.State) { s.Pods = s.Pods[1:] }},
		{"replaced mirror owner", "kube-system/Pod/kube-apiserver-n1", func(s *discover.State) { s.Pods[0].OwnerReferences[0].UID = "old" }},
		{"wrong Pod owner kind", "orders/Pod/web-pod", func(s *discover.State) { webPod(s).OwnerReferences[0].Kind = "DaemonSet" }},
		{"wrong ReplicaSet owner name", "orders/ReplicaSet/web-rs", func(s *discover.State) { s.ReplicaSets[1].OwnerReferences[0].Name = "different" }},
		{"missing application Pod", "orders/Deployment/web", func(s *discover.State) {
			s.Pods = slices.DeleteFunc(s.Pods, func(p core.Pod) bool { return p.Name == "web-pod" })
		}},
		{"missing DaemonSet Pod", "kube-system/DaemonSet/kube-proxy", func(s *discover.State) {
			s.Pods = slices.DeleteFunc(s.Pods, func(p core.Pod) bool { return p.Name == "kube-proxy-n1" })
		}},
		{"injected emptyDir", "orders/Pod/web-pod", func(s *discover.State) { webPod(s).Spec.Volumes = local }},
		{"CoreDNS local data", "kube-system/Deployment/coredns", func(s *discover.State) { s.Deployments[0].Spec.Template.Spec.Volumes = local }},
		{"missing template claim", "orders/Deployment/web", func(s *discover.State) {
			s.Deployments[1].Spec.Template.Spec.Volumes = []core.Volume{{VolumeSource: core.VolumeSource{PersistentVolumeClaim: &core.PersistentVolumeClaimVolumeSource{ClaimName: "missing"}}}}
		}},
		{"unsupported workload", "orders/StatefulSet/db", func(s *discover.State) {
			s.StatefulSets = []apps.StatefulSet{{ObjectMeta: meta.ObjectMeta{Namespace: "orders", Name: "db"}}}
		}},
		{"node update webhook", "webhook/gate", webhook(adm.Update, "nodes")},
		{"Pod deletion webhook", "webhook/gate", webhook(adm.Delete, "pods")},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			i, s, e := fixture()
			tc.change(&s)
			r := evaluate(i, s, e)
			if r.Digest != "" || !slices.ContainsFunc(r.Blockers, func(b run.Issue) bool {
				return b.Resource == tc.resource && b.Reason != "" && b.Remedy != ""
			}) {
				t.Fatalf("expected a blocker for %s and no digest, got %v and %q", tc.resource, r.Blockers, r.Digest)
			}
		})
	}
}

func TestPDBVersusExplicitDowntime(t *testing.T) {
	i, s, e := fixture()
	b := policy.PodDisruptionBudget{ObjectMeta: meta.ObjectMeta{Name: "protect", Namespace: "orders"}}
	// Admission can add labels absent from the Deployment template.
	webPod(&s).Labels["injected"] = "yes"
	b.Spec.Selector = &meta.LabelSelector{MatchLabels: map[string]string{"injected": "yes"}}
	b.Status.DesiredHealthy = 1
	s.Budgets = []policy.PodDisruptionBudget{b}
	r := evaluate(i, s, e)
	if r.Digest == "" || !strings.Contains(fmt.Sprint(r.Plan.Baseline), "does not protect") {
		t.Fatal(r)
	}
	s.Budgets[0].Namespace = "kube-system"
	s.Budgets[0].Spec.Selector = &meta.LabelSelector{MatchLabels: map[string]string{"app": "coredns"}}
	r = evaluate(i, s, e)
	if r.Digest != "" || !strings.Contains(fmt.Sprint(r.Blockers), "final eviction") {
		t.Fatal(r)
	}
}

func TestBackupBinding(t *testing.T) {
	i, s, e := fixture()
	v := core.PersistentVolume{ObjectMeta: meta.ObjectMeta{Name: "disk", UID: "real"}}
	v.Spec.CSI = &core.CSIPersistentVolumeSource{Driver: "nfs.csi.k8s.io"}
	v.Spec.PersistentVolumeReclaimPolicy = core.PersistentVolumeReclaimRetain
	v.Spec.ClaimRef = &core.ObjectReference{UID: "claim", Namespace: "orders", Name: "data"}
	v.Status.Phase = core.VolumeBound
	c := core.PersistentVolumeClaim{ObjectMeta: meta.ObjectMeta{Name: "data", Namespace: "orders", UID: "claim"}}
	c.Spec.VolumeName = "disk"
	c.Status.Phase = core.ClaimBound
	s.PVCs = []core.PersistentVolumeClaim{c}
	s.PVs = []core.PersistentVolume{v}
	e.Backups = []run.Backup{{Claim: "orders/data", VolumeUID: "real", Reference: "test", Finished: now}}
	a := evaluate(i, s, e)
	if a.Digest == "" {
		t.Fatal(a.Blockers)
	}
	e.Backups[0].Reference = "new"
	if evaluate(i, s, e).Digest == a.Digest {
		t.Fatal("evidence drift")
	}
	e.Backups[0].Finished = now.Add(-2 * time.Hour)
	if evaluate(i, s, e).Digest != "" {
		t.Fatal("stale backup")
	}
	e.Backups[0].Finished = now
	e.Backups[0].VolumeUID = "replacement"
	if evaluate(i, s, e).Digest != "" {
		t.Fatal("wrong disk")
	}
	s.PVCs = nil
	e.Backups = nil
	if r := evaluate(i, s, e); r.Digest != "" || !slices.ContainsFunc(r.Blockers, func(b run.Issue) bool { return b.Resource == v.Name }) {
		t.Fatal("accepted a bound PV with no matching claim", r.Blockers)
	}
}

func TestCronJobData(t *testing.T) {
	i, s, e := fixture()
	i.Workloads = append(i.Workloads, inventory.Workload{Namespace: "orders", Kind: "CronJob", Name: "nightly", Action: "suspend"})
	c := batch.CronJob{ObjectMeta: meta.ObjectMeta{Namespace: "orders", Name: "nightly", UID: "nightly"}}
	s.CronJobs = []batch.CronJob{c}
	if r := evaluate(i, s, e); r.Digest == "" {
		t.Fatal(r.Blockers)
	}
	s.CronJobs[0].Spec.JobTemplate.Spec.Template.Spec.Volumes = []core.Volume{{VolumeSource: core.VolumeSource{HostPath: &core.HostPathVolumeSource{Path: "/data"}}}}
	if r := evaluate(i, s, e); r.Digest != "" || !strings.Contains(fmt.Sprint(r.Blockers), "unprotected") {
		t.Fatal(r.Blockers)
	}
}

func TestMultipleEvictionBudgets(t *testing.T) {
	i, s, e := fixture()
	b := policy.PodDisruptionBudget{ObjectMeta: meta.ObjectMeta{Name: "first", Namespace: "kube-system"}}
	b.Spec.Selector = &meta.LabelSelector{MatchLabels: map[string]string{"app": "coredns"}}
	b.Status.DisruptionsAllowed = 1
	s.Budgets = []policy.PodDisruptionBudget{b}
	if r := evaluate(i, s, e); r.Digest == "" {
		t.Fatal(r.Blockers)
	}
	b.Name = "second"
	s.Budgets = append(s.Budgets, b)
	r := evaluate(i, s, e)
	if r.Digest != "" || !strings.Contains(fmt.Sprint(r.Blockers), "multiple disruption budgets") {
		t.Fatal(r.Blockers)
	}
}

func TestLiveScaleTargets(t *testing.T) {
	i, s, e := fixture()
	pod := webPod(&s)
	pod.Spec.Containers = []core.Container{{Name: "app", Image: "app:v1"}}
	s.Deployments[1].Spec.Template.Spec.Containers = slices.Clone(pod.Spec.Containers)
	original := evaluate(i, s, e)
	pod.UID = "replacement"
	replaced := evaluate(i, s, e)
	if original.Digest == "" || replaced.Digest == "" || original.Digest == replaced.Digest {
		t.Error("Pod replacement must invalidate review")
	}
	pod.Spec.Containers[0].Env = []core.EnvVar{{Name: "SECRET", Value: "private-sentinel"}}
	changed := evaluate(i, s, e)
	if changed.Digest == "" || changed.Digest == replaced.Digest || strings.Contains(fmt.Sprint(changed), "private-sentinel") {
		t.Error("live spec must be fingerprinted without retaining the body")
	}
	pod.Spec.Containers[0].Image = "app:v2"
	if evaluate(i, s, e).Digest != "" {
		t.Fatal("approved an image mismatch")
	}
}

func TestConfiguredHealthEvidence(t *testing.T) {
	i, s, e := fixture()
	i.HealthCheck = "https://service.example/health"
	for status, want := range map[int]string{0: "no trusted HTTPS response", 302: "HTTP 302", 403: "HTTP 403"} {
		s.HealthStatus = status
		r := evaluate(i, s, e)
		if r.Digest != "" || !strings.Contains(fmt.Sprint(r.Blockers), want) {
			t.Fatal(status, r.Blockers)
		}
	}
	s.HealthStatus = 204
	r := evaluate(i, s, e)
	if r.Digest == "" || !strings.Contains(fmt.Sprint(r.Plan.Baseline), "health check passed") {
		t.Fatal(r.Blockers)
	}
}

func TestDaemonReplacementKeepsControllerAndPlacement(t *testing.T) {
	i, s, e := fixture()
	p := evaluate(i, s, e).Plan
	for n := range s.Pods {
		pod := &s.Pods[n]
		if controller(pod).kind != "DaemonSet" {
			continue
		}
		pod.Name, pod.UID = "replacement", "new"
		if Fixed(s, p.Targets) != p.Fixed {
			t.Fatal("equivalent replacement blocked")
		}
		pod.Spec.NodeName = "different-host"
		if Fixed(s, p.Targets) == p.Fixed {
			t.Fatal("lost DaemonSet coverage accepted")
		}
		return
	}
	t.Fatal("missing DaemonSet Pod")
}

// A stopped worker loses SSH and its Lease, but is still an approved node.
// The last control-plane check must continue to require all three members.
func TestLastControlPlaneCheck(t *testing.T) {
	i, s, e := fixture()
	p := Build(i, s, e, now, now.Add(time.Hour)).Plan
	delete(s.Hosts, "n4")
	s.Leases = slices.Delete(s.Leases, 3, 4)
	if err := CheckHosts(p, s, now, false, "n4"); err != nil {
		t.Fatal(err)
	}
	s.Nodes[3].Status.NodeInfo.BootID = "early-restart"
	if err := CheckHosts(p, s, now, true, "n4"); err != nil {
		t.Fatal(err)
	}
	if CheckHosts(p, s, now, false, "n4") == nil || CheckHosts(p, s, now, true) == nil {
		t.Fatal("deferred the worker boot check outside the control-plane recovery stage")
	}
	s.Nodes[3].Status.NodeInfo.BootID = "n4"
	s.Nodes[3].UID = "replacement"
	if CheckHosts(p, s, now, false, "n4") == nil {
		t.Fatal("replaced offline worker accepted")
	}
	s.Nodes[3].UID = "n4"
	s.Hosts["n1"].Etcd.Healthy = false
	if CheckHosts(p, s, now, false, "n4") == nil {
		t.Fatal("two healthy members accepted")
	}
}
