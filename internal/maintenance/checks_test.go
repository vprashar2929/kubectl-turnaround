package maintenance

import (
	"strings"
	"testing"

	apps "k8s.io/api/apps/v1"
	batch "k8s.io/api/batch/v1"
	core "k8s.io/api/core/v1"
	meta "k8s.io/apimachinery/pkg/apis/meta/v1"

	"github.com/vprashar2929/kubectl-turnaround/internal/discover"
	"github.com/vprashar2929/kubectl-turnaround/internal/host"
	"github.com/vprashar2929/kubectl-turnaround/internal/planner"
	"github.com/vprashar2929/kubectl-turnaround/internal/run"
)

func TestPreservedSchedulingDifferences(t *testing.T) {
	s := discover.State{
		Nodes:    []core.Node{{ObjectMeta: meta.ObjectMeta{Name: "worker", UID: "n"}}},
		CronJobs: []batch.CronJob{{ObjectMeta: meta.ObjectMeta{Namespace: "orders", Name: "paused", UID: "c"}}},
	}
	s.Nodes[0].Spec.Unschedulable = true
	s.CronJobs[0].Spec.Suspend = new(true)
	m := maintenance{plan: run.Plan{Fixed: planner.Fixed(s, nil), BudgetHash: planner.BudgetHash(s), Preserved: []run.Target{
		{Kind: "Node", Name: "worker", UID: "n", Before: "true"},
		{Kind: "CronJob", Namespace: "orders", Name: "paused", UID: "c", Before: "true"},
	}}}
	s.Nodes[0].Spec.Unschedulable = false
	s.CronJobs[0].Spec.Suspend = new(false)
	err := m.checkBaseline(t.Context(), s)
	for _, want := range []string{"Node/worker spec.unschedulable expected true, observed false", "orders/CronJob/paused spec.suspend expected true, observed false"} {
		if err == nil || !strings.Contains(err.Error(), want) {
			t.Fatalf("missing %q in %v", want, err)
		}
	}
}

// A Ready replacement must use the approved PVC at its own CSI mount.
func TestRestoredWriter(t *testing.T) {
	d := apps.Deployment{ObjectMeta: meta.ObjectMeta{Name: "web", UID: "d"}}
	d.Spec.Replicas = new(int32(1))
	d.Status = apps.DeploymentStatus{ReadyReplicas: 1, Replicas: 1, UpdatedReplicas: 1}
	d.Spec.Template.Spec.Volumes = []core.Volume{{Name: "data", VolumeSource: core.VolumeSource{
		PersistentVolumeClaim: &core.PersistentVolumeClaimVolumeSource{ClaimName: "data"},
	}}}
	d.Spec.Template.Spec.Containers = []core.Container{{Name: "web", Image: "web:v1", VolumeMounts: []core.VolumeMount{{Name: "data", MountPath: "/data"}}}}
	d.Spec.Template.Spec.InitContainers = []core.Container{{Name: "init", Image: "init:v1"}}
	rs := apps.ReplicaSet{ObjectMeta: meta.ObjectMeta{Name: "rs", UID: "rs"}}
	rs.OwnerReferences = []meta.OwnerReference{*meta.NewControllerRef(&d, apps.SchemeGroupVersion.WithKind("Deployment"))}
	pod := core.Pod{ObjectMeta: meta.ObjectMeta{UID: "new"}}
	pod.OwnerReferences = []meta.OwnerReference{*meta.NewControllerRef(&rs, apps.SchemeGroupVersion.WithKind("ReplicaSet"))}
	pod.Spec = *d.Spec.Template.Spec.DeepCopy()
	pod.Spec.NodeName = "worker"
	pod.Status.Phase = core.PodRunning
	pod.Status.Conditions = []core.PodCondition{{Type: core.PodReady, Status: core.ConditionTrue}}
	pv := core.PersistentVolume{ObjectMeta: meta.ObjectMeta{Name: "disk"}}
	pv.Spec.ClaimRef = &core.ObjectReference{Name: "data"}
	pv.Spec.CSI = &core.CSIPersistentVolumeSource{Driver: "nfs.csi.k8s.io", VolumeAttributes: map[string]string{"server": "hub", "share": "/orders"}}
	mount := host.MountID("hub:/orders", "/var/lib/kubelet/pods/new/volumes/kubernetes.io~csi/disk/mount")
	s := discover.State{
		Deployments: []apps.Deployment{d}, ReplicaSets: []apps.ReplicaSet{rs},
		Pods: []core.Pod{pod}, PVs: []core.PersistentVolume{pv},
		Hosts: map[string]host.Observation{"worker": {MountsChecked: true, NFSMounts: []string{mount}}},
	}
	m := maintenance{}
	if ok, err := m.restored(s); !ok || err != nil {
		t.Fatalf("valid remount: %v", err)
	}
	for _, group := range [][]core.Container{s.Pods[0].Spec.Containers, s.Pods[0].Spec.InitContainers} {
		image := group[0].Image
		group[0].Image = "changed:v2"
		if ok, err := replicasReady(s); ok || err == nil {
			t.Fatalf("accepted changed image for %s", group[0].Name)
		}
		group[0].Image = image
	}
	s.Pods[0].UID = "other"
	if ok, _ := m.restored(s); ok {
		t.Fatal("accepted a mount belonging to another Pod")
	}
	s.Hosts["worker"] = host.Observation{MountsChecked: true}
	s.Pods[0].Spec.Volumes[0].VolumeSource = core.VolumeSource{EmptyDir: &core.EmptyDirVolumeSource{}}
	if ok, err := m.restored(s); ok || err == nil {
		t.Fatal("accepted ephemeral storage instead of the approved claim")
	}
}
