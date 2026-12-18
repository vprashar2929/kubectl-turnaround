package maintenance

import (
	"testing"

	apps "k8s.io/api/apps/v1"
	core "k8s.io/api/core/v1"
	meta "k8s.io/apimachinery/pkg/apis/meta/v1"

	"github.com/vprashar2929/kubectl-turnaround/internal/discover"
	"github.com/vprashar2929/kubectl-turnaround/internal/host"
)

// A Ready replacement must use the approved PVC at its own CSI mount.
func TestRestoredWriter(t *testing.T) {
	d := apps.Deployment{ObjectMeta: meta.ObjectMeta{Name: "web", UID: "d"}}
	d.Spec.Replicas = new(int32(1))
	d.Status = apps.DeploymentStatus{ReadyReplicas: 1, Replicas: 1, UpdatedReplicas: 1}
	d.Spec.Template.Spec.Volumes = []core.Volume{{Name: "data", VolumeSource: core.VolumeSource{
		PersistentVolumeClaim: &core.PersistentVolumeClaimVolumeSource{ClaimName: "data"},
	}}}
	d.Spec.Template.Spec.Containers = []core.Container{{Name: "web", VolumeMounts: []core.VolumeMount{{Name: "data", MountPath: "/data"}}}}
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
