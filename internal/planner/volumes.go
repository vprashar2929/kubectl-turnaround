package planner

import (
	"fmt"
	"strings"
	"time"

	"github.com/vprashar2929/kubectl-turnaround/internal/discover"
	"github.com/vprashar2929/kubectl-turnaround/internal/run"
	core "k8s.io/api/core/v1"
)

// Inspect both templates and admitted Pods. System DaemonSets and mirror
// Pods use host mounts in the supported kubeadm profile.
func inspectVolumes(r *run.Report, resource, namespace string, volumes []core.Volume, claims map[string]bool) {
	for _, v := range volumes {
		switch {
		case v.PersistentVolumeClaim != nil:
			claim := namespace + "/" + v.PersistentVolumeClaim.ClaimName
			if !claims[claim] {
				r.Block(resource, "unknown or unbound claim "+claim, "verify the workload volume and PVC binding")
			}
		case v.ConfigMap != nil, v.Secret != nil, v.Projected != nil, v.DownwardAPI != nil:
			continue
		default:
			r.Block(resource, "unprotected or untracked volume "+v.Name, "resolve local or inline data before planning")
		}
	}
}

func volumes(r *run.Report, s discover.State, now time.Time) map[string]bool {
	claims := map[string]bool{}
	p := &r.Plan
	pv := map[string]core.PersistentVolume{}
	for _, v := range s.PVs {
		pv[v.Name] = v
		if v.UID == "" || v.DeletionTimestamp != nil || v.Spec.ClaimRef == nil || v.Spec.CSI == nil || v.Spec.CSI.Driver != "nfs.csi.k8s.io" || v.Spec.PersistentVolumeReclaimPolicy != core.PersistentVolumeReclaimRetain || v.Status.Phase != core.VolumeBound {
			r.Block(v.Name, "unsupported or unbound storage", "verify a retained external NFS CSI volume")
		}
	}
	backups := map[string]run.Backup{}
	for _, b := range p.Evidence.Backups {
		if _, ok := backups[b.Claim]; ok {
			r.Block(b.Claim, "duplicate evidence", "supply a single backup reference")
		}
		backups[b.Claim] = b
	}
	for _, claim := range s.PVCs {
		k := claim.Namespace + "/" + claim.Name
		v, ok := pv[claim.Spec.VolumeName]
		if !ok || claim.UID == "" || claim.DeletionTimestamp != nil || claim.Status.Phase != core.ClaimBound || v.Spec.ClaimRef == nil || v.Spec.ClaimRef.UID != claim.UID || v.Spec.ClaimRef.Name != claim.Name || v.Spec.ClaimRef.Namespace != claim.Namespace {
			r.Block(k, "volume binding unknown", "verify PVC and PV identities")
			continue
		}
		delete(pv, v.Name)
		claims[k] = true
		p.Baseline = append(p.Baseline, fmt.Sprintf("PVC %s uid=%s PV=%s uid=%s spec=%s", k, claim.UID, v.Name, v.UID, fingerprint(v.Spec)))
		b := backups[k]
		if strings.TrimSpace(b.Reference) == "" || b.VolumeUID != string(v.UID) || b.Finished.After(now) || now.Sub(b.Finished) > p.Inventory.MaxDataBackupAge {
			r.Block(k, "missing, mismatched or stale data backup", "supply successful backup evidence for this volume")
		}
		delete(backups, k)
	}
	for name := range pv {
		r.Block(name, "matching claim missing", "check the two-way PV and PVC binding and backup evidence")
	}
	for k := range backups {
		r.Block(k, "backup for unknown claim", "check evidence scope")
	}
	return claims
}

// Compare admitted Pods with the approved template, ignoring generated
// service account volumes. Include which container mounts each claim and how.
func ClaimLayout(spec core.PodSpec) string {
	claims := map[string]*core.PersistentVolumeClaimVolumeSource{}
	for _, v := range spec.Volumes {
		if v.PersistentVolumeClaim != nil {
			claims[v.Name] = v.PersistentVolumeClaim
		}
	}
	mounts := map[string][]core.VolumeMount{}
	for _, group := range [][]core.Container{spec.InitContainers, spec.Containers} {
		for _, c := range group {
			for _, m := range c.VolumeMounts {
				if claims[m.Name] != nil {
					mounts[c.Name] = append(mounts[c.Name], m)
				}
			}
		}
	}
	return fingerprint([]any{claims, mounts})
}
