package maintenance

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"time"

	"github.com/vprashar2929/kubectl-turnaround/internal/discover"
	"github.com/vprashar2929/kubectl-turnaround/internal/host"
	"github.com/vprashar2929/kubectl-turnaround/internal/planner"
	"github.com/vprashar2929/kubectl-turnaround/internal/run"
	apps "k8s.io/api/apps/v1"
	core "k8s.io/api/core/v1"
	meta "k8s.io/apimachinery/pkg/apis/meta/v1"
)

func (m *maintenance) fixed(s discover.State) error {
	if planner.Fixed(s, m.plan.Targets) != m.plan.Fixed || len(s.HPAs)+len(s.CRDs)+len(s.StatefulSets)+len(s.Controllers) != 0 {
		return errors.New("workload, storage, system Pod, webhook or controller configuration changed")
	}
	return nil
}

func (m *maintenance) observe(ctx context.Context, offline ...string) (discover.State, error) {
	p := m.plan
	restoring := m.record.Phase == "Aborting" || m.record.Phase == "Recovering" || m.record.Phase == "AwaitingData"
	if !restoring {
		if err := m.fresh(); err != nil {
			return discover.State{}, err
		}
	}
	s := discover.Observe(ctx, p.Inventory, m.opts.Access, offline...)
	if err := planner.CheckHosts(p, s, time.Now(), restoring, offline...); err != nil {
		return s, err
	}
	if err := validateOwnership(m.record.ID, s, m.record.Execution.Operations); err != nil {
		return s, err
	}
	if err := m.fixed(s); err != nil {
		return s, err
	}
	if !restoring {
		for _, op := range m.record.Execution.Operations {
			if op.Kind == "Pod" && (op.State == "" || op.State == "Denied") {
				pod, err := bound(s, op.Target)
				if err != nil {
					return s, err
				}
				if pod == nil || pod.DeletionTimestamp != nil {
					return s, fmt.Errorf("%s changed before eviction", op.Key())
				}
			}
		}
		for _, pod := range s.Pods {
			switch podOwner(s, pod) {
			case "system":
				if !slices.Contains(offline, pod.Spec.NodeName) && !ready(pod) {
					return s, fmt.Errorf("system Pod %s is not ready", pod.Name)
				}
			case "job":
			case "dns":
				if pod.Spec.NodeName != "" && !slices.ContainsFunc(p.Targets, func(t run.Target) bool {
					return t.Kind == "Pod" && t.UID == string(pod.UID) && t.Node == pod.Spec.NodeName && t.Name == pod.Name
				}) {
					return s, fmt.Errorf("unexpected bound Pod %s/%s", pod.Namespace, pod.Name)
				}
			case "application":
				if p.Writers[string(pod.UID)] != planner.PodHash(pod) {
					return s, fmt.Errorf("unapproved writer %s/%s", pod.Namespace, pod.Name)
				}
			default:
				return s, fmt.Errorf("unknown Pod %s/%s", pod.Namespace, pod.Name)
			}
		}
	}
	return s, nil
}

// Fixed has already checked the system Pod identities and controller chain.
func podOwner(s discover.State, pod core.Pod) string {
	ref := meta.GetControllerOf(&pod)
	if ref == nil {
		return ""
	}
	switch ref.Kind {
	case "Node", "DaemonSet":
		return "system"
	case "Job":
		if ref.APIVersion != "batch/v1" {
			return ""
		}
		for _, j := range s.Jobs {
			if pod.Namespace == j.Namespace && ref.UID == j.UID && ref.Name == j.Name {
				return "job"
			}
		}
	case "ReplicaSet":
		if d := deployment(s, pod); d != nil {
			if d.Namespace == "kube-system" && d.Name == "coredns" {
				return "dns"
			}
			return "application"
		}
	}
	return ""
}

func deployment(s discover.State, pod core.Pod) *apps.Deployment {
	ref := meta.GetControllerOf(&pod)
	if ref == nil || ref.APIVersion != "apps/v1" || ref.Kind != "ReplicaSet" {
		return nil
	}
	for _, rs := range s.ReplicaSets {
		if rs.Namespace != pod.Namespace || rs.Name != ref.Name || rs.UID != ref.UID {
			continue
		}
		parent := meta.GetControllerOf(&rs)
		if parent == nil || parent.APIVersion != "apps/v1" || parent.Kind != "Deployment" {
			return nil
		}
		for i := range s.Deployments {
			d := &s.Deployments[i]
			if d.Namespace == rs.Namespace && d.Name == parent.Name && d.UID == parent.UID {
				return d
			}
		}
	}
	return nil
}

func (m *maintenance) wait(ctx context.Context, what string, check func(discover.State) (bool, error)) error {
	for {
		s, err := m.observe(ctx)
		if ctx.Err() != nil {
			return fmt.Errorf("waiting for %s: %w", what, ctx.Err())
		}
		if err != nil {
			return err
		}
		ok, err := check(s)
		if ok || err != nil {
			return err
		}
		select {
		case <-ctx.Done():
			return fmt.Errorf("waiting for %s: %w", what, ctx.Err())
		case <-time.After(2 * time.Second):
		}
	}
}

func jobsFinished(s discover.State) (bool, error) {
	for _, c := range s.CronJobs {
		if len(c.Status.Active) > 0 {
			return false, nil
		}
	}
	for _, j := range s.Jobs {
		o := meta.GetControllerOf(&j)
		approved := false
		for _, c := range s.CronJobs {
			if o != nil && o.APIVersion == "batch/v1" && o.Kind == "CronJob" && o.UID == c.UID && c.Namespace == j.Namespace && o.Name == c.Name {
				approved = true
			}
		}
		if !approved {
			return false, fmt.Errorf("unknown Job %s/%s", j.Namespace, j.Name)
		}
		if j.Status.Active != 0 || j.Status.CompletionTime == nil {
			return false, nil
		}
	}
	for _, pod := range s.Pods {
		if podOwner(s, pod) == "job" && pod.Status.Phase != core.PodSucceeded {
			return false, nil
		}
	}
	return true, nil
}

func ready(p core.Pod) bool {
	return p.DeletionTimestamp == nil && p.Status.Phase == core.PodRunning && slices.ContainsFunc(p.Status.Conditions, func(c core.PodCondition) bool { return c.Type == core.PodReady && c.Status == core.ConditionTrue })
}

func systemReady(s discover.State) (bool, error) {
	for _, d := range s.DaemonSets {
		if d.Status.NumberReady != int32(len(s.Nodes)) || d.Status.ObservedGeneration != d.Generation {
			return false, nil
		}
	}
	var dns int32
	for _, d := range s.Deployments {
		if d.Namespace == "kube-system" && d.Name == "coredns" {
			if d.Spec.Replicas == nil || d.Status.ReadyReplicas != *d.Spec.Replicas {
				return false, nil
			}
			dns = *d.Spec.Replicas
		}
	}
	for _, pod := range s.Pods {
		switch podOwner(s, pod) {
		case "dns":
			dns--
			fallthrough
		case "system":
			if !ready(pod) {
				return false, nil
			}
		case "":
			return false, fmt.Errorf("unexpected Pod %s/%s", pod.Namespace, pod.Name)
		}
	}
	return dns == 0, nil
}

var errMount = errors.New("NFS mount state differs from the expected workload state")

// NFS CSI has no attach phase. Match the actual server and share on every
// host against the claims referenced by the current Pods.
func checkMounts(s discover.State, released bool) error {
	type export struct{ source, pv string }
	exports := map[string]export{}
	for _, v := range s.PVs {
		c := v.Spec.CSI
		if c == nil || c.Driver != "nfs.csi.k8s.io" || c.VolumeAttributes["server"] == "" || c.VolumeAttributes["share"] == "" || v.Spec.ClaimRef == nil {
			return fmt.Errorf("unknown export for %s", v.Name)
		}
		claim := v.Spec.ClaimRef.Namespace + "/" + v.Spec.ClaimRef.Name
		exports[claim] = export{c.VolumeAttributes["server"] + ":" + c.VolumeAttributes["share"], v.Name}
	}
	expected := map[string]bool{}
	for _, pod := range s.Pods {
		if pod.Status.Phase == core.PodSucceeded {
			continue // a completed Job must have released any NFS mount
		}
		for _, v := range pod.Spec.Volumes {
			if v.PersistentVolumeClaim == nil {
				continue
			}
			vol, ok := exports[pod.Namespace+"/"+v.PersistentVolumeClaim.ClaimName]
			if !ok || released {
				return errMount
			}
			target := fmt.Sprintf("/var/lib/kubelet/pods/%s/volumes/kubernetes.io~csi/%s/mount", pod.UID, vol.pv)
			expected[pod.Spec.NodeName+"/"+host.MountID(vol.source, target)] = true
		}
	}
	for name, h := range s.Hosts {
		if !h.MountsChecked {
			return fmt.Errorf("%s cannot verify NFS mounts, check the inspection helper", name)
		}
		for _, mount := range h.NFSMounts {
			k := name + "/" + mount
			if !expected[k] {
				return errMount
			}
			delete(expected, k)
		}
	}
	if len(expected) > 0 {
		return errMount
	}
	return nil
}

// Only approved Pod UIDs may be evicted. A completed Job normally keeps
// its Pod, so discover that conflict before taking the service down.
func (m *maintenance) jobsCleared(s discover.State) (bool, error) {
	if ok, err := jobsFinished(s); !ok || err != nil {
		return false, err
	}
	for _, pod := range s.Pods {
		if podOwner(s, pod) != "job" || pod.Spec.NodeName == "" {
			continue
		}
		if slices.ContainsFunc(m.plan.Targets, func(t run.Target) bool { return t.Kind == "Pod" && t.UID == string(pod.UID) }) {
			continue
		}
		for _, j := range s.Jobs {
			if j.UID == meta.GetControllerOf(&pod).UID && (j.DeletionTimestamp != nil || j.Spec.TTLSecondsAfterFinished != nil) {
				return false, nil
			}
		}
		return false, fmt.Errorf("completed Job Pod %s/%s is outside the approved drain, abort and re-plan to include its UID", pod.Namespace, pod.Name)
	}
	return true, nil
}

func (m *maintenance) released(s discover.State) (bool, error) {
	if ok, err := m.jobsCleared(s); !ok || err != nil {
		return false, err
	}
	for _, pod := range s.Pods {
		if podOwner(s, pod) == "application" {
			return false, nil
		}
	}
	for _, d := range s.Deployments {
		if d.Namespace == "kube-system" && d.Name == "coredns" {
			continue
		}
		if d.Status.ObservedGeneration != d.Generation || d.Status.Replicas != 0 {
			return false, nil
		}
	}
	err := checkMounts(s, true)
	if errors.Is(err, errMount) {
		return false, nil
	}
	return err == nil, err
}

func (m *maintenance) restored(s discover.State) (bool, error) {
	if ok, err := systemReady(s); !ok || err != nil {
		return false, err
	}
	if ok, err := jobsFinished(s); !ok || err != nil {
		return false, err
	}
	if ok, err := replicasReady(s); !ok || err != nil {
		return false, err
	}
	err := checkMounts(s, false)
	if errors.Is(err, errMount) {
		return false, nil
	}
	return err == nil, err
}

func replicasReady(s discover.State) (bool, error) {
	// Fixed pins the original Deployment templates and both sides of every
	// PVC/PV binding. A new Pod UID may change, its claim layout may not.
	counts := map[string]int32{}
	for _, pod := range s.Pods {
		d := deployment(s, pod)
		if d == nil {
			continue
		}
		if !planner.ImagesMatch(pod.Spec, d.Spec.Template.Spec) {
			return false, fmt.Errorf("%s/%s container images differ from the approved Deployment", pod.Namespace, pod.Name)
		}
		if planner.ClaimLayout(pod.Spec) != planner.ClaimLayout(d.Spec.Template.Spec) {
			return false, fmt.Errorf("%s/%s claim mounts differ from the approved Deployment", pod.Namespace, pod.Name)
		}
		if !ready(pod) {
			return false, nil
		}
		counts[string(d.UID)]++
	}
	for _, d := range s.Deployments {
		if d.Spec.Replicas == nil || counts[string(d.UID)] != *d.Spec.Replicas || d.Status.ObservedGeneration != d.Generation || d.Status.ReadyReplicas != *d.Spec.Replicas || d.Status.Replicas != *d.Spec.Replicas || d.Status.UpdatedReplicas != *d.Spec.Replicas {
			return false, nil
		}
	}
	return true, nil
}
