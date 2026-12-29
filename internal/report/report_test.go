package report

import (
	"encoding/json"
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/vprashar2929/kubectl-turnaround/internal/cluster"
	admission "k8s.io/api/admissionregistration/v1"
	apps "k8s.io/api/apps/v1"
	autoscaling "k8s.io/api/autoscaling/v2"
	batch "k8s.io/api/batch/v1"
	coordination "k8s.io/api/coordination/v1"
	core "k8s.io/api/core/v1"
	policy "k8s.io/api/policy/v1"
	meta "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
)

var now = time.Date(2026, 12, 29, 10, 0, 0, 0, time.UTC)

func ptr[T any](v T) *T { return &v }

func named(namespace, name string) meta.ObjectMeta {
	return meta.ObjectMeta{Namespace: namespace, Name: name}
}

func pod(namespace, name, app string, ready bool, owner *meta.OwnerReference) core.Pod {
	p := core.Pod{ObjectMeta: named(namespace, name)}
	p.Labels = map[string]string{"app": app}
	if owner != nil {
		owner.Controller = ptr(true)
		p.OwnerReferences = []meta.OwnerReference{*owner}
	}
	if ready {
		p.Status.Conditions = []core.PodCondition{{Type: core.PodReady, Status: core.ConditionTrue}}
	}
	return p
}

func replicaSet(name string) *meta.OwnerReference {
	return &meta.OwnerReference{APIVersion: "apps/v1", Kind: "ReplicaSet", Name: name, UID: types.UID(name)}
}

func namespace(name string, labels ...string) core.Namespace {
	n := core.Namespace{ObjectMeta: named("", name)}
	n.Labels = map[string]string{core.LabelMetadataName: name}
	for _, l := range labels {
		n.Labels[l] = "true"
	}
	return n
}

func deployment(namespace, name string, replicas int32) apps.Deployment {
	d := apps.Deployment{ObjectMeta: named(namespace, name)}
	d.UID, d.Spec.Replicas, d.Status.ReadyReplicas = types.UID(name), &replicas, replicas
	d.Spec.Template.Labels = map[string]string{"app": name}
	return d
}

// healthy is a one-node cluster with a policy webhook that covers every Pod.
func healthy() *cluster.State {
	node := core.Node{ObjectMeta: named("", "n1")}
	node.Status.NodeInfo.BootID = "boot-1"
	node.Status.Conditions = []core.NodeCondition{{Type: core.NodeReady, Status: core.ConditionTrue}}
	webSet := apps.ReplicaSet{ObjectMeta: named("shop", "web-1")}
	webSet.UID, webSet.OwnerReferences = "web-1", []meta.OwnerReference{{APIVersion: "apps/v1", Kind: "Deployment", Name: "web", UID: "web", Controller: ptr(true)}}
	network := pod("net", "net-1", "net", true, &meta.OwnerReference{APIVersion: "apps/v1", Kind: "DaemonSet", Name: "net", UID: "net"})
	networkSet := apps.DaemonSet{ObjectMeta: named("net", "net"), Status: apps.DaemonSetStatus{DesiredNumberScheduled: 1, NumberReady: 1}}
	networkSet.UID, networkSet.Spec.Template.Spec.PriorityClassName = "net", "system-node-critical"
	claim := core.PersistentVolumeClaim{ObjectMeta: named("shop", "data")}
	claim.Spec.VolumeName, claim.Status.Phase = "pv-1", core.ClaimBound
	return &cluster.State{
		UID: "cluster-1", Now: now, Unread: map[string]string{},
		Namespaces: []core.Namespace{namespace("kube-system"), namespace("policy"), namespace("net"), namespace("shop")},
		Nodes:      []core.Node{node},
		Leases:     []coordination.Lease{{ObjectMeta: named("kube-node-lease", "n1"), Spec: coordination.LeaseSpec{RenewTime: ptr(meta.NewMicroTime(now)), LeaseDurationSeconds: ptr[int32](40)}}},
		Pods: []core.Pod{pod("policy", "gate-1", "gate", true, replicaSet("gate")), pod("kube-system", "dns-1", "dns", true, replicaSet("dns")), network,
			pod("shop", "web-1a", "web", true, replicaSet("web-1")), pod("shop", "web-1b", "web", true, replicaSet("web-1"))},
		Services:    []core.Service{{ObjectMeta: named("policy", "gate"), Spec: core.ServiceSpec{Selector: map[string]string{"app": "gate"}}}},
		Deployments: []apps.Deployment{deployment("policy", "gate", 1), deployment("kube-system", "dns", 1), deployment("shop", "web", 2)},
		DaemonSets:  []apps.DaemonSet{networkSet},
		ReplicaSets: []apps.ReplicaSet{webSet},
		CronJobs:    []batch.CronJob{{ObjectMeta: named("shop", "nightly")}},
		Claims:      []core.PersistentVolumeClaim{claim},
		Validating: []admission.ValidatingWebhookConfiguration{{ObjectMeta: named("", "gate"), Webhooks: []admission.ValidatingWebhook{{
			Name:         "gate.example.com",
			ClientConfig: admission.WebhookClientConfig{Service: &admission.ServiceReference{Namespace: "policy", Name: "gate"}},
			Rules:        []admission.RuleWithOperations{rule("", "pods", admission.Create)},
		}}}},
	}
}

func rule(group, resource string, op admission.OperationType) admission.RuleWithOperations {
	return admission.RuleWithOperations{Operations: []admission.OperationType{op}, Rule: admission.Rule{APIGroups: []string{group}, APIVersions: []string{"v1"}, Resources: []string{resource}}}
}

func except(names ...string) *meta.LabelSelector {
	return &meta.LabelSelector{MatchExpressions: []meta.LabelSelectorRequirement{{Key: core.LabelMetadataName, Operator: meta.LabelSelectorOpNotIn, Values: names}}}
}

func TestWebhookFindings(t *testing.T) {
	for name, test := range map[string]struct {
		change  func(*admission.ValidatingWebhook)
		serious bool
		want    []string // empty when no finding is expected
	}{
		"covers everything":       {func(*admission.ValidatingWebhook) {}, true, []string{"its own replacement Pods", "system Pods in kube-system, net"}},
		"skips its own namespace": {func(h *admission.ValidatingWebhook) { h.NamespaceSelector = except("policy") }, true, []string{"kube-system"}},
		"forgets the network":     {func(h *admission.ValidatingWebhook) { h.NamespaceSelector = except("policy", "kube-system") }, true, []string{"system Pods in net."}},
		"skips all of them":       {func(h *admission.ValidatingWebhook) { h.NamespaceSelector = except("policy", "kube-system", "net") }, false, []string{"policy/gate is running"}},
		"skips by Pod label": {func(h *admission.ValidatingWebhook) {
			h.ObjectSelector = &meta.LabelSelector{MatchLabels: map[string]string{"app": "web"}}
		}, false, []string{"policy/gate is running"}},
		"ignores failures":    {func(h *admission.ValidatingWebhook) { h.FailurePolicy = ptr(admission.Ignore) }, false, nil},
		"unrelated resource":  {func(h *admission.ValidatingWebhook) { h.Rules[0] = rule("", "configmaps", admission.Create) }, false, nil},
		"cluster-scoped rule": {func(h *admission.ValidatingWebhook) { h.Rules[0].Scope = ptr(admission.ClusterScope) }, false, nil},
		"node status":         {func(h *admission.ValidatingWebhook) { h.Rules[0] = rule("", "nodes/status", admission.Update) }, true, []string{"node updates"}},
		"node heartbeat": {func(h *admission.ValidatingWebhook) {
			h.Rules[0] = rule("coordination.k8s.io", "leases", admission.Update)
		}, true, []string{"node heartbeats"}},
		"wildcard with exclusions": {func(h *admission.ValidatingWebhook) {
			h.Rules[0], h.NamespaceSelector = rule("*", "*/*", "*"), except("policy", "kube-system", "net", "kube-node-lease")
		}, true, []string{"node updates"}},
		"match conditions": {func(h *admission.ValidatingWebhook) { h.MatchConditions = []admission.MatchCondition{{Name: "x"}} }, true, []string{"does not evaluate"}},
		"external address": {func(h *admission.ValidatingWebhook) {
			h.ClientConfig = admission.WebhookClientConfig{URL: ptr("https://policy.example.com/check?token=secret")}
		}, false, []string{"policy.example.com"}},
	} {
		t.Run(name, func(t *testing.T) {
			s := healthy()
			s.CronJobs = nil
			test.change(&s.Validating[0].Webhooks[0])
			found := Findings(s)
			if len(test.want) == 0 {
				if len(found) != 0 {
					t.Fatalf("unexpected %+v", found)
				}
				return
			}
			if len(found) != 1 || found[0].Serious != test.serious {
				t.Fatalf("got %+v", found)
			}
			text := fmt.Sprint(found[0])
			for _, want := range test.want {
				if !strings.Contains(text, want) {
					t.Errorf("%q missing from %s", want, text)
				}
			}
			if strings.Contains(text, "secret") {
				t.Error("printed the URL's token")
			}
		})
	}
}

func TestWebhookBackends(t *testing.T) {
	external := func(s *cluster.State) { s.Services[0].Spec.Selector = nil }
	for name, test := range map[string]struct {
		change  func(*cluster.State)
		serious bool
		want    string
	}{
		"outside the cluster": {external, false, "blocks new Pods. Turnaround cannot inspect it"},
		"outside the cluster, covers nodes": {func(s *cluster.State) {
			external(s)
			s.Validating[0].Webhooks[0].Rules[0] = rule("", "nodes/status", admission.Update)
		}, false, "blocks node updates"},
		"static Pod": {func(s *cluster.State) { s.Deployments = s.Deployments[1:] }, true, "it blocks new system Pods in kube-system, net."},
		"run by a bare ReplicaSet": {func(s *cluster.State) {
			gate := apps.ReplicaSet{ObjectMeta: named("policy", "gate"), Spec: apps.ReplicaSetSpec{Template: s.Deployments[0].Spec.Template}}
			s.ReplicaSets, s.Deployments = append(s.ReplicaSets, gate), s.Deployments[1:]
		}, true, "its own replacement Pods"},
		"all Pods gone": {func(s *cluster.State) { s.Pods = nil }, true, "its own replacement Pods and new system Pods in kube-system, net."},
	} {
		s := healthy()
		test.change(s)
		if f := Findings(s)[0]; f.Serious != test.serious || !strings.Contains(f.Why, test.want) {
			t.Errorf("%s: got %+v, want %q", name, f, test.want)
		}
	}
	stuck := healthy()
	stuck.Pods = nil
	if note := hookItems(stuck)[0].Note; !strings.Contains(note, "kube-system, net") || !strings.Contains(note, `failed calling webhook "gate.example.com"`) {
		t.Errorf("recovery advice: %q", note)
	}
}

func TestOtherFindings(t *testing.T) {
	s := healthy()
	s.Validating = nil
	s.CertExpiry = now.Add(24 * time.Hour)
	s.Pods = append(s.Pods, pod("shop", "debug", "", true, nil))
	s.StatefulSets = []apps.StatefulSet{{ObjectMeta: named("shop", "db"), Spec: apps.StatefulSetSpec{PersistentVolumeClaimRetentionPolicy: &apps.StatefulSetPersistentVolumeClaimRetentionPolicy{WhenScaled: apps.DeletePersistentVolumeClaimRetentionPolicyType}}}}
	s.Jobs = []batch.Job{{ObjectMeta: named("shop", "import"), Status: batch.JobStatus{Active: 1}}, {ObjectMeta: named("shop", "done")}}
	s.Budgets = []policy.PodDisruptionBudget{
		{ObjectMeta: named("shop", "web"), Status: policy.PodDisruptionBudgetStatus{DesiredHealthy: 1, ExpectedPods: 2}},
		{ObjectMeta: named("shop", "unused"), Status: policy.PodDisruptionBudgetStatus{DesiredHealthy: 1}},
	}
	var got []string
	for _, f := range Findings(s) {
		got = append(got, f.Subject)
	}
	want := "StatefulSet shop/db; PodDisruptionBudget shop/web; Pod shop/debug; Job shop/import; CronJob shop/nightly; API server certificate"
	if strings.Join(got, "; ") != want {
		t.Errorf("got  %s\nwant %s", strings.Join(got, "; "), want)
	}
}

func TestCompare(t *testing.T) {
	saved := func(s *cluster.State) (old Saved) { // through JSON, as the file is
		data, err := json.Marshal(Save(s))
		if err != nil {
			t.Fatal(err)
		}
		if err = json.Unmarshal(data, &old); err != nil {
			t.Fatal(err)
		}
		return old
	}
	show := func(c Comparison) string {
		var lines []string
		for _, g := range []struct {
			name    string
			changes []Change
		}{{"worse", c.Worse}, {"changed", c.Changed}, {"before", c.AlreadyBad}} {
			for _, x := range g.changes {
				lines = append(lines, fmt.Sprintf("%s: %s: %s > %s", g.name, x.Item, x.Was, x.State))
			}
		}
		for _, kind := range c.Unknown {
			lines = append(lines, "unknown: "+kind)
		}
		return strings.Join(lines, "\n")
	}
	custom := func(name string, ready bool) core.Pod {
		return pod("shop", name, "", ready, &meta.OwnerReference{APIVersion: "postgresql.cnpg.io/v1", Kind: "Cluster", Name: "db"})
	}
	for name, test := range map[string]struct {
		before, after func(*cluster.State)
		want          string
	}{
		"nothing changed": {nil, nil, ""},
		"forgotten cordon": {nil, func(s *cluster.State) { s.Nodes[0].Spec.Unschedulable = true },
			"changed: Node n1: Ready > Ready, cordoned"},
		"cordoned beforehand": {func(s *cluster.State) { s.Nodes[0].Spec.Unschedulable = true }, func(s *cluster.State) { s.Nodes[0].Spec.Unschedulable = true }, ""},
		"node missing":        {nil, func(s *cluster.State) { s.Nodes = nil }, "worse: Node n1: Ready > missing"},
		"stale Ready after a cold start": {nil, func(s *cluster.State) { s.Now = now.Add(time.Hour) },
			"worse: Node n1: Ready > no recent heartbeat"},
		"left at zero": {nil, func(s *cluster.State) {
			s.Deployments[2].Spec.Replicas, s.Deployments[2].Status.ReadyReplicas = ptr[int32](0), 0
		},
			"changed: Deployment shop/web: 2/2 ready > 0/0 ready"},
		"not ready": {nil, func(s *cluster.State) { s.Deployments[2].Status.ReadyReplicas = 0 },
			"worse: Deployment shop/web: 2/2 ready > 0/2 ready"},
		"Pods gone, status not updated": {nil, func(s *cluster.State) { s.Pods = s.Pods[:3] },
			"worse: Deployment shop/web: 2/2 ready > 0/2 ready"},
		"Pod state from before the reboot": {nil, func(s *cluster.State) {
			s.Nodes[0].Status.NodeInfo.BootID = "boot-2"
			for i, started := range []time.Time{now.Add(-time.Hour), now.Add(time.Minute)} {
				p := &s.Pods[3+i]
				p.Spec.NodeName = "n1"
				p.Status.ContainerStatuses = []core.ContainerStatus{{State: core.ContainerState{Running: &core.ContainerStateRunning{StartedAt: meta.NewTime(started)}}}}
			}
		}, "worse: Deployment shop/web: 2/2 ready > 1/2 ready"},
		"DaemonSet Pod gone, ReplicaSets unreadable": {nil, func(s *cluster.State) {
			s.Pods, s.ReplicaSets, s.Unread["ReplicaSet"] = slices.Delete(s.Pods, 2, 3), nil, "forbidden"
		}, "worse: DaemonSet net/net: 1/1 ready > 0/1 ready\nunknown: ReplicaSet"},
		"already broken": {func(s *cluster.State) { s.Deployments[2].Status.ReadyReplicas = 1 }, func(s *cluster.State) { s.Deployments[2].Status.ReadyReplicas = 1 },
			"before: Deployment shop/web: 1/2 ready > 1/2 ready"},
		"autoscaler moved the count": {func(s *cluster.State) { autoscale(s, 2) }, func(s *cluster.State) { autoscale(s, 5) }, ""},
		"schedule left paused": {nil, func(s *cluster.State) { s.CronJobs[0].Spec.Suspend = ptr(true) },
			"changed: CronJob shop/nightly: active > suspended"},
		"different volume": {nil, func(s *cluster.State) { s.Claims[0].Spec.VolumeName = "pv-2" },
			"changed: PersistentVolumeClaim shop/data: Bound to pv-1 > Bound to pv-2"},
		"volume lost": {nil, func(s *cluster.State) { s.Claims[0].Status.Phase = core.ClaimLost },
			"worse: PersistentVolumeClaim shop/data: Bound to pv-1 > Lost"},
		"volume being deleted": {nil, func(s *cluster.State) { s.Claims[0].DeletionTimestamp = ptr(meta.NewTime(now)) },
			"worse: PersistentVolumeClaim shop/data: Bound to pv-1 > being deleted"},
		"webhook covers less": {nil, func(s *cluster.State) { s.Validating[0].Webhooks[0].NamespaceSelector = except("policy") },
			"changed: ValidatingWebhook gate/gate.example.com: fail-closed, backend ready > fail-closed, backend ready, with different rules or selectors"},
		"webhook matches fewer versions": {nil, func(s *cluster.State) { s.Validating[0].Webhooks[0].MatchPolicy = ptr(admission.Exact) },
			"changed: ValidatingWebhook gate/gate.example.com: fail-closed, backend ready > fail-closed, backend ready, with different rules or selectors"},
		"webhook backend down": {nil, func(s *cluster.State) { s.Pods = s.Pods[1:] },
			"worse: ValidatingWebhook gate/gate.example.com: fail-closed, backend ready > fail-closed, no backend ready\nworse: Deployment policy/gate: 1/1 ready > 0/1 ready"},
		"webhook not restored": {nil, func(s *cluster.State) { s.Validating = nil },
			"worse: ValidatingWebhook gate/gate.example.com: fail-closed, backend ready > missing"},
		"operator-run database": {func(s *cluster.State) { s.Pods = append(s.Pods, custom("db-1", true), custom("db-2", true)) }, func(s *cluster.State) { s.Pods = append(s.Pods, custom("db-1", true), custom("db-2", false)) },
			"worse: Cluster shop/db: 2/2 ready > 1/2 ready"},
		"standalone Pod stopped": {func(s *cluster.State) { s.Pods = append(s.Pods, pod("shop", "tool", "", true, nil)) }, func(s *cluster.State) {
			s.Pods = append(s.Pods, pod("shop", "tool", "", false, nil))
			s.Pods[len(s.Pods)-1].Status.Phase = core.PodFailed
		}, "worse: Pod shop/tool: 1/1 ready > not running"},
		"build finished": {func(s *cluster.State) {
			s.Pods = append(s.Pods, custom("build", true))
			s.Pods[len(s.Pods)-1].Spec.RestartPolicy = core.RestartPolicyNever
		}, nil, ""},
		"no longer readable": {nil, func(s *cluster.State) { s.Deployments, s.Unread["Deployment"] = nil, "forbidden" }, "unknown: Deployment"},
	} {
		t.Run(name, func(t *testing.T) {
			before, after := healthy(), healthy()
			if test.before != nil {
				test.before(before)
			}
			if test.after != nil {
				test.after(after)
			}
			c, err := Compare(saved(before), after)
			if err != nil {
				t.Fatal(err)
			}
			if got := show(c); got != test.want {
				t.Errorf("got\n%s\nwant\n%s", got, test.want)
			}
			if c.Clean() != (test.want == "" || strings.HasPrefix(test.want, "before")) {
				t.Errorf("Clean() = %t", c.Clean())
			}
		})
	}

	restarted := healthy()
	restarted.Nodes[0].Status.NodeInfo.BootID = "boot-2"
	if c, err := Compare(saved(healthy()), restarted); err != nil || len(c.Restarted) != 1 || !c.Clean() {
		t.Errorf("restart not reported: %+v %v", c, err)
	}
	blocked := healthy()
	blocked.Pods = blocked.Pods[:3]
	blocked.Deployments[2].Status.Conditions = []apps.DeploymentCondition{{Type: apps.DeploymentReplicaFailure, Status: core.ConditionTrue, Message: "quota exceeded"}}
	if c, err := Compare(saved(healthy()), blocked); err != nil || len(c.Worse) != 1 || !strings.Contains(c.Worse[0].Note, "quota exceeded") {
		t.Errorf("the reason was lost: %+v %v", c, err)
	}
	other := healthy()
	other.UID = "cluster-2"
	if _, err := Compare(saved(healthy()), other); err == nil {
		t.Error("compared two different clusters")
	}
	if _, err := Compare(Saved{ClusterUID: "cluster-1"}, healthy()); err == nil {
		t.Error("accepted a file from another version")
	}
}

func autoscale(s *cluster.State, n int32) {
	s.Deployments[2].Spec.Replicas, s.Deployments[2].Status.ReadyReplicas = &n, n
	for i := int32(2); i < n; i++ {
		s.Pods = append(s.Pods, pod("shop", fmt.Sprint("web-", i), "web", true, replicaSet("web-1")))
	}
	s.Autoscalers = []autoscaling.HorizontalPodAutoscaler{{ObjectMeta: named("shop", "web"), Spec: autoscaling.HorizontalPodAutoscalerSpec{ScaleTargetRef: autoscaling.CrossVersionObjectReference{Kind: "Deployment", Name: "web"}}}}
}
