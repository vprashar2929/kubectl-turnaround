package report

import (
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"slices"
	"strings"

	"github.com/vprashar2929/kubectl-turnaround/internal/cluster"
	admission "k8s.io/api/admissionregistration/v1"
	core "k8s.io/api/core/v1"
	meta "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"
)

// hook holds the fields that mutating and validating webhooks share.
type hook struct {
	kind, name string
	failClosed bool
	client     admission.WebhookClientConfig
	rules      []admission.RuleWithOperations
	namespaces *meta.LabelSelector
	objects    *meta.LabelSelector
	conditions []admission.MatchCondition
	policy     *admission.MatchPolicyType
}

func hooks(s *cluster.State) (all []hook) {
	closed := func(p *admission.FailurePolicyType) bool { return p == nil || *p == admission.Fail }
	for _, c := range s.Mutating {
		for _, h := range c.Webhooks {
			all = append(all, hook{"MutatingWebhook", c.Name + "/" + h.Name, closed(h.FailurePolicy), h.ClientConfig, h.Rules, h.NamespaceSelector, h.ObjectSelector, h.MatchConditions, h.MatchPolicy})
		}
	}
	for _, c := range s.Validating {
		for _, h := range c.Webhooks {
			all = append(all, hook{"ValidatingWebhook", c.Name + "/" + h.Name, closed(h.FailurePolicy), h.ClientConfig, h.Rules, h.NamespaceSelector, h.ObjectSelector, h.MatchConditions, h.MatchPolicy})
		}
	}
	return all
}

func hookItems(s *cluster.State) (items []Item) {
	for _, h := range hooks(s) {
		i := Item{Kind: h.kind, Name: h.name, State: "ignores failures", Healthy: true, Scope: h.scope()}
		if h.failClosed {
			i.State = "fail-closed"
			if ready, known := h.ready(s); known {
				i.Healthy = ready
				i.State = "fail-closed, backend ready"
				if !i.Healthy {
					i.State = "fail-closed, no backend ready"
					i.Note = h.stuck(s)
				}
			}
		}
		items = append(items, i)
	}
	return items
}

// scope changes when someone narrows or widens what the webhook covers.
func (h hook) scope() string {
	data, _ := json.Marshal([]any{h.rules, h.namespaces, h.objects, h.conditions, h.policy})
	return fmt.Sprintf("%x", sha256.Sum256(data))[:12]
}

func (h hook) caveat() string {
	if len(h.conditions) == 0 {
		return ""
	}
	return " Its matchConditions may exclude some of these. Turnaround does not evaluate them."
}

// stuck explains what a webhook without a backend may be holding up.
func (h hook) stuck(s *cluster.State) string {
	blocks := h.blocks(s)
	if len(blocks) == 0 {
		return ""
	}
	_, name, _ := strings.Cut(h.name, "/")
	return "While " + h.service() + " is down, it can block " + strings.Join(blocks, " and ") + "." + h.caveat() +
		` If their errors say 'failed calling webhook "` + name + `"', set its failurePolicy to Ignore until they are running, then back to Fail.`
}

func (h hook) service() string { return h.client.Service.Namespace + "/" + h.client.Service.Name }

// selector returns the labels of the Pods behind the webhook. It is empty for
// a URL, a missing Service and a Service that does not select Pods.
func (h hook) selector(s *cluster.State) (selector labels.Set, found bool) {
	for _, svc := range s.Services {
		if h.client.Service != nil && svc.Namespace == h.client.Service.Namespace && svc.Name == h.client.Service.Name {
			return svc.Spec.Selector, true
		}
	}
	return nil, false
}

// external names a backend that Turnaround cannot inspect, if it has one.
func (h hook) external(s *cluster.State) string {
	if h.client.Service == nil {
		return host(h.client.URL)
	}
	if selector, found := h.selector(s); found && len(selector) == 0 {
		return h.service()
	}
	return ""
}

// ready reports whether a Pod behind the webhook is Ready, if we can tell.
func (h hook) ready(s *cluster.State) (ready, known bool) {
	if h.external(s) != "" || s.Unread["Service"] != "" || s.Unread["Pod"] != "" {
		return false, false
	}
	selector, found := h.selector(s)
	return found && slices.ContainsFunc(s.Pods, func(p core.Pod) bool {
		return p.Namespace == h.client.Service.Namespace && selector.AsSelector().Matches(labels.Set(p.Labels)) && podReady(p)
	}), true
}

// blocks lists what a cold start needs that this webhook must approve first.
func (h hook) blocks(s *cluster.State) (what []string) {
	pods := h.matches("", "pods", admission.Create)
	if pods && h.external(s) != "" {
		what = append(what, "new Pods")
	} else if pods {
		selector, found := h.selector(s)
		own, system := false, []string{}
		for _, t := range templates(s) {
			if !h.inNamespace(s, t.Namespace) || !selects(h.objects, t.Labels) {
				continue
			}
			// Networking and DNS often run outside kube-system, with these priorities.
			critical := t.Namespace == meta.NamespaceSystem || strings.HasPrefix(t.Spec.PriorityClassName, "system-")
			if found && t.Namespace == h.client.Service.Namespace && selector.AsSelector().Matches(labels.Set(t.Labels)) {
				own = true
			} else if critical && !slices.Contains(system, t.Namespace) {
				system = append(system, t.Namespace)
			}
		}
		if own {
			what = append(what, "its own replacement Pods")
		}
		if len(system) > 0 {
			slices.Sort(system)
			what = append(what, "new system Pods in "+strings.Join(system, ", "))
		}
	}
	node := h.matches("", "nodes", admission.Create) || h.matches("", "nodes", admission.Update) || h.matches("", "nodes/status", admission.Update)
	if node && slices.ContainsFunc(s.Nodes, func(n core.Node) bool { return selects(h.objects, n.Labels) }) {
		what = append(what, "node updates")
	}
	if h.matches("coordination.k8s.io", "leases", admission.Update) && h.inNamespace(s, core.NamespaceNodeLease) && selects(h.objects, nil) {
		what = append(what, "node heartbeats")
	}
	return what
}

// templates describes the Pods that workloads create. Unlike the Pods, they are
// still there when a webhook has blocked every replacement.
func templates(s *cluster.State) (all []core.PodTemplateSpec) {
	add := func(namespace string, t core.PodTemplateSpec) {
		t.Namespace = namespace
		all = append(all, t)
	}
	for _, d := range s.Deployments {
		add(d.Namespace, d.Spec.Template)
	}
	for _, r := range s.ReplicaSets { // such as those of Argo Rollouts
		if o := meta.GetControllerOf(&r); o == nil || o.Kind != "Deployment" {
			add(r.Namespace, r.Spec.Template)
		}
	}
	for _, d := range s.StatefulSets {
		add(d.Namespace, d.Spec.Template)
	}
	for _, d := range s.DaemonSets {
		add(d.Namespace, d.Spec.Template)
	}
	return all
}

func (h hook) matches(group, resource string, op admission.OperationType) bool {
	parent, sub, isSub := strings.Cut(resource, "/")
	names := []string{resource, "*/*"}
	if isSub {
		names = append(names, parent+"/*", "*/"+sub)
	} else {
		names = append(names, "*")
	}
	has := func(list []string, any ...string) bool {
		return slices.ContainsFunc(list, func(v string) bool { return slices.Contains(any, v) })
	}
	scope := admission.NamespacedScope
	if parent == "nodes" {
		scope = admission.ClusterScope
	}
	return slices.ContainsFunc(h.rules, func(r admission.RuleWithOperations) bool {
		return (slices.Contains(r.Operations, op) || slices.Contains(r.Operations, admission.OperationAll)) &&
			has(r.APIGroups, group, "*") && has(r.APIVersions, "v1", "*") && has(r.Resources, names...) &&
			(r.Scope == nil || *r.Scope == admission.AllScopes || *r.Scope == scope)
	})
}

func (h hook) inNamespace(s *cluster.State, name string) bool {
	set := labels.Set{core.LabelMetadataName: name} // Kubernetes sets this on every namespace
	for _, n := range s.Namespaces {
		if n.Name == name {
			set = n.Labels
		}
	}
	return selects(h.namespaces, set)
}

// selects treats a missing selector as matching everything, as webhooks do.
func selects(selector *meta.LabelSelector, set labels.Set) bool {
	if selector == nil {
		return true
	}
	m, err := meta.LabelSelectorAsSelector(selector)
	return err == nil && m.Matches(set)
}
