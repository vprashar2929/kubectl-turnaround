package report

import (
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
	conditions bool
}

func hooks(s *cluster.State) (all []hook) {
	closed := func(p *admission.FailurePolicyType) bool { return p == nil || *p == admission.Fail }
	for _, c := range s.Mutating {
		for _, h := range c.Webhooks {
			all = append(all, hook{"MutatingWebhook", c.Name + "/" + h.Name, closed(h.FailurePolicy), h.ClientConfig, h.Rules, h.NamespaceSelector, h.ObjectSelector, len(h.MatchConditions) > 0})
		}
	}
	for _, c := range s.Validating {
		for _, h := range c.Webhooks {
			all = append(all, hook{"ValidatingWebhook", c.Name + "/" + h.Name, closed(h.FailurePolicy), h.ClientConfig, h.Rules, h.NamespaceSelector, h.ObjectSelector, len(h.MatchConditions) > 0})
		}
	}
	return all
}

func hookItems(s *cluster.State) (items []Item) {
	for _, h := range hooks(s) {
		i := Item{Kind: h.kind, Name: h.name, State: "ignores failures", Healthy: true}
		if h.failClosed {
			i.State = "fail-closed"
			if pods, known := h.backend(s); known {
				i.Healthy = slices.ContainsFunc(pods, podReady)
				i.State = "fail-closed, backend ready"
				if !i.Healthy {
					i.State = "fail-closed, no backend ready"
					i.Note = h.stuck(s, pods)
				}
			}
		}
		items = append(items, i)
	}
	return items
}

// stuck explains what a webhook without a backend is holding up.
func (h hook) stuck(s *cluster.State, pods []core.Pod) string {
	blocks := h.blocks(s, pods)
	if len(blocks) == 0 {
		return ""
	}
	return "While " + h.service() + " is down, it blocks " + strings.Join(blocks, " and ") +
		". If they do not recover, set its failurePolicy to Ignore until they are running, then back to Fail."
}

func (h hook) service() string { return h.client.Service.Namespace + "/" + h.client.Service.Name }

// backend finds the Pods behind the webhook. It is unknown for external
// URLs, Services without a selector and anything we could not list.
func (h hook) backend(s *cluster.State) (pods []core.Pod, known bool) {
	if h.client.Service == nil || s.Unread["Service"] != "" || s.Unread["Pod"] != "" {
		return nil, false
	}
	for _, svc := range s.Services {
		if svc.Namespace != h.client.Service.Namespace || svc.Name != h.client.Service.Name {
			continue
		}
		if len(svc.Spec.Selector) == 0 {
			return nil, false
		}
		for _, p := range s.Pods {
			if p.Namespace == svc.Namespace && !finished(p) && labels.SelectorFromSet(svc.Spec.Selector).Matches(labels.Set(p.Labels)) {
				pods = append(pods, p)
			}
		}
	}
	return pods, true
}

// blocks lists what a cold start needs that this webhook must approve first.
func (h hook) blocks(s *cluster.State, backend []core.Pod) (what []string) {
	if h.matches("", "pods", admission.Create) {
		ns := h.client.Service.Namespace
		// With no Pod left to inspect, only an object selector leaves doubt.
		if h.inNamespace(s, ns) && (len(backend) == 0 || slices.ContainsFunc(backend, func(p core.Pod) bool { return selects(h.objects, p.Labels) })) {
			what = append(what, "its own replacement Pods")
		}
		if ns != meta.NamespaceSystem && h.inNamespace(s, meta.NamespaceSystem) && slices.ContainsFunc(s.Pods, func(p core.Pod) bool {
			return p.Namespace == meta.NamespaceSystem && p.Annotations[core.MirrorPodAnnotationKey] == "" && selects(h.objects, p.Labels)
		}) {
			what = append(what, "new kube-system Pods such as DNS and kube-proxy")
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
