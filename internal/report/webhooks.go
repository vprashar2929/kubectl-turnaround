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
}

func hooks(s *cluster.State) (all []hook) {
	closed := func(p *admission.FailurePolicyType) bool { return p == nil || *p == admission.Fail }
	for _, c := range s.Mutating {
		for _, h := range c.Webhooks {
			all = append(all, hook{"MutatingWebhook", c.Name + "/" + h.Name, closed(h.FailurePolicy), h.ClientConfig, h.Rules, h.NamespaceSelector, h.ObjectSelector, h.MatchConditions})
		}
	}
	for _, c := range s.Validating {
		for _, h := range c.Webhooks {
			all = append(all, hook{"ValidatingWebhook", c.Name + "/" + h.Name, closed(h.FailurePolicy), h.ClientConfig, h.Rules, h.NamespaceSelector, h.ObjectSelector, h.MatchConditions})
		}
	}
	return all
}

func hookItems(s *cluster.State) (items []Item) {
	for _, h := range hooks(s) {
		i := Item{Kind: h.kind, Name: h.name, State: "ignores failures", Healthy: true, Scope: h.scope()}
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

// scope changes when someone narrows or widens what the webhook covers.
func (h hook) scope() string {
	data, _ := json.Marshal([]any{h.rules, h.namespaces, h.objects, h.conditions})
	return fmt.Sprintf("%x", sha256.Sum256(data))[:12]
}

func (h hook) caveat() string {
	if len(h.conditions) == 0 {
		return ""
	}
	return " Its matchConditions may exclude some of these. Turnaround does not evaluate them."
}

// stuck explains what a webhook without a backend may be holding up.
func (h hook) stuck(s *cluster.State, pods []core.Pod) string {
	blocks := h.blocks(s, pods)
	if len(blocks) == 0 {
		return ""
	}
	return "While " + h.service() + " is down, it can block " + strings.Join(blocks, " and ") + "." + h.caveat() +
		" If their errors name this webhook, set its failurePolicy to Ignore until they are running, then back to Fail."
}

func (h hook) service() string { return h.client.Service.Namespace + "/" + h.client.Service.Name }

// external names a backend that is not a set of Pods: a URL, or a Service
// without a selector.
func (h hook) external(s *cluster.State) string {
	if h.client.Service == nil {
		return host(h.client.URL)
	}
	for _, svc := range s.Services {
		if svc.Namespace == h.client.Service.Namespace && svc.Name == h.client.Service.Name && len(svc.Spec.Selector) == 0 {
			return h.service()
		}
	}
	return ""
}

// backend finds the Pods behind the webhook, including finished ones, whose
// labels still show what a replacement looks like.
func (h hook) backend(s *cluster.State) (pods []core.Pod, known bool) {
	if h.external(s) != "" || s.Unread["Service"] != "" || s.Unread["Pod"] != "" {
		return nil, false
	}
	for _, svc := range s.Services {
		if svc.Namespace != h.client.Service.Namespace || svc.Name != h.client.Service.Name {
			continue
		}
		for _, p := range s.Pods {
			if p.Namespace == svc.Namespace && labels.SelectorFromSet(svc.Spec.Selector).Matches(labels.Set(p.Labels)) {
				pods = append(pods, p)
			}
		}
	}
	return pods, true
}

// blocks lists what a cold start needs that this webhook must approve first.
func (h hook) blocks(s *cluster.State, backend []core.Pod) (what []string) {
	if h.matches("", "pods", admission.Create) {
		covers := func(p core.Pod) bool { // static Pods start without approval
			return p.Annotations[core.MirrorPodAnnotationKey] == "" && selects(h.objects, p.Labels) && h.inNamespace(s, p.Namespace)
		}
		if slices.ContainsFunc(backend, covers) {
			what = append(what, "its own replacement Pods")
		} else if len(backend) == 0 && h.inNamespace(s, h.client.Service.Namespace) {
			what = append(what, "possibly its own replacement Pods")
		}
		var system []string
		for _, p := range s.Pods {
			own := slices.ContainsFunc(backend, func(b core.Pod) bool { return b.Namespace == p.Namespace && b.Name == p.Name })
			// Networking and DNS often run outside kube-system, with these priorities.
			critical := p.Namespace == meta.NamespaceSystem || strings.HasPrefix(p.Spec.PriorityClassName, "system-")
			if critical && !own && !slices.Contains(system, p.Namespace) && covers(p) {
				system = append(system, p.Namespace)
			}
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
