// Package cluster reads the state of a Kubernetes cluster. It never changes it.
package cluster

import (
	"context"
	"fmt"
	"net/http"
	"time"

	admission "k8s.io/api/admissionregistration/v1"
	apps "k8s.io/api/apps/v1"
	autoscaling "k8s.io/api/autoscaling/v2"
	batch "k8s.io/api/batch/v1"
	coordination "k8s.io/api/coordination/v1"
	core "k8s.io/api/core/v1"
	policy "k8s.io/api/policy/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	meta "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/clientcmd"
)

type State struct {
	Context    string
	UID        string            // of the kube-system namespace, which identifies the cluster
	Now        time.Time         // on the API server's clock
	CertExpiry time.Time         // of the certificate served at the API address
	Unread     map[string]string // kind to the reason it could not be listed

	Namespaces   []core.Namespace
	Nodes        []core.Node
	Leases       []coordination.Lease
	Pods         []core.Pod
	Services     []core.Service
	Claims       []core.PersistentVolumeClaim
	Deployments  []apps.Deployment
	ReplicaSets  []apps.ReplicaSet
	StatefulSets []apps.StatefulSet
	DaemonSets   []apps.DaemonSet
	CronJobs     []batch.CronJob
	Jobs         []batch.Job
	Autoscalers  []autoscaling.HorizontalPodAutoscaler
	Budgets      []policy.PodDisruptionBudget
	Mutating     []admission.MutatingWebhookConfiguration
	Validating   []admission.ValidatingWebhookConfiguration
}

// Read connects the way kubectl does, including login plugins.
func Read(ctx context.Context, kubeconfig, contextName string) (*State, error) {
	rules := clientcmd.NewDefaultClientConfigLoadingRules()
	rules.MigrationRules = nil // never rewrite the operator's files
	rules.ExplicitPath = kubeconfig
	loader := clientcmd.NewNonInteractiveDeferredLoadingClientConfig(rules, &clientcmd.ConfigOverrides{CurrentContext: contextName})
	cfg, err := loader.ClientConfig()
	if err != nil {
		return nil, err
	}
	s := &State{Context: contextName, Now: time.Now()}
	if raw, err := loader.RawConfig(); err == nil && contextName == "" {
		s.Context = raw.CurrentContext
	}
	cfg.Timeout = 30 * time.Second
	cfg.WarningHandler = rest.NoWarnings{}
	cfg.Wrap(func(next http.RoundTripper) http.RoundTripper { return readOnly{next, s} })
	client, err := kubernetes.NewForConfig(cfg)
	if err != nil {
		return nil, err
	}
	return s, s.collect(ctx, client)
}

// readOnly refuses every request that could change the cluster. It also notes
// the server's clock and certificate, which no API object reports.
type readOnly struct {
	next  http.RoundTripper
	state *State
}

func (t readOnly) RoundTrip(r *http.Request) (*http.Response, error) {
	if r.Method != http.MethodGet {
		return nil, fmt.Errorf("refused %s request: Turnaround only reads the cluster", r.Method)
	}
	resp, err := t.next.RoundTrip(r)
	if err != nil {
		return nil, err
	}
	if now, err := http.ParseTime(resp.Header.Get("Date")); err == nil {
		t.state.Now = now
	}
	if resp.TLS != nil && len(resp.TLS.PeerCertificates) > 0 {
		t.state.CertExpiry = resp.TLS.PeerCertificates[0].NotAfter
	}
	return resp, nil
}

func (s *State) collect(ctx context.Context, c kubernetes.Interface) error {
	system, err := c.CoreV1().Namespaces().Get(ctx, "kube-system", meta.GetOptions{})
	if err != nil {
		return fmt.Errorf("cannot read the cluster: %w", err)
	}
	s.UID = string(system.UID)
	s.Unread = map[string]string{}
	all := meta.ListOptions{}
	ok := func(kind string, err error) bool {
		if err != nil {
			// Our own words. The server's text can carry a URL or token, and this gets saved.
			s.Unread[kind] = "request failed"
			if apierrors.IsForbidden(err) {
				s.Unread[kind] = "forbidden"
			}
		}
		return err == nil
	}
	if l, err := c.CoreV1().Namespaces().List(ctx, all); ok("Namespace", err) {
		s.Namespaces = l.Items
	}
	if l, err := c.CoreV1().Nodes().List(ctx, all); ok("Node", err) {
		s.Nodes = l.Items
	}
	if l, err := c.CoreV1().Pods("").List(ctx, all); ok("Pod", err) {
		s.Pods = l.Items
	}
	if l, err := c.CoreV1().Services("").List(ctx, all); ok("Service", err) {
		s.Services = l.Items
	}
	if l, err := c.CoreV1().PersistentVolumeClaims("").List(ctx, all); ok("PersistentVolumeClaim", err) {
		s.Claims = l.Items
	}
	if l, err := c.AppsV1().Deployments("").List(ctx, all); ok("Deployment", err) {
		s.Deployments = l.Items
	}
	if l, err := c.AppsV1().ReplicaSets("").List(ctx, all); ok("ReplicaSet", err) {
		s.ReplicaSets = l.Items
	}
	if l, err := c.AppsV1().StatefulSets("").List(ctx, all); ok("StatefulSet", err) {
		s.StatefulSets = l.Items
	}
	if l, err := c.AppsV1().DaemonSets("").List(ctx, all); ok("DaemonSet", err) {
		s.DaemonSets = l.Items
	}
	if l, err := c.BatchV1().CronJobs("").List(ctx, all); ok("CronJob", err) {
		s.CronJobs = l.Items
	}
	if l, err := c.BatchV1().Jobs("").List(ctx, all); ok("Job", err) {
		s.Jobs = l.Items
	}
	if l, err := c.AutoscalingV2().HorizontalPodAutoscalers("").List(ctx, all); ok("HorizontalPodAutoscaler", err) {
		s.Autoscalers = l.Items
	}
	if l, err := c.PolicyV1().PodDisruptionBudgets("").List(ctx, all); ok("PodDisruptionBudget", err) {
		s.Budgets = l.Items
	}
	if l, err := c.AdmissionregistrationV1().MutatingWebhookConfigurations().List(ctx, all); ok("MutatingWebhook", err) {
		s.Mutating = l.Items
	}
	if l, err := c.AdmissionregistrationV1().ValidatingWebhookConfigurations().List(ctx, all); ok("ValidatingWebhook", err) {
		s.Validating = l.Items
	}
	// Last, so that slow lists above do not make the heartbeats look old.
	if l, err := c.CoordinationV1().Leases(core.NamespaceNodeLease).List(ctx, all); ok("Lease", err) {
		s.Leases = l.Items
	}
	return ctx.Err() // an interrupted read must not pass for a complete one
}
