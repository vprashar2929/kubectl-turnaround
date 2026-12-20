// Package discover collects observations. Only an explicitly opened Writer can mutate Kubernetes.
package discover

import (
	"bufio"
	"bytes"
	"cmp"
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"os"
	"os/exec"
	"slices"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/vprashar2929/kubectl-turnaround/internal/host"
	"github.com/vprashar2929/kubectl-turnaround/internal/inventory"
	"github.com/vprashar2929/kubectl-turnaround/internal/run"
	"golang.org/x/crypto/ssh"
	"golang.org/x/crypto/ssh/knownhosts"
	adm "k8s.io/api/admissionregistration/v1"
	apps "k8s.io/api/apps/v1"
	auth "k8s.io/api/authorization/v1"
	autoscaling "k8s.io/api/autoscaling/v2"
	batch "k8s.io/api/batch/v1"
	coord "k8s.io/api/coordination/v1"
	core "k8s.io/api/core/v1"
	policy "k8s.io/api/policy/v1"
	meta "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/clientcmd"
)

type State struct {
	Context       string
	APIEndpoint   string
	Namespace     core.Namespace
	Nodes         []core.Node
	Leases        []coord.Lease
	Pods          []core.Pod
	Deployments   []apps.Deployment
	ReplicaSets   []apps.ReplicaSet
	StatefulSets  []apps.StatefulSet
	DaemonSets    []apps.DaemonSet
	CronJobs      []batch.CronJob
	Jobs          []batch.Job
	HPAs          []autoscaling.HorizontalPodAutoscaler
	Budgets       []policy.PodDisruptionBudget
	PVs           []core.PersistentVolume
	PVCs          []core.PersistentVolumeClaim
	Mutating      []adm.MutatingWebhookConfiguration
	Validating    []adm.ValidatingWebhookConfiguration
	Controllers   []meta.PartialObjectMetadata
	CRDs          []meta.PartialObjectMetadata
	Hosts         map[string]host.Observation
	Keys          map[string]string
	CAHash        string
	SnapshotSpace uint64
	HealthStatus  int
	Issues        []run.Issue
}

type Options struct{ Kubeconfig, Context, ExecutionConfig, Key string }

type client struct {
	hc                        *http.Client
	contextName, endpoint, ca string
}

func api(inv inventory.Inventory, path, name string) (*client, error) {
	rules := clientcmd.NewDefaultClientConfigLoadingRules()
	rules.MigrationRules = nil // Inspection must never rewrite the operator's files.
	rules.ExplicitPath = path
	raw, err := rules.Load()
	if err != nil {
		return nil, errors.New("cannot read kubeconfig")
	}
	name = cmp.Or(name, raw.CurrentContext)
	ctx := raw.Contexts[name]
	if name == "" || ctx == nil {
		return nil, errors.New("no matching context, check --context or current-context")
	}
	if inv.Kubernetes.Context != "" && inv.Kubernetes.Context != name {
		return nil, errors.New("selected context differs from inventory")
	}
	cluster := raw.Clusters[ctx.Cluster]
	user := raw.AuthInfos[ctx.AuthInfo]
	if cluster == nil || !inventory.ValidEndpoint(cluster.Server) || cluster.InsecureSkipTLSVerify || cluster.ProxyURL != "" {
		return nil, errors.New("a trusted HTTPS endpoint without a proxy is required")
	}
	if inv.Kubernetes.APIEndpoint != "" && inv.Kubernetes.APIEndpoint != cluster.Server {
		return nil, errors.New("API endpoint differs from inventory or saved plan")
	}
	if user == nil || user.Exec != nil || user.AuthProvider != nil || user.Impersonate != "" {
		return nil, errors.New("use static credentials (exec plugins, auth providers and impersonation are unsupported)")
	}
	cfg, e := clientcmd.NewNonInteractiveClientConfig(*raw, name, &clientcmd.ConfigOverrides{}, nil).ClientConfig()
	if e != nil {
		return nil, errors.New("invalid kubeconfig")
	}
	if e = rest.LoadTLSFiles(cfg); e != nil || len(cfg.CAData) == 0 {
		return nil, errors.New("a valid CA is required")
	}
	if cfg.BearerToken == "" && cfg.BearerTokenFile == "" && cfg.Username == "" && len(cfg.CertData) == 0 {
		return nil, errors.New("the selected user has no static Kubernetes credentials")
	}
	cfg.Timeout = 12 * time.Second
	cfg.Proxy = func(*http.Request) (*url.URL, error) { return nil, nil }
	hc, e := rest.HTTPClientFor(cfg)
	if e != nil {
		return nil, errors.New("cannot initialize trusted client")
	}
	hc.CheckRedirect = noRedirect
	return &client{hc, name, cfg.Host, fmt.Sprintf("%x", sha256.Sum256(cfg.CAData))}, nil
}

func (o Options) executionClient(ctx context.Context, inv inventory.Inventory, ca, uid string) (*client, error) {
	checked := func(path, name string) (*client, error) {
		c, err := api(inv, path, name)
		if err != nil {
			return nil, err
		}
		if c.ca != ca {
			return nil, errors.New("cluster CA mismatch")
		}
		var ns core.Namespace
		if c.request(ctx, "/api/v1/namespaces/kube-system", nil, &ns) != nil || uid == "" || string(ns.UID) != uid {
			return nil, errors.New("cannot verify kube-system UID against the inspected cluster")
		}
		return c, nil
	}
	c, err := checked(o.Kubeconfig, o.Context)
	if err != nil || o.ExecutionConfig == "" {
		return c, err
	}
	// The separate file selects its own current context under the same constraints.
	return checked(o.ExecutionConfig, "")
}

func (c *client) url(path string) string { return strings.TrimSuffix(c.endpoint, "/") + path }

func noRedirect(_ *http.Request, _ []*http.Request) error { return http.ErrUseLastResponse }

func (c *client) request(ctx context.Context, path string, in *auth.SelfSubjectAccessReview, out any) error {
	method := http.MethodGet
	var body io.Reader
	if in != nil {
		if path != "/apis/authorization.k8s.io/v1/selfsubjectaccessreviews" {
			return errors.New("unsupported operation")
		}
		method = http.MethodPost
		b, _ := json.Marshal(in)
		body = bytes.NewReader(b)
	}
	req, e := http.NewRequestWithContext(ctx, method, c.url(path), body)
	if e != nil {
		return errors.New("invalid endpoint")
	}
	req.Header.Set("Accept", "application/json")
	if in != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	resp, e := c.hc.Do(req)
	if e != nil {
		return errors.New("request failed or timed out")
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode/100 != 2 {
		return fmt.Errorf("HTTP %d", resp.StatusCode)
	}
	if out != nil && json.NewDecoder(io.LimitReader(resp.Body, 64<<20)).Decode(out) != nil {
		return errors.New("invalid or oversized response")
	}
	return nil
}

func (s *State) unknown(path, reason string) {
	s.Issues = append(s.Issues, run.Issue{Resource: path, Reason: "unknown: " + reason, Remedy: "restore access or supply missing evidence and re-plan"})
}

func list[T any](ctx context.Context, c *client, s *State, path string, items *[]T) {
	var result struct {
		Items    []T
		Metadata meta.ListMeta
	}
	if err := c.request(ctx, path, nil, &result); err != nil {
		s.unknown(path, err.Error())
		return
	}
	if result.Items == nil || result.Metadata.Continue != "" {
		s.unknown(path, "incomplete list")
		return
	}
	*items = result.Items
}

func (s *State) cluster(ctx context.Context, c *client, preview bool) {
	s.Context, s.APIEndpoint, s.CAHash = c.contextName, c.endpoint, c.ca
	if err := c.request(ctx, "/readyz", nil, nil); err != nil {
		s.unknown("API readiness", err.Error())
	}
	if err := c.request(ctx, "/api/v1/namespaces/kube-system", nil, &s.Namespace); err != nil {
		s.unknown("cluster identity", err.Error())
	} else if s.Namespace.UID == "" {
		s.unknown("cluster identity", "missing kube-system UID")
	}
	if !preview && len(s.Issues) > 0 {
		return
	}
	list(ctx, c, s, "/api/v1/nodes", &s.Nodes)
	list(ctx, c, s, "/apis/apps/v1/deployments", &s.Deployments)
	list(ctx, c, s, "/apis/apps/v1/daemonsets", &s.DaemonSets)
	list(ctx, c, s, "/apis/apps/v1/statefulsets", &s.StatefulSets)
	list(ctx, c, s, "/apis/batch/v1/cronjobs", &s.CronJobs)
	list(ctx, c, s, "/api/v1/persistentvolumeclaims", &s.PVCs)
	if preview {
		return
	}
	list(ctx, c, s, "/apis/coordination.k8s.io/v1/namespaces/kube-node-lease/leases", &s.Leases)
	list(ctx, c, s, "/api/v1/pods", &s.Pods)
	list(ctx, c, s, "/api/v1/persistentvolumes", &s.PVs)
	list(ctx, c, s, "/api/v1/replicationcontrollers", &s.Controllers)
	list(ctx, c, s, "/apis/apps/v1/replicasets", &s.ReplicaSets)
	list(ctx, c, s, "/apis/batch/v1/jobs", &s.Jobs)
	list(ctx, c, s, "/apis/autoscaling/v2/horizontalpodautoscalers", &s.HPAs)
	list(ctx, c, s, "/apis/policy/v1/poddisruptionbudgets", &s.Budgets)
	list(ctx, c, s, "/apis/admissionregistration.k8s.io/v1/validatingwebhookconfigurations", &s.Validating)
	list(ctx, c, s, "/apis/admissionregistration.k8s.io/v1/mutatingwebhookconfigurations", &s.Mutating)
	list(ctx, c, s, "/apis/apiextensions.k8s.io/v1/customresourcedefinitions", &s.CRDs)
}

func (s *State) permissions(ctx context.Context, inv inventory.Inventory, o Options) {
	inv.Kubernetes.APIEndpoint = s.APIEndpoint
	c, e := o.executionClient(ctx, inv, s.CAHash, string(s.Namespace.UID))
	if e != nil {
		s.unknown("execution access", e.Error())
		return
	}
	review := func(a auth.ResourceAttributes) {
		q := auth.SelfSubjectAccessReview{TypeMeta: meta.TypeMeta{APIVersion: "authorization.k8s.io/v1", Kind: "SelfSubjectAccessReview"}, Spec: auth.SelfSubjectAccessReviewSpec{ResourceAttributes: &a}}
		var out auth.SelfSubjectAccessReview
		if c.request(ctx, "/apis/authorization.k8s.io/v1/selfsubjectaccessreviews", &q, &out) != nil || !out.Status.Allowed || out.Status.Denied || out.Status.EvaluationError != "" {
			resource := strings.Trim(a.Namespace+"/"+a.Resource+"/"+a.Name, "/")
			action := strings.TrimSpace(a.Verb + " " + a.Subresource)
			s.Issues = append(s.Issues, run.Issue{Resource: resource, Reason: "cannot confirm " + action + " permission", Remedy: "check RBAC or supply an authorized --execution-kubeconfig for this cluster"})
		}
	}
	review(auth.ResourceAttributes{Verb: "patch", Resource: "nodes"})
	review(auth.ResourceAttributes{Verb: "create", Resource: "pods", Subresource: "eviction"})
	for _, w := range inv.Workloads {
		a := auth.ResourceAttributes{Verb: "patch", Namespace: w.Namespace, Resource: "deployments", Group: "apps", Name: w.Name}
		if w.Kind == "CronJob" {
			a.Resource = "cronjobs"
			a.Group = "batch"
		}
		review(a)
	}
}

func Observe(ctx context.Context, i inventory.Inventory, o Options, offline ...string) State {
	s := State{Hosts: map[string]host.Observation{}, Keys: map[string]string{}}
	c, e := api(i, o.Kubeconfig, o.Context)
	if e != nil {
		s.unknown("kubeconfig", e.Error())
		return s
	}
	preview := len(i.ControlPlanes) == 0 || o.Key == ""
	s.cluster(ctx, c, preview)
	if !preview && s.Namespace.UID != "" {
		s.inspect(ctx, i, o.Key, offline...)
	}
	return s
}

func Collect(ctx context.Context, i inventory.Inventory, o Options) State {
	s := Observe(ctx, i, o)
	if s.Namespace.UID == "" {
		return s
	}
	if len(i.ControlPlanes) != 0 || o.ExecutionConfig != "" {
		s.permissions(ctx, i, o)
	}
	if len(s.Hosts) == 0 {
		return s
	}
	if i.HealthCheck != "" {
		s.HealthStatus = Health(ctx, i.HealthCheck)
	}
	var fs syscall.Statfs_t
	if info, err := os.Stat(i.SnapshotStore); err == nil && info.IsDir() && syscall.Statfs(i.SnapshotStore, &fs) == nil {
		s.SnapshotSpace = uint64(fs.Bavail) * uint64(fs.Bsize)
	}
	if _, e := exec.LookPath("etcdutl"); e != nil {
		s.unknown("etcdutl", "tool missing from management host")
	}
	return s
}

func Health(ctx context.Context, endpoint string) int {
	return healthStatus(ctx, endpoint, &http.Transport{DisableKeepAlives: true})
}

// Health probes use system trust and receive no Kubernetes credentials.
// Do not follow redirects or retain any part of the response body.
func healthStatus(ctx context.Context, endpoint string, transport http.RoundTripper) int {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, endpoint, nil)
	if err != nil || req.URL.Scheme != "https" || req.URL.User != nil {
		return 0
	}
	hc := http.Client{Timeout: 5 * time.Second, CheckRedirect: noRedirect, Transport: transport}
	resp, err := hc.Do(req)
	if err != nil {
		return 0
	}
	_ = resp.Body.Close()
	return resp.StatusCode
}

func (s *State) inspect(ctx context.Context, i inventory.Inventory, path string, offline ...string) {
	key, e := os.ReadFile(path)
	if e != nil {
		s.unknown("SSH", "cannot read identity file")
		return
	}
	signer, e := ssh.ParsePrivateKey(key)
	if e != nil {
		s.unknown("SSH", "invalid key")
		return
	}
	pin, e := knownhosts.New(i.Machine.KnownHostsFile)
	if e != nil {
		s.unknown("SSH", "cannot load known hosts")
		return
	}
	var wg sync.WaitGroup
	var mu sync.Mutex
	for n, ip := range i.Hosts() {
		if slices.Contains(offline, n) {
			continue
		}
		wg.Go(func() {
			h, k, e := probe(ctx, ip, i.Machine.User, signer, pin)
			mu.Lock()
			defer mu.Unlock()
			if e != nil {
				var mismatch *knownhosts.KeyError
				if errors.As(e, &mismatch) {
					s.unknown(n, "SSH host key mismatch or missing pin")
				} else {
					s.unknown(n, "SSH authentication or inspect-v1 failed")
				}
				return
			}
			s.Hosts[n] = h
			s.Keys[n] = k
		})
	}
	wg.Wait()
}

func session(ctx context.Context, ip, user string, signer ssh.Signer, pin ssh.HostKeyCallback, timeout time.Duration, fn func(*ssh.Session) error) (string, error) {
	var key string
	addr := net.JoinHostPort(ip, "22")
	dial := net.Dialer{Timeout: 5 * time.Second}
	conn, e := dial.DialContext(ctx, "tcp", addr)
	if e != nil {
		return key, e
	}
	defer func() { _ = conn.Close() }()
	stop := context.AfterFunc(ctx, func() { _ = conn.Close() })
	defer stop()
	if e = conn.SetDeadline(time.Now().Add(timeout)); e != nil {
		return key, e
	}
	cfg := ssh.ClientConfig{HostKeyAlgorithms: []string{ssh.KeyAlgoED25519}, User: user, Auth: []ssh.AuthMethod{ssh.PublicKeys(signer)}, HostKeyCallback: func(name string, a net.Addr, k ssh.PublicKey) error {
		key = ssh.FingerprintSHA256(k)
		return pin(name, a, k)
	}}
	raw, ch, r, e := ssh.NewClientConn(conn, addr, &cfg)
	if e != nil {
		return key, e
	}
	c := ssh.NewClient(raw, ch, r)
	defer func() { _ = c.Close() }()
	sess, e := c.NewSession()
	if e != nil {
		return key, e
	}
	defer func() { _ = sess.Close() }()
	return key, fn(sess)
}

func probe(ctx context.Context, ip, user string, signer ssh.Signer, pin ssh.HostKeyCallback) (host.Observation, string, error) {
	var h host.Observation
	key, err := session(ctx, ip, user, signer, pin, 25*time.Second, func(sess *ssh.Session) error {
		pipe, e := sess.StdoutPipe()
		if e != nil {
			return e
		}
		if e = sess.Start("inspect-v1"); e != nil {
			return e
		}
		data, e := io.ReadAll(io.LimitReader(pipe, 65537))
		if e != nil || len(data) > 65536 || json.Unmarshal(data, &h) != nil {
			return errors.New("invalid helper response")
		}
		return sess.Wait()
	})
	return h, key, err
}

func dedicated(ctx context.Context, p run.Plan, n run.Node, identity string, timeout time.Duration, fn func(*ssh.Session) error) error {
	key, err := os.ReadFile(identity)
	if err != nil {
		return errors.New("cannot read dedicated SSH identity")
	}
	signer, err := ssh.ParsePrivateKey(key)
	if err != nil {
		return errors.New("invalid dedicated SSH identity")
	}
	pin := func(_ string, _ net.Addr, key ssh.PublicKey) error {
		if ssh.FingerprintSHA256(key) != n.SSHKey {
			return errors.New("approved host key changed")
		}
		return nil
	}
	_, err = session(ctx, n.Address, p.Inventory.Machine.User, signer, pin, timeout, fn)
	return err
}

// PowerOff fences the exact boot over direct SSH. Only the bound, forced
// command can complete the handshake. Persist intent before sending any input.
func PowerOff(ctx context.Context, p run.Plan, n run.Node, identity string, intent func() error) error {
	return dedicated(ctx, p, n, identity, 15*time.Second, func(sess *ssh.Session) error {
		in, err := sess.StdinPipe()
		if err != nil {
			return err
		}
		out, err := sess.StdoutPipe()
		if err != nil {
			return err
		}
		if err = sess.Start("poweroff-v1"); err != nil {
			return err
		}
		line, err := bufio.NewReader(io.LimitReader(out, 256)).ReadString('\n')
		if err != nil || line != "poweroff-v1 "+n.MachineID+" "+n.BootID+"\n" {
			return errors.New("power helper or approved machine and boot do not match")
		}
		if err = ctx.Err(); err != nil {
			return err
		}
		if err = intent(); err != nil {
			return err
		}
		if err = json.NewEncoder(in).Encode(host.PowerRequest{MachineID: n.MachineID, BootID: n.BootID}); err != nil {
			return err
		}
		if err = in.Close(); err != nil {
			return err
		}
		return sess.Wait()
	})
}

// The remote SHA-256 precedes the snapshot bytes on the authenticated stream.
func Export(ctx context.Context, p run.Plan, n run.Node, identity string, w io.Writer) ([32]byte, error) {
	var digest [32]byte
	err := dedicated(ctx, p, n, identity, 2*time.Minute, func(sess *ssh.Session) error {
		req, _ := json.Marshal(host.SnapshotRequest{MachineID: n.MachineID, BootID: n.BootID, Cluster: p.EtcdID, Member: n.MemberID})
		sess.Stdin = bytes.NewReader(req)
		pipe, e := sess.StdoutPipe()
		if e != nil {
			return e
		}
		if e = sess.Start("snapshot-v1"); e != nil {
			return e
		}
		if _, e = io.ReadFull(pipe, digest[:]); e != nil {
			return e
		}
		if _, e = io.Copy(w, pipe); e != nil {
			return e
		}
		return sess.Wait()
	})
	return digest, err
}
