package discover

import (
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"encoding/pem"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/vprashar2929/kubectl-turnaround/internal/inventory"
	"github.com/vprashar2929/kubectl-turnaround/internal/run"
	auth "k8s.io/api/authorization/v1"
)

func TestReadOnlyAPI(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet {
			t.Errorf("discovery attempted %s %s", r.Method, r.URL.Path)
		}
		switch r.URL.Path {
		case "/expired/readyz":
			http.Error(w, "expired", http.StatusUnauthorized)
		case "/readyz":
			_, _ = fmt.Fprint(w, "ok")
		case "/api/v1/namespaces/kube-system":
			_, _ = fmt.Fprint(w, `{"metadata":{"uid":"identity"}}`)
		case "/api/v1/pods":
			http.Error(w, "sensitive server detail", http.StatusForbidden)
		default:
			_, _ = fmt.Fprint(w, `{"items":[]}`)
		}
	}))
	defer server.Close()
	c := &client{hc: server.Client(), endpoint: server.URL}
	s := State{}
	s.cluster(t.Context(), c, false)
	if s.Namespace.UID != "identity" || len(s.Issues) != 1 || !strings.Contains(s.Issues[0].Reason, "403") {
		t.Fatal(s.Namespace.UID, s.Issues)
	}
	b, _ := json.Marshal(s.Issues)
	if strings.Contains(string(b), "sensitive") {
		t.Fatal("leaked response")
	}
	if c.request(t.Context(), "/api/v1/nodes", &auth.SelfSubjectAccessReview{}, nil) == nil {
		t.Fatal("accepted mutation path")
	}
	c.endpoint += "/expired"
	s = State{}
	s.cluster(t.Context(), c, true)
	if len(s.Issues) != 1 || !strings.Contains(s.Issues[0].Reason, "401") || s.Nodes != nil {
		t.Fatal("expected one authentication failure and no further discovery", s.Issues)
	}
}

func TestMissingIdentity(t *testing.T) {
	s := State{}
	s.inspect(t.Context(), inventory.Inventory{}, t.TempDir()+"/absent")
	if len(s.Issues) != 1 {
		t.Fatal("missing key passed")
	}
}

func TestExecutionIdentityAndReviews(t *testing.T) {
	// Never use a live kubeconfig. Exercise the actual execution client with
	// a private test CA and enforce the only two permitted request shapes.
	server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.Method + " " + r.URL.Path {
		case "GET /api/v1/namespaces/kube-system":
			_, _ = fmt.Fprint(w, `{"metadata":{"uid":"cluster"}}`)
		case "POST /apis/authorization.k8s.io/v1/selfsubjectaccessreviews":
			if r.Header.Get("Authorization") != "Bearer test" {
				t.Error("permission review switched away from the writer's identity")
			}
			var review auth.SelfSubjectAccessReview
			if err := json.NewDecoder(r.Body).Decode(&review); err != nil || review.Spec.ResourceAttributes == nil {
				t.Error("invalid review")
				http.Error(w, "invalid", 400)
				return
			}
			a := review.Spec.ResourceAttributes
			switch {
			case a.Verb == "patch" && a.Resource == "nodes":
				_, _ = fmt.Fprint(w, `{"status":{"allowed":true,"evaluationError":"sensitive authorizer detail"}}`)
			case a.Verb == "create" && a.Resource == "pods" && a.Subresource == "eviction":
				_, _ = fmt.Fprint(w, `{"status":{"allowed":true,"denied":true}}`)
			case a.Verb == "patch" && a.Group == "apps" && a.Resource == "deployments" && a.Namespace == "orders" && a.Name == "web":
				_, _ = fmt.Fprint(w, `{"status":{"allowed":true}}`)
			default:
				t.Error("unexpected access review")
			}
		default:
			t.Error("unexpected request", r.Method, r.URL.Path)
			http.Error(w, "unexpected", 400)
		}
	}))
	defer server.Close()
	cert := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: server.Certificate().Raw})
	path := filepath.Join(t.TempDir(), "reviewer")
	cfg := fmt.Sprintf(`apiVersion: v1
kind: Config
clusters:
- name: test
  cluster:
    server: %s
    certificate-authority-data: %s
users: [{name: reviewer, user: {token: test}}]
contexts: [{name: test, context: {cluster: test, user: reviewer}}]
current-context: test
`, server.URL, base64.StdEncoding.EncodeToString(cert))
	if err := os.WriteFile(path, []byte(cfg), 0600); err != nil {
		t.Fatal(err)
	}
	inv := inventory.Inventory{Workloads: []inventory.Workload{{Namespace: "orders", Name: "web", Kind: "Deployment"}}}
	inv.Kubernetes.Context = "test"
	inv.Kubernetes.APIEndpoint = server.URL
	s := State{APIEndpoint: server.URL, CAHash: fmt.Sprintf("%x", sha256.Sum256(cert))}
	s.Namespace.UID = "cluster"
	t.Setenv("KUBECONFIG", path)
	p := run.Plan{Inventory: inv, CAHash: s.CAHash, ClusterUID: "cluster"}
	access := NewSession(inv, Options{})
	if _, err := access.OpenWriter(t.Context(), p); err != nil {
		t.Fatal(err)
	}
	// Simulate a kubeconfig change between opening the writer and replanning.
	if err := os.WriteFile(path, []byte(strings.Replace(cfg, "token: test", "token: changed", 1)), 0600); err != nil {
		t.Fatal(err)
	}
	s.permissions(t.Context(), access)
	if len(s.Issues) != 2 || !strings.Contains(s.Issues[0].Resource, "nodes") || !strings.Contains(s.Issues[1].Reason, "eviction") || strings.Contains(fmt.Sprint(s.Issues), "sensitive") {
		t.Fatal(s.Issues)
	}

	other := path + "-other"
	if err := os.WriteFile(other, []byte(strings.Replace(cfg, server.URL, server.URL+"/other", 1)), 0600); err != nil {
		t.Fatal(err)
	}
	for _, o := range []Options{{Kubeconfig: other}, {ExecutionConfig: other}, {Kubeconfig: other, ExecutionConfig: path}, {Context: "missing"}} {
		if _, err := NewSession(inv, o).OpenWriter(t.Context(), p); err == nil {
			t.Fatal("opened writer for a different or missing target", o)
		}
	}
	p.CAHash = "different"
	if _, err := access.OpenWriter(t.Context(), p); err == nil {
		t.Fatal("accepted a changed cluster CA")
	}
	p.CAHash, p.ClusterUID = s.CAHash, "replaced"
	if _, err := access.OpenWriter(t.Context(), p); err == nil {
		t.Fatal("accepted a different cluster at the reviewed endpoint")
	}
}

func TestHealthStatus(t *testing.T) {
	server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != "GET" || r.Header.Get("Authorization") != "" {
			t.Error("unexpected health request")
		}
		switch r.URL.Path {
		case "/ok":
			w.WriteHeader(http.StatusNoContent)
		case "/redirect":
			http.Redirect(w, r, "/ok", http.StatusFound)
		case "/denied":
			http.Error(w, "sensitive body", http.StatusForbidden)
		default:
			t.Error("unexpected URL")
		}
	}))
	defer server.Close()
	for path, want := range map[string]int{"/ok": 204, "/redirect": 302, "/denied": 403} {
		if got := healthStatus(t.Context(), server.URL+path, server.Client().Transport); got != want {
			t.Fatalf("%s: %d", path, got)
		}
	}
	if healthStatus(t.Context(), "http://example.invalid", server.Client().Transport) != 0 {
		t.Fatal("insecure probe")
	}
}
