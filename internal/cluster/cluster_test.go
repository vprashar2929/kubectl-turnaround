package cluster

import (
	"context"
	"encoding/base64"
	"encoding/pem"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"testing"
)

func TestReadOnlySendsGets(t *testing.T) {
	interrupt := func() {}
	server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet {
			t.Errorf("sent %s %s", r.Method, r.URL.Path)
		}
		w.Header().Set("Content-Type", "application/json")
		w.Header().Set("Date", "Tue, 29 Dec 2026 10:00:00 GMT")
		switch r.URL.Path {
		case "/api/v1/namespaces/kube-system":
			_, _ = fmt.Fprint(w, `{"kind":"Namespace","apiVersion":"v1","metadata":{"name":"kube-system","uid":"cluster-1"}}`)
		case "/api/v1/pods":
			w.WriteHeader(http.StatusForbidden)
			_, _ = fmt.Fprint(w, `{"kind":"Status","apiVersion":"v1","status":"Failure","reason":"Forbidden for token=secret","message":"pods is forbidden for token=secret","code":403}`)
		case "/api/v1/nodes":
			interrupt()
			_, _ = fmt.Fprint(w, `{"kind":"NodeList","apiVersion":"v1","items":[{"metadata":{"name":"n1"}}]}`)
		default:
			_, _ = fmt.Fprint(w, `{"items":[]}`)
		}
	}))
	defer server.Close()
	ca := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: server.Certificate().Raw})
	path := filepath.Join(t.TempDir(), "config")
	config := fmt.Sprintf(`apiVersion: v1
kind: Config
current-context: lab
contexts: [{name: lab, context: {cluster: lab, user: me}}]
clusters: [{name: lab, cluster: {server: %q, certificate-authority-data: %s}}]
users: [{name: me, user: {token: secret}}]
`, server.URL, base64.StdEncoding.EncodeToString(ca))
	if err := os.WriteFile(path, []byte(config), 0o600); err != nil {
		t.Fatal(err)
	}

	s, err := Read(t.Context(), path, "")
	if err != nil {
		t.Fatal(err)
	}
	if s.Context != "lab" || s.UID != "cluster-1" || len(s.Nodes) != 1 {
		t.Errorf("read context=%q uid=%q nodes=%d", s.Context, s.UID, len(s.Nodes))
	}
	if len(s.Unread) != 1 || s.Unread["Pod"] != "forbidden" {
		t.Errorf("unread = %v, want only Pod", s.Unread)
	}
	if s.Now.Format("15:04") != "10:00" || s.CertExpiry.IsZero() {
		t.Errorf("server clock %s, certificate expiry %s", s.Now, s.CertExpiry)
	}
	if _, err := Read(t.Context(), path, "missing"); err == nil {
		t.Error("accepted a context that does not exist")
	}

	ctx, cancel := context.WithCancel(t.Context())
	interrupt = cancel
	if _, err := Read(ctx, path, ""); err == nil {
		t.Error("an interrupted read passed for a complete one")
	}

	post, _ := http.NewRequest(http.MethodPost, server.URL, nil)
	if _, err := (readOnly{server.Client().Transport, &State{}}).RoundTrip(post); err == nil {
		t.Error("allowed a POST")
	}
}
