package main

import (
	"bytes"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestPlanThenVerify(t *testing.T) {
	settle = 0
	suspended := []string{"false"} // one per read, the last one repeats
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Path {
		case "/api/v1/namespaces/kube-system":
			_, _ = fmt.Fprint(w, `{"metadata":{"name":"kube-system","uid":"cluster-1"}}`)
		case "/apis/batch/v1/cronjobs":
			_, _ = fmt.Fprintf(w, `{"items":[{"metadata":{"namespace":"shop","name":"nightly"},"spec":{"suspend":%s}}]}`, suspended[0])
			suspended = suspended[min(1, len(suspended)-1):]
		default:
			_, _ = fmt.Fprint(w, `{"items":[]}`)
		}
	}))
	defer server.Close()
	dir := t.TempDir()
	config, saved := filepath.Join(dir, "config"), filepath.Join(dir, "before.json")
	if err := os.WriteFile(config, []byte(`{"apiVersion":"v1","kind":"Config","current-context":"lab",
		"contexts":[{"name":"lab","context":{"cluster":"lab"}}],"clusters":[{"name":"lab","cluster":{"server":"`+server.URL+`"}}]}`), 0o600); err != nil {
		t.Fatal(err)
	}
	run := func(wantCode int, want string, args ...string) {
		t.Helper()
		var out bytes.Buffer
		code, err := execute(t.Context(), append(args, "--kubeconfig", config), &out, &out)
		if text := fmt.Sprint(out.String(), err); code != wantCode || !strings.Contains(text, want) {
			t.Errorf("%v: exit %d, want %d with %q\n%s", args, code, wantCode, want, text)
		}
	}
	run(0, "CronJob shop/nightly", "plan", "-o", saved)
	run(1, "file exists", "plan", "-o", saved)
	run(0, "Same as before: 1", "verify", "-f", saved)
	suspended = []string{"false", "true"} // a clean result that does not hold
	run(2, `was "active", now "suspended"`, "verify", "-f", saved)
	run(1, "needs -f", "verify")
	run(1, "not saved by a compatible version", "verify", "-f", config)
	run(1, "unknown command", "shutdown")
}
