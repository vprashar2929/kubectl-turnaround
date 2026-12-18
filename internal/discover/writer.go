package discover

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"

	"github.com/vprashar2929/kubectl-turnaround/internal/run"
	core "k8s.io/api/core/v1"
	policy "k8s.io/api/policy/v1"
	meta "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
)

// The reader cannot call these methods. The execution credential is checked
// against the same trusted API endpoint, CA and kube-system UID.
type Writer struct{ c *client }

func OpenWriter(ctx context.Context, p run.Plan, config string) (*Writer, error) {
	c, err := api(p.Inventory, config)
	var ns core.Namespace
	if err != nil || c.ca != p.CAHash || c.request(ctx, "/api/v1/namespaces/kube-system", nil, &ns) != nil || string(ns.UID) != p.ClusterUID {
		return nil, errors.New("execution cluster identity mismatch")
	}
	return &Writer{c}, nil
}

// A definite refusal is different from a lost response or a server timeout.
var ErrRefused = errors.New("request refused")

func (w *Writer) send(ctx context.Context, method, path, content string, body any) error {
	data, err := json.Marshal(body)
	if err != nil {
		return err
	}
	req, err := http.NewRequestWithContext(ctx, method, w.c.endpoint+path, bytes.NewReader(data))
	if err != nil {
		return errors.New("invalid API path")
	}
	req.Header.Set("Content-Type", content)
	resp, err := w.c.hc.Do(req)
	if err != nil {
		return errors.New("API outcome unknown, inspect the pending operation")
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode/100 != 2 {
		if resp.StatusCode/100 == 4 && resp.StatusCode != http.StatusRequestTimeout {
			return fmt.Errorf("%s %s: %w (HTTP %d)", method, path, ErrRefused, resp.StatusCode)
		}
		return fmt.Errorf("%s %s outcome unknown (HTTP %d)", method, path, resp.StatusCode)
	}
	return nil
}

// A resourceVersion match covers the marker and field observed together.
// Clearing just our annotation preserves all other keys.
func (w *Writer) Patch(ctx context.Context, t run.Target, rv, id string, undo bool) error {
	value := t.After
	if undo {
		value = t.Before
	}
	return w.patch(ctx, t, rv, id, undo, value)
}

// PatchMarker changes only the annotation. A successful conditional update invalidates
// a delayed forward patch which still refers to the original resourceVersion.
func (w *Writer) PatchMarker(ctx context.Context, t run.Target, rv, id string, remove bool) error {
	return w.patch(ctx, t, rv, id, remove, "")
}

func (w *Writer) patch(ctx context.Context, t run.Target, rv, id string, undo bool, value string) error {
	var path, field string
	switch t.Kind {
	case "Node":
		path = "/api/v1/nodes/" + t.Name
		field = "unschedulable"
	case "Deployment":
		path = "/apis/apps/v1/namespaces/" + t.Namespace + "/deployments/" + t.Name
		field = "replicas"
	case "CronJob":
		path = "/apis/batch/v1/namespaces/" + t.Namespace + "/cronjobs/" + t.Name
		field = "suspend"
	default:
		return errors.New("unsupported patch target")
	}
	if rv == "" || t.UID == "" || id == "" {
		return errors.New("missing patch precondition")
	}
	var marker any = id
	if undo {
		marker = nil
	}
	body := map[string]any{
		"metadata": map[string]any{"uid": t.UID, "resourceVersion": rv, "annotations": map[string]any{run.Marker: marker}},
	}
	if value != "" {
		body["spec"] = map[string]any{field: json.RawMessage(value)}
	}
	return w.send(ctx, http.MethodPatch, path, "application/merge-patch+json", body)
}

func (w *Writer) Evict(ctx context.Context, t run.Target, rv string) error {
	if t.Kind != "Pod" || t.UID == "" || rv == "" {
		return errors.New("missing Pod identity")
	}
	uid := types.UID(t.UID)
	req := policy.Eviction{
		TypeMeta:      meta.TypeMeta{Kind: "Eviction", APIVersion: "policy/v1"},
		ObjectMeta:    meta.ObjectMeta{Name: t.Name, Namespace: t.Namespace},
		DeleteOptions: &meta.DeleteOptions{Preconditions: &meta.Preconditions{UID: &uid, ResourceVersion: &rv}},
	}
	return w.send(ctx, http.MethodPost, "/api/v1/namespaces/"+t.Namespace+"/pods/"+t.Name+"/eviction", "application/json", req)
}
