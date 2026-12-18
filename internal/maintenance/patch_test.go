package maintenance

import (
	"testing"

	"github.com/vprashar2929/kubectl-turnaround/internal/discover"
	"github.com/vprashar2929/kubectl-turnaround/internal/run"
	apps "k8s.io/api/apps/v1"
	meta "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
)

// A restart may see either side of an unacknowledged write. A replica
// count alone must never authorize restoration of a different owner's work.
func TestInterruptedPatchOwnership(t *testing.T) {
	op := run.Operation{Target: run.Target{Kind: "Deployment", Namespace: "orders", Name: "web", UID: "original", Before: "1", After: "0"}}
	for _, tc := range []struct {
		state, uid, owner string
		replicas          int32
		allowed           bool
	}{
		{"Applying", "original", "", 1, true},
		{"Applying", "original", "us", 0, true},
		{"Applying", "original", "", 0, false},
		{"Cancelling", "original", "us", 1, true},
		{"Cancelling", "original", "us", 0, true},
		{"Cancelling", "original", "someone-else", 1, false},
		{"Applied", "original", "", 1, false},
		{"Applied", "original", "us", 2, false},
		{"Restoring", "original", "us", 0, true},
		{"Restoring", "original", "", 1, true},
		{"Restoring", "original", "someone-else", 0, false},
		{"Restoring", "recreated", "us", 0, false},
		{"Restored", "original", "us", 0, false},
	} {
		d := apps.Deployment{ObjectMeta: meta.ObjectMeta{Namespace: "orders", Name: "web", UID: types.UID(tc.uid)}}
		d.Spec.Replicas = &tc.replicas
		if tc.owner != "" {
			d.Annotations = map[string]string{run.Marker: tc.owner}
		}
		op.State = tc.state
		err := validateOwnership("us", discover.State{Deployments: []apps.Deployment{d}}, []run.Operation{op})
		if (err == nil) != tc.allowed {
			t.Errorf("%+v: %v", tc, err)
		}
	}
}
