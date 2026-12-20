package benchmark

import (
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"testing"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes/fake"
)

func holdTrial(t *testing.T, timing string, bindErr error) HoldRecord {
	t.Helper()
	c := fake.NewSimpleClientset(&corev1.Node{ObjectMeta: metav1.ObjectMeta{
		Name: "w1", Labels: map[string]string{"region": "Europe"}}})
	out := filepath.Join(t.TempDir(), "rec.json")
	h, err := newHoldBind(timing, out)
	if err != nil {
		t.Fatal(err)
	}
	if !h.claim(true) {
		t.Fatal("the first residency-bound pod was not claimed")
	}
	r := &HoldRecord{Pod: "p", Node: "w1", RegionAtBooking: "Europe"}
	h.beforeBind(c, r)
	h.afterBind(c, r, bindErr)
	b, err := os.ReadFile(out)
	if err != nil {
		t.Fatal(err)
	}
	var got HoldRecord
	if err := json.Unmarshal(b, &got); err != nil {
		t.Fatal(err)
	}
	return got
}

func TestHoldBindTimings(t *testing.T) {
	for _, tc := range []struct {
		timing, atBind, after string
		patched               bool
	}{
		{"none", "Europe", "Europe", false},
		{"before", holdRegion, holdRegion, true},
		{"after", "Europe", holdRegion, true},
	} {
		r := holdTrial(t, tc.timing, nil)
		if r.RegionReadBooked != "Europe" || r.RegionAtBind != tc.atBind || r.RegionAfterBind != tc.after ||
			r.Patched != tc.patched || !r.BindAccepted || r.ReadError != "" || r.PatchError != "" {
			t.Errorf("%s: got %+v", tc.timing, r)
		}
	}
}

func TestHoldBindAfterFailedBind(t *testing.T) {
	r := holdTrial(t, "after", errors.New("refused"))
	if r.Patched || r.BindAccepted || r.RegionAfterBind != "Europe" || r.BindError == "" {
		t.Errorf("got %+v", r)
	}
}

func TestHoldBindOnce(t *testing.T) {
	h, _ := newHoldBind("before", "x")
	if h.claim(false) {
		t.Error("claimed a pod without a residency requirement")
	}
	if !h.claim(true) || h.claim(true) {
		t.Error("must claim exactly one pod")
	}
	var off *holdBind
	if off.claim(true) {
		t.Error("a switch that is off claimed a pod")
	}
	if _, err := newHoldBind("sometimes", "x"); err == nil {
		t.Error("an unknown timing was accepted")
	}
	if _, err := newHoldBind("none", ""); err == nil {
		t.Error("a switch without an output file was accepted")
	}
}
