package benchmark

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"sync"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	k8stypes "k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/kubernetes"
)

type holdBind struct {
	timing string
	path   string

	mu   sync.Mutex
	used bool
}

type HoldRecord struct {
	Timing            string `json:"timing"`
	Pod               string `json:"pod"`
	Namespace         string `json:"namespace"`
	Node              string `json:"node"`
	SourceCluster     string `json:"source_cluster,omitempty"`
	TargetCluster     string `json:"target_cluster,omitempty"`
	Moved             bool   `json:"moved"`
	RegionAtBooking   string `json:"region_used_at_booking"`
	RegionReadBooked  string `json:"region_read_after_booking"`
	RegionAtBind      string `json:"region_read_at_bind"`
	RegionAfterBind   string `json:"region_read_after_bind"`
	Patched           bool   `json:"label_changed"`
	PatchError        string `json:"label_change_error,omitempty"`
	ReadError         string `json:"read_error,omitempty"`
	BindAccepted      bool   `json:"bind_accepted"`
	BindError         string `json:"bind_error,omitempty"`
	TimeBooked        string `json:"time_read_after_booking"`
	TimePatched       string `json:"time_label_changed,omitempty"`
	TimeBindSent      string `json:"time_bind_sent"`
	TimeBindReturned  string `json:"time_bind_returned"`
	PatchToBindMillis int64  `json:"label_change_to_bind_ms,omitempty"`
}

const holdRegion = "United-States"

func newHoldBind(timing, path string) (*holdBind, error) {
	switch timing {
	case "":
		return nil, nil
	case "none", "before", "after":
	default:
		return nil, fmt.Errorf("--hold-bind must be none, before or after, not %q", timing)
	}
	if path == "" {
		return nil, fmt.Errorf("--hold-bind needs --hold-bind-out")
	}
	return &holdBind{timing: timing, path: path}, nil
}

func (h *holdBind) claim(residencyBound bool) bool {
	if h == nil || !residencyBound {
		return false
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.used {
		return false
	}
	h.used = true
	return true
}

func nodeRegion(c kubernetes.Interface, node string) (string, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	n, err := c.CoreV1().Nodes().Get(ctx, node, metav1.GetOptions{})
	if err != nil {
		return "", err
	}
	return n.Labels["region"], nil
}

func patchNodeRegion(c kubernetes.Interface, node, region string) error {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	body := []byte(fmt.Sprintf(`{"metadata":{"labels":{"region":%q}}}`, region))
	_, err := c.CoreV1().Nodes().Patch(ctx, node, k8stypes.MergePatchType, body, metav1.PatchOptions{})
	return err
}

func stamp(t time.Time) string { return t.UTC().Format(time.RFC3339Nano) }

func (r *HoldRecord) noteRead(err error) {
	if err != nil && r.ReadError == "" {
		r.ReadError = err.Error()
	}
}

func (h *holdBind) beforeBind(c kubernetes.Interface, r *HoldRecord) {
	var err error
	r.Timing = h.timing
	r.RegionReadBooked, err = nodeRegion(c, r.Node)
	r.noteRead(err)
	r.TimeBooked = stamp(time.Now())
	var patched time.Time
	if h.timing == "before" {
		if err := patchNodeRegion(c, r.Node, holdRegion); err != nil {
			r.PatchError = err.Error()
		} else {
			r.Patched = true
			patched = time.Now()
			r.TimePatched = stamp(patched)
		}
	}
	r.RegionAtBind, err = nodeRegion(c, r.Node)
	r.noteRead(err)
	sent := time.Now()
	r.TimeBindSent = stamp(sent)
	if !patched.IsZero() {
		r.PatchToBindMillis = sent.Sub(patched).Milliseconds()
	}
}

func (h *holdBind) afterBind(c kubernetes.Interface, r *HoldRecord, bindErr error) {
	r.TimeBindReturned = stamp(time.Now())
	r.BindAccepted = bindErr == nil
	if bindErr != nil {
		r.BindError = bindErr.Error()
	}
	if h.timing == "after" && bindErr == nil {
		if err := patchNodeRegion(c, r.Node, holdRegion); err != nil {
			r.PatchError = err.Error()
		} else {
			r.Patched = true
			r.TimePatched = stamp(time.Now())
		}
	}
	var err error
	r.RegionAfterBind, err = nodeRegion(c, r.Node)
	r.noteRead(err)
	b, _ := json.Marshal(r)
	if err := os.WriteFile(h.path, append(b, '\n'), 0o644); err != nil {
		fmt.Printf("  hold-bind: could not write %s: %v\n", h.path, err)
	}
}
