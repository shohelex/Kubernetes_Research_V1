package benchmark

import (
	"path/filepath"
	"testing"

	"github.com/shohelex/Kubernetes_Research_V1/pkg/auditlog"
	"github.com/shohelex/Kubernetes_Research_V1/pkg/generators"
	"github.com/shohelex/Kubernetes_Research_V1/pkg/scheduler"
	corev1 "k8s.io/api/core/v1"
)

var testBindStage bool

func withBindStage(t *testing.T) {
	t.Helper()
	testBindStage = true
	t.Cleanup(func() { testBindStage = false })
}

func TestBindStageSyncLogFailsClosed(t *testing.T) {
	withBindStage(t)
	rm, bound := runWithFailingLog(t, auditlog.Sync)
	if bound != 0 || rm.Scheduled != 0 || rm.AuditErrors == 0 {
		t.Fatalf("bind stage, sync with a failing log: %d pods bound, %d scheduled, %d log errors; want none bound and errors counted",
			bound, rm.Scheduled, rm.AuditErrors)
	}
	if rm.Failed != 40 {
		t.Fatalf("bind stage, sync with a failing log: %d pods accounted as failed, want all 40", rm.Failed)
	}
}

func TestBindStageDecisionLogVerifies(t *testing.T) {
	withBindStage(t)
	for _, mode := range []auditlog.Mode{auditlog.Sync, auditlog.Async} {
		rm, path, client := runWithLog(t, mode, true)
		rep := verifyRun(t, path, client)
		if rm.Scheduled == 0 || rm.Scheduled+rm.Failed != 200 || rep.Decisions != rm.Scheduled+rm.Failed || !rep.OK() {
			t.Fatalf("%s: scheduled %d failed %d; report %+v", mode, rm.Scheduled, rm.Failed, rep)
		}
		if len(rm.PodLatencies) != 200 {
			t.Fatalf("%s: %d pod latencies recorded, want 200", mode, len(rm.PodLatencies))
		}
	}
}

func TestBindStageBookingsMatchCluster(t *testing.T) {
	infos := testPods(200)
	client := fakeCluster(t, infos)
	w, err := auditlog.Open(filepath.Join(t.TempDir(), "decisions.jsonl"), auditlog.Sync, 50)
	if err != nil {
		t.Fatal(err)
	}
	podCh := make(chan generators.PodInfo, len(infos))
	for _, pi := range infos {
		podCh <- pi
	}
	close(podCh)
	weights, _ := scheduler.GetPerformanceWeights("general", 0.10)
	tracker := scheduler.NewNodeResourceTracker()
	cfg := Config{Pods: len(infos), Schedulers: 4, Priority: "balanced", audit: w, BindStage: true}
	rm := executeRun(0, client, nil, tracker, testNodes(), weights, cfg, podCh)
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	pods, _ := client.Tracker().List(corev1.SchemeGroupVersion.WithResource("pods"),
		corev1.SchemeGroupVersion.WithKind("Pod"), "gated-bench")
	onNode := map[string]int{}
	bound := 0
	for _, p := range pods.(*corev1.PodList).Items {
		if p.Spec.NodeName != "" {
			onNode[p.Spec.NodeName]++
			bound++
		}
	}
	if bound != rm.Scheduled || rm.Scheduled+rm.Failed != len(infos) {
		t.Fatalf("%d pods bound in the cluster, %d counted placed, %d refused, of %d", bound, rm.Scheduled, rm.Failed, len(infos))
	}
	booked := tracker.PodCounts()
	for node, n := range onNode {
		if booked[node] != n {
			t.Fatalf("node %s: %d pods bound, %d booked", node, n, booked[node])
		}
	}
	for node, n := range booked {
		if n != onNode[node] {
			t.Fatalf("node %s: %d pods booked, %d bound", node, n, onNode[node])
		}
	}
}
