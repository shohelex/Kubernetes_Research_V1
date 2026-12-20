package main

import (
	"encoding/json"
	"flag"
	"fmt"
	"math"
	"os"

	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/tools/clientcmd"

	"github.com/shohelex/Kubernetes_Research_V1/pkg/generators"
	"github.com/shohelex/Kubernetes_Research_V1/pkg/scheduler"
	"github.com/shohelex/Kubernetes_Research_V1/pkg/types"
)

type termStat struct {
	Term          string  `json:"term"`
	Min           float64 `json:"min"`
	Max           float64 `json:"max"`
	Range         float64 `json:"range"`
	Mean          float64 `json:"mean"`
	SD            float64 `json:"sd"`
	VarianceShare float64 `json:"variance_share_of_total"`
}

type setStat struct {
	Priority   string     `json:"priority"`
	Candidates string     `json:"candidates"`
	Nodes      int        `json:"nodes"`
	Terms      []termStat `json:"terms"`
}

func stat(name string, xs []float64, totalVar float64) termStat {
	s := termStat{Term: name}
	if len(xs) == 0 {
		return s
	}
	s.Min, s.Max = xs[0], xs[0]
	sum := 0.0
	for _, x := range xs {
		s.Min, s.Max = math.Min(s.Min, x), math.Max(s.Max, x)
		sum += x
	}
	s.Mean = sum / float64(len(xs))
	v := 0.0
	for _, x := range xs {
		v += (x - s.Mean) * (x - s.Mean)
	}
	v /= float64(len(xs))
	s.SD, s.Range = math.Sqrt(v), s.Max-s.Min
	if totalVar > 0 {
		s.VarianceShare = v / totalVar
	}
	return s
}

func variance(xs []float64) float64 {
	if len(xs) == 0 {
		return 0
	}
	m := 0.0
	for _, x := range xs {
		m += x
	}
	m /= float64(len(xs))
	v := 0.0
	for _, x := range xs {
		v += (x - m) * (x - m)
	}
	return v / float64(len(xs))
}

func main() {
	kubeconfig := flag.String("kubeconfig", "", "kubeconfig")
	output := flag.String("output", "", "output file")
	flag.Parse()

	cfg, err := clientcmd.BuildConfigFromFlags("", *kubeconfig)
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	clientset, err := kubernetes.NewForConfig(cfg)
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	nodes, err := generators.ReadNodesFromK8s(clientset)
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	w, _ := scheduler.GetPerformanceWeights("general", 0.10)

	sets := []struct {
		name string
		pod  types.Pod
	}{
		{"every node (pod without requirements)", types.Pod{}},
		{"nodes that pass the residency gate", types.Pod{GDPRRequired: true}},
		{"nodes that pass the residency, isolation and encryption gates", types.Pod{GDPRRequired: true, IsolationRequired: true, EncryptionRequired: true}},
	}
	var report []setStat
	for _, priority := range []string{"balanced", "privacy", "performance"} {
		pw := scheduler.SchedulingPriorityWeights[priority]
		for _, set := range sets {
			var cand []types.Node
			for _, n := range nodes {
				ok := true
				for _, v := range scheduler.CheckViolations(set.pod, n) {
					if v != scheduler.ViolationCapacity {
						ok = false
					}
				}
				if ok {
					cand = append(cand, n)
				}
			}
			var cMax, mMax, sMax, ioMax, lMax uint32
			for _, n := range cand {
				if n.CPUCores > cMax {
					cMax = n.CPUCores
				}
				if n.Memory > mMax {
					mMax = n.Memory
				}
				if n.Storage > sMax {
					sMax = n.Storage
				}
				if n.IOSpeed > ioMax {
					ioMax = n.IOSpeed
				}
				if n.LCache > lMax {
					lMax = n.LCache
				}
			}
			names := []string{"performance", "exposure", "isolation", "encryption (storage + traffic)", "data protection"}
			cols := make([][]float64, len(names))
			var total []float64
			for i := range cand {
				n := &cand[i]
				t := []float64{
					pw.Performance * scheduler.PerformanceScore(n, w, cMax, mMax, sMax, ioMax, lMax),
					pw.Exposure * scheduler.ExposureScore(n),
					pw.Isolation * scheduler.IsolationScore(n),
					pw.Encryption * (scheduler.StorageEncryptionScore(n) + scheduler.TrafficEncryptionScore(n)),
					pw.DPA * scheduler.DPAScoreFor(n, ""),
				}
				sum := 0.0
				for j, x := range t {
					cols[j] = append(cols[j], x)
					sum += x
				}
				total = append(total, sum)
			}
			tv := variance(total)
			ss := setStat{Priority: priority, Candidates: set.name, Nodes: len(cand)}
			for j, name := range names {
				ss.Terms = append(ss.Terms, stat(name, cols[j], tv))
			}
			ss.Terms = append(ss.Terms, stat("total score", total, tv))
			report = append(report, ss)
		}
	}

	for _, ss := range report {
		fmt.Printf("\n%s priority, %s: %d nodes\n", ss.Priority, ss.Candidates, ss.Nodes)
		fmt.Printf("  %-32s %7s %7s %7s %7s %7s %9s\n", "term", "min", "max", "range", "mean", "sd", "var share")
		for _, t := range ss.Terms {
			fmt.Printf("  %-32s %7.3f %7.3f %7.3f %7.3f %7.3f %8.1f%%\n", t.Term, t.Min, t.Max, t.Range, t.Mean, t.SD, 100*t.VarianceShare)
		}
	}
	if *output != "" {
		b, _ := json.MarshalIndent(map[string]interface{}{"nodes": len(nodes), "sets": report}, "", " ")
		if err := os.WriteFile(*output, append(b, '\n'), 0o644); err != nil {
			fmt.Fprintln(os.Stderr, err)
			os.Exit(1)
		}
	}
}
