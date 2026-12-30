/*
Copyright 2023 The Kubernetes Authors.

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

package metrics

import (
	"strings"
	"testing"
	"time"

	"github.com/google/go-cmp/cmp"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"
	ctrlmetrics "sigs.k8s.io/controller-runtime/pkg/metrics"

	"sigs.k8s.io/kueue/pkg/util/testing/metrics"
)

func expectFilteredMetricsCount(t *testing.T, vec prometheus.Collector, count int, kvs ...string) {
	labels := prometheus.Labels{}
	for i := 0; i < len(kvs)/2; i++ {
		labels[kvs[i*2]] = kvs[i*2+1]
	}
	all := metrics.CollectFilteredGaugeVec(vec, labels)
	if len(all) != count {
		t.Helper()
		t.Errorf("Expecting %d metrics got %d, matching labels %v", count, len(all), kvs)
	}
}

func TestGenerateExponentialBuckets(t *testing.T) {
	expect := []float64{1, 2.5, 5, 10, 20, 40, 80, 160, 320, 640, 1280, 2560, 5120, 10240}
	result := generateExponentialBuckets(14)
	if diff := cmp.Diff(result, expect); len(diff) != 0 {
		t.Errorf("Unexpected buckets (-want,+got):\n%s", diff)
	}
}

func TestReportAndCleanupClusterQueueMetrics(t *testing.T) {
	ReportClusterQueueQuotas("cohort", "queue", "flavor", "res", 5, 10, 3)
	ReportClusterQueueQuotas("cohort", "queue", "flavor2", "res", 1, 2, 1)

	expectFilteredMetricsCount(t, ClusterQueueResourceNominalQuota, 2, "cluster_queue", "queue")
	expectFilteredMetricsCount(t, ClusterQueueResourceBorrowingLimit, 2, "cluster_queue", "queue")
	expectFilteredMetricsCount(t, ClusterQueueResourceLendingLimit, 2, "cluster_queue", "queue")

	ReportClusterQueueResourceReservations("cohort", "queue", "flavor", "res", 7)
	ReportClusterQueueResourceReservations("cohort", "queue", "flavor2", "res", 3)

	ReportClusterQueueResourceUsage("cohort", "queue", "flavor", "res", 7)
	ReportClusterQueueResourceUsage("cohort", "queue", "flavor2", "res", 3)

	expectFilteredMetricsCount(t, ClusterQueueResourceReservations, 2, "cluster_queue", "queue")
	expectFilteredMetricsCount(t, ClusterQueueResourceUsage, 2, "cluster_queue", "queue")

	ClearClusterQueueResourceMetrics("queue")

	expectFilteredMetricsCount(t, ClusterQueueResourceNominalQuota, 0, "cluster_queue", "queue")
	expectFilteredMetricsCount(t, ClusterQueueResourceBorrowingLimit, 0, "cluster_queue", "queue")
	expectFilteredMetricsCount(t, ClusterQueueResourceLendingLimit, 0, "cluster_queue", "queue")
	expectFilteredMetricsCount(t, ClusterQueueResourceReservations, 0, "cluster_queue", "queue")
	expectFilteredMetricsCount(t, ClusterQueueResourceUsage, 0, "cluster_queue", "queue")
}

func TestReportAndCleanupClusterQueueQuotas(t *testing.T) {
	ReportClusterQueueQuotas("cohort", "queue", "flavor", "res", 5, 10, 3)
	ReportClusterQueueQuotas("cohort", "queue", "flavor", "res2", 5, 10, 3)
	ReportClusterQueueQuotas("cohort", "queue", "flavor2", "res", 1, 2, 1)
	ReportClusterQueueQuotas("cohort", "queue", "flavor2", "res2", 1, 2, 1)

	expectFilteredMetricsCount(t, ClusterQueueResourceNominalQuota, 4, "cluster_queue", "queue")
	expectFilteredMetricsCount(t, ClusterQueueResourceBorrowingLimit, 4, "cluster_queue", "queue")
	expectFilteredMetricsCount(t, ClusterQueueResourceLendingLimit, 4, "cluster_queue", "queue")

	// drop flavor2
	ClearClusterQueueResourceQuotas("queue", "flavor2", "")

	expectFilteredMetricsCount(t, ClusterQueueResourceNominalQuota, 2, "cluster_queue", "queue")
	expectFilteredMetricsCount(t, ClusterQueueResourceBorrowingLimit, 2, "cluster_queue", "queue")
	expectFilteredMetricsCount(t, ClusterQueueResourceLendingLimit, 2, "cluster_queue", "queue")

	expectFilteredMetricsCount(t, ClusterQueueResourceNominalQuota, 0, "cluster_queue", "queue", "flavor", "flavor2")
	expectFilteredMetricsCount(t, ClusterQueueResourceBorrowingLimit, 0, "cluster_queue", "queue", "flavor", "flavor2")
	expectFilteredMetricsCount(t, ClusterQueueResourceLendingLimit, 0, "cluster_queue", "queue", "flavor", "flavor2")

	// drop res2
	ClearClusterQueueResourceQuotas("queue", "flavor", "res2")

	expectFilteredMetricsCount(t, ClusterQueueResourceNominalQuota, 1, "cluster_queue", "queue")
	expectFilteredMetricsCount(t, ClusterQueueResourceBorrowingLimit, 1, "cluster_queue", "queue")
	expectFilteredMetricsCount(t, ClusterQueueResourceLendingLimit, 1, "cluster_queue", "queue")

	expectFilteredMetricsCount(t, ClusterQueueResourceNominalQuota, 0, "cluster_queue", "queue", "flavor", "flavor", "resource", "res2")
	expectFilteredMetricsCount(t, ClusterQueueResourceBorrowingLimit, 0, "cluster_queue", "queue", "flavor", "flavor", "resource", "res2")
	expectFilteredMetricsCount(t, ClusterQueueResourceLendingLimit, 0, "cluster_queue", "queue", "flavor", "flavor", "resource", "res2")
}

func TestReportAndCleanupClusterQueueUsage(t *testing.T) {
	ReportClusterQueueResourceReservations("cohort", "queue", "flavor", "res", 5)
	ReportClusterQueueResourceReservations("cohort", "queue", "flavor", "res2", 5)
	ReportClusterQueueResourceReservations("cohort", "queue", "flavor2", "res", 1)
	ReportClusterQueueResourceReservations("cohort", "queue", "flavor2", "res2", 1)

	expectFilteredMetricsCount(t, ClusterQueueResourceReservations, 4, "cluster_queue", "queue")

	// drop flavor2
	ClearClusterQueueResourceReservations("queue", "flavor2", "")

	expectFilteredMetricsCount(t, ClusterQueueResourceReservations, 2, "cluster_queue", "queue")
	expectFilteredMetricsCount(t, ClusterQueueResourceReservations, 0, "cluster_queue", "queue", "flavor", "flavor2")

	// drop res2
	ClearClusterQueueResourceReservations("queue", "flavor", "res2")

	expectFilteredMetricsCount(t, ClusterQueueResourceReservations, 1, "cluster_queue", "queue")
	expectFilteredMetricsCount(t, ClusterQueueResourceReservations, 0, "cluster_queue", "queue", "flavor", "flavor", "resource", "res2")

	ReportClusterQueueResourceUsage("cohort", "queue", "flavor", "res", 5)
	ReportClusterQueueResourceUsage("cohort", "queue", "flavor", "res2", 5)
	ReportClusterQueueResourceUsage("cohort", "queue", "flavor2", "res", 1)
	ReportClusterQueueResourceUsage("cohort", "queue", "flavor2", "res2", 1)

	expectFilteredMetricsCount(t, ClusterQueueResourceUsage, 4, "cluster_queue", "queue")

	// drop flavor2
	ClearClusterQueueResourceUsage("queue", "flavor2", "")

	expectFilteredMetricsCount(t, ClusterQueueResourceUsage, 2, "cluster_queue", "queue")
	expectFilteredMetricsCount(t, ClusterQueueResourceUsage, 0, "cluster_queue", "queue", "flavor", "flavor2")

	// drop res2
	ClearClusterQueueResourceUsage("queue", "flavor", "res2")

	expectFilteredMetricsCount(t, ClusterQueueResourceUsage, 1, "cluster_queue", "queue")
	expectFilteredMetricsCount(t, ClusterQueueResourceUsage, 0, "cluster_queue", "queue", "flavor", "flavor", "resource", "res2")
}

func TestReportAndCleanupClusterQueueEvictedNumber(t *testing.T) {
	ReportEvictedWorkloads("cluster_queue1", "Preempted")
	ReportEvictedWorkloads("cluster_queue1", "Evicted")

	expectFilteredMetricsCount(t, EvictedWorkloadsTotal, 2, "cluster_queue", "cluster_queue1")
	expectFilteredMetricsCount(t, EvictedWorkloadsTotal, 1, "cluster_queue", "cluster_queue1", "reason", "Preempted")
	expectFilteredMetricsCount(t, EvictedWorkloadsTotal, 1, "cluster_queue", "cluster_queue1", "reason", "Evicted")

	ClearClusterQueueMetrics("cluster_queue1")
	expectFilteredMetricsCount(t, EvictedWorkloadsTotal, 0, "cluster_queue", "cluster_queue1")
}

func TestReportAndCleanupClusterQueuePreemptedNumber(t *testing.T) {
	ReportPreemption("cluster_queue1", "InClusterQueue", "cluster_queue1")
	ReportPreemption("cluster_queue1", "InCohortReclamation", "cluster_queue1")
	ReportPreemption("cluster_queue1", "InCohortFairSharing", "cluster_queue1")
	ReportPreemption("cluster_queue1", "InCohortReclaimWhileBorrowing", "cluster_queue1")

	expectFilteredMetricsCount(t, PreemptedWorkloadsTotal, 4, "preempting_cluster_queue", "cluster_queue1")
	expectFilteredMetricsCount(t, EvictedWorkloadsTotal, 1, "cluster_queue", "cluster_queue1")
	expectFilteredMetricsCount(t, PreemptedWorkloadsTotal, 1, "preempting_cluster_queue", "cluster_queue1", "reason", "InClusterQueue")
	expectFilteredMetricsCount(t, PreemptedWorkloadsTotal, 1, "preempting_cluster_queue", "cluster_queue1", "reason", "InCohortFairSharing")
	expectFilteredMetricsCount(t, PreemptedWorkloadsTotal, 1, "preempting_cluster_queue", "cluster_queue1", "reason", "InCohortReclamation")
	expectFilteredMetricsCount(t, PreemptedWorkloadsTotal, 1, "preempting_cluster_queue", "cluster_queue1", "reason", "InCohortReclaimWhileBorrowing")

	ClearClusterQueueMetrics("cluster_queue1")
	expectFilteredMetricsCount(t, PreemptedWorkloadsTotal, 0, "preempting_cluster_queue", "cluster_queue1")
	expectFilteredMetricsCount(t, EvictedWorkloadsTotal, 0, "cluster_queue", "cluster_queue1")
}

func TestRegisterWalltimeMetrics(t *testing.T) {
	origRegistry := ctrlmetrics.Registry
	reg := prometheus.NewRegistry()
	ctrlmetrics.Registry = reg
	t.Cleanup(func() {
		ctrlmetrics.Registry = origRegistry
		WorkloadWalltimeRemainingSeconds.Reset()
		WalltimePolicyDecisionsTotal.Reset()
	})
	WorkloadWalltimeRemainingSeconds.Reset()
	WalltimePolicyDecisionsTotal.Reset()

	Register()

	ReportWorkloadWalltimeRemaining("team-ml", "h100-training", "gpu-cq", "train-job-1", 1800*time.Second)
	ReportWalltimePolicyDecision("standard-tenant-queues", "Enforce", "default", "DefaultTime")

	expected := `
# HELP kueue_walltime_policy_decisions_total The total number of walltime policy decisions tracking Audit and Enforce defaults, rejections, and PolicyConflict events, per 'policy', 'mode', 'action', and 'reason'
# TYPE kueue_walltime_policy_decisions_total counter
kueue_walltime_policy_decisions_total{action="default",mode="Enforce",policy="standard-tenant-queues",reason="DefaultTime"} 1
# HELP kueue_workload_walltime_remaining_seconds The remaining walltime execution duration in seconds for an admitted workload, per 'namespace', 'localqueue', 'clusterqueue', and 'workload'
# TYPE kueue_workload_walltime_remaining_seconds gauge
kueue_workload_walltime_remaining_seconds{clusterqueue="gpu-cq",localqueue="h100-training",namespace="team-ml",workload="train-job-1"} 1800
`
	if err := testutil.GatherAndCompare(
		reg,
		strings.NewReader(expected),
		"kueue_workload_walltime_remaining_seconds",
		"kueue_walltime_policy_decisions_total",
	); err != nil {
		t.Fatalf("GatherAndCompare mismatch after Register: %v", err)
	}

	ClearWorkloadWalltimeRemaining("team-ml", "train-job-1")
	ClearWalltimePolicyMetrics("standard-tenant-queues")

	if err := testutil.GatherAndCompare(
		reg,
		strings.NewReader(""),
		"kueue_workload_walltime_remaining_seconds",
		"kueue_walltime_policy_decisions_total",
	); err != nil {
		t.Fatalf("GatherAndCompare mismatch after cleanup: %v", err)
	}
}

func TestReportAndCleanupWorkloadWalltimeRemaining(t *testing.T) {
	t.Cleanup(WorkloadWalltimeRemainingSeconds.Reset)
	WorkloadWalltimeRemainingSeconds.Reset()

	// Set initial remaining walltime and verify update overwrites in place.
	ReportWorkloadWalltimeRemaining("ns1", "lq1", "cq1", "wl1", 3600*time.Second)
	if got := testutil.ToFloat64(WorkloadWalltimeRemainingSeconds.WithLabelValues("ns1", "lq1", "cq1", "wl1")); got != 3600 {
		t.Errorf("got %v, want 3600", got)
	}

	ReportWorkloadWalltimeRemaining("ns1", "lq1", "cq1", "wl1", 1800*time.Second)
	if got := testutil.ToFloat64(WorkloadWalltimeRemainingSeconds.WithLabelValues("ns1", "lq1", "cq1", "wl1")); got != 1800 {
		t.Errorf("got %v, want 1800", got)
	}
	if got := testutil.CollectAndCount(WorkloadWalltimeRemainingSeconds); got != 1 {
		t.Errorf("got %d series after update, want 1", got)
	}

	// Simulate re-admission of wl1 into a different ClusterQueue, plus other workloads
	// including boundary values (0s and fractional seconds) and same workload name in ns2.
	ReportWorkloadWalltimeRemaining("ns1", "lq1", "cq2", "wl1", 900*time.Second)
	ReportWorkloadWalltimeRemaining("ns1", "lq1", "cq1", "wl2", 0)
	ReportWorkloadWalltimeRemaining("ns2", "lq1", "cq1", "wl1", 1500*time.Millisecond)

	if got := testutil.CollectAndCount(WorkloadWalltimeRemainingSeconds); got != 4 {
		t.Errorf("got %d series, want 4", got)
	}
	if got := testutil.ToFloat64(WorkloadWalltimeRemainingSeconds.WithLabelValues("ns1", "lq1", "cq1", "wl2")); got != 0 {
		t.Errorf("got %v for zero boundary, want 0", got)
	}
	if got := testutil.ToFloat64(WorkloadWalltimeRemainingSeconds.WithLabelValues("ns2", "lq1", "cq1", "wl1")); got != 1.5 {
		t.Errorf("got %v for fractional duration, want 1.5", got)
	}

	// Empty workload name must not act as a wildcard and wipe ns1 series.
	ClearWorkloadWalltimeRemaining("ns1", "")
	if got := testutil.CollectAndCount(WorkloadWalltimeRemainingSeconds); got != 4 {
		t.Errorf("got %d series after clearing empty workload name, want 4", got)
	}

	// Deleting ns1/wl1 must remove all label combinations (cq1 and cq2) for ns1/wl1,
	// leaving ns1/wl2 and ns2/wl1 intact.
	ClearWorkloadWalltimeRemaining("ns1", "wl1")
	expectFilteredMetricsCount(t, WorkloadWalltimeRemainingSeconds, 0, "namespace", "ns1", "workload", "wl1")
	expectFilteredMetricsCount(t, WorkloadWalltimeRemainingSeconds, 1, "namespace", "ns1", "workload", "wl2")
	expectFilteredMetricsCount(t, WorkloadWalltimeRemainingSeconds, 1, "namespace", "ns2", "workload", "wl1")
	if got := testutil.CollectAndCount(WorkloadWalltimeRemainingSeconds); got != 2 {
		t.Errorf("got %d series after clearing ns1/wl1, want 2", got)
	}
	if got := testutil.ToFloat64(WorkloadWalltimeRemainingSeconds.WithLabelValues("ns2", "lq1", "cq1", "wl1")); got != 1.5 {
		t.Errorf("got %v for ns2/wl1 after clearing ns1/wl1, want 1.5", got)
	}

	// Deleting ClusterQueue cq1 must clean up remaining series for cq1 only.
	ReportWorkloadWalltimeRemaining("ns2", "lq2", "cq2", "wl3", 600*time.Second)
	ClearClusterQueueMetrics("cq1")
	expectFilteredMetricsCount(t, WorkloadWalltimeRemainingSeconds, 0, "clusterqueue", "cq1")
	expectFilteredMetricsCount(t, WorkloadWalltimeRemainingSeconds, 1, "clusterqueue", "cq2")
	if got := testutil.ToFloat64(WorkloadWalltimeRemainingSeconds.WithLabelValues("ns2", "lq2", "cq2", "wl3")); got != 600 {
		t.Errorf("got %v for cq2 series after clearing cq1, want 600", got)
	}
}

func TestReportAndCleanupWalltimePolicyDecisions(t *testing.T) {
	t.Cleanup(WalltimePolicyDecisionsTotal.Reset)
	WalltimePolicyDecisionsTotal.Reset()

	ReportWalltimePolicyDecision("policy-a", "Enforce", "default", "DefaultTime")
	ReportWalltimePolicyDecision("policy-a", "Enforce", "default", "DefaultTime")
	ReportWalltimePolicyDecision("policy-a", "Enforce", "reject", "MaxWall")
	ReportWalltimePolicyDecision("policy-a", "Audit", "reject", "MaxTRESMinsPerJob")
	ReportWalltimePolicyDecision("policy-b", "Enforce", "conflict", "PolicyConflict")

	if got := testutil.ToFloat64(WalltimePolicyDecisionsTotal.WithLabelValues("policy-a", "Enforce", "default", "DefaultTime")); got != 2 {
		t.Errorf("got %v for policy-a Enforce default DefaultTime, want 2", got)
	}
	if got := testutil.ToFloat64(WalltimePolicyDecisionsTotal.WithLabelValues("policy-a", "Enforce", "reject", "MaxWall")); got != 1 {
		t.Errorf("got %v for policy-a Enforce reject MaxWall, want 1", got)
	}
	if got := testutil.ToFloat64(WalltimePolicyDecisionsTotal.WithLabelValues("policy-a", "Audit", "reject", "MaxTRESMinsPerJob")); got != 1 {
		t.Errorf("got %v for policy-a Audit reject MaxTRESMinsPerJob, want 1", got)
	}
	if got := testutil.ToFloat64(WalltimePolicyDecisionsTotal.WithLabelValues("policy-b", "Enforce", "conflict", "PolicyConflict")); got != 1 {
		t.Errorf("got %v for policy-b Enforce conflict PolicyConflict, want 1", got)
	}
	if got := testutil.CollectAndCount(WalltimePolicyDecisionsTotal); got != 4 {
		t.Errorf("got %d series, want 4", got)
	}

	ClearWalltimePolicyMetrics("policy-a")
	expectFilteredMetricsCount(t, WalltimePolicyDecisionsTotal, 0, "policy", "policy-a")
	expectFilteredMetricsCount(t, WalltimePolicyDecisionsTotal, 1, "policy", "policy-b")
	if got := testutil.ToFloat64(WalltimePolicyDecisionsTotal.WithLabelValues("policy-b", "Enforce", "conflict", "PolicyConflict")); got != 1 {
		t.Errorf("got %v for policy-b after clearing policy-a, want 1", got)
	}

	WalltimePolicyDecisionsTotal.Reset()
	if got := testutil.CollectAndCount(WalltimePolicyDecisionsTotal); got != 0 {
		t.Errorf("got %d series after Reset, want 0", got)
	}
}
