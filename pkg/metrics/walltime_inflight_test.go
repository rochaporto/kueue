/*
Copyright 2026 The Kubernetes Authors.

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

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"
	ctrlmetrics "sigs.k8s.io/controller-runtime/pkg/metrics"

	kueue "sigs.k8s.io/kueue/apis/kueue/v1beta1"
)

func TestRegisterWalltimeInFlightMetrics(t *testing.T) {
	origRegistry := ctrlmetrics.Registry
	reg := prometheus.NewRegistry()
	ctrlmetrics.Registry = reg
	t.Cleanup(func() {
		ctrlmetrics.Registry = origRegistry
		Reset()
	})
	Reset()

	Register()

	ReportWalltimeInFlightCommitted("LocalQueue", "team-ml/h100-training", "nvidia.com/gpu", 7372800)
	ReportWalltimePolicyDecision("standard-tenant-queues", "Enforce", WalltimePolicyDecisionActionInFlightHold, kueue.WorkloadReasonInFlightWalltimeLimitExceeded)
	ReportWalltimePolicyDecision("audit-tenant-queues", "Audit", WalltimePolicyDecisionActionInFlightHold, kueue.WorkloadReasonInFlightWalltimeLimitExceeded)

	expected := `
# HELP kueue_walltime_inflight_committed_resource_seconds The live committed in-flight resource-seconds across admitted workloads, per 'scope_kind', 'scope_name', and 'resource'
# TYPE kueue_walltime_inflight_committed_resource_seconds gauge
kueue_walltime_inflight_committed_resource_seconds{resource="nvidia.com/gpu",scope_kind="LocalQueue",scope_name="team-ml/h100-training"} 7.3728e+06
# HELP kueue_walltime_policy_decisions_total The total number of walltime policy decisions tracking Audit and Enforce defaults, rejections, and PolicyConflict events, per 'policy', 'mode', 'action', and 'reason'
# TYPE kueue_walltime_policy_decisions_total counter
kueue_walltime_policy_decisions_total{action="in_flight_hold",mode="Audit",policy="audit-tenant-queues",reason="InFlightWalltimeLimitExceeded"} 1
kueue_walltime_policy_decisions_total{action="in_flight_hold",mode="Enforce",policy="standard-tenant-queues",reason="InFlightWalltimeLimitExceeded"} 1
`
	if err := testutil.GatherAndCompare(
		reg,
		strings.NewReader(expected),
		"kueue_walltime_inflight_committed_resource_seconds",
		"kueue_walltime_policy_decisions_total",
	); err != nil {
		t.Fatalf("GatherAndCompare mismatch after Register: %v", err)
	}

	ClearWalltimeInFlightScope("LocalQueue", "team-ml/h100-training")
	ClearWalltimePolicyMetrics("standard-tenant-queues")
	ClearWalltimePolicyMetrics("audit-tenant-queues")

	if err := testutil.GatherAndCompare(
		reg,
		strings.NewReader(""),
		"kueue_walltime_inflight_committed_resource_seconds",
		"kueue_walltime_policy_decisions_total",
	); err != nil {
		t.Fatalf("GatherAndCompare mismatch after cleanup: %v", err)
	}
}

func TestReportAndCleanupWalltimeInFlightCommitted(t *testing.T) {
	t.Cleanup(Reset)
	Reset()

	// Report non-negative values across all governed scope kinds and multiple resources,
	// covering zero, fractional, and large GPU-second boundaries.
	cases := []struct {
		name             string
		scopeKind        string
		scopeName        string
		resource         string
		committedSeconds float64
	}{
		{
			name:             "cohort gpu large value",
			scopeKind:        "Cohort",
			scopeName:        "shared",
			resource:         "nvidia.com/gpu",
			committedSeconds: 7372800,
		},
		{
			name:             "clusterqueue gpu",
			scopeKind:        "ClusterQueue",
			scopeName:        "shared",
			resource:         "nvidia.com/gpu",
			committedSeconds: 3686400,
		},
		{
			name:             "clusterqueue cpu fractional",
			scopeKind:        "ClusterQueue",
			scopeName:        "shared",
			resource:         "cpu",
			committedSeconds: 12.5,
		},
		{
			name:             "localqueue zero boundary",
			scopeKind:        "LocalQueue",
			scopeName:        "team-a/default",
			resource:         "nvidia.com/gpu",
			committedSeconds: 0,
		},
		{
			name:             "localqueue memory",
			scopeKind:        "LocalQueue",
			scopeName:        "team-a/default",
			resource:         "memory",
			committedSeconds: 1048576,
		},
		{
			name:             "workload priority class",
			scopeKind:        "WorkloadPriorityClass",
			scopeName:        "shared",
			resource:         "nvidia.com/gpu",
			committedSeconds: 1800,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			ReportWalltimeInFlightCommitted(tc.scopeKind, tc.scopeName, tc.resource, tc.committedSeconds)
			got := testutil.ToFloat64(WalltimeInFlightCommittedResourceSeconds.WithLabelValues(tc.scopeKind, tc.scopeName, tc.resource))
			if got != tc.committedSeconds {
				t.Errorf("ReportWalltimeInFlightCommitted(%q, %q, %q, %v): got %v, want %v",
					tc.scopeKind, tc.scopeName, tc.resource, tc.committedSeconds, got, tc.committedSeconds)
			}
		})
	}

	if got := testutil.CollectAndCount(WalltimeInFlightCommittedResourceSeconds); got != len(cases) {
		t.Fatalf("got %d series, want %d", got, len(cases))
	}

	// Overwrite an existing series in place to model burn-down and verify no duplicate series are created.
	ReportWalltimeInFlightCommitted("ClusterQueue", "shared", "nvidia.com/gpu", 1843200)
	if got := testutil.ToFloat64(WalltimeInFlightCommittedResourceSeconds.WithLabelValues("ClusterQueue", "shared", "nvidia.com/gpu")); got != 1843200 {
		t.Errorf("got %v after burn-down update, want 1843200", got)
	}
	ReportWalltimeInFlightCommitted("ClusterQueue", "shared", "nvidia.com/gpu", 0)
	if got := testutil.ToFloat64(WalltimeInFlightCommittedResourceSeconds.WithLabelValues("ClusterQueue", "shared", "nvidia.com/gpu")); got != 0 {
		t.Errorf("got %v after zero burn-down update, want 0", got)
	}
	if got := testutil.CollectAndCount(WalltimeInFlightCommittedResourceSeconds); got != len(cases) {
		t.Fatalf("got %d series after in-place updates, want %d", got, len(cases))
	}

	// Empty scope_kind or scope_name must not act as a wildcard and wipe existing series.
	ClearWalltimeInFlightScope("ClusterQueue", "")
	ClearWalltimeInFlightScope("", "shared")
	if got := testutil.CollectAndCount(WalltimeInFlightCommittedResourceSeconds); got != len(cases) {
		t.Fatalf("got %d series after empty-label ClearWalltimeInFlightScope calls, want %d", got, len(cases))
	}

	// Delete a single resource series on LocalQueue team-a/default, preserving its sibling resource.
	DeleteWalltimeInFlightCommitted("LocalQueue", "team-a/default", "memory")
	expectFilteredMetricsCount(t, WalltimeInFlightCommittedResourceSeconds, 0,
		"scope_kind", "LocalQueue", "scope_name", "team-a/default", "resource", "memory")
	expectFilteredMetricsCount(t, WalltimeInFlightCommittedResourceSeconds, 1,
		"scope_kind", "LocalQueue", "scope_name", "team-a/default", "resource", "nvidia.com/gpu")
	if got := testutil.CollectAndCount(WalltimeInFlightCommittedResourceSeconds); got != len(cases)-1 {
		t.Fatalf("got %d series after deleting one resource, want %d", got, len(cases)-1)
	}

	// Clear ClusterQueue "shared" via ClearWalltimeInFlightScope: must delete both gpu and cpu
	// for ClusterQueue "shared", while leaving Cohort "shared" and WorkloadPriorityClass "shared" intact.
	ClearWalltimeInFlightScope("ClusterQueue", "shared")
	expectFilteredMetricsCount(t, WalltimeInFlightCommittedResourceSeconds, 0, "scope_kind", "ClusterQueue", "scope_name", "shared")
	expectFilteredMetricsCount(t, WalltimeInFlightCommittedResourceSeconds, 1, "scope_kind", "Cohort", "scope_name", "shared")
	expectFilteredMetricsCount(t, WalltimeInFlightCommittedResourceSeconds, 1, "scope_kind", "WorkloadPriorityClass", "scope_name", "shared")
	expectFilteredMetricsCount(t, WalltimeInFlightCommittedResourceSeconds, 1, "scope_kind", "LocalQueue", "scope_name", "team-a/default")

	// ClearClusterQueueMetrics must also clear ClusterQueue-scoped in-flight committed series
	// without disturbing other scope kinds or other ClusterQueues.
	ReportWalltimeInFlightCommitted("ClusterQueue", "cq-1", "nvidia.com/gpu", 500)
	ReportWalltimeInFlightCommitted("ClusterQueue", "cq-1", "cpu", 100)
	ReportWalltimeInFlightCommitted("ClusterQueue", "cq-2", "nvidia.com/gpu", 750)
	ReportWalltimeInFlightCommitted("Cohort", "cq-1", "nvidia.com/gpu", 900)

	ClearClusterQueueMetrics("cq-1")
	expectFilteredMetricsCount(t, WalltimeInFlightCommittedResourceSeconds, 0, "scope_kind", "ClusterQueue", "scope_name", "cq-1")
	expectFilteredMetricsCount(t, WalltimeInFlightCommittedResourceSeconds, 1, "scope_kind", "ClusterQueue", "scope_name", "cq-2")
	expectFilteredMetricsCount(t, WalltimeInFlightCommittedResourceSeconds, 1, "scope_kind", "Cohort", "scope_name", "cq-1")
	if got := testutil.ToFloat64(WalltimeInFlightCommittedResourceSeconds.WithLabelValues("ClusterQueue", "cq-2", "nvidia.com/gpu")); got != 750 {
		t.Errorf("got %v for ClusterQueue cq-2 after clearing cq-1, want 750", got)
	}
	if got := testutil.ToFloat64(WalltimeInFlightCommittedResourceSeconds.WithLabelValues("Cohort", "cq-1", "nvidia.com/gpu")); got != 900 {
		t.Errorf("got %v for Cohort cq-1 after clearing ClusterQueue cq-1, want 900", got)
	}
}

func TestWalltimePolicyDecisionsInFlightHold(t *testing.T) {
	t.Cleanup(Reset)
	Reset()

	if WalltimePolicyDecisionActionInFlightHold != "in_flight_hold" {
		t.Fatalf("WalltimePolicyDecisionActionInFlightHold = %q, want %q",
			WalltimePolicyDecisionActionInFlightHold, "in_flight_hold")
	}

	ReportWalltimePolicyDecision("policy-a", "Enforce", WalltimePolicyDecisionActionInFlightHold, kueue.WorkloadReasonInFlightWalltimeLimitExceeded)
	ReportWalltimePolicyDecision("policy-a", "Enforce", WalltimePolicyDecisionActionInFlightHold, kueue.WorkloadReasonInFlightWalltimeLimitExceeded)
	ReportWalltimePolicyDecision("policy-a", "Audit", WalltimePolicyDecisionActionInFlightHold, kueue.WorkloadReasonInFlightWalltimeLimitExceeded)
	ReportWalltimePolicyDecision("policy-b", "Audit", WalltimePolicyDecisionActionInFlightHold, kueue.WorkloadReasonInFlightWalltimeLimitExceeded)

	if got := testutil.ToFloat64(WalltimePolicyDecisionsTotal.WithLabelValues(
		"policy-a", "Enforce", WalltimePolicyDecisionActionInFlightHold, kueue.WorkloadReasonInFlightWalltimeLimitExceeded,
	)); got != 2 {
		t.Errorf("got %v for policy-a Enforce in_flight_hold, want 2", got)
	}
	if got := testutil.ToFloat64(WalltimePolicyDecisionsTotal.WithLabelValues(
		"policy-a", "Audit", WalltimePolicyDecisionActionInFlightHold, kueue.WorkloadReasonInFlightWalltimeLimitExceeded,
	)); got != 1 {
		t.Errorf("got %v for policy-a Audit in_flight_hold, want 1", got)
	}
	if got := testutil.ToFloat64(WalltimePolicyDecisionsTotal.WithLabelValues(
		"policy-b", "Audit", WalltimePolicyDecisionActionInFlightHold, kueue.WorkloadReasonInFlightWalltimeLimitExceeded,
	)); got != 1 {
		t.Errorf("got %v for policy-b Audit in_flight_hold, want 1", got)
	}
	if got := testutil.CollectAndCount(WalltimePolicyDecisionsTotal); got != 3 {
		t.Errorf("got %d decision series, want 3", got)
	}

	// Clearing policy-a removes both Enforce and Audit hold counters for policy-a while keeping policy-b.
	ClearWalltimePolicyMetrics("policy-a")
	expectFilteredMetricsCount(t, WalltimePolicyDecisionsTotal, 0, "policy", "policy-a")
	expectFilteredMetricsCount(t, WalltimePolicyDecisionsTotal, 1, "policy", "policy-b")
	if got := testutil.ToFloat64(WalltimePolicyDecisionsTotal.WithLabelValues(
		"policy-b", "Audit", WalltimePolicyDecisionActionInFlightHold, kueue.WorkloadReasonInFlightWalltimeLimitExceeded,
	)); got != 1 {
		t.Errorf("got %v for policy-b Audit in_flight_hold after clearing policy-a, want 1", got)
	}
}

func TestMetricsResetIsolatesState(t *testing.T) {
	t.Cleanup(Reset)
	Reset()

	ReportWalltimeInFlightCommitted("Cohort", "cohort-a", "nvidia.com/gpu", 4096)
	ReportWalltimePolicyDecision("policy-a", "Enforce", WalltimePolicyDecisionActionInFlightHold, kueue.WorkloadReasonInFlightWalltimeLimitExceeded)
	ReportWorkloadWalltimeRemaining("ns1", "lq1", "cq1", "wl1", 300*time.Second)
	ReportPendingWorkloads("cq1", 2, 1)

	if got := testutil.CollectAndCount(WalltimeInFlightCommittedResourceSeconds); got != 1 {
		t.Fatalf("got %d in-flight committed series before Reset, want 1", got)
	}
	if got := testutil.CollectAndCount(WalltimePolicyDecisionsTotal); got != 1 {
		t.Fatalf("got %d policy decision series before Reset, want 1", got)
	}
	if got := testutil.CollectAndCount(WorkloadWalltimeRemainingSeconds); got != 1 {
		t.Fatalf("got %d workload remaining series before Reset, want 1", got)
	}
	if got := testutil.CollectAndCount(PendingWorkloads); got != 2 {
		t.Fatalf("got %d pending workloads series before Reset, want 2", got)
	}

	Reset()

	if got := testutil.CollectAndCount(WalltimeInFlightCommittedResourceSeconds); got != 0 {
		t.Errorf("got %d in-flight committed series after Reset, want 0", got)
	}
	if got := testutil.CollectAndCount(WalltimePolicyDecisionsTotal); got != 0 {
		t.Errorf("got %d policy decision series after Reset, want 0", got)
	}
	if got := testutil.CollectAndCount(WorkloadWalltimeRemainingSeconds); got != 0 {
		t.Errorf("got %d workload remaining series after Reset, want 0", got)
	}
	if got := testutil.CollectAndCount(PendingWorkloads); got != 0 {
		t.Errorf("got %d pending workloads series after Reset, want 0", got)
	}
}
