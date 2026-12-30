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

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"
	ctrlmetrics "sigs.k8s.io/controller-runtime/pkg/metrics"
)

func TestRegisterWalltimeInFlightMetrics(t *testing.T) {
	origRegistry := ctrlmetrics.Registry
	reg := prometheus.NewRegistry()
	ctrlmetrics.Registry = reg
	t.Cleanup(func() {
		ctrlmetrics.Registry = origRegistry
		WalltimeInFlightCommittedResourceSeconds.Reset()
	})
	WalltimeInFlightCommittedResourceSeconds.Reset()

	Register()

	ReportWalltimeInFlightCommittedResourceSeconds("LocalQueue", "team-ml/h100-training", "nvidia.com/gpu", 7372800)
	ReportWalltimeInFlightCommittedResourceSeconds("ClusterQueue", "gpu-cq", "nvidia.com/gpu", 14745600)
	ReportWalltimeInFlightCommittedResourceSeconds("Cohort", "ml-cohort", "cpu", 3600.5)
	ReportWalltimeInFlightCommittedResourceSeconds("WorkloadPriorityClass", "high-priority", "nvidia.com/gpu", 0)

	expected := `
# HELP kueue_walltime_inflight_committed_resource_seconds The live in-flight committed resource-seconds for a governed walltime policy scope, per 'scope_kind', 'scope_name', and 'resource'
# TYPE kueue_walltime_inflight_committed_resource_seconds gauge
kueue_walltime_inflight_committed_resource_seconds{resource="cpu",scope_kind="Cohort",scope_name="ml-cohort"} 3600.5
kueue_walltime_inflight_committed_resource_seconds{resource="nvidia.com/gpu",scope_kind="ClusterQueue",scope_name="gpu-cq"} 1.47456e+07
kueue_walltime_inflight_committed_resource_seconds{resource="nvidia.com/gpu",scope_kind="LocalQueue",scope_name="team-ml/h100-training"} 7.3728e+06
kueue_walltime_inflight_committed_resource_seconds{resource="nvidia.com/gpu",scope_kind="WorkloadPriorityClass",scope_name="high-priority"} 0
`
	if err := testutil.GatherAndCompare(
		reg,
		strings.NewReader(expected),
		"kueue_walltime_inflight_committed_resource_seconds",
	); err != nil {
		t.Fatalf("GatherAndCompare mismatch after Register: %v", err)
	}

	ClearWalltimeInFlightCommittedResource("LocalQueue", "team-ml/h100-training", "nvidia.com/gpu")
	ClearWalltimeInFlightCommittedScope("ClusterQueue", "gpu-cq")
	ClearWalltimeInFlightCommittedScope("Cohort", "ml-cohort")
	ClearWalltimeInFlightCommittedScope("WorkloadPriorityClass", "high-priority")

	if err := testutil.GatherAndCompare(
		reg,
		strings.NewReader(""),
		"kueue_walltime_inflight_committed_resource_seconds",
	); err != nil {
		t.Fatalf("GatherAndCompare mismatch after cleanup: %v", err)
	}
}

func TestReportAndCleanupWalltimeInFlightCommittedResourceSeconds(t *testing.T) {
	t.Cleanup(WalltimeInFlightCommittedResourceSeconds.Reset)
	WalltimeInFlightCommittedResourceSeconds.Reset()

	// Set initial committed resource-seconds and verify in-place overwrite.
	ReportWalltimeInFlightCommittedResourceSeconds("LocalQueue", "team-a/lq1", "nvidia.com/gpu", 3600)
	if got := testutil.ToFloat64(WalltimeInFlightCommittedResourceSeconds.WithLabelValues("LocalQueue", "team-a/lq1", "nvidia.com/gpu")); got != 3600 {
		t.Errorf("got %v, want 3600", got)
	}

	ReportWalltimeInFlightCommittedResourceSeconds("LocalQueue", "team-a/lq1", "nvidia.com/gpu", 1800.25)
	if got := testutil.ToFloat64(WalltimeInFlightCommittedResourceSeconds.WithLabelValues("LocalQueue", "team-a/lq1", "nvidia.com/gpu")); got != 1800.25 {
		t.Errorf("got %v, want 1800.25", got)
	}
	if got := testutil.CollectAndCount(WalltimeInFlightCommittedResourceSeconds); got != 1 {
		t.Errorf("got %d series after update, want 1", got)
	}

	// Populate multiple scopes and resources, including:
	// - multiple resources under the same scope
	// - same LocalQueue name in a different namespace
	// - same scope_name across different scope_kinds (ClusterQueue vs Cohort)
	// - zero boundary value
	ReportWalltimeInFlightCommittedResourceSeconds("LocalQueue", "team-a/lq1", "cpu", 7200)
	ReportWalltimeInFlightCommittedResourceSeconds("LocalQueue", "team-b/lq1", "nvidia.com/gpu", 900)
	ReportWalltimeInFlightCommittedResourceSeconds("ClusterQueue", "shared-name", "nvidia.com/gpu", 14400)
	ReportWalltimeInFlightCommittedResourceSeconds("ClusterQueue", "shared-name", "cpu", 28800)
	ReportWalltimeInFlightCommittedResourceSeconds("Cohort", "shared-name", "nvidia.com/gpu", 57600)
	ReportWalltimeInFlightCommittedResourceSeconds("WorkloadPriorityClass", "high-prio", "nvidia.com/gpu", 0)

	if got := testutil.CollectAndCount(WalltimeInFlightCommittedResourceSeconds); got != 7 {
		t.Errorf("got %d series, want 7", got)
	}
	if got := testutil.ToFloat64(WalltimeInFlightCommittedResourceSeconds.WithLabelValues("WorkloadPriorityClass", "high-prio", "nvidia.com/gpu")); got != 0 {
		t.Errorf("got %v for zero boundary, want 0", got)
	}

	// Empty resource or non-existent resource must not act as a wildcard.
	ClearWalltimeInFlightCommittedResource("LocalQueue", "team-a/lq1", "")
	ClearWalltimeInFlightCommittedResource("LocalQueue", "team-a/lq1", "memory")
	if got := testutil.CollectAndCount(WalltimeInFlightCommittedResourceSeconds); got != 7 {
		t.Errorf("got %d series after clearing missing/empty resource, want 7", got)
	}

	// Per-resource deletion removes only that (scope_kind, scope_name, resource) series.
	ClearWalltimeInFlightCommittedResource("LocalQueue", "team-a/lq1", "cpu")
	expectFilteredMetricsCount(t, WalltimeInFlightCommittedResourceSeconds, 0, "scope_kind", "LocalQueue", "scope_name", "team-a/lq1", "resource", "cpu")
	expectFilteredMetricsCount(t, WalltimeInFlightCommittedResourceSeconds, 1, "scope_kind", "LocalQueue", "scope_name", "team-a/lq1", "resource", "nvidia.com/gpu")
	expectFilteredMetricsCount(t, WalltimeInFlightCommittedResourceSeconds, 1, "scope_kind", "ClusterQueue", "scope_name", "shared-name", "resource", "cpu")
	if got := testutil.CollectAndCount(WalltimeInFlightCommittedResourceSeconds); got != 6 {
		t.Errorf("got %d series after per-resource delete, want 6", got)
	}

	// Empty scopeKind or scopeName must not act as a wildcard in scope deletion.
	ClearWalltimeInFlightCommittedScope("ClusterQueue", "")
	ClearWalltimeInFlightCommittedScope("", "shared-name")
	ClearWalltimeInFlightCommittedScope("ClusterQueue", "does-not-exist")
	if got := testutil.CollectAndCount(WalltimeInFlightCommittedResourceSeconds); got != 6 {
		t.Errorf("got %d series after clearing empty/missing scope, want 6", got)
	}

	// Per-scope deletion removes all resources for ClusterQueue/shared-name,
	// while preserving Cohort/shared-name (same scope_name, different scope_kind) and all other scopes.
	ClearWalltimeInFlightCommittedScope("ClusterQueue", "shared-name")
	expectFilteredMetricsCount(t, WalltimeInFlightCommittedResourceSeconds, 0, "scope_kind", "ClusterQueue", "scope_name", "shared-name")
	expectFilteredMetricsCount(t, WalltimeInFlightCommittedResourceSeconds, 1, "scope_kind", "Cohort", "scope_name", "shared-name")
	if got := testutil.ToFloat64(WalltimeInFlightCommittedResourceSeconds.WithLabelValues("Cohort", "shared-name", "nvidia.com/gpu")); got != 57600 {
		t.Errorf("got %v for Cohort/shared-name after clearing ClusterQueue/shared-name, want 57600", got)
	}
	if got := testutil.CollectAndCount(WalltimeInFlightCommittedResourceSeconds); got != 4 {
		t.Errorf("got %d series after clearing ClusterQueue/shared-name, want 4", got)
	}

	// Clearing LocalQueue team-a/lq1 must not touch team-b/lq1.
	ClearWalltimeInFlightCommittedScope("LocalQueue", "team-a/lq1")
	expectFilteredMetricsCount(t, WalltimeInFlightCommittedResourceSeconds, 0, "scope_kind", "LocalQueue", "scope_name", "team-a/lq1")
	expectFilteredMetricsCount(t, WalltimeInFlightCommittedResourceSeconds, 1, "scope_kind", "LocalQueue", "scope_name", "team-b/lq1")
	if got := testutil.ToFloat64(WalltimeInFlightCommittedResourceSeconds.WithLabelValues("LocalQueue", "team-b/lq1", "nvidia.com/gpu")); got != 900 {
		t.Errorf("got %v for LocalQueue/team-b/lq1 after clearing team-a/lq1, want 900", got)
	}
	if got := testutil.CollectAndCount(WalltimeInFlightCommittedResourceSeconds); got != 3 {
		t.Errorf("got %d series after clearing LocalQueue/team-a/lq1, want 3", got)
	}

	WalltimeInFlightCommittedResourceSeconds.Reset()
	if got := testutil.CollectAndCount(WalltimeInFlightCommittedResourceSeconds); got != 0 {
		t.Errorf("got %d series after Reset, want 0", got)
	}
}
