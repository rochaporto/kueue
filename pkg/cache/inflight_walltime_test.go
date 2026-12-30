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

package cache

import (
	"context"
	"testing"

	"github.com/google/go-cmp/cmp"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	kueuealpha "sigs.k8s.io/kueue/apis/kueue/v1alpha1"
	kueue "sigs.k8s.io/kueue/apis/kueue/v1beta1"
	utilindexer "sigs.k8s.io/kueue/pkg/controller/core/indexer"
	"sigs.k8s.io/kueue/pkg/features"
	utiltesting "sigs.k8s.io/kueue/pkg/util/testing"
	"sigs.k8s.io/kueue/pkg/workload"
)

func newTestCacheWithScheme(t *testing.T) *Cache {
	t.Helper()
	scheme := runtime.NewScheme()
	if err := kueue.AddToScheme(scheme); err != nil {
		t.Fatalf("kueue.AddToScheme: %v", err)
	}
	if err := kueuealpha.AddToScheme(scheme); err != nil {
		t.Fatalf("kueuealpha.AddToScheme: %v", err)
	}
	cl := fake.NewClientBuilder().
		WithScheme(scheme).
		WithIndex(&kueue.LocalQueue{}, utilindexer.QueueClusterQueueKey, utilindexer.IndexQueueClusterQueue).
		WithIndex(&kueue.Workload{}, utilindexer.WorkloadClusterQueueKey, utilindexer.IndexWorkloadClusterQueue).
		Build()
	return New(cl)
}

func TestSnapshotPropagatesWalltimePoliciesAndTargetLabels(t *testing.T) {
	ctx := context.Background()

	t.Run("gate enabled snapshots sorted WalltimePolicies and all target labels with isolation", func(t *testing.T) {
		features.SetFeatureGateDuringTest(t, features.WalltimePolicy, true)
		features.SetFeatureGateDuringTest(t, features.InFlightResourceTimeQuotas, true)

		c := newTestCacheWithScheme(t)

		cohort := &kueuealpha.Cohort{
			ObjectMeta: metav1.ObjectMeta{
				Name:   "shared-cohort",
				Labels: map[string]string{"org": "ml"},
			},
		}
		if err := c.AddOrUpdateCohort(cohort); err != nil {
			t.Fatalf("AddOrUpdateCohort: %v", err)
		}

		cq := utiltesting.MakeClusterQueue("gpu-cq").
			Cohort("shared-cohort").
			Label("tier", "gold").
			Obj()
		if err := c.AddClusterQueue(ctx, cq); err != nil {
			t.Fatalf("AddClusterQueue: %v", err)
		}

		lq := utiltesting.MakeLocalQueue("lq-a", "team-a").
			ClusterQueue("gpu-cq").
			Obj()
		lq.Labels = map[string]string{"tier": "standard"}
		if err := c.AddLocalQueue(lq); err != nil {
			t.Fatalf("AddLocalQueue: %v", err)
		}

		// Update LocalQueue labels in-place (same ClusterQueue) and verify cache updates them.
		lqUpdated := lq.DeepCopy()
		lqUpdated.Labels = map[string]string{"tier": "premium"}
		if err := c.UpdateLocalQueue(lq, lqUpdated); err != nil {
			t.Fatalf("UpdateLocalQueue: %v", err)
		}

		wpc := &kueue.WorkloadPriorityClass{
			ObjectMeta: metav1.ObjectMeta{
				Name:   "interactive-qos",
				Labels: map[string]string{"qos": "interactive"},
			},
			Value: 1000,
		}
		c.AddOrUpdateWorkloadPriorityClass(wpc)

		wpB := &kueuealpha.WalltimePolicy{
			ObjectMeta: metav1.ObjectMeta{Name: "policy-b"},
			Spec: kueuealpha.WalltimePolicySpec{
				EnforcementMode: ptr.To(kueuealpha.EnforcementModeEnforce),
				TargetRef: &kueuealpha.PolicyTargetReference{
					Kind: kueuealpha.PolicyTargetKindClusterQueue,
					Name: "gpu-cq",
				},
				Duration: &kueuealpha.DurationLimits{DefaultSeconds: ptr.To[int32](3600)},
				InFlightLimit: []kueuealpha.ResourceTimeLimit{
					{Name: corev1.ResourceName("nvidia.com/gpu"), LimitSeconds: 7200},
				},
			},
		}
		wpA := wpB.DeepCopy()
		wpA.Name = "policy-a"
		c.AddOrUpdateWalltimePolicy(wpB)
		c.AddOrUpdateWalltimePolicy(wpA)

		snap, err := c.Snapshot(ctx)
		if err != nil {
			t.Fatalf("Snapshot: %v", err)
		}

		if len(snap.WalltimePolicies) != 2 || snap.WalltimePolicies[0].Name != "policy-a" || snap.WalltimePolicies[1].Name != "policy-b" {
			t.Fatalf("unexpected WalltimePolicies order: %+v", snap.WalltimePolicies)
		}
		if diff := cmp.Diff(map[string]string{"org": "ml"}, snap.Cohorts["shared-cohort"].Labels); diff != "" {
			t.Errorf("CohortSnapshot.Labels mismatch (-want +got):\n%s", diff)
		}
		if diff := cmp.Diff(map[string]string{"tier": "gold"}, snap.ClusterQueues["gpu-cq"].Labels); diff != "" {
			t.Errorf("ClusterQueueSnapshot.Labels mismatch (-want +got):\n%s", diff)
		}
		if diff := cmp.Diff(map[string]string{"tier": "premium"}, snap.ClusterQueues["gpu-cq"].LocalQueueLabels["team-a/lq-a"]); diff != "" {
			t.Errorf("LocalQueueLabels mismatch (-want +got):\n%s", diff)
		}
		if diff := cmp.Diff(map[string]string{"qos": "interactive"}, snap.WorkloadPriorityClassLabels["interactive-qos"]); diff != "" {
			t.Errorf("WorkloadPriorityClassLabels mismatch (-want +got):\n%s", diff)
		}

		// Verify snapshot isolation: mutating snapshot labels/policies does not mutate cache state.
		snap.WalltimePolicies[0].Spec.InFlightLimit[0].LimitSeconds = 1
		snap.ClusterQueues["gpu-cq"].Labels["tier"] = "mutated"
		snap.ClusterQueues["gpu-cq"].LocalQueueLabels["team-a/lq-a"]["tier"] = "mutated"
		snap.Cohorts["shared-cohort"].Labels["org"] = "mutated"
		snap.WorkloadPriorityClassLabels["interactive-qos"]["qos"] = "mutated"

		snap2, err := c.Snapshot(ctx)
		if err != nil {
			t.Fatalf("second Snapshot: %v", err)
		}
		if got := snap2.WalltimePolicies[0].Spec.InFlightLimit[0].LimitSeconds; got != 7200 {
			t.Errorf("cache WalltimePolicy mutated via snapshot: got %d, want 7200", got)
		}
		if got := snap2.ClusterQueues["gpu-cq"].Labels["tier"]; got != "gold" {
			t.Errorf("cache CQ labels mutated via snapshot: got %q, want gold", got)
		}
		if got := snap2.ClusterQueues["gpu-cq"].LocalQueueLabels["team-a/lq-a"]["tier"]; got != "premium" {
			t.Errorf("cache LQ labels mutated via snapshot: got %q, want premium", got)
		}
		if got := snap2.Cohorts["shared-cohort"].Labels["org"]; got != "ml" {
			t.Errorf("cache Cohort labels mutated via snapshot: got %q, want ml", got)
		}
		if got := snap2.WorkloadPriorityClassLabels["interactive-qos"]["qos"]; got != "interactive" {
			t.Errorf("cache WPC labels mutated via snapshot: got %q, want interactive", got)
		}

		// Deletion cleans up snapshot entries.
		c.DeleteWalltimePolicy("policy-a")
		c.DeleteWorkloadPriorityClass("interactive-qos")
		snap3, err := c.Snapshot(ctx)
		if err != nil {
			t.Fatalf("third Snapshot: %v", err)
		}
		if len(snap3.WalltimePolicies) != 1 || snap3.WalltimePolicies[0].Name != "policy-b" {
			t.Errorf("after delete WalltimePolicies = %+v, want only policy-b", snap3.WalltimePolicies)
		}
		if _, exists := snap3.WorkloadPriorityClassLabels["interactive-qos"]; exists {
			t.Errorf("deleted WPC still present in snapshot")
		}
	})

	t.Run("gate disabled omits WalltimePolicies and WPC labels from Snapshot", func(t *testing.T) {
		features.SetFeatureGateDuringTest(t, features.WalltimePolicy, true)
		features.SetFeatureGateDuringTest(t, features.InFlightResourceTimeQuotas, false)

		c := newTestCacheWithScheme(t)
		c.AddOrUpdateWalltimePolicy(&kueuealpha.WalltimePolicy{ObjectMeta: metav1.ObjectMeta{Name: "p1"}})
		c.AddOrUpdateWorkloadPriorityClass(&kueue.WorkloadPriorityClass{ObjectMeta: metav1.ObjectMeta{Name: "wpc1", Labels: map[string]string{"a": "b"}}})

		snap, err := c.Snapshot(ctx)
		if err != nil {
			t.Fatalf("Snapshot: %v", err)
		}
		if len(snap.WalltimePolicies) != 0 {
			t.Errorf("expected empty WalltimePolicies when gate disabled, got %d", len(snap.WalltimePolicies))
		}
		if len(snap.WorkloadPriorityClassLabels) != 0 {
			t.Errorf("expected empty WorkloadPriorityClassLabels when gate disabled, got %d", len(snap.WorkloadPriorityClassLabels))
		}
	})
}

func TestCacheWorkloadRemovalListenerAndQuotaReservedTracking(t *testing.T) {
	ctx := context.Background()
	c := newTestCacheWithScheme(t)

	cq := utiltesting.MakeClusterQueue("gpu-cq").Obj()
	if err := c.AddClusterQueue(ctx, cq); err != nil {
		t.Fatalf("AddClusterQueue: %v", err)
	}

	var removedKeys []string
	var removedCQs []string
	c.AddWorkloadRemovalListener(func(wl *kueue.Workload, cqName string) {
		// Verify listener runs outside cache lock (can safely acquire RLock).
		_ = c.ClusterQueueActive(cqName)
		removedKeys = append(removedKeys, workload.Key(wl))
		removedCQs = append(removedCQs, cqName)
	})

	// QuotaReserved-only workload (Admitted=False) assumed into ClusterQueue.Workloads.
	wl := utiltesting.MakeWorkload("wl-reserved", "ns-a").
		Queue("lq-a").
		MaximumExecutionTimeSeconds(3600).
		ReserveQuota(utiltesting.MakeAdmission("gpu-cq").Obj()).
		Obj()
	if err := c.AssumeWorkload(wl); err != nil {
		t.Fatalf("AssumeWorkload: %v", err)
	}

	snap, err := c.Snapshot(ctx)
	if err != nil {
		t.Fatalf("Snapshot: %v", err)
	}
	if _, exists := snap.ClusterQueues["gpu-cq"].Workloads[workload.Key(wl)]; !exists {
		t.Fatalf("QuotaReserved-only workload missing from snapshot ClusterQueue.Workloads")
	}

	if err := c.ForgetWorkload(wl); err != nil {
		t.Fatalf("ForgetWorkload: %v", err)
	}
	if len(removedKeys) != 1 || removedKeys[0] != "ns-a/wl-reserved" || removedCQs[0] != "gpu-cq" {
		t.Fatalf("unexpected removal notifications after ForgetWorkload: keys=%v cqs=%v", removedKeys, removedCQs)
	}

	// Re-add and delete workload via DeleteWorkload.
	if !c.AddOrUpdateWorkload(wl) {
		t.Fatalf("AddOrUpdateWorkload returned false")
	}
	if err := c.DeleteWorkload(wl); err != nil {
		t.Fatalf("DeleteWorkload: %v", err)
	}
	if len(removedKeys) != 2 {
		t.Fatalf("expected 2 removal notifications after DeleteWorkload, got %d", len(removedKeys))
	}
}
