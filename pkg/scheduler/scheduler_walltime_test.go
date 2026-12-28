/*
Copyright The Kubernetes Authors.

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

package scheduler

import (
	"context"
	"sync"
	"testing"
	"time"

	apimeta "k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	testingclock "k8s.io/utils/clock/testing"

	kueue "sigs.k8s.io/kueue/apis/kueue/v1beta2"
	qcache "sigs.k8s.io/kueue/pkg/cache/queue"
	schdcache "sigs.k8s.io/kueue/pkg/cache/scheduler"
	"sigs.k8s.io/kueue/pkg/features"
	preemptexpectations "sigs.k8s.io/kueue/pkg/scheduler/preemption/expectations"
	"sigs.k8s.io/kueue/pkg/util/routine"
	utiltesting "sigs.k8s.io/kueue/pkg/util/testing"
	utiltestingapi "sigs.k8s.io/kueue/pkg/util/testing/v1beta2"
	"sigs.k8s.io/kueue/pkg/walltime"
	"sigs.k8s.io/kueue/pkg/workload"
)

// TestInFlightWalltimeLimitSameCycleAccounting verifies that two workloads admitted
// in the same scheduling cycle across sibling ClusterQueues sharing a Cohort inFlightLimit
// cannot both over-admit past the limit.
func TestInFlightWalltimeLimitSameCycleAccounting(t *testing.T) {
	features.SetFeatureGateDuringTest(t, features.WalltimePolicy, true)
	features.SetFeatureGateDuringTest(t, features.InFlightResourceTimeQuotas, true)
	ctx, log := utiltesting.ContextWithLog(t)

	now := time.Now().Truncate(time.Second)
	flavor := utiltestingapi.MakeResourceFlavor("default").Obj()
	cohort := utiltestingapi.MakeCohort("cohort-a").Obj()
	cq1 := utiltestingapi.MakeClusterQueue("cq-1").
		Cohort("cohort-a").
		ResourceGroup(*utiltestingapi.MakeFlavorQuotas("default").
			Resource("nvidia.com/gpu", "16", "0").Obj()).
		Obj()
	cq2 := utiltestingapi.MakeClusterQueue("cq-2").
		Cohort("cohort-a").
		ResourceGroup(*utiltestingapi.MakeFlavorQuotas("default").
			Resource("nvidia.com/gpu", "16", "0").Obj()).
		Obj()
	lq1 := utiltestingapi.MakeLocalQueue("lq-1", "default").ClusterQueue("cq-1").Obj()
	lq2 := utiltestingapi.MakeLocalQueue("lq-2", "default").ClusterQueue("cq-2").Obj()

	// Cohort inFlightLimit = 100 GPU-hours. Each workload wants 8 GPUs * 10h = 80 GPU-hours.
	// Only ONE can be admitted in the same scheduling cycle (80 + 80 = 160 > 100).
	policy := &kueue.WalltimePolicy{
		Name: "cohort-a-inflight",
		Spec: kueue.WalltimePolicySpec{
			EnforcementMode: new(kueue.EnforcementModeEnforce),
			TargetRef:       &kueue.PolicyTargetReference{Kind: kueue.PolicyTargetKindCohort, Name: "cohort-a"},
			Duration:        &kueue.DurationLimits{DefaultSeconds: new(int32(4 * 3600))},
			InFlightLimit: []kueue.ResourceTimeLimit{
				{Name: "nvidia.com/gpu", LimitSeconds: 100 * 3600},
			},
		},
	}

	wl1 := utiltestingapi.MakeWorkload("wl-1", "default").
		Queue("lq-1").
		Creation(now.Add(-2 * time.Minute)).
		MaximumExecutionTimeSeconds(10 * 3600).
		PodSets(*utiltestingapi.MakePodSet("main", 1).Request("nvidia.com/gpu", "8").Obj()).
		Obj()
	wl2 := utiltestingapi.MakeWorkload("wl-2", "default").
		Queue("lq-2").
		Creation(now.Add(-time.Minute)).
		MaximumExecutionTimeSeconds(10 * 3600).
		PodSets(*utiltestingapi.MakePodSet("main", 1).Request("nvidia.com/gpu", "8").Obj()).
		Obj()

	cl := utiltesting.NewClientBuilder().
		WithObjects(utiltesting.MakeNamespaceWrapper("default").Obj(), cohort, cq1, cq2, lq1, lq2, policy, wl1, wl2).
		WithStatusSubresource(&kueue.Workload{}).
		Build()

	cqCache := schdcache.New(cl)
	qManager := qcache.NewManagerForUnitTests(cl, cqCache,
		qcache.WithPreemptionExpectations(preemptexpectations.New()))
	cqCache.AddOrUpdateResourceFlavor(log, flavor)
	if err := cqCache.AddOrUpdateCohort(cohort); err != nil {
		t.Fatalf("AddOrUpdateCohort: %v", err)
	}
	for _, cq := range []*kueue.ClusterQueue{cq1, cq2} {
		if err := cqCache.AddClusterQueue(ctx, cq); err != nil {
			t.Fatalf("AddClusterQueue %s: %v", cq.Name, err)
		}
		if err := qManager.AddClusterQueue(ctx, cq); err != nil {
			t.Fatalf("qManager.AddClusterQueue %s: %v", cq.Name, err)
		}
	}
	for _, lq := range []*kueue.LocalQueue{lq1, lq2} {
		if err := qManager.AddLocalQueue(ctx, lq); err != nil {
			t.Fatalf("AddLocalQueue %s: %v", lq.Name, err)
		}
	}
	if err := qManager.AddOrUpdateWorkload(ctx, log, wl1); err != nil {
		t.Fatalf("AddOrUpdateWorkload wl1: %v", err)
	}
	if err := qManager.AddOrUpdateWorkload(ctx, log, wl2); err != nil {
		t.Fatalf("AddOrUpdateWorkload wl2: %v", err)
	}

	wtStore := walltime.NewStore()
	wtStore.Upsert(policy)

	sched := New(qManager, cqCache, cl, &utiltesting.EventRecorder{},
		WithClock(t, testingclock.NewFakeClock(now)),
		WithPreemptionExpectations(preemptexpectations.New()),
		WithWalltimeStore(wtStore),
	)
	var wg sync.WaitGroup
	sched.setAdmissionRoutineWrapper(routine.NewWrapper(
		func() { wg.Add(1) },
		func() { wg.Done() },
	))
	ctx, cancel := context.WithTimeout(ctx, queueingTimeout)
	defer cancel()
	go qManager.CleanUpOnContext(ctx)

	// Single scheduling cycle must admit wl-1 (80h) and hold wl-2 (80h + 80h > 100h).
	sched.schedule(ctx)
	wg.Wait()

	var got1, got2 kueue.Workload
	if err := cl.Get(ctx, types.NamespacedName{Namespace: "default", Name: "wl-1"}, &got1); err != nil {
		t.Fatalf("Get wl-1: %v", err)
	}
	if err := cl.Get(ctx, types.NamespacedName{Namespace: "default", Name: "wl-2"}, &got2); err != nil {
		t.Fatalf("Get wl-2: %v", err)
	}

	admittedCount := 0
	var held *kueue.Workload
	for _, w := range []*kueue.Workload{&got1, &got2} {
		if workload.IsAdmitted(w) {
			admittedCount++
		} else {
			held = w
		}
	}
	if admittedCount != 1 {
		t.Fatalf("expected exactly 1 workload admitted in same cycle under cohort inFlightLimit, got %d (wl1 admitted=%v, wl2 admitted=%v)",
			admittedCount, workload.IsAdmitted(&got1), workload.IsAdmitted(&got2))
	}
	qrCond := apimeta.FindStatusCondition(held.Status.Conditions, kueue.WorkloadQuotaReserved)
	if qrCond == nil || qrCond.Status != metav1.ConditionFalse || qrCond.Reason != kueue.WorkloadQuotaReservedReasonInFlightWalltimeLimitExceeded {
		t.Fatalf("expected held workload to have QuotaReserved=False reason=%s, got %+v",
			kueue.WorkloadQuotaReservedReasonInFlightWalltimeLimitExceeded, qrCond)
	}
}

// TestInFlightWalltimeLimitNoEquivalenceHashStarvation verifies that holding a long-walltime
// workload (24h) on inFlightLimit with SchedulingEquivalenceHashing=true does NOT bulk-evict
// a same-shape shorter-walltime (2h) workload in the same ClusterQueue.
func TestInFlightWalltimeLimitNoEquivalenceHashStarvation(t *testing.T) {
	features.SetFeatureGateDuringTest(t, features.WalltimePolicy, true)
	features.SetFeatureGateDuringTest(t, features.InFlightResourceTimeQuotas, true)
	features.SetFeatureGateDuringTest(t, features.SchedulingEquivalenceHashing, true)
	ctx, log := utiltesting.ContextWithLog(t)

	now := time.Now().Truncate(time.Second)
	flavor := utiltestingapi.MakeResourceFlavor("default").Obj()
	cq := utiltestingapi.MakeClusterQueue("cq-1").
		ResourceGroup(*utiltestingapi.MakeFlavorQuotas("default").
			Resource("nvidia.com/gpu", "32", "0").Obj()).
		Obj()
	lq := utiltestingapi.MakeLocalQueue("lq-1", "default").ClusterQueue("cq-1").Obj()

	// inFlightLimit = 100 GPU-hours.
	policy := &kueue.WalltimePolicy{
		Name: "lq-1-inflight",
		Spec: kueue.WalltimePolicySpec{
			EnforcementMode: new(kueue.EnforcementModeEnforce),
			TargetRef:       &kueue.PolicyTargetReference{Kind: kueue.PolicyTargetKindLocalQueue, Namespace: new("default"), Name: "lq-1"},
			Duration:        &kueue.DurationLimits{DefaultSeconds: new(int32(4 * 3600))},
			InFlightLimit: []kueue.ResourceTimeLimit{
				{Name: "nvidia.com/gpu", LimitSeconds: 100 * 3600},
			},
		},
	}

	// Already admitted workload consuming 8 GPUs * 10h = 80 GPU-hours.
	running := utiltestingapi.MakeWorkload("wl-running", "default").
		Queue("lq-1").
		Creation(now.Add(-10*time.Minute)).
		MaximumExecutionTimeSeconds(10*3600).
		PodSets(*utiltestingapi.MakePodSet("main", 1).Request("nvidia.com/gpu", "8").Obj()).
		ReserveQuotaAt(utiltestingapi.MakeAdmission("cq-1").PodSets(
			utiltestingapi.MakePodSetAssignment("main").
				Assignment("nvidia.com/gpu", "default", "8").Count(1).Obj(),
		).Obj(), now).
		AdmittedAt(true, now).
		Obj()

	// Two pending workloads with IDENTICAL pod shape (4 GPUs) so they share the same scheduling hash:
	// - wl-long: 4 GPUs * 24h = 96 GPU-hours (80 + 96 = 176 > 100 -> blocked)
	// - wl-short: 4 GPUs * 2h = 8 GPU-hours (80 + 8 = 88 <= 100 -> must be admitted!)
	wlLong := utiltestingapi.MakeWorkload("wl-long", "default").
		Queue("lq-1").
		Creation(now.Add(-2 * time.Minute)).
		MaximumExecutionTimeSeconds(24 * 3600).
		PodSets(*utiltestingapi.MakePodSet("main", 1).Request("nvidia.com/gpu", "4").Obj()).
		Obj()
	wlShort := utiltestingapi.MakeWorkload("wl-short", "default").
		Queue("lq-1").
		Creation(now.Add(-time.Minute)).
		MaximumExecutionTimeSeconds(2 * 3600).
		PodSets(*utiltestingapi.MakePodSet("main", 1).Request("nvidia.com/gpu", "4").Obj()).
		Obj()

	cl := utiltesting.NewClientBuilder().
		WithObjects(utiltesting.MakeNamespaceWrapper("default").Obj(), cq, lq, policy, running, wlLong, wlShort).
		WithStatusSubresource(&kueue.Workload{}).
		Build()

	cqCache := schdcache.New(cl)
	qManager := qcache.NewManagerForUnitTests(cl, cqCache,
		qcache.WithPreemptionExpectations(preemptexpectations.New()))
	cqCache.AddOrUpdateResourceFlavor(log, flavor)
	if err := cqCache.AddClusterQueue(ctx, cq); err != nil {
		t.Fatalf("AddClusterQueue: %v", err)
	}
	if err := qManager.AddClusterQueue(ctx, cq); err != nil {
		t.Fatalf("qManager.AddClusterQueue: %v", err)
	}
	if err := qManager.AddLocalQueue(ctx, lq); err != nil {
		t.Fatalf("AddLocalQueue: %v", err)
	}
	if !cqCache.AddOrUpdateWorkload(ctx, log, running) {
		t.Fatal("failed to add running workload to cache")
	}
	if err := qManager.AddOrUpdateWorkload(ctx, log, wlLong); err != nil {
		t.Fatalf("AddOrUpdateWorkload wlLong: %v", err)
	}
	if err := qManager.AddOrUpdateWorkload(ctx, log, wlShort); err != nil {
		t.Fatalf("AddOrUpdateWorkload wlShort: %v", err)
	}

	wtStore := walltime.NewStore()
	wtStore.Upsert(policy)

	sched := New(qManager, cqCache, cl, &utiltesting.EventRecorder{},
		WithClock(t, testingclock.NewFakeClock(now)),
		WithPreemptionExpectations(preemptexpectations.New()),
		WithWalltimeStore(wtStore),
	)
	var wg sync.WaitGroup
	sched.setAdmissionRoutineWrapper(routine.NewWrapper(
		func() { wg.Add(1) },
		func() { wg.Done() },
	))
	ctx, cancel := context.WithTimeout(ctx, queueingTimeout)
	defer cancel()
	go qManager.CleanUpOnContext(ctx)

	// Cycle 1: evaluates wl-long, holds it with RequeueReasonGeneric (must NOT bulk-evict wl-short).
	sched.schedule(ctx)
	wg.Wait()

	// Cycle 2: wl-short must still be active in the heap and get admitted.
	sched.schedule(ctx)
	wg.Wait()

	var gotLong, gotShort kueue.Workload
	if err := cl.Get(ctx, types.NamespacedName{Namespace: "default", Name: "wl-long"}, &gotLong); err != nil {
		t.Fatalf("Get wl-long: %v", err)
	}
	if err := cl.Get(ctx, types.NamespacedName{Namespace: "default", Name: "wl-short"}, &gotShort); err != nil {
		t.Fatalf("Get wl-short: %v", err)
	}

	if workload.IsAdmitted(&gotLong) {
		t.Fatal("expected wl-long to remain unadmitted due to inFlightLimit")
	}
	if !workload.IsAdmitted(&gotShort) {
		t.Fatalf("expected same-shape shorter wl-short to be admitted (not starved by SchedulingEquivalenceHashing); conditions=%+v", gotShort.Status.Conditions)
	}
}
