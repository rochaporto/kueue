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

package core

import (
	"context"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/tools/record"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/event"

	kueuealpha "sigs.k8s.io/kueue/apis/kueue/v1alpha1"
	kueue "sigs.k8s.io/kueue/apis/kueue/v1beta1"
	"sigs.k8s.io/kueue/pkg/cache"
	"sigs.k8s.io/kueue/pkg/features"
	"sigs.k8s.io/kueue/pkg/hierarchy/walltime"
	"sigs.k8s.io/kueue/pkg/queue"
	utiltesting "sigs.k8s.io/kueue/pkg/util/testing"
	"sigs.k8s.io/kueue/pkg/workload"
)

func TestWorkloadReconcilerUpdateEvictionUnblocksInFlightWorkloadsImmediately(t *testing.T) {
	features.SetFeatureGateDuringTest(t, features.WalltimePolicy, true)
	features.SetFeatureGateDuringTest(t, features.InFlightResourceTimeQuotas, true)

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	ns := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: "default"}}
	rf := utiltesting.MakeResourceFlavor("default").Obj()
	cq := utiltesting.MakeClusterQueue("cq-evict").
		ResourceGroup(*utiltesting.MakeFlavorQuotas("default").Resource(corev1.ResourceCPU, "10").Obj()).
		Obj()
	lq := utiltesting.MakeLocalQueue("lq-evict", "default").ClusterQueue("cq-evict").Obj()

	now := time.Now().UTC().Truncate(time.Second)
	running := utiltesting.MakeWorkload("wl-run", "default").
		Queue("lq-evict").
		Request(corev1.ResourceCPU, "2").
		MaximumExecutionTimeSeconds(100).
		ReserveQuota(utiltesting.MakeAdmission("cq-evict").Assignment(corev1.ResourceCPU, "default", "2").Obj()).
		AdmittedAt(true, now).
		Obj()
	held := utiltesting.MakeWorkload("wl-held", "default").
		Queue("lq-evict").
		Request(corev1.ResourceCPU, "2").
		MaximumExecutionTimeSeconds(100).
		Obj()

	cl := utiltesting.NewClientBuilder().WithObjects(ns, rf, cq, lq, running, held).Build()
	cCache := cache.New(cl)
	cCache.AddOrUpdateResourceFlavor(rf)
	if err := cCache.AddClusterQueue(ctx, cq); err != nil {
		t.Fatalf("cCache.AddClusterQueue: %v", err)
	}
	if !cCache.AddOrUpdateWorkload(running) {
		t.Fatalf("cCache.AddOrUpdateWorkload(running) = false, want true")
	}

	qMgr := queue.NewManager(cl, cCache, queue.WithInFlightMinRequeueInterval(time.Hour))
	go qMgr.CleanUpOnContext(ctx)
	if err := qMgr.AddClusterQueue(ctx, cq); err != nil {
		t.Fatalf("qMgr.AddClusterQueue: %v", err)
	}
	if err := qMgr.AddLocalQueue(ctx, lq); err != nil {
		t.Fatalf("qMgr.AddLocalQueue: %v", err)
	}
	if !qMgr.AddOrUpdateWorkload(held) {
		t.Fatalf("qMgr.AddOrUpdateWorkload(held) = false, want true")
	}

	// Pop held and place it into inadmissibleWorkloads with a long burn-down timer.
	heads := qMgr.Heads(ctx)
	if len(heads) != 1 || heads[0].Obj.Name != "wl-held" {
		t.Fatalf("initial Heads() = %v, want [wl-held]", heads)
	}
	if !qMgr.RequeueWorkload(ctx, &heads[0], queue.RequeueReasonInFlightWalltimeLimit) {
		t.Fatalf("RequeueWorkload() = false, want true")
	}
	qMgr.ScheduleInFlightBurnDown("ClusterQueue/cq-evict", "cq-evict", 30*time.Minute)

	scope := walltime.NewInFlightScopeKey(kueuealpha.PolicyTargetKindClusterQueue, "", "cq-evict")
	if got := cCache.InFlightCommitted(scope, corev1.ResourceCPU, now); got != 200 {
		t.Fatalf("InFlightCommitted before eviction = %v, want 200", got)
	}

	// Mark running workload as Evicted=True while QuotaReserved and Admitted are still True.
	evicted := running.DeepCopy()
	workload.SetEvictedCondition(evicted, kueue.WorkloadEvictedByPreemption, "preempted")

	rec := NewWorkloadReconciler(cl, qMgr, cCache, record.NewFakeRecorder(4))
	rec.Update(event.UpdateEvent{ObjectOld: running, ObjectNew: evicted})

	if got := cCache.InFlightCommitted(scope, corev1.ResourceCPU, now); got != 0 {
		t.Fatalf("InFlightCommitted after eviction = %v, want 0", got)
	}
	// Held workload must be immediately moved back to active heap (unblocked early).
	requeuedHeads := qMgr.Heads(ctx)
	if len(requeuedHeads) != 1 || requeuedHeads[0].Obj.Name != "wl-held" {
		t.Fatalf("Heads() after eviction = %v, want [wl-held]", requeuedHeads)
	}
}

func TestTargetLabelUpdatesUnblockInFlightPolicies(t *testing.T) {
	t.Run("CohortReconciler.Update processes label-only updates only when gate enabled", func(t *testing.T) {
		oldCohort := &kueuealpha.Cohort{
			ObjectMeta: metav1.ObjectMeta{Name: "team-cohort", Labels: map[string]string{"tier": "std"}},
		}
		newCohort := oldCohort.DeepCopy()
		newCohort.Labels = map[string]string{}

		rec := NewCohortReconciler(nil, nil, nil)

		features.SetFeatureGateDuringTest(t, features.WalltimePolicy, true)
		features.SetFeatureGateDuringTest(t, features.InFlightResourceTimeQuotas, false)
		if rec.Update(event.UpdateEvent{ObjectOld: oldCohort, ObjectNew: newCohort}) {
			t.Fatalf("CohortReconciler.Update() = true when gate disabled, want false")
		}

		features.SetFeatureGateDuringTest(t, features.InFlightResourceTimeQuotas, true)
		if !rec.Update(event.UpdateEvent{ObjectOld: oldCohort, ObjectNew: newCohort}) {
			t.Fatalf("CohortReconciler.Update() = false on label change when gate enabled, want true")
		}
	})

	t.Run("LocalQueueReconciler.Update detaching targetSelector label unblocks held workload", func(t *testing.T) {
		features.SetFeatureGateDuringTest(t, features.WalltimePolicy, true)
		features.SetFeatureGateDuringTest(t, features.InFlightResourceTimeQuotas, true)

		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()

		ns := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: "default"}}
		rf := utiltesting.MakeResourceFlavor("default").Obj()
		cq := utiltesting.MakeClusterQueue("cq-lq").
			ResourceGroup(*utiltesting.MakeFlavorQuotas("default").Resource(corev1.ResourceCPU, "10").Obj()).
			Obj()
		lqOld := utiltesting.MakeLocalQueue("lq-a", "default").ClusterQueue("cq-lq").Label("tier", "strict").Obj()
		lqNew := lqOld.DeepCopy()
		lqNew.Labels = nil

		now := time.Now().UTC().Truncate(time.Second)
		running := utiltesting.MakeWorkload("wl-run", "default").
			Queue("lq-a").
			Request(corev1.ResourceCPU, "2").
			MaximumExecutionTimeSeconds(100).
			ReserveQuota(utiltesting.MakeAdmission("cq-lq").Assignment(corev1.ResourceCPU, "default", "2").Obj()).
			AdmittedAt(true, now).
			Obj()
		held := utiltesting.MakeWorkload("wl-held", "default").
			Queue("lq-a").
			Request(corev1.ResourceCPU, "2").
			MaximumExecutionTimeSeconds(100).
			Obj()

		cl := utiltesting.NewClientBuilder().WithObjects(ns, rf, cq, lqOld, running, held).Build()
		cCache := cache.New(cl)
		cCache.AddOrUpdateResourceFlavor(rf)
		if err := cCache.AddClusterQueue(ctx, cq); err != nil {
			t.Fatalf("AddClusterQueue: %v", err)
		}
		if !cCache.AddOrUpdateWorkload(running) {
			t.Fatalf("AddOrUpdateWorkload(running) = false")
		}
		wp := &kueuealpha.WalltimePolicy{
			ObjectMeta: metav1.ObjectMeta{Name: "wp-lq-sel"},
			Spec: kueuealpha.WalltimePolicySpec{
				EnforcementMode: ptr.To(kueuealpha.EnforcementModeEnforce),
				TargetSelector: &kueuealpha.PolicyTargetSelector{
					Kind:          kueuealpha.PolicyTargetKindLocalQueue,
					LabelSelector: metav1.LabelSelector{MatchLabels: map[string]string{"tier": "strict"}},
				},
				Duration: &kueuealpha.DurationLimits{DefaultSeconds: ptr.To[int32](100)},
				InFlightLimit: []kueuealpha.ResourceTimeLimit{
					{Name: corev1.ResourceCPU, LimitSeconds: 250},
				},
			},
		}
		if err := cCache.AddOrUpdateWalltimePolicy(wp); err != nil {
			t.Fatalf("AddOrUpdateWalltimePolicy: %v", err)
		}

		qMgr := queue.NewManager(cl, cCache, queue.WithInFlightMinRequeueInterval(time.Hour))
		go qMgr.CleanUpOnContext(ctx)
		if err := qMgr.AddClusterQueue(ctx, cq); err != nil {
			t.Fatalf("qMgr.AddClusterQueue: %v", err)
		}
		if err := qMgr.AddLocalQueue(ctx, lqOld); err != nil {
			t.Fatalf("qMgr.AddLocalQueue: %v", err)
		}
		if !qMgr.AddOrUpdateWorkload(held) {
			t.Fatalf("qMgr.AddOrUpdateWorkload(held) = false, want true")
		}
		if cCache.NewCycleView(now).Evaluate(held, "cq-lq", now).Allowed {
			t.Fatalf("Evaluate() while LocalQueue matches label = allowed, want held")
		}
		heads := qMgr.Heads(ctx)
		if !qMgr.RequeueWorkload(ctx, &heads[0], queue.RequeueReasonInFlightWalltimeLimit) {
			t.Fatalf("RequeueWorkload() = false, want true")
		}

		lqRec := NewLocalQueueReconciler(cl, qMgr, cCache)
		lqRec.Update(event.UpdateEvent{ObjectOld: lqOld, ObjectNew: lqNew})

		if !cCache.NewCycleView(now).Evaluate(held, "cq-lq", now).Allowed {
			t.Fatalf("Evaluate() after detaching LocalQueue label = held, want allowed")
		}
		requeuedHeads := qMgr.Heads(ctx)
		if len(requeuedHeads) != 1 || requeuedHeads[0].Obj.Name != "wl-held" {
			t.Fatalf("Heads() after LocalQueue label detachment = %v, want [wl-held]", requeuedHeads)
		}
	})

	t.Run("ClusterQueueReconciler.Update detaching targetSelector label unblocks held workload", func(t *testing.T) {
		features.SetFeatureGateDuringTest(t, features.WalltimePolicy, true)
		features.SetFeatureGateDuringTest(t, features.InFlightResourceTimeQuotas, true)

		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()

		ns := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: "default"}}
		rf := utiltesting.MakeResourceFlavor("default").Obj()
		cqOld := utiltesting.MakeClusterQueue("cq-sel").
			Label("tier", "strict").
			ResourceGroup(*utiltesting.MakeFlavorQuotas("default").Resource(corev1.ResourceCPU, "10").Obj()).
			Obj()
		cqNew := cqOld.DeepCopy()
		cqNew.Labels = nil
		lq := utiltesting.MakeLocalQueue("lq-cq", "default").ClusterQueue("cq-sel").Obj()

		now := time.Now().UTC().Truncate(time.Second)
		running := utiltesting.MakeWorkload("wl-run", "default").
			Queue("lq-cq").
			Request(corev1.ResourceCPU, "2").
			MaximumExecutionTimeSeconds(100).
			ReserveQuota(utiltesting.MakeAdmission("cq-sel").Assignment(corev1.ResourceCPU, "default", "2").Obj()).
			AdmittedAt(true, now).
			Obj()
		held := utiltesting.MakeWorkload("wl-held", "default").
			Queue("lq-cq").
			Request(corev1.ResourceCPU, "2").
			MaximumExecutionTimeSeconds(100).
			Obj()

		cl := utiltesting.NewClientBuilder().WithObjects(ns, rf, cqOld, lq, running, held).Build()
		cCache := cache.New(cl)
		cCache.AddOrUpdateResourceFlavor(rf)
		if err := cCache.AddClusterQueue(ctx, cqOld); err != nil {
			t.Fatalf("AddClusterQueue: %v", err)
		}
		if !cCache.AddOrUpdateWorkload(running) {
			t.Fatalf("AddOrUpdateWorkload(running) = false")
		}
		wp := &kueuealpha.WalltimePolicy{
			ObjectMeta: metav1.ObjectMeta{Name: "wp-cq-sel"},
			Spec: kueuealpha.WalltimePolicySpec{
				EnforcementMode: ptr.To(kueuealpha.EnforcementModeEnforce),
				TargetSelector: &kueuealpha.PolicyTargetSelector{
					Kind:          kueuealpha.PolicyTargetKindClusterQueue,
					LabelSelector: metav1.LabelSelector{MatchLabels: map[string]string{"tier": "strict"}},
				},
				Duration: &kueuealpha.DurationLimits{DefaultSeconds: ptr.To[int32](100)},
				InFlightLimit: []kueuealpha.ResourceTimeLimit{
					{Name: corev1.ResourceCPU, LimitSeconds: 250},
				},
			},
		}
		if err := cCache.AddOrUpdateWalltimePolicy(wp); err != nil {
			t.Fatalf("AddOrUpdateWalltimePolicy: %v", err)
		}

		qMgr := queue.NewManager(cl, cCache, queue.WithInFlightMinRequeueInterval(time.Hour))
		go qMgr.CleanUpOnContext(ctx)
		if err := qMgr.AddClusterQueue(ctx, cqOld); err != nil {
			t.Fatalf("qMgr.AddClusterQueue: %v", err)
		}
		if err := qMgr.AddLocalQueue(ctx, lq); err != nil {
			t.Fatalf("qMgr.AddLocalQueue: %v", err)
		}
		if !qMgr.AddOrUpdateWorkload(held) {
			t.Fatalf("qMgr.AddOrUpdateWorkload(held) = false, want true")
		}
		if cCache.NewCycleView(now).Evaluate(held, "cq-sel", now).Allowed {
			t.Fatalf("Evaluate() while ClusterQueue matches label = allowed, want held")
		}
		heads := qMgr.Heads(ctx)
		if !qMgr.RequeueWorkload(ctx, &heads[0], queue.RequeueReasonInFlightWalltimeLimit) {
			t.Fatalf("RequeueWorkload() = false, want true")
		}

		cqRec := NewClusterQueueReconciler(cl, qMgr, cCache)
		cqRec.Update(event.UpdateEvent{ObjectOld: cqOld, ObjectNew: cqNew})

		if !cCache.NewCycleView(now).Evaluate(held, "cq-sel", now).Allowed {
			t.Fatalf("Evaluate() after detaching ClusterQueue label = held, want allowed")
		}
		requeuedHeads := qMgr.Heads(ctx)
		if len(requeuedHeads) != 1 || requeuedHeads[0].Obj.Name != "wl-held" {
			t.Fatalf("Heads() after ClusterQueue label detachment = %v, want [wl-held]", requeuedHeads)
		}
	})
}
