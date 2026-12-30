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

package walltime

import (
	"context"
	"testing"
	"time"

	"github.com/google/go-cmp/cmp"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/sets"
	"k8s.io/utils/ptr"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
	"sigs.k8s.io/controller-runtime/pkg/event"

	kueuealpha "sigs.k8s.io/kueue/apis/kueue/v1alpha1"
	kueuebeta "sigs.k8s.io/kueue/apis/kueue/v1beta1"
	"sigs.k8s.io/kueue/pkg/cache"
	"sigs.k8s.io/kueue/pkg/features"
	"sigs.k8s.io/kueue/pkg/queue"
	utiltesting "sigs.k8s.io/kueue/pkg/util/testing"
)

type spyInFlightCache struct {
	upsertedPolicies []string
	deletedPolicies  []string
	upsertedWPCs     []string
	deletedWPCs      []string
}

func (s *spyInFlightCache) AddOrUpdateWalltimePolicy(p *kueuealpha.WalltimePolicy) error {
	s.upsertedPolicies = append(s.upsertedPolicies, p.Name)
	return nil
}

func (s *spyInFlightCache) DeleteWalltimePolicy(p *kueuealpha.WalltimePolicy) {
	s.deletedPolicies = append(s.deletedPolicies, p.Name)
}

func (s *spyInFlightCache) AddOrUpdateWorkloadPriorityClass(wpc *kueuebeta.WorkloadPriorityClass) {
	s.upsertedWPCs = append(s.upsertedWPCs, wpc.Name)
}

func (s *spyInFlightCache) DeleteWorkloadPriorityClass(wpc *kueuebeta.WorkloadPriorityClass) {
	s.deletedWPCs = append(s.deletedWPCs, wpc.Name)
}

type spyInFlightQueueManager struct {
	requeued  []sets.Set[string]
	cancelled []kueuebeta.ClusterQueueReference
}

func (s *spyInFlightQueueManager) QueueInadmissibleWorkloads(_ context.Context, cqNames sets.Set[string]) {
	s.requeued = append(s.requeued, cqNames.Clone())
}

func (s *spyInFlightQueueManager) CancelInFlightBurnDownForClusterQueue(cqName kueuebeta.ClusterQueueReference) {
	s.cancelled = append(s.cancelled, cqName)
}

func makeInFlightPolicy(
	name string,
	kind kueuealpha.PolicyTargetKind,
	ns, targetName string,
	mode kueuealpha.EnforcementMode,
	limits ...kueuealpha.ResourceTimeLimit,
) *kueuealpha.WalltimePolicy {
	p := makeRefPolicy(name, kind, ns, targetName, mode)
	p.Spec.Duration = &kueuealpha.DurationLimits{DefaultSeconds: ptr.To[int32](3600)}
	p.Spec.InFlightLimit = limits
	return p
}

func TestWalltimePolicyPredicateInFlightSync(t *testing.T) {
	t.Run("disabled InFlightResourceTimeQuotas gate skips cache and queue sync", func(t *testing.T) {
		features.SetFeatureGateDuringTest(t, features.WalltimePolicy, true)
		features.SetFeatureGateDuringTest(t, features.InFlightResourceTimeQuotas, false)

		spyCache := &spyInFlightCache{}
		spyQueues := &spyInFlightQueueManager{}
		rec := NewReconciler(buildTestClient(t, interceptor.Funcs{}), nil, WithCache(spyCache), WithQueues(spyQueues))
		pred := rec.walltimePolicyPredicate()

		wp := makeInFlightPolicy("wp-cq", kueuealpha.PolicyTargetKindClusterQueue, "", "cq-a", kueuealpha.EnforcementModeEnforce,
			kueuealpha.ResourceTimeLimit{Name: corev1.ResourceCPU, LimitSeconds: 100})
		relaxed := wp.DeepCopy()
		relaxed.Spec.InFlightLimit[0].LimitSeconds = 200

		if !pred.Create(event.CreateEvent{Object: wp}) {
			t.Fatalf("Create() = false, want true")
		}
		if !pred.Update(event.UpdateEvent{ObjectOld: wp, ObjectNew: relaxed}) {
			t.Fatalf("Update() = false, want true")
		}
		if pred.Delete(event.DeleteEvent{Object: relaxed}) {
			t.Fatalf("Delete() = true, want false")
		}

		if len(spyCache.upsertedPolicies) != 0 || len(spyCache.deletedPolicies) != 0 {
			t.Errorf("cache touched while gate disabled: upserted=%v deleted=%v", spyCache.upsertedPolicies, spyCache.deletedPolicies)
		}
		if len(spyQueues.requeued) != 0 || len(spyQueues.cancelled) != 0 {
			t.Errorf("queues touched while gate disabled: requeued=%v cancelled=%v", spyQueues.requeued, spyQueues.cancelled)
		}
	})

	t.Run("create, tighten, relax, audit-switch, and delete propagate accurately", func(t *testing.T) {
		features.SetFeatureGateDuringTest(t, features.WalltimePolicy, true)
		features.SetFeatureGateDuringTest(t, features.InFlightResourceTimeQuotas, true)

		spyCache := &spyInFlightCache{}
		spyQueues := &spyInFlightQueueManager{}
		rec := NewReconciler(buildTestClient(t, interceptor.Funcs{}), nil, WithCache(spyCache), WithQueues(spyQueues))
		pred := rec.walltimePolicyPredicate()

		base := makeInFlightPolicy("wp-cq", kueuealpha.PolicyTargetKindClusterQueue, "", "cq-a", kueuealpha.EnforcementModeEnforce,
			kueuealpha.ResourceTimeLimit{Name: corev1.ResourceCPU, LimitSeconds: 100},
			kueuealpha.ResourceTimeLimit{Name: corev1.ResourceMemory, LimitSeconds: 500},
		)

		// Create syncs to cache without spuriously requeuing.
		if !pred.Create(event.CreateEvent{Object: base}) {
			t.Fatalf("Create() = false, want true")
		}
		if diff := cmp.Diff([]string{"wp-cq"}, spyCache.upsertedPolicies); diff != "" {
			t.Fatalf("upsertedPolicies mismatch after create (-want +got):\n%s", diff)
		}
		if len(spyQueues.requeued) != 0 {
			t.Fatalf("requeued = %v after create, want empty", spyQueues.requeued)
		}

		// Tightening limit syncs to cache but does NOT requeue.
		tighter := base.DeepCopy()
		tighter.Spec.InFlightLimit[0].LimitSeconds = 50
		if !pred.Update(event.UpdateEvent{ObjectOld: base, ObjectNew: tighter}) {
			t.Fatalf("Update(tighter) = false, want true")
		}
		if len(spyQueues.requeued) != 0 {
			t.Fatalf("requeued = %v after tightening, want empty", spyQueues.requeued)
		}

		// Increasing a resource limit relaxes policy -> cancels burn-down and requeues cq-a.
		relaxedLimit := tighter.DeepCopy()
		relaxedLimit.Spec.InFlightLimit[0].LimitSeconds = 120
		if !pred.Update(event.UpdateEvent{ObjectOld: tighter, ObjectNew: relaxedLimit}) {
			t.Fatalf("Update(relaxedLimit) = false, want true")
		}
		if len(spyQueues.requeued) != 1 || !spyQueues.requeued[0].Equal(sets.New("cq-a")) {
			t.Fatalf("requeued = %v after limit increase, want [{cq-a}]", spyQueues.requeued)
		}
		if len(spyQueues.cancelled) != 1 || spyQueues.cancelled[0] != "cq-a" {
			t.Fatalf("cancelled = %v after limit increase, want [cq-a]", spyQueues.cancelled)
		}

		// Removing a resource entry relaxes policy -> requeues cq-a.
		removedRes := relaxedLimit.DeepCopy()
		removedRes.Spec.InFlightLimit = removedRes.Spec.InFlightLimit[:1]
		pred.Update(event.UpdateEvent{ObjectOld: relaxedLimit, ObjectNew: removedRes})
		if len(spyQueues.requeued) != 2 {
			t.Fatalf("requeued len = %d after removing resource, want 2", len(spyQueues.requeued))
		}

		// Switching Enforce -> Audit relaxes policy -> requeues cq-a.
		auditMode := removedRes.DeepCopy()
		auditMode.Spec.EnforcementMode = ptr.To(kueuealpha.EnforcementModeAudit)
		pred.Update(event.UpdateEvent{ObjectOld: removedRes, ObjectNew: auditMode})
		if len(spyQueues.requeued) != 3 {
			t.Fatalf("requeued len = %d after Enforce->Audit, want 3", len(spyQueues.requeued))
		}

		// Deleting an Audit-only policy removes from cache without requeuing.
		pred.Delete(event.DeleteEvent{Object: auditMode})
		if diff := cmp.Diff([]string{"wp-cq"}, spyCache.deletedPolicies); diff != "" {
			t.Fatalf("deletedPolicies mismatch (-want +got):\n%s", diff)
		}
		if len(spyQueues.requeued) != 3 {
			t.Fatalf("requeued len = %d after deleting Audit policy, want 3", len(spyQueues.requeued))
		}

		// Deleting an Enforce policy removes from cache AND requeues cq-a.
		pred.Delete(event.DeleteEvent{Object: removedRes})
		if len(spyQueues.requeued) != 4 || !spyQueues.requeued[3].Equal(sets.New("cq-a")) {
			t.Fatalf("requeued = %v after deleting Enforce policy, want 4th entry {cq-a}", spyQueues.requeued)
		}
	})
}

func TestAffectedClusterQueuesForPolicyAllTargetKinds(t *testing.T) {
	features.SetFeatureGateDuringTest(t, features.WalltimePolicy, true)
	features.SetFeatureGateDuringTest(t, features.InFlightResourceTimeQuotas, true)

	rootCohort := &kueuealpha.Cohort{
		ObjectMeta: metav1.ObjectMeta{Name: "root", Labels: map[string]string{"tier": "org"}},
	}
	childCohort := &kueuealpha.Cohort{
		ObjectMeta: metav1.ObjectMeta{Name: "child", Labels: map[string]string{"tier": "team"}},
		Spec:       kueuealpha.CohortSpec{Parent: "root"},
	}
	// Cycle cohorts to verify cycle safety.
	cycA := &kueuealpha.Cohort{
		ObjectMeta: metav1.ObjectMeta{Name: "cyc-a"},
		Spec:       kueuealpha.CohortSpec{Parent: "cyc-b"},
	}
	cycB := &kueuealpha.Cohort{
		ObjectMeta: metav1.ObjectMeta{Name: "cyc-b"},
		Spec:       kueuealpha.CohortSpec{Parent: "cyc-a"},
	}

	cqRoot := utiltesting.MakeClusterQueue("cq-root").Cohort("root").Label("env", "prod").Obj()
	cqChild := utiltesting.MakeClusterQueue("cq-child").Cohort("child").Label("env", "dev").Obj()
	cqImplicit := utiltesting.MakeClusterQueue("cq-implicit").Cohort("implicit-cohort").Obj()
	cqCycle := utiltesting.MakeClusterQueue("cq-cycle").Cohort("cyc-a").Obj()

	lqA := utiltesting.MakeLocalQueue("lq-a", "ns1").ClusterQueue("cq-root").Label("tier", "std").Obj()
	lqB := utiltesting.MakeLocalQueue("lq-b", "ns2").ClusterQueue("cq-child").Label("tier", "std").Obj()

	c := buildTestClient(t, interceptor.Funcs{}, rootCohort, childCohort, cycA, cycB, cqRoot, cqChild, cqImplicit, cqCycle, lqA, lqB)
	rec := NewReconciler(c, nil)
	ctx := context.Background()

	tests := map[string]struct {
		policy *kueuealpha.WalltimePolicy
		want   sets.Set[string]
	}{
		"ClusterQueue targetRef": {
			policy: makeInFlightPolicy("p", kueuealpha.PolicyTargetKindClusterQueue, "", "cq-root", kueuealpha.EnforcementModeEnforce),
			want:   sets.New("cq-root"),
		},
		"ClusterQueue targetSelector": {
			policy: makeSelectorPolicy("p", kueuealpha.PolicyTargetKindClusterQueue, map[string]string{"env": "prod"}, kueuealpha.EnforcementModeEnforce),
			want:   sets.New("cq-root"),
		},
		"LocalQueue targetRef": {
			policy: makeInFlightPolicy("p", kueuealpha.PolicyTargetKindLocalQueue, "ns1", "lq-a", kueuealpha.EnforcementModeEnforce),
			want:   sets.New("cq-root"),
		},
		"LocalQueue targetSelector": {
			policy: makeSelectorPolicy("p", kueuealpha.PolicyTargetKindLocalQueue, map[string]string{"tier": "std"}, kueuealpha.EnforcementModeEnforce),
			want:   sets.New("cq-root", "cq-child"),
		},
		"Cohort targetRef matches ancestor chain": {
			policy: makeInFlightPolicy("p", kueuealpha.PolicyTargetKindCohort, "", "root", kueuealpha.EnforcementModeEnforce),
			want:   sets.New("cq-root", "cq-child"),
		},
		"Cohort targetRef matches implicit cohort": {
			policy: makeInFlightPolicy("p", kueuealpha.PolicyTargetKindCohort, "", "implicit-cohort", kueuealpha.EnforcementModeEnforce),
			want:   sets.New("cq-implicit"),
		},
		"Cohort targetSelector matches nested cohort": {
			policy: makeSelectorPolicy("p", kueuealpha.PolicyTargetKindCohort, map[string]string{"tier": "org"}, kueuealpha.EnforcementModeEnforce),
			want:   sets.New("cq-root", "cq-child"),
		},
		"Cohort cycle terminates safely": {
			policy: makeInFlightPolicy("p", kueuealpha.PolicyTargetKindCohort, "", "cyc-b", kueuealpha.EnforcementModeEnforce),
			want:   sets.New("cq-cycle"),
		},
		"WorkloadPriorityClass requeues all ClusterQueues": {
			policy: makeInFlightPolicy("p", kueuealpha.PolicyTargetKindWorkloadPriorityClass, "", "high-prio", kueuealpha.EnforcementModeEnforce),
			want:   sets.New("cq-root", "cq-child", "cq-implicit", "cq-cycle"),
		},
	}

	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			got := rec.affectedClusterQueuesForPolicy(ctx, tc.policy)
			if !got.Equal(tc.want) {
				t.Errorf("affectedClusterQueuesForPolicy() = %v, want %v", sets.List(got), sets.List(tc.want))
			}
		})
	}
}

func TestTargetEventHandlerSyncsWorkloadPriorityClassToCacheAndQueues(t *testing.T) {
	features.SetFeatureGateDuringTest(t, features.WalltimePolicy, true)
	features.SetFeatureGateDuringTest(t, features.InFlightResourceTimeQuotas, true)

	cq := utiltesting.MakeClusterQueue("cq-1").Obj()
	c := buildTestClient(t, interceptor.Funcs{}, cq)
	spyCache := &spyInFlightCache{}
	spyQueues := &spyInFlightQueueManager{}

	h := &targetEventHandler{
		client:   c,
		kind:     kueuealpha.PolicyTargetKindWorkloadPriorityClass,
		cache:    spyCache,
		qManager: spyQueues,
	}
	rq := &recordingQueue{}
	ctx := context.Background()

	wpcOld := &kueuebeta.WorkloadPriorityClass{
		ObjectMeta: metav1.ObjectMeta{Name: "gold", Labels: map[string]string{"tier": "gold"}},
		Value:      100,
	}
	wpcNew := wpcOld.DeepCopy()
	wpcNew.Labels = map[string]string{"tier": "silver"}

	h.Create(ctx, event.CreateEvent{Object: wpcOld}, rq)
	if diff := cmp.Diff([]string{"gold"}, spyCache.upsertedWPCs); diff != "" {
		t.Fatalf("upsertedWPCs after Create mismatch (-want +got):\n%s", diff)
	}

	h.Update(ctx, event.UpdateEvent{ObjectOld: wpcOld, ObjectNew: wpcNew}, rq)
	if diff := cmp.Diff([]string{"gold", "gold"}, spyCache.upsertedWPCs); diff != "" {
		t.Fatalf("upsertedWPCs after Update mismatch (-want +got):\n%s", diff)
	}
	if len(spyQueues.requeued) != 1 || !spyQueues.requeued[0].Equal(sets.New("cq-1")) {
		t.Fatalf("requeued after WPC label update = %v, want [{cq-1}]", spyQueues.requeued)
	}

	h.Delete(ctx, event.DeleteEvent{Object: wpcNew}, rq)
	if diff := cmp.Diff([]string{"gold"}, spyCache.deletedWPCs); diff != "" {
		t.Fatalf("deletedWPCs after Delete mismatch (-want +got):\n%s", diff)
	}
	if len(spyQueues.requeued) != 2 {
		t.Fatalf("requeued len after WPC delete = %d, want 2", len(spyQueues.requeued))
	}
}

func TestWalltimePolicyRealCacheAndQueueUnblockOnRelaxAndDelete(t *testing.T) {
	features.SetFeatureGateDuringTest(t, features.WalltimePolicy, true)
	features.SetFeatureGateDuringTest(t, features.InFlightResourceTimeQuotas, true)

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	ns := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: "default"}}
	rf := utiltesting.MakeResourceFlavor("default").Obj()
	cq := utiltesting.MakeClusterQueue("cq-live").
		ResourceGroup(*utiltesting.MakeFlavorQuotas("default").Resource(corev1.ResourceCPU, "10").Obj()).
		Obj()
	lq := utiltesting.MakeLocalQueue("lq-live", "default").ClusterQueue("cq-live").Obj()

	c := buildTestClient(t, interceptor.Funcs{}, ns, rf, cq, lq)
	cCache := cache.New(c)
	cCache.AddOrUpdateResourceFlavor(rf)
	if err := cCache.AddClusterQueue(ctx, cq); err != nil {
		t.Fatalf("AddClusterQueue: %v", err)
	}

	qMgr := queue.NewManager(c, cCache, queue.WithInFlightMinRequeueInterval(time.Hour))
	go qMgr.CleanUpOnContext(ctx)
	if err := qMgr.AddClusterQueue(ctx, cq); err != nil {
		t.Fatalf("qMgr.AddClusterQueue: %v", err)
	}
	if err := qMgr.AddLocalQueue(ctx, lq); err != nil {
		t.Fatalf("qMgr.AddLocalQueue: %v", err)
	}

	rec := NewReconciler(c, nil, WithCache(cCache), WithQueues(qMgr))
	pred := rec.walltimePolicyPredicate()

	now := time.Now().UTC().Truncate(time.Second)
	running := utiltesting.MakeWorkload("wl-run", "default").
		Queue("lq-live").
		Request(corev1.ResourceCPU, "2").
		MaximumExecutionTimeSeconds(100).
		ReserveQuota(utiltesting.MakeAdmission("cq-live").Assignment(corev1.ResourceCPU, "default", "2").Obj()).
		AdmittedAt(true, now).
		Obj()
	if !cCache.AddOrUpdateWorkload(running) {
		t.Fatalf("cCache.AddOrUpdateWorkload(running) = false, want true")
	}

	candidate := utiltesting.MakeWorkload("wl-cand", "default").
		Queue("lq-live").
		Request(corev1.ResourceCPU, "2").
		MaximumExecutionTimeSeconds(100).
		Obj()
	if err := c.Create(ctx, candidate); err != nil {
		t.Fatalf("c.Create(candidate): %v", err)
	}
	if !qMgr.AddOrUpdateWorkload(candidate) {
		t.Fatalf("qMgr.AddOrUpdateWorkload(candidate) = false, want true")
	}

	// Install strict inFlightLimit (250 cpu-s) via controller create event.
	strictWP := makeInFlightPolicy("wp-live", kueuealpha.PolicyTargetKindClusterQueue, "", "cq-live", kueuealpha.EnforcementModeEnforce,
		kueuealpha.ResourceTimeLimit{Name: corev1.ResourceCPU, LimitSeconds: 250})
	pred.Create(event.CreateEvent{Object: strictWP})

	// Evaluate via Cache: 200 + 200 > 250 -> held.
	res := cCache.NewCycleView(now).Evaluate(candidate, "cq-live", now)
	if res.Allowed {
		t.Fatalf("Evaluate() under strict policy = allowed, want held")
	}

	// Move candidate to inadmissible with InFlightWalltimeLimit reason.
	heads := qMgr.Heads(ctx)
	if len(heads) != 1 {
		t.Fatalf("len(Heads) = %d, want 1", len(heads))
	}
	if !qMgr.RequeueWorkload(ctx, &heads[0], queue.RequeueReasonInFlightWalltimeLimit) {
		t.Fatalf("RequeueWorkload() = false, want true")
	}
	qMgr.ScheduleInFlightBurnDown("ClusterQueue/cq-live", "cq-live", 30*time.Minute)

	// Relax policy to 500 cpu-s -> must update Cache AND immediately move candidate back to active heap.
	relaxedWP := strictWP.DeepCopy()
	relaxedWP.Spec.InFlightLimit[0].LimitSeconds = 500
	pred.Update(event.UpdateEvent{ObjectOld: strictWP, ObjectNew: relaxedWP})

	resAfterRelax := cCache.NewCycleView(now).Evaluate(candidate, "cq-live", now)
	if !resAfterRelax.Allowed {
		t.Fatalf("Evaluate() after relaxing policy = held (%s), want allowed", resAfterRelax.Message)
	}
	requeuedHeads := qMgr.Heads(ctx)
	if len(requeuedHeads) != 1 || requeuedHeads[0].Obj.Name != "wl-cand" {
		t.Fatalf("Heads() after policy relaxation = %v, want [wl-cand]", requeuedHeads)
	}

	// Tighten again via watch Update, hold workload, then Delete policy -> must unblock immediately.
	tighter := relaxedWP.DeepCopy()
	tighter.Spec.InFlightLimit[0].LimitSeconds = 250
	pred.Update(event.UpdateEvent{ObjectOld: relaxedWP, ObjectNew: tighter})
	if cCache.NewCycleView(now).Evaluate(candidate, "cq-live", now).Allowed {
		t.Fatalf("Evaluate() after tightening policy = allowed, want held")
	}
	if !qMgr.RequeueWorkload(ctx, &requeuedHeads[0], queue.RequeueReasonInFlightWalltimeLimit) {
		t.Fatalf("RequeueWorkload() = false, want true")
	}

	pred.Delete(event.DeleteEvent{Object: tighter})
	if !cCache.NewCycleView(now).Evaluate(candidate, "cq-live", now).Allowed {
		t.Fatalf("Evaluate() after Delete = held, want allowed")
	}
	afterDeleteHeads := qMgr.Heads(ctx)
	if len(afterDeleteHeads) != 1 || afterDeleteHeads[0].Obj.Name != "wl-cand" {
		t.Fatalf("Heads() after policy delete = %v, want [wl-cand]", afterDeleteHeads)
	}
}

func TestInFlightReconcileDoesNotResurrectDeletedPolicy(t *testing.T) {
	features.SetFeatureGateDuringTest(t, features.WalltimePolicy, true)
	features.SetFeatureGateDuringTest(t, features.InFlightResourceTimeQuotas, true)

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	ns := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: "default"}}
	rf := utiltesting.MakeResourceFlavor("default").Obj()
	cq := utiltesting.MakeClusterQueue("cq-race").
		ResourceGroup(*utiltesting.MakeFlavorQuotas("default").Resource(corev1.ResourceCPU, "10").Obj()).
		Obj()
	lq := utiltesting.MakeLocalQueue("lq-race", "default").ClusterQueue("cq-race").Obj()
	wp := makeInFlightPolicy("wp-race", kueuealpha.PolicyTargetKindClusterQueue, "", "cq-race", kueuealpha.EnforcementModeEnforce,
		kueuealpha.ResourceTimeLimit{Name: corev1.ResourceCPU, LimitSeconds: 250})

	now := time.Now().UTC().Truncate(time.Second)
	running := utiltesting.MakeWorkload("wl-run", "default").
		Queue("lq-race").
		Request(corev1.ResourceCPU, "2").
		MaximumExecutionTimeSeconds(100).
		ReserveQuota(utiltesting.MakeAdmission("cq-race").Assignment(corev1.ResourceCPU, "default", "2").Obj()).
		AdmittedAt(true, now).
		Obj()
	candidate := utiltesting.MakeWorkload("wl-cand", "default").
		Queue("lq-race").
		Request(corev1.ResourceCPU, "2").
		MaximumExecutionTimeSeconds(100).
		Obj()

	var rec *WalltimePolicyReconciler
	var deleteOnGet func()
	c := buildTestClient(t, interceptor.Funcs{
		Get: func(ctx context.Context, cl client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
			err := cl.Get(ctx, key, obj, opts...)
			if err == nil {
				if _, isWP := obj.(*kueuealpha.WalltimePolicy); isWP && deleteOnGet != nil {
					fn := deleteOnGet
					deleteOnGet = nil
					// Simulate informer Delete arriving immediately after Reconcile read the pre-delete policy.
					fn()
				}
			}
			return err
		},
	}, ns, rf, cq, lq, wp, candidate)

	cCache := cache.New(c)
	cCache.AddOrUpdateResourceFlavor(rf)
	if err := cCache.AddClusterQueue(ctx, cq); err != nil {
		t.Fatalf("AddClusterQueue: %v", err)
	}
	if !cCache.AddOrUpdateWorkload(running) {
		t.Fatalf("AddOrUpdateWorkload(running) = false, want true")
	}

	qMgr := queue.NewManager(c, cCache, queue.WithInFlightMinRequeueInterval(time.Hour))
	go qMgr.CleanUpOnContext(ctx)
	if err := qMgr.AddClusterQueue(ctx, cq); err != nil {
		t.Fatalf("qMgr.AddClusterQueue: %v", err)
	}
	if err := qMgr.AddLocalQueue(ctx, lq); err != nil {
		t.Fatalf("qMgr.AddLocalQueue: %v", err)
	}
	if !qMgr.AddOrUpdateWorkload(candidate) {
		t.Fatalf("qMgr.AddOrUpdateWorkload(candidate) = false, want true")
	}

	rec = NewReconciler(c, nil, WithCache(cCache), WithQueues(qMgr))
	pred := rec.walltimePolicyPredicate()

	// Create event installs wp into Cache -> candidate is held (200 + 200 > 250).
	pred.Create(event.CreateEvent{Object: wp})
	if cCache.NewCycleView(now).Evaluate(candidate, "cq-race", now).Allowed {
		t.Fatalf("Evaluate() under active policy = allowed, want held")
	}

	heads := qMgr.Heads(ctx)
	if len(heads) != 1 || !qMgr.RequeueWorkload(ctx, &heads[0], queue.RequeueReasonInFlightWalltimeLimit) {
		t.Fatalf("failed to place candidate into inadmissibleWorkloads")
	}

	// Arrange for the Delete watch event (and apiserver deletion) to happen right after
	// Reconcile's Get returns the pre-delete snapshot of wp.
	deleteOnGet = func() {
		_ = c.Delete(ctx, wp)
		pred.Delete(event.DeleteEvent{Object: wp})
	}

	if _, err := rec.Reconcile(ctx, ctrl.Request{NamespacedName: types.NamespacedName{Name: wp.Name}}); err != nil {
		t.Fatalf("Reconcile() unexpected error: %v", err)
	}

	// Reconcile must NOT resurrect the deleted policy in Cache.
	res := cCache.NewCycleView(now).Evaluate(candidate, "cq-race", now)
	if !res.Allowed {
		t.Fatalf("Evaluate() after concurrent Delete + in-flight Reconcile = held (%s), want allowed (stale policy resurrected)", res.Message)
	}
	afterDeleteHeads := qMgr.Heads(ctx)
	if len(afterDeleteHeads) != 1 || afterDeleteHeads[0].Obj.Name != "wl-cand" {
		t.Fatalf("Heads() after concurrent Delete = %v, want [wl-cand]", afterDeleteHeads)
	}
}
