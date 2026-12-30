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

package scheduler

import (
	"context"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus/testutil"
	corev1 "k8s.io/api/core/v1"
	apimeta "k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/sets"
	testingclock "k8s.io/utils/clock/testing"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	config "sigs.k8s.io/kueue/apis/config/v1beta1"
	kueuealpha "sigs.k8s.io/kueue/apis/kueue/v1alpha1"
	kueue "sigs.k8s.io/kueue/apis/kueue/v1beta1"
	"sigs.k8s.io/kueue/pkg/cache"
	"sigs.k8s.io/kueue/pkg/constants"
	"sigs.k8s.io/kueue/pkg/features"
	"sigs.k8s.io/kueue/pkg/hierarchy/walltime"
	"sigs.k8s.io/kueue/pkg/metrics"
	"sigs.k8s.io/kueue/pkg/queue"
	"sigs.k8s.io/kueue/pkg/util/routine"
	utiltesting "sigs.k8s.io/kueue/pkg/util/testing"
	"sigs.k8s.io/kueue/pkg/workload"
)

const testGPUResource corev1.ResourceName = "nvidia.com/gpu"

var defaultTestNow = time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC)

type inFlightTestHarness struct {
	ctx          context.Context
	cancel       context.CancelFunc
	cl           client.Client
	recorder     *utiltesting.EventRecorder
	cqCache      *cache.Cache
	qManager     *queue.Manager
	sched        *Scheduler
	fakeClock    *testingclock.FakeClock
	mu           sync.Mutex
	gotScheduled map[string]kueue.Admission
	gotPreempted sets.Set[string]
	admitWG      sync.WaitGroup
}

func newInFlightTestHarness(
	t *testing.T,
	now time.Time,
	namespaces []*corev1.Namespace,
	cqs []*kueue.ClusterQueue,
	lqs []*kueue.LocalQueue,
	workloads []*kueue.Workload,
	schedOpts ...Option,
) *inFlightTestHarness {
	t.Helper()

	metrics.Reset()
	t.Cleanup(metrics.Reset)

	baseCtx, _ := utiltesting.ContextWithLog(t)
	ctx, cancel := context.WithCancel(baseCtx)
	t.Cleanup(cancel)

	fakeClock := testingclock.NewFakeClock(now)

	objs := make([]client.Object, 0, len(namespaces)+len(cqs)+len(lqs)+len(workloads))
	for _, ns := range namespaces {
		objs = append(objs, ns)
	}
	for _, cq := range cqs {
		objs = append(objs, cq)
	}
	for _, lq := range lqs {
		objs = append(objs, lq)
	}
	for _, wl := range workloads {
		objs = append(objs, wl)
	}

	cl := utiltesting.NewClientBuilder().
		WithInterceptorFuncs(interceptor.Funcs{
			SubResourcePatch: utiltesting.TreatSSAAsStrategicMerge,
		}).
		WithObjects(objs...).
		WithStatusSubresource(objs...).
		Build()

	recorder := &utiltesting.EventRecorder{}
	cqCache := cache.New(cl)
	qManager := queue.NewManager(cl, cqCache, queue.WithClock(fakeClock))

	rf := utiltesting.MakeResourceFlavor("default").Obj()
	cqCache.AddOrUpdateResourceFlavor(rf)

	for _, lq := range lqs {
		if err := qManager.AddLocalQueue(ctx, lq); err != nil {
			t.Fatalf("AddLocalQueue(%s/%s): %v", lq.Namespace, lq.Name, err)
		}
	}
	for _, cq := range cqs {
		if err := cqCache.AddClusterQueue(ctx, cq); err != nil {
			t.Fatalf("cache.AddClusterQueue(%s): %v", cq.Name, err)
		}
		if err := qManager.AddClusterQueue(ctx, cq); err != nil {
			t.Fatalf("queue.AddClusterQueue(%s): %v", cq.Name, err)
		}
	}

	allOpts := append([]Option{WithClock(fakeClock)}, schedOpts...)
	sched := New(qManager, cqCache, cl, recorder, allOpts...)

	h := &inFlightTestHarness{
		ctx:          ctx,
		cancel:       cancel,
		cl:           cl,
		recorder:     recorder,
		cqCache:      cqCache,
		qManager:     qManager,
		sched:        sched,
		fakeClock:    fakeClock,
		gotScheduled: make(map[string]kueue.Admission),
		gotPreempted: sets.New[string](),
	}

	sched.applyAdmission = func(ctx context.Context, w *kueue.Workload) error {
		h.mu.Lock()
		h.gotScheduled[workload.Key(w)] = *w.Status.Admission
		h.mu.Unlock()
		return workload.ApplyAdmissionStatus(ctx, cl, w, false)
	}
	sched.setAdmissionRoutineWrapper(routine.NewWrapper(
		func() { h.admitWG.Add(1) },
		func() { h.admitWG.Done() },
	))
	sched.preemptor.OverrideApply(func(_ context.Context, w *kueue.Workload, _, _ string) error {
		h.mu.Lock()
		h.gotPreempted.Insert(workload.Key(w))
		h.mu.Unlock()
		return nil
	})

	go qManager.CleanUpOnContext(ctx)
	return h
}

type singleCQSetup struct {
	strategy   kueue.QueueingStrategy
	gpuQuota   string
	preemption *kueue.ClusterQueuePreemption
	policyName string
	mode       kueuealpha.EnforcementMode
	limitSec   int64
	admitted   []*kueue.Workload
	queued     []*kueue.Workload
}

func setupSingleCQInFlightHarness(t *testing.T, cfg singleCQSetup) *inFlightTestHarness {
	t.Helper()
	enableInFlightFeatureGates(t)

	strategy := cfg.strategy
	if strategy == "" {
		strategy = kueue.BestEffortFIFO
	}
	gpuQuota := cfg.gpuQuota
	if gpuQuota == "" {
		gpuQuota = "16"
	}
	cqBuilder := utiltesting.MakeClusterQueue("cq1").
		QueueingStrategy(strategy).
		ResourceGroup(*utiltesting.MakeFlavorQuotas("default").
			Resource(testGPUResource, gpuQuota).Obj())
	if cfg.preemption != nil {
		cqBuilder = cqBuilder.Preemption(*cfg.preemption)
	}
	cq := cqBuilder.Obj()
	lq := utiltesting.MakeLocalQueue("lq1", "ns1").ClusterQueue("cq1").Obj()
	ns := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: "ns1"}}

	cqScope := walltime.NewInFlightScopeKey(kueuealpha.PolicyTargetKindClusterQueue, "", "cq1")
	acc := walltime.NewInFlightAccounting()
	allWorkloads := make([]*kueue.Workload, 0, len(cfg.admitted)+len(cfg.queued))
	for _, wl := range cfg.admitted {
		acc.AddWorkload(wl, []walltime.InFlightScopeKey{cqScope})
		allWorkloads = append(allWorkloads, wl)
	}
	allWorkloads = append(allWorkloads, cfg.queued...)

	pol := makeInFlightPolicy(cfg.policyName, cqScope, cfg.mode, cfg.limitSec, nil)
	eval := walltime.NewInFlightEvaluator(acc, func(_ *kueue.Workload, cqName kueue.ClusterQueueReference) []walltime.ScopedInFlightPolicy {
		if cqName == "cq1" {
			return []walltime.ScopedInFlightPolicy{pol}
		}
		return nil
	})

	h := newInFlightTestHarness(
		t, defaultTestNow,
		[]*corev1.Namespace{ns},
		[]*kueue.ClusterQueue{cq},
		[]*kueue.LocalQueue{lq},
		allWorkloads,
		WithInFlightEvaluator(eval),
	)
	for _, wl := range cfg.admitted {
		h.addAdmittedWorkload(t, wl)
	}
	return h
}

func (h *inFlightTestHarness) runCycle(t *testing.T) {
	t.Helper()
	cycleCtx, cancel := context.WithTimeout(h.ctx, 2*time.Second)
	defer cancel()
	h.sched.schedule(cycleCtx)
	h.admitWG.Wait()
}

func (h *inFlightTestHarness) scheduledKeys() sets.Set[string] {
	h.mu.Lock()
	defer h.mu.Unlock()
	out := sets.New[string]()
	for k := range h.gotScheduled {
		out.Insert(k)
	}
	return out
}

func (h *inFlightTestHarness) preemptedKeys() sets.Set[string] {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.gotPreempted.Clone()
}

func (h *inFlightTestHarness) addAdmittedWorkload(t *testing.T, wl *kueue.Workload) {
	t.Helper()
	if !h.cqCache.AddOrUpdateWorkload(wl) {
		t.Fatalf("AddOrUpdateWorkload(%s) returned false", workload.Key(wl))
	}
}

func (h *inFlightTestHarness) getWorkload(t *testing.T, ns, name string) *kueue.Workload {
	t.Helper()
	var wl kueue.Workload
	if err := h.cl.Get(h.ctx, types.NamespacedName{Namespace: ns, Name: name}, &wl); err != nil {
		t.Fatalf("Get workload %s/%s: %v", ns, name, err)
	}
	return &wl
}

func enableInFlightFeatureGates(t *testing.T) {
	t.Helper()
	features.SetFeatureGateDuringTest(t, features.WalltimePolicy, true)
	features.SetFeatureGateDuringTest(t, features.InFlightResourceTimeQuotas, true)
}

func makeGPUWorkload(name, ns, lq, gpuQty string, maxExecSec *int32, prio int32, created time.Time) *kueue.Workload {
	wb := utiltesting.MakeWorkload(name, ns).
		Queue(lq).
		Priority(prio).
		Creation(created).
		Request(testGPUResource, gpuQty)
	wl := wb.Obj()
	wl.UID = types.UID(ns + "/" + name)
	wl.Spec.MaximumExecutionTimeSeconds = maxExecSec
	return wl
}

func makeAdmittedGPUWorkload(name, ns, lq, cq, gpuQty string, maxExecSec *int32, prio int32, admittedAt time.Time) *kueue.Workload {
	wl := makeGPUWorkload(name, ns, lq, gpuQty, maxExecSec, prio, admittedAt.Add(-time.Minute))
	adm := utiltesting.MakeAdmission(cq).
		Assignment(testGPUResource, "default", gpuQty).
		Obj()
	workload.SetQuotaReservation(wl, adm)
	wl.Status.Conditions = append(wl.Status.Conditions, metav1.Condition{
		Type:               kueue.WorkloadAdmitted,
		Status:             metav1.ConditionTrue,
		Reason:             "Admitted",
		Message:            "The workload is admitted",
		LastTransitionTime: metav1.NewTime(admittedAt),
	})
	return wl
}

func makeInFlightPolicy(
	name string,
	scope walltime.InFlightScopeKey,
	mode kueuealpha.EnforcementMode,
	limitSeconds int64,
	durationMaxSec *int32,
) walltime.ScopedInFlightPolicy {
	return walltime.ScopedInFlightPolicy{
		PolicyName:      name,
		Scope:           scope,
		EnforcementMode: mode,
		Limits: []kueuealpha.ResourceTimeLimit{
			{Name: testGPUResource, LimitSeconds: limitSeconds},
		},
		DurationMaxSeconds: durationMaxSec,
	}
}

func waitForCondition(t *testing.T, timeout time.Duration, desc string, cond func() bool) {
	t.Helper()
	if cond() {
		return
	}
	timer := time.NewTimer(timeout)
	defer timer.Stop()
	ticker := time.NewTicker(time.Millisecond)
	defer ticker.Stop()
	for {
		select {
		case <-timer.C:
			t.Fatalf("timed out waiting for %s", desc)
		case <-ticker.C:
			if cond() {
				return
			}
		}
	}
}

func runBothPreemptionModes(t *testing.T, fn func(t *testing.T)) {
	t.Helper()
	t.Run("LegacyMode", func(t *testing.T) {
		features.SetFeatureGateDuringTest(t, features.MultiplePreemptions, false)
		fn(t)
	})
	t.Run("MultiplePreemptionsMode", func(t *testing.T) {
		features.SetFeatureGateDuringTest(t, features.MultiplePreemptions, true)
		fn(t)
	})
}

func assertQuotaReservedFalse(t *testing.T, wl *kueue.Workload, wantReason string, wantSubstrings ...string) {
	t.Helper()
	if wl.Status.Admission != nil {
		t.Errorf("%s.Status.Admission = %+v, want nil", workload.Key(wl), wl.Status.Admission)
	}
	cond := apimeta.FindStatusCondition(wl.Status.Conditions, kueue.WorkloadQuotaReserved)
	if cond == nil {
		t.Fatalf("%s missing %q condition", workload.Key(wl), kueue.WorkloadQuotaReserved)
	}
	if cond.Status != metav1.ConditionFalse {
		t.Errorf("%s QuotaReserved status = %q, want %q", workload.Key(wl), cond.Status, metav1.ConditionFalse)
	}
	if cond.Reason != wantReason {
		t.Errorf("%s QuotaReserved reason = %q, want %q", workload.Key(wl), cond.Reason, wantReason)
	}
	for _, sub := range wantSubstrings {
		if !strings.Contains(cond.Message, sub) {
			t.Errorf("%s QuotaReserved message %q missing expected substring %q", workload.Key(wl), cond.Message, sub)
		}
	}
}

func TestInFlightLimitEnforceHoldNoQuotaNoPreemption(t *testing.T) {
	runBothPreemptionModes(t, func(t *testing.T) {
		// CQ has 8 GPUs nominal quota with WithinClusterQueue: LowerPriority preemption.
		// Running low-priority workload holds 8 GPUs * 10h = 80 GPU-hours (288000s).
		// Policy caps CQ at 100 GPU-hours (360000s).
		// High-priority candidate requests 4 GPUs * 10h = 40 GPU-hours (144000s).
		// 80h + 40h = 120h > 100h -> MUST be held with ZERO preemptions and ZERO spatial quota reserved.
		runningLow := makeAdmittedGPUWorkload("wl-low", "ns1", "lq1", "cq1", "8", ptr.To[int32](36000), 10, defaultTestNow)
		candHigh := makeGPUWorkload("wl-high", "ns1", "lq1", "4", ptr.To[int32](36000), 100, defaultTestNow)

		h := setupSingleCQInFlightHarness(t, singleCQSetup{
			gpuQuota:   "8",
			preemption: &kueue.ClusterQueuePreemption{WithinClusterQueue: kueue.PreemptionPolicyLowerPriority},
			policyName: "cq-cap",
			mode:       kueuealpha.EnforcementModeEnforce,
			limitSec:   360000,
			admitted:   []*kueue.Workload{runningLow},
			queued:     []*kueue.Workload{candHigh},
		})

		h.runCycle(t)

		if got := h.scheduledKeys(); got.Len() != 0 {
			t.Fatalf("scheduled workloads = %v, want empty (zero spatial quota pinned)", got.UnsortedList())
		}
		if got := h.preemptedKeys(); got.Len() != 0 {
			t.Fatalf("preempted workloads = %v, want empty (non-preempting in Alpha)", got.UnsortedList())
		}

		// Verify zero spatial quota reserved for wl-high in cache.
		snap, err := h.cqCache.Snapshot(h.ctx)
		if err != nil {
			t.Fatalf("cache.Snapshot: %v", err)
		}
		if _, exists := snap.ClusterQueues["cq1"].Workloads[workload.Key(candHigh)]; exists {
			t.Errorf("wl-high unexpectedly assumed in cache ClusterQueue")
		}
		if _, exists := snap.ClusterQueues["cq1"].Workloads[workload.Key(runningLow)]; !exists {
			t.Errorf("wl-low unexpectedly missing from cache ClusterQueue")
		}

		assertQuotaReservedFalse(t, h.getWorkload(t, "ns1", "wl-high"), constants.InFlightWalltimeLimitExceeded,
			"nvidia.com/gpu", "ClusterQueue:cq1", "cq-cap", "estimated burn-down",
		)

		gotMetric := testutil.ToFloat64(metrics.WalltimePolicyDecisionsTotal.WithLabelValues(
			"cq-cap",
			string(kueuealpha.EnforcementModeEnforce),
			metrics.WalltimePolicyDecisionActionInFlightHold,
			constants.InFlightWalltimeLimitExceeded,
		))
		if gotMetric != 1 {
			t.Errorf("kueue_walltime_policy_decisions_total(Enforce, in_flight_hold) = %v, want 1", gotMetric)
		}
		if !h.fakeClock.HasWaiters() {
			t.Errorf("expected burn-down requeue timer to be armed when activeTRES > 0")
		}

		foundEvent := false
		for _, ev := range h.recorder.RecordedEvents {
			if ev.Reason == constants.InFlightWalltimeLimitExceeded && ev.EventType == corev1.EventTypeWarning {
				foundEvent = true
				break
			}
		}
		if !foundEvent {
			t.Errorf("expected Warning event with reason %q, got %+v", constants.InFlightWalltimeLimitExceeded, h.recorder.RecordedEvents)
		}
	})
}

func TestInFlightLimitBestEffortFIFOShortJobBypassAndStrictFIFO(t *testing.T) {
	t.Run("BestEffortFIFO admits shorter job behind held head-of-line job", func(t *testing.T) {
		// Running: 8 GPUs * 10h = 80h; limit = 100h -> 20h remaining headroom.
		// Head-of-line wl-long (older): 4 GPUs * 10h = 40h (exceeds 20h headroom).
		// Behind it wl-short (newer):   4 GPUs * 4h  = 16h (fits 20h headroom).
		running := makeAdmittedGPUWorkload("wl-run", "ns1", "lq1", "cq1", "8", ptr.To[int32](36000), 0, defaultTestNow)
		wlLong := makeGPUWorkload("wl-long", "ns1", "lq1", "4", ptr.To[int32](36000), 0, defaultTestNow.Add(-2*time.Minute))
		wlShort := makeGPUWorkload("wl-short", "ns1", "lq1", "4", ptr.To[int32](14400), 0, defaultTestNow.Add(-1*time.Minute))

		h := setupSingleCQInFlightHarness(t, singleCQSetup{
			strategy:   kueue.BestEffortFIFO,
			policyName: "cq-cap",
			mode:       kueuealpha.EnforcementModeEnforce,
			limitSec:   360000,
			admitted:   []*kueue.Workload{running},
			queued:     []*kueue.Workload{wlLong, wlShort},
		})

		// Cycle 1 evaluates wl-long, holds it on inFlightLimit, and moves it to inadmissibleWorkloads.
		h.runCycle(t)
		if got := h.scheduledKeys(); got.Len() != 0 {
			t.Fatalf("after cycle 1: scheduled = %v, want empty", got.UnsortedList())
		}
		if dump := h.qManager.DumpInadmissible(); len(dump["cq1"]) != 1 || dump["cq1"][0] != "ns1/wl-long" {
			t.Fatalf("after cycle 1: DumpInadmissible = %v, want [ns1/wl-long]", dump)
		}

		// Cycle 2 immediately pops wl-short and admits it while wl-long remains held.
		h.runCycle(t)
		if got := h.scheduledKeys(); !got.Equal(sets.New("ns1/wl-short")) {
			t.Fatalf("after cycle 2: scheduled = %v, want [ns1/wl-short]", got.UnsortedList())
		}
		if dump := h.qManager.DumpInadmissible(); len(dump["cq1"]) != 1 || dump["cq1"][0] != "ns1/wl-long" {
			t.Errorf("after cycle 2: wl-long should remain in inadmissibleWorkloads, got %v", dump)
		}
	})

	t.Run("StrictFIFO preserves head-of-line ordering when head is held by inFlightLimit", func(t *testing.T) {
		running := makeAdmittedGPUWorkload("wl-run", "ns1", "lq1", "cq1", "8", ptr.To[int32](36000), 0, defaultTestNow)
		wlLong := makeGPUWorkload("wl-long", "ns1", "lq1", "4", ptr.To[int32](36000), 0, defaultTestNow.Add(-2*time.Minute))
		wlShort := makeGPUWorkload("wl-short", "ns1", "lq1", "4", ptr.To[int32](14400), 0, defaultTestNow.Add(-1*time.Minute))

		h := setupSingleCQInFlightHarness(t, singleCQSetup{
			strategy:   kueue.StrictFIFO,
			policyName: "cq-cap",
			mode:       kueuealpha.EnforcementModeEnforce,
			limitSec:   360000,
			admitted:   []*kueue.Workload{running},
			queued:     []*kueue.Workload{wlLong, wlShort},
		})

		// Both cycles must evaluate wl-long at the head and never bypass to wl-short.
		h.runCycle(t)
		h.runCycle(t)
		if got := h.scheduledKeys(); got.Len() != 0 {
			t.Fatalf("StrictFIFO scheduled = %v, want empty (wl-short must not bypass wl-long)", got.UnsortedList())
		}
		if dump := h.qManager.Dump(); len(dump["cq1"]) != 2 {
			t.Errorf("StrictFIFO active heap = %v, want both workloads remaining in heap", dump)
		}
	})
}

func TestInFlightLimitConjunctiveCohortBorrowingAndFairSharing(t *testing.T) {
	t.Run("holds borrowing workload when Cohort inFlightLimit exceeded while admitting fitting sibling", func(t *testing.T) {
		runBothPreemptionModes(t, func(t *testing.T) {
			enableInFlightFeatureGates(t)

			cq1 := utiltesting.MakeClusterQueue("cq1").
				Cohort("eng").
				QueueingStrategy(kueue.BestEffortFIFO).
				ResourceGroup(*utiltesting.MakeFlavorQuotas("default").
					Resource(testGPUResource, "4", "4").Obj()).
				Obj()
			cq2 := utiltesting.MakeClusterQueue("cq2").
				Cohort("eng").
				QueueingStrategy(kueue.BestEffortFIFO).
				ResourceGroup(*utiltesting.MakeFlavorQuotas("default").
					Resource(testGPUResource, "4", "4").Obj()).
				Obj()
			lq1 := utiltesting.MakeLocalQueue("lq1", "ns1").ClusterQueue("cq1").Obj()
			lq2 := utiltesting.MakeLocalQueue("lq2", "ns2").ClusterQueue("cq2").Obj()
			ns1 := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: "ns1"}}
			ns2 := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: "ns2"}}

			// cq1 uses its 4 nominal GPUs for 20h = 80h in cohort "eng" (limit 100h).
			// wl-borrow in cq1 wants 4 GPUs (fits via Cohort borrowing) for 10h = 40h -> 120h > 100h (HELD).
			// wl-sibling in cq2 wants 4 GPUs (nominal) for 4h = 16h -> 96h <= 100h (ADMITTED).
			running := makeAdmittedGPUWorkload("wl-run", "ns1", "lq1", "cq1", "4", ptr.To[int32](72000), 0, defaultTestNow)
			wlBorrow := makeGPUWorkload("wl-borrow", "ns1", "lq1", "4", ptr.To[int32](36000), 100, defaultTestNow)
			wlSibling := makeGPUWorkload("wl-sibling", "ns2", "lq2", "4", ptr.To[int32](14400), 50, defaultTestNow)

			cohortScope := walltime.NewInFlightScopeKey(kueuealpha.PolicyTargetKindCohort, "", "eng")
			acc := walltime.NewInFlightAccounting()
			acc.AddWorkload(running, []walltime.InFlightScopeKey{cohortScope})

			pol := makeInFlightPolicy("eng-cohort-cap", cohortScope, kueuealpha.EnforcementModeEnforce, 360000, nil)
			eval := walltime.NewInFlightEvaluator(acc, func(_ *kueue.Workload, cqName kueue.ClusterQueueReference) []walltime.ScopedInFlightPolicy {
				if cqName == "cq1" || cqName == "cq2" {
					return []walltime.ScopedInFlightPolicy{pol}
				}
				return nil
			})

			h := newInFlightTestHarness(
				t, defaultTestNow,
				[]*corev1.Namespace{ns1, ns2},
				[]*kueue.ClusterQueue{cq1, cq2},
				[]*kueue.LocalQueue{lq1, lq2},
				[]*kueue.Workload{running, wlBorrow, wlSibling},
				WithFairSharing(&config.FairSharing{Enable: true}),
				WithInFlightEvaluator(eval),
			)
			h.addAdmittedWorkload(t, running)

			h.runCycle(t)

			if got := h.scheduledKeys(); !got.Equal(sets.New("ns2/wl-sibling")) {
				t.Fatalf("scheduled = %v, want [ns2/wl-sibling]", got.UnsortedList())
			}
			assertQuotaReservedFalse(t, h.getWorkload(t, "ns1", "wl-borrow"), constants.InFlightWalltimeLimitExceeded,
				"Cohort:eng", "eng-cohort-cap",
			)
		})
	})

	t.Run("holds workload that fits inFlightLimit when spatial quota is exhausted", func(t *testing.T) {
		// All 8 GPUs occupied for 1h = 8h << 100h limit; candidate needs 2 GPUs for 1h = 2h.
		running := makeAdmittedGPUWorkload("wl-run", "ns1", "lq1", "cq1", "8", ptr.To[int32](3600), 0, defaultTestNow)
		cand := makeGPUWorkload("wl-spatial-blocked", "ns1", "lq1", "2", ptr.To[int32](3600), 0, defaultTestNow)

		h := setupSingleCQInFlightHarness(t, singleCQSetup{
			gpuQuota:   "8",
			policyName: "cq-cap",
			mode:       kueuealpha.EnforcementModeEnforce,
			limitSec:   360000,
			admitted:   []*kueue.Workload{running},
			queued:     []*kueue.Workload{cand},
		})

		h.runCycle(t)

		if got := h.scheduledKeys(); got.Len() != 0 {
			t.Fatalf("scheduled = %v, want empty (spatial quota exhausted)", got.UnsortedList())
		}
		assertQuotaReservedFalse(t, h.getWorkload(t, "ns1", "wl-spatial-blocked"), "Pending")
		if got := testutil.CollectAndCount(metrics.WalltimePolicyDecisionsTotal); got != 0 {
			t.Errorf("WalltimePolicyDecisionsTotal series count = %d, want 0", got)
		}
	})

	t.Run("holds saturated LocalQueue without blocking sibling LocalQueue on shared ClusterQueue", func(t *testing.T) {
		enableInFlightFeatureGates(t)

		cq := utiltesting.MakeClusterQueue("cq1").
			QueueingStrategy(kueue.BestEffortFIFO).
			ResourceGroup(*utiltesting.MakeFlavorQuotas("default").
				Resource(testGPUResource, "16").Obj()).
			Obj()
		lqA := utiltesting.MakeLocalQueue("lq-a", "ns1").ClusterQueue("cq1").Obj()
		lqB := utiltesting.MakeLocalQueue("lq-b", "ns1").ClusterQueue("cq1").Obj()
		ns := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: "ns1"}}

		// lq-a committed 90h of its 100h LocalQueue limit; wl-a needs 20h -> held.
		// lq-b has 0h committed of its independent 100h LocalQueue limit; wl-b needs 20h -> admits.
		runA := makeAdmittedGPUWorkload("wl-run-a", "ns1", "lq-a", "cq1", "9", ptr.To[int32](36000), 0, defaultTestNow)
		wlA := makeGPUWorkload("wl-a", "ns1", "lq-a", "2", ptr.To[int32](36000), 100, defaultTestNow.Add(-2*time.Minute))
		wlB := makeGPUWorkload("wl-b", "ns1", "lq-b", "2", ptr.To[int32](36000), 50, defaultTestNow.Add(-1*time.Minute))

		scopeA := walltime.NewInFlightScopeKey(kueuealpha.PolicyTargetKindLocalQueue, "ns1", "lq-a")
		scopeB := walltime.NewInFlightScopeKey(kueuealpha.PolicyTargetKindLocalQueue, "ns1", "lq-b")
		acc := walltime.NewInFlightAccounting()
		acc.AddWorkload(runA, []walltime.InFlightScopeKey{scopeA})

		eval := walltime.NewInFlightEvaluator(acc, func(wl *kueue.Workload, _ kueue.ClusterQueueReference) []walltime.ScopedInFlightPolicy {
			switch wl.Spec.QueueName {
			case "lq-a":
				return []walltime.ScopedInFlightPolicy{makeInFlightPolicy("lq-cap", scopeA, kueuealpha.EnforcementModeEnforce, 360000, nil)}
			case "lq-b":
				return []walltime.ScopedInFlightPolicy{makeInFlightPolicy("lq-cap", scopeB, kueuealpha.EnforcementModeEnforce, 360000, nil)}
			default:
				return nil
			}
		})

		h := newInFlightTestHarness(t, defaultTestNow, []*corev1.Namespace{ns}, []*kueue.ClusterQueue{cq}, []*kueue.LocalQueue{lqA, lqB}, []*kueue.Workload{runA, wlA, wlB}, WithInFlightEvaluator(eval))
		h.addAdmittedWorkload(t, runA)

		// Pass 1 holds wl-a (higher priority, saturated lq-a) without pinning spatial quota.
		h.runCycle(t)
		if got := h.scheduledKeys(); got.Len() != 0 {
			t.Fatalf("after cycle 1: scheduled = %v, want empty", got.UnsortedList())
		}
		// Pass 2 admits wl-b from sibling lq-b immediately.
		h.runCycle(t)
		if got := h.scheduledKeys(); !got.Equal(sets.New("ns1/wl-b")) {
			t.Fatalf("after cycle 2: scheduled = %v, want [ns1/wl-b]", got.UnsortedList())
		}
	})
}

func TestInFlightLimitAuditModeAdmitsAndEmitsMetric(t *testing.T) {
	running := makeAdmittedGPUWorkload("wl-run", "ns1", "lq1", "cq1", "8", ptr.To[int32](36000), 0, defaultTestNow)
	cand := makeGPUWorkload("wl-audit", "ns1", "lq1", "4", ptr.To[int32](36000), 0, defaultTestNow)

	h := setupSingleCQInFlightHarness(t, singleCQSetup{
		policyName: "audit-cq-cap",
		mode:       kueuealpha.EnforcementModeAudit,
		limitSec:   360000,
		admitted:   []*kueue.Workload{running},
		queued:     []*kueue.Workload{cand},
	})

	h.runCycle(t)

	if got := h.scheduledKeys(); !got.Equal(sets.New("ns1/wl-audit")) {
		t.Fatalf("scheduled = %v, want [ns1/wl-audit] in Audit mode", got.UnsortedList())
	}
	gotAudit := testutil.ToFloat64(metrics.WalltimePolicyDecisionsTotal.WithLabelValues(
		"audit-cq-cap",
		string(kueuealpha.EnforcementModeAudit),
		metrics.WalltimePolicyDecisionActionInFlightHold,
		constants.InFlightWalltimeLimitExceeded,
	))
	if gotAudit != 1 {
		t.Errorf("kueue_walltime_policy_decisions_total(Audit, in_flight_hold) = %v, want 1", gotAudit)
	}
	if series := testutil.CollectAndCount(metrics.WalltimePolicyDecisionsTotal); series != 1 {
		t.Errorf("WalltimePolicyDecisionsTotal series count = %d, want 1", series)
	}
	if h.fakeClock.HasWaiters() {
		t.Errorf("Audit mode should not schedule burn-down requeue timers")
	}
}

func TestInFlightLimitBurnDownRequeueAndReadmission(t *testing.T) {
	t.Run("schedules timer at excess over active_TRES (> 30s) and admits after burn-down", func(t *testing.T) {
		// Running: 4 GPUs * 200s = 800 GPU-s.
		// Candidate: 2 GPUs * 250s = 500 GPU-s.
		// Limit: 1000 GPU-s -> excess = 300 GPU-s, activeTRES = 4 GPUs -> deltaT = 300 / 4 = 75s.
		running := makeAdmittedGPUWorkload("wl-run", "ns1", "lq1", "cq1", "4", ptr.To[int32](200), 0, defaultTestNow)
		cand := makeGPUWorkload("wl-blocked", "ns1", "lq1", "2", ptr.To[int32](250), 0, defaultTestNow)

		h := setupSingleCQInFlightHarness(t, singleCQSetup{
			policyName: "cq-burndown",
			mode:       kueuealpha.EnforcementModeEnforce,
			limitSec:   1000,
			admitted:   []*kueue.Workload{running},
			queued:     []*kueue.Workload{cand},
		})

		// Cycle 1 at T0: blocked, timer scheduled for 75s.
		h.runCycle(t)
		if got := h.scheduledKeys(); got.Len() != 0 {
			t.Fatalf("cycle 1 scheduled = %v, want empty", got.UnsortedList())
		}
		assertQuotaReservedFalse(t, h.getWorkload(t, "ns1", "wl-blocked"), constants.InFlightWalltimeLimitExceeded, "1m15s")

		// Advance 74s: timer must NOT have fired yet.
		h.fakeClock.Step(74 * time.Second)
		if dump := h.qManager.Dump(); len(dump["cq1"]) != 0 {
			t.Fatalf("at +74s: active heap = %v, want empty before 75s burn-down", dump)
		}

		// Advance final 1s (total 75s): burn-down timer wakes wl-blocked into active heap.
		h.fakeClock.Step(1 * time.Second)
		waitForCondition(t, 2*time.Second, "wl-blocked requeued by 75s burn-down timer", func() bool {
			return len(h.qManager.Dump()["cq1"]) == 1
		})

		// Cycle 2 at T0+75s: committed = 4*(200-75) = 500; 500 + 500 = 1000 <= 1000 -> ADMITTED!
		h.runCycle(t)
		if got := h.scheduledKeys(); !got.Equal(sets.New("ns1/wl-blocked")) {
			t.Fatalf("cycle 2 after 75s burn-down: scheduled = %v, want [ns1/wl-blocked]", got.UnsortedList())
		}
	})

	t.Run("clamps short deltaT to 30s minimum requeue interval and admits after 30s", func(t *testing.T) {
		// Running: 4 GPUs * 200s = 800 GPU-s.
		// Candidate: 2 GPUs * 120s = 240 GPU-s.
		// Limit: 1000 GPU-s -> excess = 40 GPU-s, activeTRES = 4 -> deltaT = 10s -> clamped to 30s.
		running := makeAdmittedGPUWorkload("wl-run", "ns1", "lq1", "cq1", "4", ptr.To[int32](200), 0, defaultTestNow)
		cand := makeGPUWorkload("wl-clamped", "ns1", "lq1", "2", ptr.To[int32](120), 0, defaultTestNow)

		h := setupSingleCQInFlightHarness(t, singleCQSetup{
			policyName: "cq-clamp",
			mode:       kueuealpha.EnforcementModeEnforce,
			limitSec:   1000,
			admitted:   []*kueue.Workload{running},
			queued:     []*kueue.Workload{cand},
		})

		h.runCycle(t)
		if got := h.scheduledKeys(); got.Len() != 0 {
			t.Fatalf("cycle 1 scheduled = %v, want empty", got.UnsortedList())
		}

		// At +29s (past raw 10s deltaT): must still wait due to 30s clamp.
		h.fakeClock.Step(29 * time.Second)
		if dump := h.qManager.Dump(); len(dump["cq1"]) != 0 {
			t.Fatalf("at +29s: active heap = %v, want empty before 30s clamp", dump)
		}

		// At +30s: timer fires and workload admits cleanly.
		h.fakeClock.Step(1 * time.Second)
		waitForCondition(t, 2*time.Second, "wl-clamped requeued at 30s clamp", func() bool {
			return len(h.qManager.Dump()["cq1"]) == 1
		})

		h.runCycle(t)
		if got := h.scheduledKeys(); !got.Equal(sets.New("ns1/wl-clamped")) {
			t.Fatalf("cycle 2 after 30s clamp: scheduled = %v, want [ns1/wl-clamped]", got.UnsortedList())
		}
	})

	t.Run("does not schedule burn-down timer when legacy unbounded workload blocks", func(t *testing.T) {
		legacy := makeAdmittedGPUWorkload("wl-legacy", "ns1", "lq1", "cq1", "4", nil, 0, defaultTestNow)
		cand := makeGPUWorkload("wl-cand", "ns1", "lq1", "2", ptr.To[int32](100), 0, defaultTestNow)

		h := setupSingleCQInFlightHarness(t, singleCQSetup{
			policyName: "cq-legacy",
			mode:       kueuealpha.EnforcementModeEnforce,
			limitSec:   10000,
			admitted:   []*kueue.Workload{legacy},
			queued:     []*kueue.Workload{cand},
		})

		h.runCycle(t)

		if got := h.scheduledKeys(); got.Len() != 0 {
			t.Fatalf("scheduled = %v, want empty when legacy unbounded blocks", got.UnsortedList())
		}
		assertQuotaReservedFalse(t, h.getWorkload(t, "ns1", "wl-cand"), constants.InFlightWalltimeLimitExceeded, "legacy unbounded")
		if h.fakeClock.HasWaiters() {
			t.Errorf("expected zero burn-down timers when CanBurnDown is false")
		}
	})

	t.Run("does not schedule burn-down timer when activeTRES is zero and candidate alone exceeds limit", func(t *testing.T) {
		// No running workloads (activeTRES == 0); candidate asks for 4 GPUs * 100s = 400s > 200s limit.
		cand := makeGPUWorkload("wl-oversized", "ns1", "lq1", "4", ptr.To[int32](100), 0, defaultTestNow)

		h := setupSingleCQInFlightHarness(t, singleCQSetup{
			policyName: "cq-tight",
			mode:       kueuealpha.EnforcementModeEnforce,
			limitSec:   200,
			queued:     []*kueue.Workload{cand},
		})

		h.runCycle(t)

		if got := h.scheduledKeys(); got.Len() != 0 {
			t.Fatalf("scheduled = %v, want empty", got.UnsortedList())
		}
		assertQuotaReservedFalse(t, h.getWorkload(t, "ns1", "wl-oversized"), constants.InFlightWalltimeLimitExceeded, "cannot clear via burn-down")
		if h.fakeClock.HasWaiters() {
			t.Errorf("expected zero burn-down timers when activeTRES == 0")
		}
	})
}

func TestInFlightLimitMultiWorkloadSingleCycleSpeculativeAccounting(t *testing.T) {
	enableInFlightFeatureGates(t)

	cq1 := utiltesting.MakeClusterQueue("cq1").
		Cohort("shared").
		QueueingStrategy(kueue.BestEffortFIFO).
		ResourceGroup(*utiltesting.MakeFlavorQuotas("default").
			Resource(testGPUResource, "8").Obj()).
		Obj()
	cq2 := utiltesting.MakeClusterQueue("cq2").
		Cohort("shared").
		QueueingStrategy(kueue.BestEffortFIFO).
		ResourceGroup(*utiltesting.MakeFlavorQuotas("default").
			Resource(testGPUResource, "8").Obj()).
		Obj()
	lq1 := utiltesting.MakeLocalQueue("lq1", "ns1").ClusterQueue("cq1").Obj()
	lq2 := utiltesting.MakeLocalQueue("lq2", "ns2").ClusterQueue("cq2").Obj()
	ns1 := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: "ns1"}}
	ns2 := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: "ns2"}}

	// Cohort limit = 100 GPU-hours (360000s). Both cq1 and cq2 have plenty of spatial quota.
	// wl-1 (priority 100, cq1): 4 GPUs * 15h = 60 GPU-hours -> admits in cycle.
	// wl-2 (priority 50,  cq2): 4 GPUs * 15h = 60 GPU-hours -> sees wl-1's 60h via
	// inFlightView.RecordAdmitted -> 60 + 60 = 120 > 100 -> HELD in the SAME cycle!
	wl1 := makeGPUWorkload("wl-1", "ns1", "lq1", "4", ptr.To[int32](54000), 100, defaultTestNow)
	wl2 := makeGPUWorkload("wl-2", "ns2", "lq2", "4", ptr.To[int32](54000), 50, defaultTestNow)

	cohortScope := walltime.NewInFlightScopeKey(kueuealpha.PolicyTargetKindCohort, "", "shared")
	acc := walltime.NewInFlightAccounting()
	pol := makeInFlightPolicy("cohort-cap", cohortScope, kueuealpha.EnforcementModeEnforce, 360000, nil)
	eval := walltime.NewInFlightEvaluator(acc, func(_ *kueue.Workload, cqName kueue.ClusterQueueReference) []walltime.ScopedInFlightPolicy {
		if cqName == "cq1" || cqName == "cq2" {
			return []walltime.ScopedInFlightPolicy{pol}
		}
		return nil
	})

	h := newInFlightTestHarness(
		t, defaultTestNow,
		[]*corev1.Namespace{ns1, ns2},
		[]*kueue.ClusterQueue{cq1, cq2},
		[]*kueue.LocalQueue{lq1, lq2},
		[]*kueue.Workload{wl1, wl2},
		WithInFlightEvaluator(eval),
	)

	h.runCycle(t)

	if got := h.scheduledKeys(); !got.Equal(sets.New("ns1/wl-1")) {
		t.Fatalf("single-cycle scheduled = %v, want [ns1/wl-1]", got.UnsortedList())
	}
	// wl-2's burn-down delay uses wl-1's activeTRES = 4 GPUs: excess 20h / 4 GPUs = 5h (5h0m0s).
	assertQuotaReservedFalse(t, h.getWorkload(t, "ns2", "wl-2"), constants.InFlightWalltimeLimitExceeded, "5h0m0s")
	if !h.fakeClock.HasWaiters() {
		t.Errorf("expected burn-down timer to be scheduled for Cohort:shared based on speculative wl-1 activeTRES")
	}
}

func TestInFlightLimitPreemptedReadmissionAndExpiredEntryNonNegative(t *testing.T) {
	t.Run("preempted re-admission subtracts accumulatedPastExecutionTimeSeconds", func(t *testing.T) {
		// Running: 8 GPUs * 10h = 80h; limit = 100h -> 20h headroom.
		// Preempted workload has maxExec = 10h (40h if unadjusted -> would exceed!),
		// but accumulatedPastExexcutionTimeSeconds = 6h (21600s), so remaining = 4h -> 16h <= 20h!
		running := makeAdmittedGPUWorkload("wl-run", "ns1", "lq1", "cq1", "8", ptr.To[int32](36000), 0, defaultTestNow)
		preempted := makeGPUWorkload("wl-preempted", "ns1", "lq1", "4", ptr.To[int32](36000), 0, defaultTestNow)
		preempted.Status.AccumulatedPastExexcutionTimeSeconds = ptr.To[int32](21600)

		h := setupSingleCQInFlightHarness(t, singleCQSetup{
			policyName: "cq-cap",
			mode:       kueuealpha.EnforcementModeEnforce,
			limitSec:   360000,
			admitted:   []*kueue.Workload{running},
			queued:     []*kueue.Workload{preempted},
		})

		h.runCycle(t)

		if got := h.scheduledKeys(); !got.Equal(sets.New("ns1/wl-preempted")) {
			t.Fatalf("preempted re-admission scheduled = %v, want [ns1/wl-preempted]", got.UnsortedList())
		}
	})

	t.Run("preempted re-admission still held when remaining budget exceeds headroom", func(t *testing.T) {
		// Running: 8 GPUs * 10h = 80h; limit = 100h -> 20h headroom.
		// Preempted workload has maxExec = 10h and accumulatedPast = 4h (14400s),
		// so remaining = 6h -> 4 GPUs * 6h = 24h; 80h + 24h = 104h > 100h -> HELD.
		running := makeAdmittedGPUWorkload("wl-run", "ns1", "lq1", "cq1", "8", ptr.To[int32](36000), 0, defaultTestNow)
		preempted := makeGPUWorkload("wl-preempted-over", "ns1", "lq1", "4", ptr.To[int32](36000), 0, defaultTestNow)
		preempted.Status.AccumulatedPastExexcutionTimeSeconds = ptr.To[int32](14400)

		h := setupSingleCQInFlightHarness(t, singleCQSetup{
			policyName: "cq-cap",
			mode:       kueuealpha.EnforcementModeEnforce,
			limitSec:   360000,
			admitted:   []*kueue.Workload{running},
			queued:     []*kueue.Workload{preempted},
		})

		h.runCycle(t)

		if got := h.scheduledKeys(); got.Len() != 0 {
			t.Fatalf("scheduled = %v, want empty (80h + 24h = 104h > 100h)", got.UnsortedList())
		}
		assertQuotaReservedFalse(t, h.getWorkload(t, "ns1", "wl-preempted-over"), constants.InFlightWalltimeLimitExceeded)
	})

	t.Run("expired admitted entries (expiresAt <= now) never inject negative resource-time", func(t *testing.T) {
		// wl-expired: 8 GPUs, maxExec=1h, admitted 10h ago -> expiresAt = now-9h <= now (must contribute 0, never -72h).
		// wl-active:  4 GPUs, maxExec=20h, admitted at now -> 80h.
		// Limit = 100h -> exact remaining headroom = 20h.
		// wl-too-big: 4 GPUs * 10h = 40h (80 + 40 = 120 > 100 -> HELD).
		// wl-fits:    4 GPUs * 5h  = 20h (80 + 20 = 100 <= 100 -> ADMITTED).
		expired := makeAdmittedGPUWorkload("wl-expired", "ns1", "lq1", "cq1", "8", ptr.To[int32](3600), 0, defaultTestNow.Add(-10*time.Hour))
		active := makeAdmittedGPUWorkload("wl-active", "ns1", "lq1", "cq1", "4", ptr.To[int32](72000), 0, defaultTestNow)
		tooBig := makeGPUWorkload("wl-too-big", "ns1", "lq1", "4", ptr.To[int32](36000), 100, defaultTestNow.Add(-2*time.Minute))
		fits := makeGPUWorkload("wl-fits", "ns1", "lq1", "4", ptr.To[int32](18000), 50, defaultTestNow.Add(-1*time.Minute))

		h := setupSingleCQInFlightHarness(t, singleCQSetup{
			gpuQuota:   "32",
			policyName: "cq-cap",
			mode:       kueuealpha.EnforcementModeEnforce,
			limitSec:   360000,
			admitted:   []*kueue.Workload{expired, active},
			queued:     []*kueue.Workload{tooBig, fits},
		})

		// Cycle 1: wl-too-big must be held (proves wl-expired did not inject -72h).
		h.runCycle(t)
		if got := h.scheduledKeys(); got.Len() != 0 {
			t.Fatalf("cycle 1 scheduled = %v, want empty (expired workload must not undercount)", got.UnsortedList())
		}
		assertQuotaReservedFalse(t, h.getWorkload(t, "ns1", "wl-too-big"), constants.InFlightWalltimeLimitExceeded)

		// Cycle 2: wl-fits (exactly 20h headroom) admits cleanly under BestEffortFIFO.
		h.runCycle(t)
		if got := h.scheduledKeys(); !got.Equal(sets.New("ns1/wl-fits")) {
			t.Fatalf("cycle 2 scheduled = %v, want [ns1/wl-fits]", got.UnsortedList())
		}
	})
}

type panicInFlightEvaluator struct {
	t *testing.T
}

func (p panicInFlightEvaluator) NewCycleView(time.Time) walltime.InFlightCycleView {
	p.t.Fatalf("NewCycleView must not be called when InFlightResourceTimeQuotas feature gate is disabled")
	return nil
}

func TestInFlightLimitFeatureGateDisabledAndCacheAutoFallback(t *testing.T) {
	gateCases := []struct {
		name           string
		walltimePolicy bool
		inFlightQuotas bool
	}{
		{name: "InFlightResourceTimeQuotas disabled", walltimePolicy: true, inFlightQuotas: false},
		{name: "WalltimePolicy prerequisite disabled", walltimePolicy: false, inFlightQuotas: true},
	}
	for _, tc := range gateCases {
		t.Run(tc.name, func(t *testing.T) {
			features.SetFeatureGateDuringTest(t, features.WalltimePolicy, tc.walltimePolicy)
			features.SetFeatureGateDuringTest(t, features.InFlightResourceTimeQuotas, tc.inFlightQuotas)

			cq := utiltesting.MakeClusterQueue("cq1").
				QueueingStrategy(kueue.BestEffortFIFO).
				ResourceGroup(*utiltesting.MakeFlavorQuotas("default").
					Resource(testGPUResource, "16").Obj()).
				Obj()
			lq := utiltesting.MakeLocalQueue("lq1", "ns1").ClusterQueue("cq1").Obj()
			ns := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: "ns1"}}
			cand := makeGPUWorkload("wl-1", "ns1", "lq1", "4", ptr.To[int32](36000), 0, defaultTestNow)

			h := newInFlightTestHarness(t, defaultTestNow, []*corev1.Namespace{ns}, []*kueue.ClusterQueue{cq}, []*kueue.LocalQueue{lq}, []*kueue.Workload{cand}, WithInFlightEvaluator(panicInFlightEvaluator{t: t}))
			h.runCycle(t)

			if got := h.scheduledKeys(); !got.Equal(sets.New("ns1/wl-1")) {
				t.Fatalf("scheduled = %v, want [ns1/wl-1]", got.UnsortedList())
			}
			if got := testutil.CollectAndCount(metrics.WalltimePolicyDecisionsTotal); got != 0 {
				t.Errorf("WalltimePolicyDecisionsTotal series count = %d, want 0", got)
			}
		})
	}

	t.Run("mixed Audit and Enforce violations record both metrics and hold workload", func(t *testing.T) {
		enableInFlightFeatureGates(t)

		cq := utiltesting.MakeClusterQueue("cq1").
			QueueingStrategy(kueue.BestEffortFIFO).
			ResourceGroup(*utiltesting.MakeFlavorQuotas("default").
				Resource(testGPUResource, "16").Obj()).
			Obj()
		lq := utiltesting.MakeLocalQueue("lq1", "ns1").ClusterQueue("cq1").Obj()
		ns := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: "ns1"}}

		running := makeAdmittedGPUWorkload("wl-run", "ns1", "lq1", "cq1", "8", ptr.To[int32](36000), 0, defaultTestNow)
		cand := makeGPUWorkload("wl-mixed", "ns1", "lq1", "4", ptr.To[int32](36000), 0, defaultTestNow)

		lqScope := walltime.NewInFlightScopeKey(kueuealpha.PolicyTargetKindLocalQueue, "ns1", "lq1")
		cqScope := walltime.NewInFlightScopeKey(kueuealpha.PolicyTargetKindClusterQueue, "", "cq1")
		acc := walltime.NewInFlightAccounting()
		acc.AddWorkload(running, []walltime.InFlightScopeKey{lqScope, cqScope})

		auditPol := makeInFlightPolicy("lq-audit", lqScope, kueuealpha.EnforcementModeAudit, 360000, nil)
		enforcePol := makeInFlightPolicy("cq-enforce", cqScope, kueuealpha.EnforcementModeEnforce, 360000, nil)
		eval := walltime.NewInFlightEvaluator(acc, func(_ *kueue.Workload, cqName kueue.ClusterQueueReference) []walltime.ScopedInFlightPolicy {
			if cqName == "cq1" {
				return []walltime.ScopedInFlightPolicy{auditPol, enforcePol}
			}
			return nil
		})

		h := newInFlightTestHarness(t, defaultTestNow, []*corev1.Namespace{ns}, []*kueue.ClusterQueue{cq}, []*kueue.LocalQueue{lq}, []*kueue.Workload{running, cand}, WithInFlightEvaluator(eval))
		h.addAdmittedWorkload(t, running)

		h.runCycle(t)

		if got := h.scheduledKeys(); got.Len() != 0 {
			t.Fatalf("scheduled = %v, want empty when Enforce policy violated", got.UnsortedList())
		}
		if got := testutil.ToFloat64(metrics.WalltimePolicyDecisionsTotal.WithLabelValues(
			"cq-enforce", string(kueuealpha.EnforcementModeEnforce), metrics.WalltimePolicyDecisionActionInFlightHold, constants.InFlightWalltimeLimitExceeded,
		)); got != 1 {
			t.Errorf("Enforce metric = %v, want 1", got)
		}
		if got := testutil.ToFloat64(metrics.WalltimePolicyDecisionsTotal.WithLabelValues(
			"lq-audit", string(kueuealpha.EnforcementModeAudit), metrics.WalltimePolicyDecisionActionInFlightHold, constants.InFlightWalltimeLimitExceeded,
		)); got != 1 {
			t.Errorf("Audit metric = %v, want 1", got)
		}
	})

	t.Run("automatic fallback to cache.Cache InFlightEvaluator without WithInFlightEvaluator", func(t *testing.T) {
		enableInFlightFeatureGates(t)

		cq := utiltesting.MakeClusterQueue("cq1").
			QueueingStrategy(kueue.BestEffortFIFO).
			ResourceGroup(*utiltesting.MakeFlavorQuotas("default").
				Resource(testGPUResource, "16").Obj()).
			Obj()
		lq := utiltesting.MakeLocalQueue("lq1", "ns1").ClusterQueue("cq1").Obj()
		ns := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: "ns1"}}

		// Running: 4 GPUs * 200s = 800 GPU-s; Candidate: 2 GPUs * 200s = 400 GPU-s; Limit: 1000 GPU-s -> deltaT = 50s.
		running := makeAdmittedGPUWorkload("wl-run", "ns1", "lq1", "cq1", "4", ptr.To[int32](200), 0, defaultTestNow)
		cand := makeGPUWorkload("wl-auto", "ns1", "lq1", "2", ptr.To[int32](200), 0, defaultTestNow)

		// Do NOT pass WithInFlightEvaluator; Scheduler must automatically detect cqCache.
		h := newInFlightTestHarness(t, defaultTestNow, []*corev1.Namespace{ns}, []*kueue.ClusterQueue{cq}, []*kueue.LocalQueue{lq}, []*kueue.Workload{running, cand})
		pol := &kueuealpha.WalltimePolicy{
			ObjectMeta: metav1.ObjectMeta{Name: "cache-cq-cap"},
			Spec: kueuealpha.WalltimePolicySpec{
				EnforcementMode: ptr.To(kueuealpha.EnforcementModeEnforce),
				TargetRef: &kueuealpha.PolicyTargetReference{
					Kind: kueuealpha.PolicyTargetKindClusterQueue,
					Name: "cq1",
				},
				Duration: &kueuealpha.DurationLimits{
					DefaultSeconds: ptr.To[int32](200),
				},
				InFlightLimit: []kueuealpha.ResourceTimeLimit{
					{Name: testGPUResource, LimitSeconds: 1000},
				},
			},
		}
		if err := h.cqCache.AddOrUpdateWalltimePolicy(pol); err != nil {
			t.Fatalf("AddOrUpdateWalltimePolicy: %v", err)
		}
		h.addAdmittedWorkload(t, running)

		// Cycle 1: held by Cache's automatic InFlightEvaluator.
		h.runCycle(t)
		if got := h.scheduledKeys(); got.Len() != 0 {
			t.Fatalf("cycle 1 scheduled = %v, want empty", got.UnsortedList())
		}
		assertQuotaReservedFalse(t, h.getWorkload(t, "ns1", "wl-auto"), constants.InFlightWalltimeLimitExceeded, "cache-cq-cap")

		// Step fake clock 50s so burn-down timer fires and Cache's accounting burns down to 600 GPU-s.
		h.fakeClock.Step(50 * time.Second)
		waitForCondition(t, 2*time.Second, "wl-auto requeued after 50s burn-down", func() bool {
			return len(h.qManager.Dump()["cq1"]) == 1
		})

		// Cycle 2 at T0+50s: 600 + 400 = 1000 <= 1000 -> ADMITTED!
		h.runCycle(t)
		if got := h.scheduledKeys(); !got.Equal(sets.New("ns1/wl-auto")) {
			t.Fatalf("cycle 2 after burn-down: scheduled = %v, want [ns1/wl-auto]", got.UnsortedList())
		}
	})
}

func TestCollectInFlightBurnDowns(t *testing.T) {
	cqScope := walltime.NewInFlightScopeKey(kueuealpha.PolicyTargetKindClusterQueue, "", "cq1")
	cohortScope := walltime.NewInFlightScopeKey(kueuealpha.PolicyTargetKindCohort, "", "eng")

	violations := []walltime.InFlightViolation{
		{Scope: cqScope, Resource: corev1.ResourceCPU, CanBurnDown: true, DeltaT: 40 * time.Second},
		{Scope: cqScope, Resource: testGPUResource, CanBurnDown: true, DeltaT: 90 * time.Second},
		{Scope: cqScope, Resource: corev1.ResourceMemory, CanBurnDown: true, DeltaT: 50 * time.Second},
		{Scope: cohortScope, Resource: testGPUResource, CanBurnDown: false, DeltaT: 120 * time.Second},
		{Scope: walltime.InFlightScopeKey{}, Resource: testGPUResource, CanBurnDown: true, DeltaT: 60 * time.Second},
		{Scope: cohortScope, Resource: corev1.ResourceCPU, CanBurnDown: true, DeltaT: 45 * time.Second},
	}

	got := collectInFlightBurnDowns(violations)
	if len(got) != 2 {
		t.Fatalf("collectInFlightBurnDowns len = %d (%+v), want 2", len(got), got)
	}
	if got[0].scopeKey != "ClusterQueue:cq1" || got[0].deltaT != 90*time.Second {
		t.Errorf("got[0] = %+v, want {ClusterQueue:cq1 1m30s}", got[0])
	}
	if got[1].scopeKey != "Cohort:eng" || got[1].deltaT != 45*time.Second {
		t.Errorf("got[1] = %+v, want {Cohort:eng 45s}", got[1])
	}
}

type recordedCall struct {
	wlKey string
	now   time.Time
}

type recordingInFlightEvaluator struct {
	delegate walltime.InFlightEvaluator
	mu       sync.Mutex
	evals    []recordedCall
	admits   []recordedCall
}

func (r *recordingInFlightEvaluator) NewCycleView(now time.Time) walltime.InFlightCycleView {
	return &recordingInFlightCycleView{
		parent:   r,
		delegate: r.delegate.NewCycleView(now),
	}
}

type recordingInFlightCycleView struct {
	parent   *recordingInFlightEvaluator
	delegate walltime.InFlightCycleView
}

func (v *recordingInFlightCycleView) Evaluate(wl *kueue.Workload, cqName kueue.ClusterQueueReference, now time.Time) walltime.EvaluationResult {
	v.parent.mu.Lock()
	v.parent.evals = append(v.parent.evals, recordedCall{wlKey: workload.Key(wl), now: now})
	v.parent.mu.Unlock()
	return v.delegate.Evaluate(wl, cqName, now)
}

func (v *recordingInFlightCycleView) RecordAdmitted(wl *kueue.Workload, cqName kueue.ClusterQueueReference, now time.Time) {
	v.parent.mu.Lock()
	v.parent.admits = append(v.parent.admits, recordedCall{wlKey: workload.Key(wl), now: now})
	v.parent.mu.Unlock()
	v.delegate.RecordAdmitted(wl, cqName, now)
}

func TestInFlightLimitWaitForPodsReadyUsesAdmissionTime(t *testing.T) {
	enableInFlightFeatureGates(t)
	metrics.Reset()
	t.Cleanup(metrics.Reset)

	baseCtx, _ := utiltesting.ContextWithLog(t)
	ctx, cancel := context.WithCancel(baseCtx)
	t.Cleanup(cancel)

	t0 := defaultTestNow
	waitDelta := 4*time.Minute + 50*time.Second
	wantAdmitTime := t0.Add(waitDelta)
	fakeClock := testingclock.NewFakeClock(t0)

	ns1 := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: "ns1"}}
	ns2 := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: "ns2"}}
	cq1 := utiltesting.MakeClusterQueue("cq1").
		Cohort("shared").
		QueueingStrategy(kueue.BestEffortFIFO).
		ResourceGroup(*utiltesting.MakeFlavorQuotas("default").
			Resource(testGPUResource, "16").Obj()).
		Obj()
	cq2 := utiltesting.MakeClusterQueue("cq2").
		Cohort("shared").
		QueueingStrategy(kueue.BestEffortFIFO).
		ResourceGroup(*utiltesting.MakeFlavorQuotas("default").
			Resource(testGPUResource, "16").Obj()).
		Obj()
	lq1 := utiltesting.MakeLocalQueue("lq1", "ns1").ClusterQueue("cq1").Obj()
	lq2 := utiltesting.MakeLocalQueue("lq2", "ns2").ClusterQueue("cq2").Obj()

	// wl-a is admitted in cq1 without PodsReady=True, so WaitForPodsReady blocks wl-b.
	// Cohort limit = 100h (360000s): wl-a holds 1*1h=1h, wl-b holds 4*15h=60h (admits),
	// wl-c needs 4*15h=60h -> held at Evaluate after wl-b admits, verifying Evaluate(wl-c)
	// uses post-WaitForPodsReady time (t0 + 4m50s) rather than stale startTime t0.
	wlA := makeAdmittedGPUWorkload("wl-a", "ns1", "lq1", "cq1", "1", ptr.To[int32](3600), 0, t0)
	wlB := makeGPUWorkload("wl-b", "ns1", "lq1", "4", ptr.To[int32](54000), 100, t0)
	wlC := makeGPUWorkload("wl-c", "ns2", "lq2", "4", ptr.To[int32](54000), 50, t0)

	objs := []client.Object{ns1, ns2, cq1, cq2, lq1, lq2, wlA, wlB, wlC}
	cl := utiltesting.NewClientBuilder().
		WithInterceptorFuncs(interceptor.Funcs{
			SubResourcePatch: utiltesting.TreatSSAAsStrategicMerge,
		}).
		WithObjects(objs...).
		WithStatusSubresource(objs...).
		Build()

	recorder := &utiltesting.EventRecorder{}
	cqCache := cache.New(cl, cache.WithPodsReadyTracking(true))
	qManager := queue.NewManager(cl, cqCache, queue.WithClock(fakeClock))
	cqCache.AddOrUpdateResourceFlavor(utiltesting.MakeResourceFlavor("default").Obj())

	for _, lq := range []*kueue.LocalQueue{lq1, lq2} {
		if err := qManager.AddLocalQueue(ctx, lq); err != nil {
			t.Fatalf("AddLocalQueue(%s/%s): %v", lq.Namespace, lq.Name, err)
		}
	}
	for _, cq := range []*kueue.ClusterQueue{cq1, cq2} {
		if err := cqCache.AddClusterQueue(ctx, cq); err != nil {
			t.Fatalf("cache.AddClusterQueue(%s): %v", cq.Name, err)
		}
		if err := qManager.AddClusterQueue(ctx, cq); err != nil {
			t.Fatalf("queue.AddClusterQueue(%s): %v", cq.Name, err)
		}
	}
	if !cqCache.AddOrUpdateWorkload(wlA) {
		t.Fatalf("AddOrUpdateWorkload(wl-a) returned false")
	}

	cohortScope := walltime.NewInFlightScopeKey(kueuealpha.PolicyTargetKindCohort, "", "shared")
	acc := walltime.NewInFlightAccounting()
	acc.AddWorkload(wlA, []walltime.InFlightScopeKey{cohortScope})
	pol := makeInFlightPolicy("shared-cap", cohortScope, kueuealpha.EnforcementModeEnforce, 360000, nil)
	baseEval := walltime.NewInFlightEvaluator(acc, func(_ *kueue.Workload, cqName kueue.ClusterQueueReference) []walltime.ScopedInFlightPolicy {
		if cqName == "cq1" || cqName == "cq2" {
			return []walltime.ScopedInFlightPolicy{pol}
		}
		return nil
	})
	recEval := &recordingInFlightEvaluator{delegate: baseEval}

	sched := New(qManager, cqCache, cl, recorder, WithClock(fakeClock), WithInFlightEvaluator(recEval))
	var (
		admitWG      sync.WaitGroup
		mu           sync.Mutex
		admittedObjs = make(map[string]*kueue.Workload)
	)
	sched.applyAdmission = func(ctx context.Context, w *kueue.Workload) error {
		mu.Lock()
		admittedObjs[workload.Key(w)] = w.DeepCopy()
		mu.Unlock()
		return workload.ApplyAdmissionStatus(ctx, cl, w, false)
	}
	sched.setAdmissionRoutineWrapper(routine.NewWrapper(
		func() { admitWG.Add(1) },
		func() { admitWG.Done() },
	))

	go cqCache.CleanUpOnContext(ctx)
	go qManager.CleanUpOnContext(ctx)

	cycleDone := make(chan struct{})
	go func() {
		defer close(cycleDone)
		sched.schedule(ctx)
		admitWG.Wait()
	}()

	// Wait until wl-b enters the WaitForPodsReady block (QuotaReserved=False, Reason="Waiting").
	waitForCondition(t, 2*time.Second, "wl-b waiting for PodsReady", func() bool {
		var cur kueue.Workload
		if err := cl.Get(ctx, types.NamespacedName{Namespace: "ns1", Name: "wl-b"}, &cur); err != nil {
			return false
		}
		cond := apimeta.FindStatusCondition(cur.Status.Conditions, kueue.WorkloadQuotaReserved)
		return cond != nil && cond.Status == metav1.ConditionFalse && cond.Reason == "Waiting"
	})

	// Advance fake clock by 4m50s while blocked in WaitForPodsReady, then mark wl-a PodsReady=True.
	fakeClock.Step(waitDelta)
	wlAReady := wlA.DeepCopy()
	apimeta.SetStatusCondition(&wlAReady.Status.Conditions, metav1.Condition{
		Type:   kueue.WorkloadPodsReady,
		Status: metav1.ConditionTrue,
		Reason: kueue.WorkloadPodsReady,
	})
	if err := cqCache.UpdateWorkload(wlA, wlAReady); err != nil {
		t.Fatalf("UpdateWorkload(wlA, wlAReady): %v", err)
	}

	select {
	case <-cycleDone:
	case <-time.After(2 * time.Second):
		cancel()
		<-cycleDone
		t.Fatalf("timed out waiting for schedule cycle to complete after PodsReady unblock")
	}

	mu.Lock()
	gotB := admittedObjs["ns1/wl-b"]
	gotC := admittedObjs["ns2/wl-c"]
	mu.Unlock()
	if gotB == nil {
		t.Fatalf("expected wl-b to be admitted after PodsReady unblock")
	}
	if gotC != nil {
		t.Fatalf("expected wl-c to be held by Cohort inFlightLimit after wl-b admission")
	}

	// Verify Admitted.LastTransitionTime was NOT backdated to stale cycle startTime t0.
	admittedCond := apimeta.FindStatusCondition(gotB.Status.Conditions, kueue.WorkloadAdmitted)
	if admittedCond == nil || admittedCond.Status != metav1.ConditionTrue {
		t.Fatalf("wl-b Admitted condition = %+v, want True", admittedCond)
	}
	if admittedCond.LastTransitionTime.Time.Equal(t0) {
		t.Errorf("wl-b Admitted.LastTransitionTime = %v, must not be backdated to pre-WaitForPodsReady startTime %v", admittedCond.LastTransitionTime.Time, t0)
	}

	// Verify RecordAdmitted for wl-b and subsequent Evaluate for wl-c used post-wait time (t0 + 4m50s).
	recEval.mu.Lock()
	defer recEval.mu.Unlock()
	var (
		gotAdmitB time.Time
		gotEvalC  time.Time
	)
	for _, c := range recEval.admits {
		if c.wlKey == "ns1/wl-b" {
			gotAdmitB = c.now
		}
	}
	for _, c := range recEval.evals {
		if c.wlKey == "ns2/wl-c" {
			gotEvalC = c.now
		}
	}
	if !gotAdmitB.Equal(wantAdmitTime) {
		t.Errorf("RecordAdmitted(wl-b) now = %v, want post-WaitForPodsReady %v", gotAdmitB, wantAdmitTime)
	}
	if !gotEvalC.Equal(wantAdmitTime) {
		t.Errorf("Evaluate(wl-c) now = %v, want post-WaitForPodsReady %v", gotEvalC, wantAdmitTime)
	}
}
