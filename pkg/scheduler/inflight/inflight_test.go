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

package inflight

import (
	"math/big"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus/testutil"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/sets"
	clocktesting "k8s.io/utils/clock/testing"
	"k8s.io/utils/ptr"

	kueuealpha "sigs.k8s.io/kueue/apis/kueue/v1alpha1"
	kueue "sigs.k8s.io/kueue/apis/kueue/v1beta1"
	"sigs.k8s.io/kueue/pkg/cache"
	kueueconstants "sigs.k8s.io/kueue/pkg/constants"
	"sigs.k8s.io/kueue/pkg/hierarchy"
	"sigs.k8s.io/kueue/pkg/metrics"
	utiltesting "sigs.k8s.io/kueue/pkg/util/testing"
	"sigs.k8s.io/kueue/pkg/workload"
)

const gpuRes corev1.ResourceName = "nvidia.com/gpu"

func TestResourceAccumulatorMinHeapEquivalence(t *testing.T) {
	base := time.Date(2026, 12, 30, 12, 0, 0, 0, time.UTC)
	acc := NewResourceAccumulator()

	assertExactEquivalence := func(t *testing.T, label string, now time.Time) {
		t.Helper()
		// Compute direct sum BEFORE PurgeExpired so expired entries are still checked against max(0, ...).
		want := acc.DirectCommittedScaledNanos(now)
		got := acc.CommittedScaledNanos(now)
		if got.Cmp(want) != 0 {
			t.Fatalf("%s at %v: cached CommittedScaledNanos = %s, want direct max(0,...) sum %s", label, now.Sub(base), got, want)
		}
		if got.Sign() < 0 {
			t.Fatalf("%s at %v: negative committed total %s", label, now.Sub(base), got)
		}
	}

	// 1. Reserve w1 (QuotaReserved-only, non-burning: 4 GPUs x 2h).
	acc.UpsertReserved("ns/w1", 4, 2*time.Hour)
	assertExactEquivalence(t, "after reserve w1", base)

	// 2. Transition w1 to Admitted (burning until base+2h), add w2 (8 GPUs until base+30m), w3 (2 GPUs until base+1h).
	acc.UpsertBurning("ns/w1", 4, base.Add(2*time.Hour))
	acc.UpsertBurning("ns/w2", 8, base.Add(30*time.Minute))
	acc.UpsertBurning("ns/w3", 2, base.Add(1*time.Hour))
	acc.UpsertReserved("ns/w4-pending-ac", 5, 1*time.Hour)
	assertExactEquivalence(t, "all active + reserved at t=0", base)

	// 3. Advance to t=20m (none expired yet).
	assertExactEquivalence(t, "t=20m", base.Add(20*time.Minute))

	// 4. Advance to exact expiry boundary t=30m (w2 expiresAt == now).
	assertExactEquivalence(t, "t=30m exact boundary", base.Add(30*time.Minute))

	// 5. Advance to t=45m (w2 expired-before-eviction; must contribute 0, never negative).
	assertExactEquivalence(t, "t=45m after w2 expired", base.Add(45*time.Minute))

	// 6. Evict w3 before its expiry and advance to t=75m.
	acc.Remove("ns/w3")
	assertExactEquivalence(t, "t=75m after w3 evicted", base.Add(75*time.Minute))

	// 7. Advance past all burning expiries (t=3h); only QuotaReserved-only w4 remains.
	assertExactEquivalence(t, "t=3h only reserved remains", base.Add(3*time.Hour))
	wantReserved := CostToScaledNanos(5, 1*time.Hour)
	if got := acc.CommittedScaledNanos(base.Add(3 * time.Hour)); got.Cmp(wantReserved) != 0 {
		t.Fatalf("at t=3h got %s, want reserved-only %s", got, wantReserved)
	}

	// 8. Remove w4 -> committed returns to exactly 0.
	acc.Remove("ns/w4-pending-ac")
	if got := acc.CommittedScaledNanos(base.Add(3 * time.Hour)); got.Sign() != 0 {
		t.Fatalf("after removing all workloads got %s, want 0", got)
	}
}

func TestPiecewiseClearanceDelta(t *testing.T) {
	base := time.Date(2026, 12, 30, 12, 0, 0, 0, time.UTC)

	t.Run("staggered expiries W1(100 GPUs x 0.5h) + W2(10 GPUs x 5h) with excess 70 GPUh", func(t *testing.T) {
		acc := NewResourceAccumulator()
		acc.UpsertBurning("ns/w1", 100, base.Add(30*time.Minute))
		acc.UpsertBurning("ns/w2", 10, base.Add(5*time.Hour))

		// Committed(0) = 100*0.5h + 10*5h = 100 GPUh.
		// To burn 70 GPUh:
		// - In [0, 0.5h], R = 110 GPUs burns 55 GPUh (remaining excess = 15 GPUh).
		// - After 0.5h, W1 expires so R = 10 GPUs; 15 / 10 = 1.5h.
		// - Exact clearance time = 0.5h + 1.5h = 2.0h (not linear 70/110 = 0.636h).
		excess := LimitToScaledNanos(gpuRes, 70*3600)
		delta, ok := acc.PiecewiseClearanceDelta(excess, base)
		if !ok {
			t.Fatal("PiecewiseClearanceDelta returned schedulable=false, want true")
		}
		if delta != 2*time.Hour {
			t.Fatalf("delta = %v, want 2h0m0s", delta)
		}

		// Verify exact mathematical property:
		// Committed(base) - Committed(base + delta) >= excess, while at base + delta - 1s it is < excess.
		startCommitted := acc.CommittedScaledNanos(base)
		// Rebuild fresh accumulator because PurgeExpired mutates heap when advancing time.
		accCheck := NewResourceAccumulator()
		accCheck.UpsertBurning("ns/w1", 100, base.Add(30*time.Minute))
		accCheck.UpsertBurning("ns/w2", 10, base.Add(5*time.Hour))

		beforeClear := new(big.Int).Sub(startCommitted, accCheck.DirectCommittedScaledNanos(base.Add(delta-time.Second)))
		if beforeClear.Cmp(excess) >= 0 {
			t.Fatalf("burned at delta-1s = %s >= excess %s; delta was not tight", beforeClear, excess)
		}
		atClear := new(big.Int).Sub(startCommitted, accCheck.DirectCommittedScaledNanos(base.Add(delta)))
		if atClear.Cmp(excess) < 0 {
			t.Fatalf("burned at delta = %s < excess %s; delta woke prematurely", atClear, excess)
		}
	})

	t.Run("non-burning QuotaReserved-only commitments withhold timer", func(t *testing.T) {
		acc := NewResourceAccumulator()
		acc.UpsertReserved("ns/reserved-only", 16, 4*time.Hour)

		excess := LimitToScaledNanos(gpuRes, 3600)
		delta, ok := acc.PiecewiseClearanceDelta(excess, base)
		if ok || delta != 0 {
			t.Fatalf("got (%v, %v), want (0, false) when only non-burning workloads exist", delta, ok)
		}
	})

	t.Run("mixed Admitted and QuotaReserved-only withholds timer if Admitted cannot clear excess", func(t *testing.T) {
		acc := NewResourceAccumulator()
		acc.UpsertBurning("ns/admitted", 4, base.Add(1*time.Hour)) // can burn at most 4 GPUh
		acc.UpsertReserved("ns/reserved", 10, 4*time.Hour)         // 40 GPUh non-burning

		// Excess = 3 GPUh -> Admitted can clear it in 45m.
		delta, ok := acc.PiecewiseClearanceDelta(LimitToScaledNanos(gpuRes, 3*3600), base)
		if !ok || delta != 45*time.Minute {
			t.Fatalf("clearable excess: got (%v, %v), want (45m, true)", delta, ok)
		}

		// Excess = 5 GPUh -> exceeds total burnable 4 GPUh -> withhold timer.
		delta, ok = acc.PiecewiseClearanceDelta(LimitToScaledNanos(gpuRes, 5*3600), base)
		if ok || delta != 0 {
			t.Fatalf("unclearable excess: got (%v, %v), want (0, false)", delta, ok)
		}
	})

	t.Run("tied expiration timestamps drop combined burn rate accurately", func(t *testing.T) {
		acc := NewResourceAccumulator()
		acc.UpsertBurning("ns/a", 20, base.Add(1*time.Hour))
		acc.UpsertBurning("ns/b", 30, base.Add(1*time.Hour))
		acc.UpsertBurning("ns/c", 10, base.Add(3*time.Hour))

		// In [0, 1h], R=60 burns 60 GPUh; remaining excess 10 GPUh burns at R=10 -> 1h -> total 2h.
		delta, ok := acc.PiecewiseClearanceDelta(LimitToScaledNanos(gpuRes, 70*3600), base)
		if !ok || delta != 2*time.Hour {
			t.Fatalf("tied expiries: got (%v, %v), want (2h, true)", delta, ok)
		}
	})

	t.Run("fractional CPU milli-units arithmetic is exact without overflow", func(t *testing.T) {
		acc := NewResourceAccumulator()
		// 500m CPU (= 500 milli-units) burning for 2h = 1 core-hour = 3600 core-seconds.
		acc.UpsertBurning("ns/cpu-job", 500, base.Add(2*time.Hour))

		gotSec := acc.CommittedSeconds(corev1.ResourceCPU, base)
		if gotSec != 3600 {
			t.Fatalf("CPU CommittedSeconds = %v, want 3600", gotSec)
		}
		// Excess = 1800 core-seconds -> clears in 1h at 0.5 cores/s.
		delta, ok := acc.PiecewiseClearanceDelta(LimitToScaledNanos(corev1.ResourceCPU, 1800), base)
		if !ok || delta != 1*time.Hour {
			t.Fatalf("CPU delta = (%v, %v), want (1h, true)", delta, ok)
		}
	})
}

func makeSnapshotForTest(
	policies []kueuealpha.WalltimePolicy,
	cqs map[string]*cache.ClusterQueueSnapshot,
	cohorts map[string]*cache.CohortSnapshot,
	wpcLabels map[string]map[string]string,
) *cache.Snapshot {
	snap := &cache.Snapshot{
		Manager:                     hierarchy.NewManager(func(name string) *cache.CohortSnapshot { return &cache.CohortSnapshot{Name: name, Cohort: hierarchy.NewCohort[*cache.ClusterQueueSnapshot, *cache.CohortSnapshot]()} }),
		WalltimePolicies:            policies,
		WorkloadPriorityClassLabels: wpcLabels,
	}
	for name, co := range cohorts {
		snap.AddCohort(name)
		snap.Cohorts[name].Labels = co.Labels
	}
	for _, cq := range cqs {
		if cq.Workloads == nil {
			cq.Workloads = make(map[string]*workload.Info)
		}
		snap.AddClusterQueue(cq)
	}
	return snap
}

func makeInFlightWorkload(name, ns, lq, cq string, gpus int64, maxExecSec int32, accumSec *int32, admittedAt *time.Time, wpc string) *workload.Info {
	gpuStr := int64ToQuantityStr(gpus)
	adm := utiltesting.MakeAdmission(cq).PodSets(kueue.PodSetAssignment{
		Name: "main",
		Flavors: map[corev1.ResourceName]kueue.ResourceFlavorReference{
			gpuRes: "default",
		},
		ResourceUsage: corev1.ResourceList{
			gpuRes: resource.MustParse(gpuStr),
		},
		Count: ptr.To[int32](1),
	}).Obj()
	w := utiltesting.MakeWorkload(name, ns).
		Queue(lq).
		Request(gpuRes, gpuStr).
		ReserveQuota(adm).
		Obj()
	if maxExecSec > 0 {
		w.Spec.MaximumExecutionTimeSeconds = ptr.To(maxExecSec)
	}
	w.Status.AccumulatedPastExexcutionTimeSeconds = accumSec
	if wpc != "" {
		w.Spec.PriorityClassName = wpc
		w.Spec.PriorityClassSource = kueueconstants.WorkloadPriorityClassSource
	}
	if admittedAt != nil {
		w.Status.Conditions = append(w.Status.Conditions, metav1.Condition{
			Type:               kueue.WorkloadAdmitted,
			Status:             metav1.ConditionTrue,
			LastTransitionTime: metav1.NewTime(*admittedAt),
			Reason:             "Admitted",
		})
	}
	return workload.NewInfo(w)
}

func int64ToQuantityStr(v int64) string {
	return big.NewInt(v).String()
}

func TestCycleEvaluatorScopesGuardsAndModes(t *testing.T) {
	now := time.Date(2026, 12, 30, 12, 0, 0, 0, time.UTC)

	t.Run("unsatisfiable candidate alone exceeds limit withholds timer even when Committed == 0", func(t *testing.T) {
		policy := kueuealpha.WalltimePolicy{
			ObjectMeta: metav1.ObjectMeta{Name: "cq-cap"},
			Spec: kueuealpha.WalltimePolicySpec{
				EnforcementMode: ptr.To(kueuealpha.EnforcementModeEnforce),
				TargetRef:       &kueuealpha.PolicyTargetReference{Kind: kueuealpha.PolicyTargetKindClusterQueue, Name: "cq-1"},
				Duration:        &kueuealpha.DurationLimits{DefaultSeconds: ptr.To[int32](3600)},
				InFlightLimit:   []kueuealpha.ResourceTimeLimit{{Name: gpuRes, LimitSeconds: 10 * 3600}}, // 10 GPUh
			},
		}
		snap := makeSnapshotForTest([]kueuealpha.WalltimePolicy{policy}, map[string]*cache.ClusterQueueSnapshot{
			"cq-1": {Name: "cq-1"},
		}, nil, nil)

		ev := NewCycleEvaluator(snap, now)
		cand := utiltesting.MakeWorkload("huge", "ns").Queue("lq").MaximumExecutionTimeSeconds(4 * 3600).Request(gpuRes, "4").Obj() // 16 GPUh > 10 GPUh
		wi := workload.NewInfo(cand)
		dec := ev.EvaluateCandidate(wi, SumPodSetRequests(wi.TotalRequests), "cq-1", now)

		if !dec.Blocked || !dec.Unsatisfiable || dec.Schedulable || dec.ClearDelta != 0 {
			t.Fatalf("unexpected decision for unsatisfiable candidate: %+v", dec)
		}
		if !strings.Contains(dec.Message, "alone exceeds") {
			t.Errorf("message = %q, want 'alone exceeds'", dec.Message)
		}
	})

	t.Run("preempted re-admission uses remaining execution time without double counting", func(t *testing.T) {
		policy := kueuealpha.WalltimePolicy{
			ObjectMeta: metav1.ObjectMeta{Name: "cq-cap"},
			Spec: kueuealpha.WalltimePolicySpec{
				EnforcementMode: ptr.To(kueuealpha.EnforcementModeEnforce),
				TargetRef:       &kueuealpha.PolicyTargetReference{Kind: kueuealpha.PolicyTargetKindClusterQueue, Name: "cq-1"},
				Duration:        &kueuealpha.DurationLimits{DefaultSeconds: ptr.To[int32](3600)},
				InFlightLimit:   []kueuealpha.ResourceTimeLimit{{Name: gpuRes, LimitSeconds: 10 * 3600}}, // 10 GPUh
			},
		}
		admittedAt := now.Add(-1 * time.Hour)
		existing := makeInFlightWorkload("running", "ns", "lq", "cq-1", 4, 3*3600, nil, &admittedAt, "") // 4 * 2h = 8 GPUh
		snap := makeSnapshotForTest([]kueuealpha.WalltimePolicy{policy}, map[string]*cache.ClusterQueueSnapshot{
			"cq-1": {Name: "cq-1", Workloads: map[string]*workload.Info{workload.Key(existing.Obj): existing}},
		}, nil, nil)

		ev := NewCycleEvaluator(snap, now)
		// Preempted workload: maxExec=4h, already ran 3.5h -> remaining=0.5h x 4 GPUs = 2 GPUh -> 8 + 2 = 10 <= 10!
		cand := utiltesting.MakeWorkload("preempted", "ns").Queue("lq").MaximumExecutionTimeSeconds(4 * 3600).Request(gpuRes, "4").Obj()
		cand.Status.AccumulatedPastExexcutionTimeSeconds = ptr.To[int32](3*3600 + 1800)
		wi := workload.NewInfo(cand)

		dec := ev.EvaluateCandidate(wi, SumPodSetRequests(wi.TotalRequests), "cq-1", now)
		if dec.Blocked {
			t.Fatalf("expected preempted workload with 2 GPUh remaining to fit (8+2<=10), got blocked: %s", dec.Message)
		}

		// With 1 second less accumulated time, cost = 2h + 4 GPU-s -> 8 + cost > 10 -> blocked!
		cand.Status.AccumulatedPastExexcutionTimeSeconds = ptr.To[int32](3*3600 + 1799)
		dec2 := ev.EvaluateCandidate(wi, SumPodSetRequests(wi.TotalRequests), "cq-1", now)
		if !dec2.Blocked || !dec2.Schedulable || dec2.ClearDelta != time.Second {
			t.Fatalf("expected 1s excess to block and clear in 1s, got %+v", dec2)
		}
	})

	t.Run("targetSelector isolates per-LocalQueue budgets and RecordAssumed prevents same-cycle double spend", func(t *testing.T) {
		policy := kueuealpha.WalltimePolicy{
			ObjectMeta: metav1.ObjectMeta{Name: "standard-lqs"},
			Spec: kueuealpha.WalltimePolicySpec{
				EnforcementMode: ptr.To(kueuealpha.EnforcementModeEnforce),
				TargetSelector: &kueuealpha.PolicyTargetSelector{
					Kind:          kueuealpha.PolicyTargetKindLocalQueue,
					LabelSelector: metav1.LabelSelector{MatchLabels: map[string]string{"tier": "standard"}},
				},
				Duration:      &kueuealpha.DurationLimits{DefaultSeconds: ptr.To[int32](3600)},
				InFlightLimit: []kueuealpha.ResourceTimeLimit{{Name: gpuRes, LimitSeconds: 8 * 3600}}, // 8 GPUh per LQ
			},
		}
		admittedAt := now
		runningA := makeInFlightWorkload("run-a", "ns", "lq-a", "cq-1", 4, 2*3600, nil, &admittedAt, "") // 8 GPUh in lq-a
		snap := makeSnapshotForTest([]kueuealpha.WalltimePolicy{policy}, map[string]*cache.ClusterQueueSnapshot{
			"cq-1": {
				Name: "cq-1",
				LocalQueueLabels: map[string]map[string]string{
					"ns/lq-a": {"tier": "standard"},
					"ns/lq-b": {"tier": "standard"},
				},
				Workloads: map[string]*workload.Info{workload.Key(runningA.Obj): runningA},
			},
		}, nil, nil)

		ev := NewCycleEvaluator(snap, now)

		// Candidate in lq-a is blocked (8 + 4 > 8).
		candA := utiltesting.MakeWorkload("cand-a", "ns").Queue("lq-a").MaximumExecutionTimeSeconds(3600).Request(gpuRes, "4").Obj()
		wiA := workload.NewInfo(candA)
		decA := ev.EvaluateCandidate(wiA, SumPodSetRequests(wiA.TotalRequests), "cq-1", now)
		if !decA.Blocked || !decA.Schedulable || decA.ClearDelta != time.Hour {
			t.Fatalf("lq-a candidate: got %+v, want blocked with 1h delta", decA)
		}

		// Candidate in sibling lq-b fits its own independent 8 GPUh budget (0 + 6 <= 8).
		candB1 := utiltesting.MakeWorkload("cand-b1", "ns").Queue("lq-b").MaximumExecutionTimeSeconds(3600).Request(gpuRes, "6").Obj()
		wiB1 := workload.NewInfo(candB1)
		decB1 := ev.EvaluateCandidate(wiB1, SumPodSetRequests(wiB1.TotalRequests), "cq-1", now)
		if decB1.Blocked {
			t.Fatalf("lq-b first candidate unexpectedly blocked: %s", decB1.Message)
		}

		// Assume candB1 mid-cycle (QuotaReserved-only); second candidate in lq-b (4 GPUh) must now see 6+4 > 8!
		ev.RecordAssumed(candB1, SumPodSetRequests(wiB1.TotalRequests), "cq-1", now)
		candB2 := utiltesting.MakeWorkload("cand-b2", "ns").Queue("lq-b").MaximumExecutionTimeSeconds(3600).Request(gpuRes, "4").Obj()
		wiB2 := workload.NewInfo(candB2)
		decB2 := ev.EvaluateCandidate(wiB2, SumPodSetRequests(wiB2.TotalRequests), "cq-1", now)
		if !decB2.Blocked || decB2.Schedulable {
			t.Fatalf("lq-b second candidate after QuotaReserved-only assume: got %+v, want blocked with schedulable=false", decB2)
		}
	})

	t.Run("Cohort and WorkloadPriorityClass scopes aggregate across ClusterQueues and support Audit mode", func(t *testing.T) {
		cohortPolicy := kueuealpha.WalltimePolicy{
			ObjectMeta: metav1.ObjectMeta{Name: "cohort-audit"},
			Spec: kueuealpha.WalltimePolicySpec{
				EnforcementMode: ptr.To(kueuealpha.EnforcementModeAudit),
				TargetRef:       &kueuealpha.PolicyTargetReference{Kind: kueuealpha.PolicyTargetKindCohort, Name: "shared"},
				Duration:        &kueuealpha.DurationLimits{DefaultSeconds: ptr.To[int32](3600)},
				InFlightLimit:   []kueuealpha.ResourceTimeLimit{{Name: gpuRes, LimitSeconds: 4 * 3600}},
			},
		}
		wpcPolicy := kueuealpha.WalltimePolicy{
			ObjectMeta: metav1.ObjectMeta{Name: "wpc-enforce"},
			Spec: kueuealpha.WalltimePolicySpec{
				EnforcementMode: ptr.To(kueuealpha.EnforcementModeEnforce),
				TargetSelector: &kueuealpha.PolicyTargetSelector{
					Kind:          kueuealpha.PolicyTargetKindWorkloadPriorityClass,
					LabelSelector: metav1.LabelSelector{MatchLabels: map[string]string{"qos": "batch"}},
				},
				Duration:      &kueuealpha.DurationLimits{DefaultSeconds: ptr.To[int32](3600)},
				InFlightLimit: []kueuealpha.ResourceTimeLimit{{Name: gpuRes, LimitSeconds: 6 * 3600}},
			},
		}
		admittedAt := now
		runningCQ1 := makeInFlightWorkload("run-1", "ns", "lq-1", "cq-1", 4, 1*3600, nil, &admittedAt, "batch-qos") // 4 GPUh
		snap := makeSnapshotForTest(
			[]kueuealpha.WalltimePolicy{cohortPolicy, wpcPolicy},
			map[string]*cache.ClusterQueueSnapshot{
				"cq-1": {Name: "cq-1", Workloads: map[string]*workload.Info{workload.Key(runningCQ1.Obj): runningCQ1}},
				"cq-2": {Name: "cq-2"},
			},
			map[string]*cache.CohortSnapshot{"shared": {Name: "shared"}},
			map[string]map[string]string{"batch-qos": {"qos": "batch"}},
		)
		snap.UpdateClusterQueueEdge("cq-1", "shared")
		snap.UpdateClusterQueueEdge("cq-2", "shared")

		ev := NewCycleEvaluator(snap, now)

		// Candidate on cq-2 with batch-qos requesting 2 GPUs x 1h = 2 GPUh:
		// - Cohort audit (4+2=6 > 4): produces AuditHold, does NOT block.
		// - WPC enforce (4+2=6 <= 6): fits!
		cand := utiltesting.MakeWorkload("cand", "ns").Queue("lq-2").MaximumExecutionTimeSeconds(3600).Request(gpuRes, "2").Obj()
		cand.Spec.PriorityClassName = "batch-qos"
		cand.Spec.PriorityClassSource = kueueconstants.WorkloadPriorityClassSource
		wi := workload.NewInfo(cand)
		dec := ev.EvaluateCandidate(wi, SumPodSetRequests(wi.TotalRequests), "cq-2", now)
		if dec.Blocked {
			t.Fatalf("expected Audit cohort overage not to block, got blocked: %s", dec.Message)
		}
		if len(dec.AuditHolds) != 1 || dec.AuditHolds[0].PolicyName != "cohort-audit" {
			t.Fatalf("AuditHolds = %+v, want 1 hold from cohort-audit", dec.AuditHolds)
		}

		// Candidate requesting 3 GPUs x 1h = 3 GPUh exceeds WPC enforce limit (4+3=7 > 6) -> blocked!
		candBig := utiltesting.MakeWorkload("cand-big", "ns").Queue("lq-2").MaximumExecutionTimeSeconds(3600).Request(gpuRes, "3").Obj()
		candBig.Spec.PriorityClassName = "batch-qos"
		candBig.Spec.PriorityClassSource = kueueconstants.WorkloadPriorityClassSource
		wiBig := workload.NewInfo(candBig)
		decBig := ev.EvaluateCandidate(wiBig, SumPodSetRequests(wiBig.TotalRequests), "cq-2", now)
		if !decBig.Blocked || !decBig.Schedulable || decBig.ClearDelta != 15*time.Minute {
			t.Fatalf("WPC enforce: got %+v, want blocked with 15m delta (1 GPUh / 4 GPUs)", decBig)
		}
	})

	t.Run("legacy unbounded in-flight workload uses duration.maxSeconds or blocks when unset", func(t *testing.T) {
		admittedAt := now.Add(-1 * time.Hour)
		legacy := makeInFlightWorkload("legacy-wl", "ns", "lq", "cq-1", 4, 0, nil, &admittedAt, "")

		// Case A: duration.maxSeconds unset -> blocks new admissions without timer.
		policyNoMax := kueuealpha.WalltimePolicy{
			ObjectMeta: metav1.ObjectMeta{Name: "cq-no-max"},
			Spec: kueuealpha.WalltimePolicySpec{
				EnforcementMode: ptr.To(kueuealpha.EnforcementModeEnforce),
				TargetRef:       &kueuealpha.PolicyTargetReference{Kind: kueuealpha.PolicyTargetKindClusterQueue, Name: "cq-1"},
				Duration:        &kueuealpha.DurationLimits{DefaultSeconds: ptr.To[int32](3600)},
				InFlightLimit:   []kueuealpha.ResourceTimeLimit{{Name: gpuRes, LimitSeconds: 20 * 3600}},
			},
		}
		snapNoMax := makeSnapshotForTest([]kueuealpha.WalltimePolicy{policyNoMax}, map[string]*cache.ClusterQueueSnapshot{
			"cq-1": {Name: "cq-1", Workloads: map[string]*workload.Info{workload.Key(legacy.Obj): legacy}},
		}, nil, nil)
		evNoMax := NewCycleEvaluator(snapNoMax, now)
		cand := utiltesting.MakeWorkload("cand", "ns").Queue("lq").MaximumExecutionTimeSeconds(3600).Request(gpuRes, "1").Obj()
		wi := workload.NewInfo(cand)
		dec := evNoMax.EvaluateCandidate(wi, SumPodSetRequests(wi.TotalRequests), "cq-1", now)
		if !dec.Blocked || !dec.Unsatisfiable || dec.Schedulable {
			t.Fatalf("legacy without maxSeconds: got %+v, want blocked & unschedulable", dec)
		}

		// Case B: duration.maxSeconds=2h -> elapsed 1h leaves 1h remaining (4 GPUh) -> 4+1 <= 20 fits!
		policyWithMax := policyNoMax
		policyWithMax.Spec.Duration = &kueuealpha.DurationLimits{
			DefaultSeconds: ptr.To[int32](3600),
			MaxSeconds:     ptr.To[int32](2 * 3600),
		}
		snapWithMax := makeSnapshotForTest([]kueuealpha.WalltimePolicy{policyWithMax}, map[string]*cache.ClusterQueueSnapshot{
			"cq-1": {Name: "cq-1", Workloads: map[string]*workload.Info{workload.Key(legacy.Obj): legacy}},
		}, nil, nil)
		evWithMax := NewCycleEvaluator(snapWithMax, now)
		dec2 := evWithMax.EvaluateCandidate(wi, SumPodSetRequests(wi.TotalRequests), "cq-1", now)
		if dec2.Blocked {
			t.Fatalf("legacy with maxSeconds=2h unexpectedly blocked: %s", dec2.Message)
		}
	})

	t.Run("PublishMetrics reports live committed seconds and cleans up removed scopes", func(t *testing.T) {
		metrics.WalltimeInFlightCommittedResourceSeconds.Reset()
		t.Cleanup(metrics.WalltimeInFlightCommittedResourceSeconds.Reset)

		tracker := NewMetricsTracker()
		admittedAt := now
		running := makeInFlightWorkload("run-1", "ns", "lq", "cq-1", 4, 2*3600, nil, &admittedAt, "")
		policy := kueuealpha.WalltimePolicy{
			ObjectMeta: metav1.ObjectMeta{Name: "cq-cap"},
			Spec: kueuealpha.WalltimePolicySpec{
				EnforcementMode: ptr.To(kueuealpha.EnforcementModeEnforce),
				TargetRef:       &kueuealpha.PolicyTargetReference{Kind: kueuealpha.PolicyTargetKindClusterQueue, Name: "cq-1"},
				Duration:        &kueuealpha.DurationLimits{DefaultSeconds: ptr.To[int32](3600)},
				InFlightLimit:   []kueuealpha.ResourceTimeLimit{{Name: gpuRes, LimitSeconds: 20 * 3600}},
			},
		}
		snap := makeSnapshotForTest([]kueuealpha.WalltimePolicy{policy}, map[string]*cache.ClusterQueueSnapshot{
			"cq-1": {Name: "cq-1", Workloads: map[string]*workload.Info{workload.Key(running.Obj): running}},
		}, nil, nil)

		ev := NewCycleEvaluator(snap, now)
		ev.PublishMetrics(now, tracker)
		if got := testutil.ToFloat64(metrics.WalltimeInFlightCommittedResourceSeconds.WithLabelValues("ClusterQueue", "cq-1", string(gpuRes))); got != 28800 {
			t.Fatalf("gauge = %v, want 28800", got)
		}

		// When policy is removed (nil evaluator), PublishMetrics clears the stale gauge series.
		var nilEv *CycleEvaluator
		nilEv.PublishMetrics(now, tracker)
		if got := testutil.CollectAndCount(metrics.WalltimeInFlightCommittedResourceSeconds); got != 0 {
			t.Fatalf("stale gauge count = %d, want 0 after clearing", got)
		}
	})
}

func TestBurnDownManagerClampingCoalescingAndCancellation(t *testing.T) {
	base := time.Date(2026, 12, 30, 12, 0, 0, 0, time.UTC)
	fakeClock := clocktesting.NewFakeClock(base)

	var (
		mu     sync.Mutex
		fired  []ScopeKey
		fireCQ []sets.Set[string]
		firedC = make(chan struct{}, 8)
	)
	mgr := NewBurnDownManager(fakeClock, 30*time.Second, func(scope ScopeKey, cqs sets.Set[string]) {
		mu.Lock()
		fired = append(fired, scope)
		fireCQ = append(fireCQ, cqs)
		mu.Unlock()
		firedC <- struct{}{}
	})
	defer mgr.Stop()

	scopeA := ScopeKey{Kind: kueuealpha.PolicyTargetKindLocalQueue, Name: "ns/lq-a"}
	scopeB := ScopeKey{Kind: kueuealpha.PolicyTargetKindCohort, Name: "cohort-b"}

	// 1. Small delta (5s) clamps to minRequeueInterval (30s).
	if got := mgr.Schedule(scopeA, "cq-1", 5*time.Second); got != 30*time.Second {
		t.Fatalf("clamped delay = %v, want 30s", got)
	}
	// Scheduling a later delta (90s) on the same scope merges cq-2 without pushing back the 30s deadline.
	if got := mgr.Schedule(scopeA, "cq-2", 90*time.Second); got != 30*time.Second {
		t.Fatalf("coalesced later delay = %v, want 30s", got)
	}

	// 2. Schedule scopeB at 120s, then pull earlier to 45s.
	if got := mgr.Schedule(scopeB, "cq-3", 120*time.Second); got != 120*time.Second {
		t.Fatalf("initial scopeB delay = %v, want 120s", got)
	}
	if got := mgr.Schedule(scopeB, "cq-4", 45*time.Second); got != 45*time.Second {
		t.Fatalf("earlier scopeB delay = %v, want 45s", got)
	}

	// Advance 29s: nothing should fire yet.
	fakeClock.Step(29 * time.Second)
	select {
	case <-firedC:
		t.Fatal("timer fired before 30s minRequeueInterval")
	default:
	}

	// Advance 1s (total 30s): scopeA fires with both cq-1 and cq-2.
	fakeClock.Step(1 * time.Second)
	select {
	case <-firedC:
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for scopeA burn-down timer")
	}

	mu.Lock()
	if len(fired) != 1 || fired[0] != scopeA || !fireCQ[0].Equal(sets.New("cq-1", "cq-2")) {
		t.Fatalf("unexpected scopeA fire payload: scopes=%v cqs=%v", fired, fireCQ)
	}
	mu.Unlock()

	// 3. Cancel scopeB early before 45s -> must NOT fire when clock advances past 45s.
	if !mgr.CancelScope(scopeB) {
		t.Fatal("CancelScope(scopeB) = false, want true")
	}
	fakeClock.Step(30 * time.Second)
	select {
	case <-firedC:
		t.Fatal("cancelled scopeB timer unexpectedly fired")
	default:
	}
	if got := mgr.PendingCount(); got != 0 {
		t.Fatalf("PendingCount = %d, want 0", got)
	}
}
