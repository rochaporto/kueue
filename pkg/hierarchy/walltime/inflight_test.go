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
	"errors"
	"fmt"
	"math"
	"math/big"
	"strings"
	"sync"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"

	kueuealpha "sigs.k8s.io/kueue/apis/kueue/v1alpha1"
	kueuebeta "sigs.k8s.io/kueue/apis/kueue/v1beta1"
	"sigs.k8s.io/kueue/pkg/constants"
)

const testGPUResource = corev1.ResourceName("nvidia.com/gpu")

func makeTestWorkload(
	namespace, name, uid string,
	queueName, priorityClass string,
	resources corev1.ResourceList,
	podCount int32,
	maxExecSec *int32,
	accumPastSec *int32,
	admittedAt *time.Time,
) *kueuebeta.Workload {
	wl := &kueuebeta.Workload{
		ObjectMeta: metav1.ObjectMeta{
			Namespace: namespace,
			Name:      name,
			UID:       types.UID(uid),
		},
		Spec: kueuebeta.WorkloadSpec{
			QueueName:                   queueName,
			PriorityClassName:           priorityClass,
			MaximumExecutionTimeSeconds: maxExecSec,
			PodSets: []kueuebeta.PodSet{
				{
					Name:  "main",
					Count: podCount,
					Template: corev1.PodTemplateSpec{
						Spec: corev1.PodSpec{
							Containers: []corev1.Container{
								{
									Name: "worker",
									Resources: corev1.ResourceRequirements{
										Requests: resources,
									},
								},
							},
						},
					},
				},
			},
		},
		Status: kueuebeta.WorkloadStatus{
			AccumulatedPastExexcutionTimeSeconds: accumPastSec,
		},
	}
	if admittedAt != nil {
		wl.Status.Conditions = []metav1.Condition{
			{
				Type:               kueuebeta.WorkloadAdmitted,
				Status:             metav1.ConditionTrue,
				LastTransitionTime: metav1.NewTime(*admittedAt),
				Reason:             "Admitted",
			},
		}
	}
	return wl
}

// naiveCommittedReference computes sum(requested(w, r) * max(0, remaining(w, now)))
// directly via O(N) scan with exact big.Int math for differential equivalence testing.
func naiveCommittedReference(workloads []*kueuebeta.Workload, res corev1.ResourceName, now time.Time) float64 {
	total := new(big.Int)
	nowNs := timeToNanoBig(now)

	for _, wl := range workloads {
		expiresAt, ok := AdmittedWorkloadExpiresAt(wl)
		if !ok {
			continue
		}
		remNs := new(big.Int).Sub(timeToNanoBig(expiresAt), nowNs)
		if remNs.Sign() <= 0 {
			continue
		}
		resMap := workloadResourcesNano(wl)
		qNano, ok := resMap[res]
		if !ok || qNano.Sign() <= 0 {
			continue
		}
		total.Add(total, new(big.Int).Mul(qNano, remNs))
	}
	return scaledToFloat64(total)
}

func TestInFlightScopeKey(t *testing.T) {
	tests := map[string]struct {
		key           InFlightScopeKey
		wantValid     bool
		wantScopeName string
		wantString    string
	}{
		"localqueue valid": {
			key:           NewInFlightScopeKey(kueuealpha.PolicyTargetKindLocalQueue, "team-ml", "h100"),
			wantValid:     true,
			wantScopeName: "team-ml/h100",
			wantString:    "LocalQueue:team-ml/h100",
		},
		"localqueue missing namespace invalid": {
			key:           NewInFlightScopeKey(kueuealpha.PolicyTargetKindLocalQueue, "", "h100"),
			wantValid:     false,
			wantScopeName: "h100",
			wantString:    "LocalQueue:h100",
		},
		"clusterqueue normalizes namespace": {
			key:           NewInFlightScopeKey(kueuealpha.PolicyTargetKindClusterQueue, "ignored-ns", "shared"),
			wantValid:     true,
			wantScopeName: "shared",
			wantString:    "ClusterQueue:shared",
		},
		"cohort valid": {
			key:           NewInFlightScopeKey(kueuealpha.PolicyTargetKindCohort, "", "shared"),
			wantValid:     true,
			wantScopeName: "shared",
			wantString:    "Cohort:shared",
		},
		"workloadpriorityclass valid": {
			key:           NewInFlightScopeKey(kueuealpha.PolicyTargetKindWorkloadPriorityClass, "", "shared"),
			wantValid:     true,
			wantScopeName: "shared",
			wantString:    "WorkloadPriorityClass:shared",
		},
		"empty name invalid": {
			key:           NewInFlightScopeKey(kueuealpha.PolicyTargetKindClusterQueue, "", ""),
			wantValid:     false,
			wantScopeName: "",
			wantString:    "ClusterQueue:",
		},
		"unknown kind invalid": {
			key:           InFlightScopeKey{Kind: "Unknown", Name: "foo"},
			wantValid:     false,
			wantScopeName: "foo",
			wantString:    "Unknown:foo",
		},
	}

	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			if got := tc.key.Valid(); got != tc.wantValid {
				t.Errorf("Valid() = %v, want %v", got, tc.wantValid)
			}
			if got := tc.key.ScopeName(); got != tc.wantScopeName {
				t.Errorf("ScopeName() = %q, want %q", got, tc.wantScopeName)
			}
			if got := tc.key.String(); got != tc.wantString {
				t.Errorf("String() = %q, want %q", got, tc.wantString)
			}
		})
	}

	// Ensure identical names across distinct kinds never collide in String() keys.
	cqKey := NewInFlightScopeKey(kueuealpha.PolicyTargetKindClusterQueue, "", "shared")
	cohortKey := NewInFlightScopeKey(kueuealpha.PolicyTargetKindCohort, "", "shared")
	wpcKey := NewInFlightScopeKey(kueuealpha.PolicyTargetKindWorkloadPriorityClass, "", "shared")
	if cqKey.String() == cohortKey.String() || cqKey.String() == wpcKey.String() || cohortKey.String() == wpcKey.String() {
		t.Fatalf("scope String() collided across kinds: cq=%q cohort=%q wpc=%q", cqKey, cohortKey, wpcKey)
	}
}

func TestRemainingExecutionTimeHelpers(t *testing.T) {
	baseTime := time.Date(2026, 12, 30, 12, 0, 0, 0, time.UTC)

	t.Run("admitted workload active, exact expiry, and expired past now", func(t *testing.T) {
		wl := makeTestWorkload("ns", "wl-1", "u1", "lq", "",
			corev1.ResourceList{testGPUResource: resource.MustParse("4")},
			1, ptr.To[int32](3600), ptr.To[int32](600), &baseTime)

		expiresAt, ok := AdmittedWorkloadExpiresAt(wl)
		if !ok {
			t.Fatal("AdmittedWorkloadExpiresAt() = false, want true")
		}
		wantExpiry := baseTime.Add(3000 * time.Second)
		if !expiresAt.Equal(wantExpiry) {
			t.Fatalf("AdmittedWorkloadExpiresAt() = %v, want %v", expiresAt, wantExpiry)
		}

		// Active: 1000s elapsed -> 2000s remaining.
		rem, ok := AdmittedWorkloadRemaining(wl, baseTime.Add(1000*time.Second))
		if !ok || rem != 2000*time.Second {
			t.Fatalf("AdmittedWorkloadRemaining(active) = (%v, %v), want (2000s, true)", rem, ok)
		}

		// Expiring exactly at now -> 0s remaining.
		rem, ok = AdmittedWorkloadRemaining(wl, wantExpiry)
		if !ok || rem != 0 {
			t.Fatalf("AdmittedWorkloadRemaining(at expiry) = (%v, %v), want (0s, true)", rem, ok)
		}

		// Expired past now -> clamped to 0s, never negative.
		rem, ok = AdmittedWorkloadRemaining(wl, wantExpiry.Add(500*time.Second))
		if !ok || rem != 0 {
			t.Fatalf("AdmittedWorkloadRemaining(past expiry) = (%v, %v), want (0s, true)", rem, ok)
		}
	})

	t.Run("candidate remaining time with preemption and clamping", func(t *testing.T) {
		unbounded := makeTestWorkload("ns", "u", "u", "lq", "", nil, 1, nil, nil, nil)
		if rem, ok := CandidateRemainingExecutionTime(unbounded); ok || rem != 0 {
			t.Fatalf("CandidateRemainingExecutionTime(unbounded) = (%v, %v), want (0, false)", rem, ok)
		}

		preempted := makeTestWorkload("ns", "p", "p", "lq", "", nil, 1, ptr.To[int32](3600), ptr.To[int32](1500), nil)
		if rem, ok := CandidateRemainingExecutionTime(preempted); !ok || rem != 2100*time.Second {
			t.Fatalf("CandidateRemainingExecutionTime(preempted) = (%v, %v), want (2100s, true)", rem, ok)
		}

		exhausted := makeTestWorkload("ns", "e", "e", "lq", "", nil, 1, ptr.To[int32](3600), ptr.To[int32](4000), nil)
		if rem, ok := CandidateRemainingExecutionTime(exhausted); !ok || rem != 0 {
			t.Fatalf("CandidateRemainingExecutionTime(exhausted) = (%v, %v), want (0, true)", rem, ok)
		}
	})
}

func TestMinHeapEquivalenceWithNaiveScan(t *testing.T) {
	baseTime := time.Date(2026, 12, 30, 10, 0, 0, 0, time.UTC)
	scope := NewInFlightScopeKey(kueuealpha.PolicyTargetKindLocalQueue, "team-a", "lq-1")

	// Mix of workloads: already expired before T+1000, expiring exactly at T+1000,
	// active beyond T+1000, preempted re-admitted, multi-podset, fractional CPU, and memory.
	wExpired := makeTestWorkload("team-a", "w-expired", "uid-exp", "lq-1", "",
		corev1.ResourceList{
			testGPUResource:       resource.MustParse("8"),
			corev1.ResourceCPU:    resource.MustParse("2500m"),
			corev1.ResourceMemory: resource.MustParse("32Gi"),
		}, 1, ptr.To[int32](600), nil, ptr.To(baseTime)) // expires T+600

	wExact := makeTestWorkload("team-a", "w-exact", "uid-exact", "lq-1", "",
		corev1.ResourceList{
			testGPUResource:    resource.MustParse("4"),
			corev1.ResourceCPU: resource.MustParse("500m"),
		}, 2, ptr.To[int32](1000), nil, ptr.To(baseTime)) // expires T+1000 (8 GPUs, 1 CPU)

	wPreempted := makeTestWorkload("team-a", "w-preempted", "uid-preempt", "lq-1", "",
		corev1.ResourceList{
			testGPUResource:    resource.MustParse("2"),
			corev1.ResourceCPU: resource.MustParse("1500m"),
		}, 3, ptr.To[int32](3600), ptr.To[int32](1600), ptr.To(baseTime.Add(200*time.Second))) // expires T+2200 (6 GPUs, 4.5 CPU)

	// Multi-PodSet workload with limits-as-requests on one container and ReclaimablePods.
	wMultiPodSet := &kueuebeta.Workload{
		ObjectMeta: metav1.ObjectMeta{Namespace: "team-a", Name: "w-multi", UID: "uid-multi"},
		Spec: kueuebeta.WorkloadSpec{
			QueueName:                   "lq-1",
			MaximumExecutionTimeSeconds: ptr.To[int32](5000),
			PodSets: []kueuebeta.PodSet{
				{
					Name:  "leader",
					Count: 2,
					Template: corev1.PodTemplateSpec{
						Spec: corev1.PodSpec{
							Containers: []corev1.Container{
								{
									Name: "c",
									Resources: corev1.ResourceRequirements{
										Requests: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("2")},
										Limits:   corev1.ResourceList{testGPUResource: resource.MustParse("4")},
									},
								},
							},
						},
					},
				},
				{
					Name:  "worker",
					Count: 4,
					Template: corev1.PodTemplateSpec{
						Spec: corev1.PodSpec{
							Containers: []corev1.Container{
								{
									Name: "c",
									Resources: corev1.ResourceRequirements{
										Requests: corev1.ResourceList{
											testGPUResource:    resource.MustParse("1"),
											corev1.ResourceCPU: resource.MustParse("500m"),
										},
									},
								},
							},
						},
					},
				},
			},
		},
		Status: kueuebeta.WorkloadStatus{
			ReclaimablePods: []kueuebeta.ReclaimablePod{{Name: "worker", Count: 1}}, // 3 active workers + 2 leaders
			Conditions: []metav1.Condition{
				{
					Type:               kueuebeta.WorkloadAdmitted,
					Status:             metav1.ConditionTrue,
					LastTransitionTime: metav1.NewTime(baseTime.Add(100 * time.Second)),
				},
			},
		},
	}

	// Workload with Status.Admission.PodSetAssignments.ResourceUsage populated.
	wAdmittedUsage := makeTestWorkload("team-a", "w-usage", "uid-usage", "lq-1", "",
		corev1.ResourceList{testGPUResource: resource.MustParse("1")},
		4, ptr.To[int32](4000), nil, ptr.To(baseTime))
	wAdmittedUsage.Status.Admission = &kueuebeta.Admission{
		ClusterQueue: "cq-1",
		PodSetAssignments: []kueuebeta.PodSetAssignment{
			{
				Name:  "main",
				Count: ptr.To[int32](4),
				ResourceUsage: corev1.ResourceList{
					testGPUResource:    resource.MustParse("4"),
					corev1.ResourceCPU: resource.MustParse("2"),
				},
			},
		},
	}
	wAdmittedUsage.Status.ReclaimablePods = []kueuebeta.ReclaimablePod{{Name: "main", Count: 1}} // scaled 3/4 -> 3 GPUs, 1.5 CPU

	active := []*kueuebeta.Workload{wExpired, wExact, wPreempted, wMultiPodSet, wAdmittedUsage}
	acc := NewInFlightAccounting()
	for _, wl := range active {
		acc.AddWorkload(wl, []InFlightScopeKey{scope})
	}

	resourcesToCheck := []corev1.ResourceName{testGPUResource, corev1.ResourceCPU, corev1.ResourceMemory}
	checkEquivalence := func(label string, now time.Time, tracked []*kueuebeta.Workload) {
		t.Helper()
		snap := acc.SnapshotCommitted(now)
		for _, res := range resourcesToCheck {
			want := naiveCommittedReference(tracked, res, now)
			got := acc.Committed(scope, res, now)
			if math.Abs(got-want) > 1e-6*math.Max(1, math.Abs(want)) {
				t.Errorf("%s at %v resource %s: Committed() = %v, want naive O(N) = %v", label, now, res, got, want)
			}
			gotSnap := snap[scope][res]
			if math.Abs(gotSnap-want) > 1e-6*math.Max(1, math.Abs(want)) {
				t.Errorf("%s at %v resource %s: SnapshotCommitted() = %v, want naive O(N) = %v", label, now, res, gotSnap, want)
			}
			if got < 0 {
				t.Errorf("%s at %v resource %s: negative committed %v", label, now, res, got)
			}
		}
	}

	// Evaluate across time progression including before expiry, at exact expiry,
	// past expiry (zero negative terms!), and after every workload has expired.
	checkEquivalence("t+300s (all active)", baseTime.Add(300*time.Second), active)
	checkEquivalence("t+600s (wExpired at exact expiry)", baseTime.Add(600*time.Second), active)
	checkEquivalence("t+1000s (wExpired past expiry, wExact at exact expiry)", baseTime.Add(1000*time.Second), active)

	// Remove an already-purged workload and an active workload, verify equivalence holds.
	acc.RemoveWorkload(wExpired)
	acc.RemoveWorkload(wMultiPodSet)
	active = []*kueuebeta.Workload{wExact, wPreempted, wAdmittedUsage}
	checkEquivalence("t+1500s (after removals)", baseTime.Add(1500*time.Second), active)

	// Update an active workload's remaining walltime via UpdateWorkload.
	wPreemptedUpdated := wPreempted.DeepCopy()
	wPreemptedUpdated.Status.AccumulatedPastExexcutionTimeSeconds = ptr.To[int32](1000) // extended remaining
	acc.UpdateWorkload(wPreemptedUpdated, []InFlightScopeKey{scope})
	active = []*kueuebeta.Workload{wExact, wPreemptedUpdated, wAdmittedUsage}
	checkEquivalence("t+2500s (after update)", baseTime.Add(2500*time.Second), active)

	// Advance past all expirations -> everything must be exactly 0.
	checkEquivalence("t+10000s (all expired)", baseTime.Add(10000*time.Second), active)
	if got := acc.Committed(scope, testGPUResource, baseTime.Add(10000*time.Second)); got != 0 {
		t.Fatalf("Committed after all expired = %v, want 0", got)
	}
}

func TestMinHeapScale10kEquivalence(t *testing.T) {
	baseTime := time.Date(2026, 12, 30, 10, 0, 0, 0, time.UTC)
	scope := NewInFlightScopeKey(kueuealpha.PolicyTargetKindClusterQueue, "", "cq-scale")
	const n = 10000

	acc := NewInFlightAccounting()
	workloads := make([]*kueuebeta.Workload, n)
	for i := range n {
		gpus := int64((i % 8) + 1)
		maxExec := int32((i%500 + 1) * 10) // 10s .. 5000s
		admitted := baseTime.Add(time.Duration(i%100) * time.Second)
		wl := makeTestWorkload("scale-ns", fmt.Sprintf("wl-%d", i), fmt.Sprintf("uid-%d", i), "lq", "",
			corev1.ResourceList{testGPUResource: *resource.NewQuantity(gpus, resource.DecimalSI)},
			1, &maxExec, nil, &admitted)
		workloads[i] = wl
		acc.AddWorkload(wl, []InFlightScopeKey{scope})
	}

	// Check midway (half expired, half active) and near end.
	for _, offset := range []time.Duration{500 * time.Second, 2500 * time.Second, 4900 * time.Second, 6000 * time.Second} {
		now := baseTime.Add(offset)
		want := naiveCommittedReference(workloads, testGPUResource, now)
		got := acc.Committed(scope, testGPUResource, now)
		if math.Abs(got-want) > 1e-6*math.Max(1, math.Abs(want)) {
			t.Fatalf("10k scale at +%v: got %v, want %v", offset, got, want)
		}
	}
}

func TestPreemptedReadmissionAccounting(t *testing.T) {
	baseTime := time.Date(2026, 12, 30, 12, 0, 0, 0, time.UTC)
	scope := NewInFlightScopeKey(kueuealpha.PolicyTargetKindLocalQueue, "ns", "lq-1")

	// Admitted workload previously ran 1200s out of 3600s before preemption, then re-admitted at T0.
	// Remaining at T0+600s = 3600 - 1200 - 600 = 1800s. With 4 GPUs -> 7200 GPU-s.
	admitted := makeTestWorkload("ns", "wl-admitted", "uid-a", "lq-1", "",
		corev1.ResourceList{testGPUResource: resource.MustParse("4")},
		1, ptr.To[int32](3600), ptr.To[int32](1200), &baseTime)

	acc := NewInFlightAccounting()
	acc.AddWorkload(admitted, []InFlightScopeKey{scope})

	now := baseTime.Add(600 * time.Second)
	if got := acc.Committed(scope, testGPUResource, now); got != 7200 {
		t.Fatalf("Committed(preempted admitted) = %v, want 7200", got)
	}

	// Policy limit = 10000 GPU-s (2800 GPU-s headroom left).
	policies := []ScopedInFlightPolicy{
		{
			PolicyName:      "p-lq",
			Scope:           scope,
			EnforcementMode: kueuealpha.EnforcementModeEnforce,
			Limits:          []kueuealpha.ResourceTimeLimit{{Name: testGPUResource, LimitSeconds: 10000}},
		},
	}

	// Candidate with maxExec=3600s, 4 GPUs (would be 14400 GPU-s fresh), but already ran 3000s ->
	// only 600s remaining => 4 * 600 = 2400 GPU-s => 7200 + 2400 = 9600 <= 10000 => ALLOWED!
	candFits := makeTestWorkload("ns", "wl-cand-fits", "uid-c1", "lq-1", "",
		corev1.ResourceList{testGPUResource: resource.MustParse("4")},
		1, ptr.To[int32](3600), ptr.To[int32](3000), nil)

	res := acc.Evaluate(candFits, policies, now)
	if !res.Allowed || len(res.EnforceViolations) != 0 {
		t.Fatalf("Evaluate(preempted candidate that fits) = %+v, want Allowed=true", res)
	}

	// Candidate with only 2800s accumulated -> 800s remaining => 4 * 800 = 3200 GPU-s =>
	// 7200 + 3200 = 10400 > 10000 (excess 400 GPU-s, activeTRES 4 GPUs => DeltaT = 100s).
	candExceeds := makeTestWorkload("ns", "wl-cand-exceeds", "uid-c2", "lq-1", "",
		corev1.ResourceList{testGPUResource: resource.MustParse("4")},
		1, ptr.To[int32](3600), ptr.To[int32](2800), nil)

	res = acc.Evaluate(candExceeds, policies, now)
	if res.Allowed || len(res.EnforceViolations) != 1 {
		t.Fatalf("Evaluate(preempted candidate that exceeds) = %+v, want Allowed=false with 1 violation", res)
	}
	v := res.EnforceViolations[0]
	if v.CandidateSeconds != 3200 || v.ExcessSeconds != 400 || v.DeltaT != 100*time.Second || !v.CanBurnDown {
		t.Fatalf("unexpected violation details: %+v", v)
	}

	// Exhausted candidate (accumulatedPast > maxExec) clamps to 0s remaining -> ALLOWED.
	candExhausted := makeTestWorkload("ns", "wl-cand-exhausted", "uid-c3", "lq-1", "",
		corev1.ResourceList{testGPUResource: resource.MustParse("100")},
		1, ptr.To[int32](3600), ptr.To[int32](4000), nil)
	res = acc.Evaluate(candExhausted, policies, now)
	if !res.Allowed {
		t.Fatalf("Evaluate(exhausted candidate) = %+v, want Allowed=true", res)
	}
}

func TestOverflowSafetyMultiTiBMemory(t *testing.T) {
	// Current 2026 Unix timestamp (~1.8e9 s) * 64 TiB (~7.0e13 bytes) ~= 1.26e23 >> math.MaxInt64 (9.22e18).
	now := time.Date(2026, 12, 30, 18, 47, 0, 0, time.UTC)
	scope := NewInFlightScopeKey(kueuealpha.PolicyTargetKindClusterQueue, "", "cq-bigmem")

	tenTiB := resource.MustParse("10Ti") // 10 * 1024^4 = 10,995,116,277,760 bytes
	tenTiBBytes := tenTiB.Value()        // fits int64, but * 10000s or * Unix epoch overflows int64!

	// Two admitted workloads each requesting 64 TiB for 1000s remaining (total 128 TiB * 1000s).
	admitted1 := makeTestWorkload("ns", "mem-1", "uid-m1", "lq", "",
		corev1.ResourceList{corev1.ResourceMemory: resource.MustParse("64Ti")},
		1, ptr.To[int32](2000), nil, ptr.To(now.Add(-1000*time.Second))) // 1000s remaining
	admitted2 := makeTestWorkload("ns", "mem-2", "uid-m2", "lq", "",
		corev1.ResourceList{corev1.ResourceMemory: resource.MustParse("64Ti")},
		1, ptr.To[int32](1500), nil, ptr.To(now.Add(-500*time.Second))) // 1000s remaining

	acc := NewInFlightAccounting()
	acc.AddWorkload(admitted1, []InFlightScopeKey{scope})
	acc.AddWorkload(admitted2, []InFlightScopeKey{scope})

	// Expected committed = 128 TiB * 1000s = 128 * 1024^4 * 1000 = 140,737,488,355,328,000 byte-seconds.
	wantCommitted := float64(128) * float64(int64(1)<<40) * 1000.0
	gotCommitted := acc.Committed(scope, corev1.ResourceMemory, now)
	if math.Abs(gotCommitted-wantCommitted) > 1e-9*wantCommitted {
		t.Fatalf("Committed(128TiB * 1000s) = %e, want %e", gotCommitted, wantCommitted)
	}

	snap := acc.SnapshotCommitted(now)
	if math.Abs(snap[scope][corev1.ResourceMemory]-wantCommitted) > 1e-9*wantCommitted {
		t.Fatalf("SnapshotCommitted(128TiB * 1000s) = %e, want %e", snap[scope][corev1.ResourceMemory], wantCommitted)
	}

	// Candidate requests 10 TiB for 100s = 10TiB * 100s.
	// Total projected = (128 * 1000 + 10 * 100) TiB-s = 129,000 TiB-s = 141,836,999,983,104,000 byte-s (fits int64!).
	cand := makeTestWorkload("ns", "mem-cand", "uid-mc", "lq", "",
		corev1.ResourceList{corev1.ResourceMemory: tenTiB},
		1, ptr.To[int32](100), nil, nil)

	exactLimit := int64(128)*(int64(1)<<40)*1000 + tenTiBBytes*100

	// At exact limit: MUST be allowed.
	resExact := acc.Evaluate(cand, []ScopedInFlightPolicy{
		{
			PolicyName:      "mem-cap",
			Scope:           scope,
			EnforcementMode: kueuealpha.EnforcementModeEnforce,
			Limits:          []kueuealpha.ResourceTimeLimit{{Name: corev1.ResourceMemory, LimitSeconds: exactLimit}},
		},
	}, now)
	if !resExact.Allowed {
		t.Fatalf("Evaluate(at exact multi-TiB limit) = %+v, want Allowed=true", resExact)
	}

	// 1 byte-second below exact limit: MUST be denied with DeltaT = 1s (ceil(1 / 128TiB) = 1s).
	resBelow := acc.Evaluate(cand, []ScopedInFlightPolicy{
		{
			PolicyName:      "mem-cap",
			Scope:           scope,
			EnforcementMode: kueuealpha.EnforcementModeEnforce,
			Limits:          []kueuealpha.ResourceTimeLimit{{Name: corev1.ResourceMemory, LimitSeconds: exactLimit - 1}},
		},
	}, now)
	if resBelow.Allowed || len(resBelow.EnforceViolations) != 1 {
		t.Fatalf("Evaluate(1 byte-s over multi-TiB limit) = %+v, want Allowed=false", resBelow)
	}
	v := resBelow.EnforceViolations[0]
	if !v.CanBurnDown || v.DeltaT != 1*time.Second {
		t.Fatalf("multi-TiB burn-down = (CanBurnDown=%v, DeltaT=%v), want (true, 1s)", v.CanBurnDown, v.DeltaT)
	}
}

func TestTargetSelectorIndependentPerObjectScoping(t *testing.T) {
	now := time.Date(2026, 12, 30, 12, 0, 0, 0, time.UTC)

	selectorPolicy := &kueuealpha.WalltimePolicy{
		ObjectMeta: metav1.ObjectMeta{Name: "standard-tenant-queues"},
		Spec: kueuealpha.WalltimePolicySpec{
			TargetSelector: &kueuealpha.PolicyTargetSelector{
				Kind:          kueuealpha.PolicyTargetKindLocalQueue,
				LabelSelector: metav1.LabelSelector{MatchLabels: map[string]string{"tier": "standard"}},
			},
			Duration: &kueuealpha.DurationLimits{
				DefaultSeconds: ptr.To[int32](3600),
			},
			InFlightLimit: []kueuealpha.ResourceTimeLimit{
				{Name: testGPUResource, LimitSeconds: 36000}, // 10 GPU-hours per matched LocalQueue
			},
		},
	}

	cq := &kueuebeta.ClusterQueue{ObjectMeta: metav1.ObjectMeta{Name: "shared-cq"}}
	lqA := &kueuebeta.LocalQueue{
		ObjectMeta: metav1.ObjectMeta{Name: "lq-a", Namespace: "team-a", Labels: map[string]string{"tier": "standard"}},
		Spec:       kueuebeta.LocalQueueSpec{ClusterQueue: "shared-cq"},
	}
	lqB := &kueuebeta.LocalQueue{
		ObjectMeta: metav1.ObjectMeta{Name: "lq-b", Namespace: "team-b", Labels: map[string]string{"tier": "standard"}},
		Spec:       kueuebeta.LocalQueueSpec{ClusterQueue: "shared-cq"},
	}

	resolver := newFakeResolver(t, selectorPolicy, cq, lqA, lqB)

	policiesA, conflictsA, err := resolver.ResolveInFlightPolicies(context.Background(), "team-a", "lq-a", "")
	if err != nil || len(conflictsA) != 0 || len(policiesA) != 1 {
		t.Fatalf("ResolveInFlightPolicies(team-a/lq-a) = (%+v, %+v, %v), want 1 policy", policiesA, conflictsA, err)
	}
	policiesB, conflictsB, err := resolver.ResolveInFlightPolicies(context.Background(), "team-b", "lq-b", "")
	if err != nil || len(conflictsB) != 0 || len(policiesB) != 1 {
		t.Fatalf("ResolveInFlightPolicies(team-b/lq-b) = (%+v, %+v, %v), want 1 policy", policiesB, conflictsB, err)
	}

	wantScopeA := NewInFlightScopeKey(kueuealpha.PolicyTargetKindLocalQueue, "team-a", "lq-a")
	wantScopeB := NewInFlightScopeKey(kueuealpha.PolicyTargetKindLocalQueue, "team-b", "lq-b")
	if policiesA[0].Scope != wantScopeA || policiesB[0].Scope != wantScopeB {
		t.Fatalf("targetSelector scopes = (%v, %v), want (%v, %v)", policiesA[0].Scope, policiesB[0].Scope, wantScopeA, wantScopeB)
	}

	// Verify pure ResolveScopedInFlightPolicies matches Resolver output identically.
	pureA, pureConfA, err := ResolveScopedInFlightPolicies([]kueuealpha.WalltimePolicy{*selectorPolicy}, []PolicyTarget{
		{Scope: wantScopeA, Labels: lqA.Labels},
	})
	if err != nil || len(pureConfA) != 0 || len(pureA) != 1 || pureA[0].Scope != wantScopeA {
		t.Fatalf("ResolveScopedInFlightPolicies(A) = (%+v, %+v, %v), want scope %v", pureA, pureConfA, err, wantScopeA)
	}

	// Saturate team-a/lq-a with 36000 GPU-s (10 GPUs * 3600s).
	acc := NewInFlightAccounting()
	wlA := makeTestWorkload("team-a", "wl-a-running", "uid-a1", "lq-a", "",
		corev1.ResourceList{testGPUResource: resource.MustParse("10")},
		1, ptr.To[int32](3600), nil, &now)
	acc.AddWorkload(wlA, []InFlightScopeKey{wantScopeA})

	// New workload in team-a/lq-a must be blocked.
	candA := makeTestWorkload("team-a", "wl-a-next", "uid-a2", "lq-a", "",
		corev1.ResourceList{testGPUResource: resource.MustParse("1")},
		1, ptr.To[int32](600), nil, nil)
	resA := acc.Evaluate(candA, policiesA, now)
	if resA.Allowed || resA.Reason != constants.InFlightWalltimeLimitExceeded {
		t.Fatalf("Evaluate(team-a/lq-a saturated) = %+v, want blocked", resA)
	}

	// Sibling LocalQueue team-b/lq-b matching the SAME targetSelector policy has an independent budget -> ALLOWED!
	candB := makeTestWorkload("team-b", "wl-b-next", "uid-b1", "lq-b", "",
		corev1.ResourceList{testGPUResource: resource.MustParse("10")},
		1, ptr.To[int32](3600), nil, nil)
	resB := acc.Evaluate(candB, policiesB, now)
	if !resB.Allowed {
		t.Fatalf("Evaluate(team-b/lq-b independent budget) = %+v, want Allowed=true", resB)
	}
}

func TestMultiScopeConjunctiveEvaluationAndResolver(t *testing.T) {
	now := time.Date(2026, 12, 30, 12, 0, 0, 0, time.UTC)

	objs := []client.Object{
		&kueuealpha.Cohort{ObjectMeta: metav1.ObjectMeta{Name: "root-cohort"}},
		&kueuealpha.Cohort{
			ObjectMeta: metav1.ObjectMeta{Name: "child-cohort", Labels: map[string]string{"org": "ai"}},
			Spec:       kueuealpha.CohortSpec{Parent: "root-cohort"},
		},
		&kueuebeta.ClusterQueue{
			ObjectMeta: metav1.ObjectMeta{Name: "cq-h100"},
			Spec:       kueuebeta.ClusterQueueSpec{Cohort: "child-cohort"},
		},
		&kueuebeta.LocalQueue{
			ObjectMeta: metav1.ObjectMeta{Name: "lq-train", Namespace: "team-ml"},
			Spec:       kueuebeta.LocalQueueSpec{ClusterQueue: "cq-h100"},
		},
		&kueuebeta.WorkloadPriorityClass{
			ObjectMeta: metav1.ObjectMeta{Name: "qos-batch"},
			Value:      100,
		},
		&kueuealpha.WalltimePolicy{
			ObjectMeta: metav1.ObjectMeta{Name: "pol-lq"},
			Spec: kueuealpha.WalltimePolicySpec{
				TargetRef:     &kueuealpha.PolicyTargetReference{Kind: kueuealpha.PolicyTargetKindLocalQueue, Namespace: ptr.To("team-ml"), Name: "lq-train"},
				InFlightLimit: []kueuealpha.ResourceTimeLimit{{Name: testGPUResource, LimitSeconds: 10000}},
			},
		},
		&kueuealpha.WalltimePolicy{
			ObjectMeta: metav1.ObjectMeta{Name: "pol-cq"},
			Spec: kueuealpha.WalltimePolicySpec{
				TargetRef:     &kueuealpha.PolicyTargetReference{Kind: kueuealpha.PolicyTargetKindClusterQueue, Name: "cq-h100"},
				InFlightLimit: []kueuealpha.ResourceTimeLimit{{Name: testGPUResource, LimitSeconds: 20000}},
			},
		},
		&kueuealpha.WalltimePolicy{
			ObjectMeta: metav1.ObjectMeta{Name: "pol-child-cohort"},
			Spec: kueuealpha.WalltimePolicySpec{
				TargetSelector: &kueuealpha.PolicyTargetSelector{
					Kind:          kueuealpha.PolicyTargetKindCohort,
					LabelSelector: metav1.LabelSelector{MatchLabels: map[string]string{"org": "ai"}},
				},
				InFlightLimit: []kueuealpha.ResourceTimeLimit{{Name: testGPUResource, LimitSeconds: 30000}},
			},
		},
		&kueuealpha.WalltimePolicy{
			ObjectMeta: metav1.ObjectMeta{Name: "pol-root-cohort"},
			Spec: kueuealpha.WalltimePolicySpec{
				TargetRef:     &kueuealpha.PolicyTargetReference{Kind: kueuealpha.PolicyTargetKindCohort, Name: "root-cohort"},
				InFlightLimit: []kueuealpha.ResourceTimeLimit{{Name: testGPUResource, LimitSeconds: 40000}},
			},
		},
		&kueuealpha.WalltimePolicy{
			ObjectMeta: metav1.ObjectMeta{Name: "pol-wpc"},
			Spec: kueuealpha.WalltimePolicySpec{
				TargetRef:     &kueuealpha.PolicyTargetReference{Kind: kueuealpha.PolicyTargetKindWorkloadPriorityClass, Name: "qos-batch"},
				InFlightLimit: []kueuealpha.ResourceTimeLimit{{Name: testGPUResource, LimitSeconds: 15000}},
			},
		},
	}

	resolver := newFakeResolver(t, objs...)
	eff, err := resolver.Resolve(context.Background(), "team-ml", "lq-train", "qos-batch")
	if err != nil {
		t.Fatalf("Resolve() error: %v", err)
	}
	if !eff.HasEnforcedInFlightLimit() {
		t.Fatal("EffectivePolicy.HasEnforcedInFlightLimit() = false, want true")
	}

	hasEnforced, err := resolver.HasEnforcedInFlightLimit(context.Background(), "team-ml", "lq-train", "qos-batch")
	if err != nil || !hasEnforced {
		t.Fatalf("Resolver.HasEnforcedInFlightLimit() = (%v, %v), want (true, nil)", hasEnforced, err)
	}

	// Verify exact hierarchy order: LQ -> CQ -> child Cohort -> root Cohort -> WPC.
	wantOrder := []string{
		"LocalQueue:team-ml/lq-train",
		"ClusterQueue:cq-h100",
		"Cohort:child-cohort",
		"Cohort:root-cohort",
		"WorkloadPriorityClass:qos-batch",
	}
	if len(eff.InFlightPolicies) != len(wantOrder) {
		t.Fatalf("len(InFlightPolicies) = %d, want %d (%+v)", len(eff.InFlightPolicies), len(wantOrder), eff.InFlightPolicies)
	}
	for i, want := range wantOrder {
		if got := eff.InFlightPolicies[i].Scope.String(); got != want {
			t.Errorf("InFlightPolicies[%d].Scope = %q, want %q", i, got, want)
		}
	}

	// Saturate ONLY root-cohort (e.g. from another sibling CQ in root-cohort) and WPC.
	acc := NewInFlightAccounting()
	rootScope := NewInFlightScopeKey(kueuealpha.PolicyTargetKindCohort, "", "root-cohort")
	wpcScope := NewInFlightScopeKey(kueuealpha.PolicyTargetKindWorkloadPriorityClass, "", "qos-batch")

	// Other CQ's workload consumes 39000 GPU-s in root-cohort and 14000 GPU-s in qos-batch.
	otherWL := makeTestWorkload("other-ns", "other-wl", "uid-other", "other-lq", "qos-batch",
		corev1.ResourceList{testGPUResource: resource.MustParse("39")},
		1, ptr.To[int32](1000), nil, &now)
	acc.AddWorkload(otherWL, []InFlightScopeKey{rootScope})

	wpcWL := makeTestWorkload("other-ns", "wpc-wl", "uid-wpc", "other-lq", "qos-batch",
		corev1.ResourceList{testGPUResource: resource.MustParse("14")},
		1, ptr.To[int32](1000), nil, &now)
	acc.AddWorkload(wpcWL, []InFlightScopeKey{wpcScope})

	// Candidate requests 2000 GPU-s (2 GPUs * 1000s): fits LQ, CQ, child-cohort,
	// but exceeds BOTH root-cohort (39000 + 2000 > 40000) AND WPC (14000 + 2000 > 15000).
	cand := makeTestWorkload("team-ml", "cand", "uid-cand", "lq-train", "qos-batch",
		corev1.ResourceList{testGPUResource: resource.MustParse("2")},
		1, ptr.To[int32](1000), nil, nil)

	res := acc.Evaluate(cand, eff.InFlightPolicies, now)
	if res.Allowed {
		t.Fatalf("Evaluate(conjunctive multi-scope) = Allowed, want denied")
	}
	if len(res.EnforceViolations) != 2 {
		t.Fatalf("len(EnforceViolations) = %d, want 2 (root-cohort + qos-batch): %+v", len(res.EnforceViolations), res.EnforceViolations)
	}
	if res.EnforceViolations[0].Scope != rootScope || res.EnforceViolations[1].Scope != wpcScope {
		t.Fatalf("unexpected violation scopes: %+v", res.EnforceViolations)
	}

	// Smaller candidate (1 GPU * 1000s = 1000 GPU-s) fits ALL 5 scopes conjunctively -> ALLOWED!
	candSmall := makeTestWorkload("team-ml", "cand-small", "uid-small", "lq-train", "qos-batch",
		corev1.ResourceList{testGPUResource: resource.MustParse("1")},
		1, ptr.To[int32](1000), nil, nil)
	resSmall := acc.Evaluate(candSmall, eff.InFlightPolicies, now)
	if !resSmall.Allowed {
		t.Fatalf("Evaluate(fits all 5 scopes) = %+v, want Allowed=true", resSmall)
	}
}

func TestHasEnforcedInFlightLimitAuditAndConflict(t *testing.T) {
	audit := kueuealpha.EnforcementModeAudit
	enforce := kueuealpha.EnforcementModeEnforce

	// Audit-only inFlightLimit -> HasEnforcedInFlightLimit == false.
	auditResolver := newFakeResolver(t,
		&kueuebeta.LocalQueue{ObjectMeta: metav1.ObjectMeta{Name: "lq-1", Namespace: "ns"}},
		&kueuealpha.WalltimePolicy{
			ObjectMeta: metav1.ObjectMeta{Name: "p-audit"},
			Spec: kueuealpha.WalltimePolicySpec{
				EnforcementMode: &audit,
				TargetRef:       &kueuealpha.PolicyTargetReference{Kind: kueuealpha.PolicyTargetKindLocalQueue, Namespace: ptr.To("ns"), Name: "lq-1"},
				InFlightLimit:   []kueuealpha.ResourceTimeLimit{{Name: testGPUResource, LimitSeconds: 1000}},
			},
		},
	)
	has, err := auditResolver.HasEnforcedInFlightLimit(context.Background(), "ns", "lq-1", "")
	if err != nil || has {
		t.Fatalf("HasEnforcedInFlightLimit(Audit only) = (%v, %v), want (false, nil)", has, err)
	}

	// Enforce PolicyConflict -> fails closed with *PolicyConflictError.
	conflictResolver := newFakeResolver(t,
		&kueuebeta.LocalQueue{ObjectMeta: metav1.ObjectMeta{Name: "lq-1", Namespace: "ns"}},
		&kueuealpha.WalltimePolicy{
			ObjectMeta: metav1.ObjectMeta{Name: "p-a"},
			Spec: kueuealpha.WalltimePolicySpec{
				EnforcementMode: &enforce,
				TargetRef:       &kueuealpha.PolicyTargetReference{Kind: kueuealpha.PolicyTargetKindLocalQueue, Namespace: ptr.To("ns"), Name: "lq-1"},
				InFlightLimit:   []kueuealpha.ResourceTimeLimit{{Name: testGPUResource, LimitSeconds: 1000}},
			},
		},
		&kueuealpha.WalltimePolicy{
			ObjectMeta: metav1.ObjectMeta{Name: "p-b"},
			Spec: kueuealpha.WalltimePolicySpec{
				EnforcementMode: &enforce,
				TargetRef:       &kueuealpha.PolicyTargetReference{Kind: kueuealpha.PolicyTargetKindLocalQueue, Namespace: ptr.To("ns"), Name: "lq-1"},
				InFlightLimit:   []kueuealpha.ResourceTimeLimit{{Name: testGPUResource, LimitSeconds: 2000}},
			},
		},
	)
	has, err = conflictResolver.HasEnforcedInFlightLimit(context.Background(), "ns", "lq-1", "")
	if has || !errors.Is(err, ErrPolicyConflict) {
		t.Fatalf("HasEnforcedInFlightLimit(conflict) = (%v, %v), want (false, ErrPolicyConflict)", has, err)
	}
}

func TestLegacyUnboundedAdmittedWorkload(t *testing.T) {
	baseTime := time.Date(2026, 12, 30, 12, 0, 0, 0, time.UTC)
	scope := NewInFlightScopeKey(kueuealpha.PolicyTargetKindLocalQueue, "ns", "lq-legacy")

	// Legacy admitted workload with nil maximumExecutionTimeSeconds requesting 4 GPUs.
	legacyWL := makeTestWorkload("ns", "legacy-1", "uid-leg", "lq-legacy", "",
		corev1.ResourceList{testGPUResource: resource.MustParse("4")},
		1, nil, nil, &baseTime)

	acc := NewInFlightAccounting()
	acc.AddWorkload(legacyWL, []InFlightScopeKey{scope})

	cand := makeTestWorkload("ns", "cand-1", "uid-c1", "lq-legacy", "",
		corev1.ResourceList{testGPUResource: resource.MustParse("2")},
		1, ptr.To[int32](1000), nil, nil) // 2000 GPU-s

	t.Run("without duration.maxSeconds fails closed with explicit diagnostic", func(t *testing.T) {
		pol := ScopedInFlightPolicy{
			PolicyName:      "p-no-max",
			Scope:           scope,
			EnforcementMode: kueuealpha.EnforcementModeEnforce,
			Limits:          []kueuealpha.ResourceTimeLimit{{Name: testGPUResource, LimitSeconds: 100000}},
		}
		res := acc.Evaluate(cand, []ScopedInFlightPolicy{pol}, baseTime.Add(100*time.Second))
		if res.Allowed || res.Reason != constants.InFlightWalltimeLimitExceeded {
			t.Fatalf("Evaluate(legacy without maxSeconds) = %+v, want denied", res)
		}
		if len(res.EnforceViolations) != 1 {
			t.Fatalf("expected 1 violation, got %+v", res.EnforceViolations)
		}
		v := res.EnforceViolations[0]
		if !v.LegacyUnbounded || v.CanBurnDown || v.DeltaT != 0 {
			t.Fatalf("unexpected legacy violation: %+v", v)
		}
		if !strings.Contains(v.Message, "legacy unbounded") {
			t.Errorf("expected explicit legacy unbounded diagnostic, got %q", v.Message)
		}
	})

	t.Run("with duration.maxSeconds applies conservative remaining budget", func(t *testing.T) {
		// duration.maxSeconds = 3600s; at T+600s, legacy workload has 3000s conservative remaining =>
		// 4 GPUs * 3000s = 12000 GPU-s.
		polFit := ScopedInFlightPolicy{
			PolicyName:         "p-with-max",
			Scope:              scope,
			EnforcementMode:    kueuealpha.EnforcementModeEnforce,
			Limits:             []kueuealpha.ResourceTimeLimit{{Name: testGPUResource, LimitSeconds: 14000}},
			DurationMaxSeconds: ptr.To[int32](3600),
		}
		// 12000 + 2000 == 14000 -> ALLOWED.
		resFit := acc.Evaluate(cand, []ScopedInFlightPolicy{polFit}, baseTime.Add(600*time.Second))
		if !resFit.Allowed {
			t.Fatalf("Evaluate(legacy with maxSeconds fitting) = %+v, want Allowed=true", resFit)
		}

		// Limit 13000 -> 12000 + 2000 = 14000 > 13000 (excess 1000 GPU-s, activeTRES 4 GPUs => DeltaT = 250s).
		polExceed := polFit
		polExceed.Limits = []kueuealpha.ResourceTimeLimit{{Name: testGPUResource, LimitSeconds: 13000}}
		resExceed := acc.Evaluate(cand, []ScopedInFlightPolicy{polExceed}, baseTime.Add(600*time.Second))
		if resExceed.Allowed || len(resExceed.EnforceViolations) != 1 {
			t.Fatalf("Evaluate(legacy with maxSeconds exceeding) = %+v, want denied", resExceed)
		}
		v := resExceed.EnforceViolations[0]
		if v.LegacyUnbounded || !v.CanBurnDown || v.CommittedSeconds != 12000 || v.DeltaT != 250*time.Second {
			t.Fatalf("unexpected violation with conservative maxSeconds: %+v", v)
		}

		// Past duration.maxSeconds (at T+4000s): conservative remaining clamps to 0 (no negative term!).
		resAfterMax := acc.Evaluate(cand, []ScopedInFlightPolicy{polExceed}, baseTime.Add(4000*time.Second))
		if !resAfterMax.Allowed {
			t.Fatalf("Evaluate(legacy past duration.maxSeconds) = %+v, want Allowed=true", resAfterMax)
		}
	})

	t.Run("unbounded legacy workload on unrelated resource does not block", func(t *testing.T) {
		polCPU := ScopedInFlightPolicy{
			PolicyName:      "p-cpu-only",
			Scope:           scope,
			EnforcementMode: kueuealpha.EnforcementModeEnforce,
			Limits:          []kueuealpha.ResourceTimeLimit{{Name: corev1.ResourceCPU, LimitSeconds: 10000}},
		}
		candCPU := makeTestWorkload("ns", "cand-cpu", "uid-cc", "lq-legacy", "",
			corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("1")},
			1, ptr.To[int32](100), nil, nil)
		res := acc.Evaluate(candCPU, []ScopedInFlightPolicy{polCPU}, baseTime.Add(100*time.Second))
		if !res.Allowed {
			t.Fatalf("Evaluate(unrelated resource) = %+v, want Allowed=true", res)
		}
	})

	t.Run("unbounded candidate fails closed without duration.maxSeconds", func(t *testing.T) {
		emptyAcc := NewInFlightAccounting()
		unboundedCand := makeTestWorkload("ns", "cand-unbounded", "uid-cu", "lq-legacy", "",
			corev1.ResourceList{testGPUResource: resource.MustParse("2")},
			1, nil, nil, nil)

		polNoMax := ScopedInFlightPolicy{
			PolicyName:      "p-no-max",
			Scope:           scope,
			EnforcementMode: kueuealpha.EnforcementModeEnforce,
			Limits:          []kueuealpha.ResourceTimeLimit{{Name: testGPUResource, LimitSeconds: 10000}},
		}
		res := emptyAcc.Evaluate(unboundedCand, []ScopedInFlightPolicy{polNoMax}, baseTime)
		if res.Allowed || len(res.EnforceViolations) != 1 || !res.EnforceViolations[0].CandidateUnbounded || res.EnforceViolations[0].CanBurnDown {
			t.Fatalf("Evaluate(unbounded candidate without maxSeconds) = %+v, want CandidateUnbounded denial", res)
		}

		// With duration.maxSeconds=1000s -> 2 * 1000 = 2000 <= 10000 -> ALLOWED.
		polWithMax := polNoMax
		polWithMax.DurationMaxSeconds = ptr.To[int32](1000)
		res = emptyAcc.Evaluate(unboundedCand, []ScopedInFlightPolicy{polWithMax}, baseTime)
		if !res.Allowed {
			t.Fatalf("Evaluate(unbounded candidate with maxSeconds) = %+v, want Allowed=true", res)
		}
	})
}

func TestAuditVsEnforceSeparation(t *testing.T) {
	now := time.Date(2026, 12, 30, 12, 0, 0, 0, time.UTC)
	lqScope := NewInFlightScopeKey(kueuealpha.PolicyTargetKindLocalQueue, "ns", "lq-1")
	cqScope := NewInFlightScopeKey(kueuealpha.PolicyTargetKindClusterQueue, "", "cq-1")

	acc := NewInFlightAccounting()
	running := makeTestWorkload("ns", "running", "uid-r", "lq-1", "",
		corev1.ResourceList{testGPUResource: resource.MustParse("4")},
		1, ptr.To[int32](1000), nil, &now) // 4000 GPU-s
	acc.AddWorkload(running, []InFlightScopeKey{lqScope, cqScope})

	cand := makeTestWorkload("ns", "cand", "uid-c", "lq-1", "",
		corev1.ResourceList{testGPUResource: resource.MustParse("2")},
		1, ptr.To[int32](1000), nil, nil) // 2000 GPU-s (projected 6000)

	// Audit violated (limit 5000), Enforce passes (limit 10000) -> Allowed=true, 1 AuditViolation.
	res := acc.Evaluate(cand, []ScopedInFlightPolicy{
		{
			PolicyName:      "audit-lq",
			Scope:           lqScope,
			EnforcementMode: kueuealpha.EnforcementModeAudit,
			Limits:          []kueuealpha.ResourceTimeLimit{{Name: testGPUResource, LimitSeconds: 5000}},
		},
		{
			PolicyName:      "enforce-cq",
			Scope:           cqScope,
			EnforcementMode: kueuealpha.EnforcementModeEnforce,
			Limits:          []kueuealpha.ResourceTimeLimit{{Name: testGPUResource, LimitSeconds: 10000}},
		},
	}, now)
	if !res.Allowed || res.Reason != "" || res.Message != "" {
		t.Fatalf("Audit-only breach should allow admission: %+v", res)
	}
	if len(res.EnforceViolations) != 0 || len(res.AuditViolations) != 1 {
		t.Fatalf("expected 0 enforce and 1 audit violation, got enforce=%d audit=%d", len(res.EnforceViolations), len(res.AuditViolations))
	}
	if res.AuditViolations[0].PolicyName != "audit-lq" || res.AuditViolations[0].EnforcementMode != kueuealpha.EnforcementModeAudit {
		t.Fatalf("unexpected audit violation: %+v", res.AuditViolations[0])
	}

	// Both Audit and Enforce violated -> Allowed=false, both slices independently populated.
	resBoth := acc.Evaluate(cand, []ScopedInFlightPolicy{
		{
			PolicyName:      "audit-lq",
			Scope:           lqScope,
			EnforcementMode: kueuealpha.EnforcementModeAudit,
			Limits:          []kueuealpha.ResourceTimeLimit{{Name: testGPUResource, LimitSeconds: 5000}},
		},
		{
			PolicyName:      "enforce-cq",
			Scope:           cqScope,
			EnforcementMode: kueuealpha.EnforcementModeEnforce,
			Limits:          []kueuealpha.ResourceTimeLimit{{Name: testGPUResource, LimitSeconds: 5500}},
		},
	}, now)
	if resBoth.Allowed || resBoth.Reason != constants.InFlightWalltimeLimitExceeded {
		t.Fatalf("expected Enforce breach to deny: %+v", resBoth)
	}
	if len(resBoth.EnforceViolations) != 1 || len(resBoth.AuditViolations) != 1 {
		t.Fatalf("expected 1 enforce and 1 audit violation, got enforce=%d audit=%d", len(resBoth.EnforceViolations), len(resBoth.AuditViolations))
	}
	if strings.Contains(resBoth.Message, "audit-lq") || !strings.Contains(resBoth.Message, "enforce-cq") {
		t.Errorf("Message should report only Enforce violations, got %q", resBoth.Message)
	}
}

func TestBurnDownDeltaTCalculation(t *testing.T) {
	now := time.Date(2026, 12, 30, 12, 0, 0, 0, time.UTC)
	scope := NewInFlightScopeKey(kueuealpha.PolicyTargetKindLocalQueue, "team-ml", "h100")

	t.Run("EDD example exact hours and message formatting", func(t *testing.T) {
		// EDD example: committed=1980h (33 GPUs * 60h), candidate=96h (4 GPUs * 24h), limit=2048h, excess=28h.
		// activeTRES = 33 GPUs => 28h / 33 = 100800 / 33 = 3054.5454...s => ceil = 3055s.
		acc := NewInFlightAccounting()
		running := makeTestWorkload("team-ml", "run", "uid-r", "h100", "",
			corev1.ResourceList{testGPUResource: resource.MustParse("33")},
			1, ptr.To[int32](60*3600), nil, &now)
		acc.AddWorkload(running, []InFlightScopeKey{scope})

		cand := makeTestWorkload("team-ml", "cand", "uid-c", "h100", "",
			corev1.ResourceList{testGPUResource: resource.MustParse("4")},
			1, ptr.To[int32](24*3600), nil, nil)

		pol := ScopedInFlightPolicy{
			PolicyName:      "standard-tenant-queues",
			Scope:           scope,
			EnforcementMode: kueuealpha.EnforcementModeEnforce,
			Limits:          []kueuealpha.ResourceTimeLimit{{Name: testGPUResource, LimitSeconds: 2048 * 3600}},
		}

		res := acc.Evaluate(cand, []ScopedInFlightPolicy{pol}, now)
		if res.Allowed || len(res.EnforceViolations) != 1 {
			t.Fatalf("Evaluate(EDD example) = %+v, want denied", res)
		}
		v := res.EnforceViolations[0]
		if !v.CanBurnDown || v.DeltaT != 3055*time.Second {
			t.Fatalf("DeltaT = (%v, CanBurnDown=%v), want (3055s, true)", v.DeltaT, v.CanBurnDown)
		}
		wantSubstr := "In-flight nvidia.com/gpu 1980h + 96h exceeds 2048h limit"
		if !strings.Contains(v.Message, wantSubstr) || !strings.Contains(v.Message, "retrying when 28h clears") {
			t.Errorf("unexpected EDD diagnostic message: %q", v.Message)
		}
	})

	t.Run("fractional ceiling rounding and exact boundary", func(t *testing.T) {
		acc := NewInFlightAccounting()
		// 3 GPUs running for 100s = 300 GPU-s.
		running := makeTestWorkload("team-ml", "run", "uid-r", "h100", "",
			corev1.ResourceList{testGPUResource: resource.MustParse("3")},
			1, ptr.To[int32](100), nil, &now)
		acc.AddWorkload(running, []InFlightScopeKey{scope})

		// Candidate = 1 GPU * 110s = 110 GPU-s. Projected = 410 GPU-s. Limit = 400 GPU-s => excess = 10 GPU-s.
		// ceil(10 / 3) = 4s (not floor 3s!).
		cand := makeTestWorkload("team-ml", "cand", "uid-c", "h100", "",
			corev1.ResourceList{testGPUResource: resource.MustParse("1")},
			1, ptr.To[int32](110), nil, nil)
		pol := ScopedInFlightPolicy{
			PolicyName:      "p",
			Scope:           scope,
			EnforcementMode: kueuealpha.EnforcementModeEnforce,
			Limits:          []kueuealpha.ResourceTimeLimit{{Name: testGPUResource, LimitSeconds: 400}},
		}

		res := acc.Evaluate(cand, []ScopedInFlightPolicy{pol}, now)
		if res.Allowed || len(res.EnforceViolations) != 1 {
			t.Fatalf("expected denial, got %+v", res)
		}
		v := res.EnforceViolations[0]
		if !v.CanBurnDown || v.DeltaT != 4*time.Second {
			t.Fatalf("ceil(10/3) = (%v, CanBurnDown=%v), want (4s, true)", v.DeltaT, v.CanBurnDown)
		}

		// Verify mathematically: at now + 3s it MUST still be denied; at now + 4s it MUST be allowed!
		if res3 := acc.Evaluate(cand, []ScopedInFlightPolicy{pol}, now.Add(3*time.Second)); res3.Allowed {
			t.Fatal("at now+3s candidate should still be denied (3*3=9 < 10)")
		}
		if res4 := acc.Evaluate(cand, []ScopedInFlightPolicy{pol}, now.Add(4*time.Second)); !res4.Allowed {
			t.Fatalf("at now+4s candidate should be allowed (3*4=12 >= 10), got %+v", res4)
		}
	})

	t.Run("fractional CPU burn-down ceiling", func(t *testing.T) {
		acc := NewInFlightAccounting()
		// 500m CPU running for 10s = 5 CPU-s.
		running := makeTestWorkload("team-ml", "run-cpu", "uid-rc", "h100", "",
			corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("500m")},
			1, ptr.To[int32](10), nil, &now)
		acc.AddWorkload(running, []InFlightScopeKey{scope})

		// Candidate 800m CPU * 10s = 8 CPU-s. Projected = 13 CPU-s. Limit = 11 CPU-s? Let's make excess = 1.6 CPU-s:
		// Candidate 660m CPU * 10s = 6.6 CPU-s. Projected = 11.6 CPU-s. Limit = 10 CPU-s => excess = 1.6 CPU-s.
		// activeTRES = 0.5 CPU => 1.6 / 0.5 = 3.2s => ceil = 4s.
		cand := makeTestWorkload("team-ml", "cand-cpu", "uid-cc", "h100", "",
			corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("660m")},
			1, ptr.To[int32](10), nil, nil)
		pol := ScopedInFlightPolicy{
			PolicyName:      "p-cpu",
			Scope:           scope,
			EnforcementMode: kueuealpha.EnforcementModeEnforce,
			Limits:          []kueuealpha.ResourceTimeLimit{{Name: corev1.ResourceCPU, LimitSeconds: 10}},
		}
		res := acc.Evaluate(cand, []ScopedInFlightPolicy{pol}, now)
		if res.Allowed || len(res.EnforceViolations) != 1 {
			t.Fatalf("expected denial, got %+v", res)
		}
		if v := res.EnforceViolations[0]; !v.CanBurnDown || v.DeltaT != 4*time.Second {
			t.Fatalf("ceil(1.6/0.5) = (%v, CanBurnDown=%v), want (4s, true)", v.DeltaT, v.CanBurnDown)
		}
	})

	t.Run("activeTRES == 0 guard prevents divide-by-zero", func(t *testing.T) {
		acc := NewInFlightAccounting()
		// Empty scope: activeTRES == 0, committed == 0, candidate == 5000 > limit 1000.
		cand := makeTestWorkload("team-ml", "huge", "uid-h", "h100", "",
			corev1.ResourceList{testGPUResource: resource.MustParse("5")},
			1, ptr.To[int32](1000), nil, nil)
		pol := ScopedInFlightPolicy{
			PolicyName:      "p-zero-active",
			Scope:           scope,
			EnforcementMode: kueuealpha.EnforcementModeEnforce,
			Limits:          []kueuealpha.ResourceTimeLimit{{Name: testGPUResource, LimitSeconds: 1000}},
		}
		res := acc.Evaluate(cand, []ScopedInFlightPolicy{pol}, now)
		if res.Allowed || len(res.EnforceViolations) != 1 {
			t.Fatalf("expected denial when candidate > limit with activeTRES=0, got %+v", res)
		}
		v := res.EnforceViolations[0]
		if v.CanBurnDown || v.DeltaT != 0 || v.ActiveTRES != 0 {
			t.Fatalf("expected CanBurnDown=false, DeltaT=0, ActiveTRES=0; got %+v", v)
		}
	})

	t.Run("oversized candidate with activeTRES > 0 sets CanBurnDown=false", func(t *testing.T) {
		acc := NewInFlightAccounting()
		running := makeTestWorkload("team-ml", "run", "uid-r", "h100", "",
			corev1.ResourceList{testGPUResource: resource.MustParse("2")},
			1, ptr.To[int32](100), nil, &now)
		acc.AddWorkload(running, []InFlightScopeKey{scope})

		// Candidate alone (1500) exceeds limit (1000), so burning down active jobs can never make it fit.
		cand := makeTestWorkload("team-ml", "oversized", "uid-o", "h100", "",
			corev1.ResourceList{testGPUResource: resource.MustParse("3")},
			1, ptr.To[int32](500), nil, nil)
		pol := ScopedInFlightPolicy{
			PolicyName:      "p",
			Scope:           scope,
			EnforcementMode: kueuealpha.EnforcementModeEnforce,
			Limits:          []kueuealpha.ResourceTimeLimit{{Name: testGPUResource, LimitSeconds: 1000}},
		}
		res := acc.Evaluate(cand, []ScopedInFlightPolicy{pol}, now)
		if res.Allowed || len(res.EnforceViolations) != 1 {
			t.Fatalf("expected denial, got %+v", res)
		}
		if v := res.EnforceViolations[0]; v.CanBurnDown || v.DeltaT != 0 {
			t.Fatalf("oversized candidate should have CanBurnDown=false, DeltaT=0; got %+v", v)
		}
	})

	t.Run("candidate not requesting limited resource is not blocked", func(t *testing.T) {
		acc := NewInFlightAccounting()
		running := makeTestWorkload("team-ml", "run-gpu", "uid-rg", "h100", "",
			corev1.ResourceList{testGPUResource: resource.MustParse("10")},
			1, ptr.To[int32](1000), nil, &now) // 10000 GPU-s > limit 5000
		acc.AddWorkload(running, []InFlightScopeKey{scope})

		candCPUOnly := makeTestWorkload("team-ml", "cpu-only", "uid-co", "h100", "",
			corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("4")},
			1, ptr.To[int32](1000), nil, nil)
		pol := ScopedInFlightPolicy{
			PolicyName:      "gpu-cap",
			Scope:           scope,
			EnforcementMode: kueuealpha.EnforcementModeEnforce,
			Limits:          []kueuealpha.ResourceTimeLimit{{Name: testGPUResource, LimitSeconds: 5000}},
		}
		if res := acc.Evaluate(candCPUOnly, []ScopedInFlightPolicy{pol}, now); !res.Allowed {
			t.Fatalf("CPU-only workload should not be blocked by GPU inFlightLimit: %+v", res)
		}
	})
}

func TestCycleOverlaySpeculativeIsolationAndConcurrency(t *testing.T) {
	now := time.Date(2026, 12, 30, 12, 0, 0, 0, time.UTC)
	cqScope := NewInFlightScopeKey(kueuealpha.PolicyTargetKindClusterQueue, "", "cq-1")
	lqScope := NewInFlightScopeKey(kueuealpha.PolicyTargetKindLocalQueue, "ns", "lq-1")

	base := NewInFlightAccounting()
	admitted := makeTestWorkload("ns", "base-wl", "uid-base", "lq-1", "",
		corev1.ResourceList{testGPUResource: resource.MustParse("6")},
		1, ptr.To[int32](100), nil, &now) // 600 GPU-s
	base.AddWorkload(admitted, []InFlightScopeKey{lqScope, cqScope})

	provider := func(wl *kueuebeta.Workload, cqName kueuebeta.ClusterQueueReference) []ScopedInFlightPolicy {
		return []ScopedInFlightPolicy{
			{
				PolicyName:      "lq-pol",
				Scope:           NewInFlightScopeKey(kueuealpha.PolicyTargetKindLocalQueue, wl.Namespace, wl.Spec.QueueName),
				EnforcementMode: kueuealpha.EnforcementModeEnforce,
				Limits:          []kueuealpha.ResourceTimeLimit{{Name: testGPUResource, LimitSeconds: 1000}},
			},
			{
				PolicyName:      "cq-pol",
				Scope:           NewInFlightScopeKey(kueuealpha.PolicyTargetKindClusterQueue, "", string(cqName)),
				EnforcementMode: kueuealpha.EnforcementModeEnforce,
				Limits:          []kueuealpha.ResourceTimeLimit{{Name: testGPUResource, LimitSeconds: 1000}},
			},
		}
	}

	eval := NewInFlightEvaluator(base, provider)
	view := eval.NewCycleView(now)

	// cand1 (300 GPU-s): 600 + 300 = 900 <= 1000 -> Allowed; then speculatively admitted.
	cand1 := makeTestWorkload("ns", "cand-1", "uid-c1", "lq-1", "",
		corev1.ResourceList{testGPUResource: resource.MustParse("3")},
		1, ptr.To[int32](100), nil, nil)
	if res := view.Evaluate(cand1, "cq-1", now); !res.Allowed {
		t.Fatalf("cand1 should be allowed: %+v", res)
	}
	view.RecordAdmitted(cand1, "cq-1", now)

	// cand2 (200 GPU-s): 900 + 200 = 1100 > 1000 -> Denied in cycle view!
	// Active TRES in cycle view is 6 (base) + 3 (cand1) = 9 GPUs; excess = 100 => ceil(100/9) = 12s.
	cand2 := makeTestWorkload("ns", "cand-2", "uid-c2", "lq-1", "",
		corev1.ResourceList{testGPUResource: resource.MustParse("2")},
		1, ptr.To[int32](100), nil, nil)
	res2 := view.Evaluate(cand2, "cq-1", now)
	if res2.Allowed || len(res2.EnforceViolations) != 2 {
		t.Fatalf("cand2 should be denied on both LQ and CQ in cycle overlay: %+v", res2)
	}
	if res2.EnforceViolations[0].DeltaT != 12*time.Second || !res2.EnforceViolations[0].CanBurnDown {
		t.Fatalf("cand2 burn-down in overlay = (%v, %v), want (12s, true)", res2.EnforceViolations[0].DeltaT, res2.EnforceViolations[0].CanBurnDown)
	}

	// cand3 (100 GPU-s): BestEffortFIFO short-job bypass! 900 + 100 == 1000 -> Allowed!
	cand3 := makeTestWorkload("ns", "cand-3", "uid-c3", "lq-1", "",
		corev1.ResourceList{testGPUResource: resource.MustParse("1")},
		1, ptr.To[int32](100), nil, nil)
	if res3 := view.Evaluate(cand3, "cq-1", now); !res3.Allowed {
		t.Fatalf("short job cand3 should fit remaining 100 GPU-s headroom: %+v", res3)
	}

	// CRITICAL: Base accounting state MUST remain completely untouched by speculative RecordAdmitted!
	if got := base.Committed(lqScope, testGPUResource, now); got != 600 {
		t.Fatalf("base Committed(lqScope) mutated to %v, want 600", got)
	}
	if got := base.Committed(cqScope, testGPUResource, now); got != 600 {
		t.Fatalf("base Committed(cqScope) mutated to %v, want 600", got)
	}
	if resBase := base.Evaluate(cand2, provider(cand2, "cq-1"), now); !resBase.Allowed {
		t.Fatalf("base Evaluate(cand2) should still be allowed (600+200<=1000), got %+v", resBase)
	}

	// Concurrent NewCycleView + Evaluate + RecordAdmitted against shared read-only base under -race.
	var wg sync.WaitGroup
	for g := range 8 {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			v := eval.NewCycleView(now)
			w := makeTestWorkload("ns", fmt.Sprintf("conc-%d", id), fmt.Sprintf("uid-conc-%d", id), "lq-1", "",
				corev1.ResourceList{testGPUResource: resource.MustParse("2")},
				1, ptr.To[int32](100), nil, nil)
			if r := v.Evaluate(w, "cq-1", now); !r.Allowed {
				t.Errorf("goroutine %d: first Evaluate failed: %+v", id, r)
			}
			v.RecordAdmitted(w, "cq-1", now)
			w2 := makeTestWorkload("ns", fmt.Sprintf("conc2-%d", id), fmt.Sprintf("uid-conc2-%d", id), "lq-1", "",
				corev1.ResourceList{testGPUResource: resource.MustParse("3")},
				1, ptr.To[int32](100), nil, nil)
			if r := v.Evaluate(w2, "cq-1", now); r.Allowed {
				t.Errorf("goroutine %d: second Evaluate should exceed (800+300>1000)", id)
			}
		}(g)
	}
	wg.Wait()

	// Base still 600 after all concurrent overlays.
	if got := base.Committed(cqScope, testGPUResource, now); got != 600 {
		t.Fatalf("base Committed after concurrent overlays = %v, want 600", got)
	}
}

func TestIdempotentAddUpdateRemove(t *testing.T) {
	now := time.Date(2026, 12, 30, 12, 0, 0, 0, time.UTC)
	scope1 := NewInFlightScopeKey(kueuealpha.PolicyTargetKindLocalQueue, "ns", "lq-1")
	scope2 := NewInFlightScopeKey(kueuealpha.PolicyTargetKindLocalQueue, "ns", "lq-2")

	acc := NewInFlightAccounting()
	wl := makeTestWorkload("ns", "wl-1", "uid-1", "lq-1", "",
		corev1.ResourceList{testGPUResource: resource.MustParse("4")},
		1, ptr.To[int32](1000), nil, &now)

	// Duplicate AddWorkload + duplicate scope in slice must never double-count.
	acc.AddWorkload(wl, []InFlightScopeKey{scope1, scope1})
	acc.AddWorkload(wl, []InFlightScopeKey{scope1})
	if got := acc.Committed(scope1, testGPUResource, now); got != 4000 {
		t.Fatalf("Committed after duplicate AddWorkload = %v, want 4000", got)
	}

	// UpdateWorkload moving from scope1 to scope2 must clear scope1 completely.
	acc.UpdateWorkload(wl, []InFlightScopeKey{scope2})
	if got := acc.Committed(scope1, testGPUResource, now); got != 0 {
		t.Fatalf("Committed(old scope1) after move = %v, want 0", got)
	}
	if got := acc.Committed(scope2, testGPUResource, now); got != 4000 {
		t.Fatalf("Committed(new scope2) after move = %v, want 4000", got)
	}

	// Purge at expiry, then RemoveWorkload must be a safe no-op (no negative accumulator).
	if purged := acc.PurgeExpired(now.Add(1000 * time.Second)); purged != 1 {
		t.Fatalf("PurgeExpired() = %d, want 1", purged)
	}
	acc.RemoveWorkload(wl)
	if got := acc.Committed(scope2, testGPUResource, now.Add(1000*time.Second)); got != 0 {
		t.Fatalf("Committed after purge+remove = %v, want 0", got)
	}

	// Adding a non-admitted workload with same key removes any existing tracked state.
	acc.AddWorkload(wl, []InFlightScopeKey{scope1})
	evicted := wl.DeepCopy()
	evicted.Status.Conditions = nil
	acc.AddWorkload(evicted, []InFlightScopeKey{scope1})
	if got := acc.Committed(scope1, testGPUResource, now); got != 0 {
		t.Fatalf("Committed after non-admitted update = %v, want 0", got)
	}
}

func TestEffectivePolicyInFlightImmutability(t *testing.T) {
	durMax := int32(7200)
	pol := &kueuealpha.WalltimePolicy{
		ObjectMeta: metav1.ObjectMeta{Name: "p-lq"},
		Spec: kueuealpha.WalltimePolicySpec{
			TargetRef: &kueuealpha.PolicyTargetReference{
				Kind:      kueuealpha.PolicyTargetKindLocalQueue,
				Namespace: ptr.To("ns"),
				Name:      "lq-1",
			},
			Duration: &kueuealpha.DurationLimits{MaxSeconds: &durMax},
			InFlightLimit: []kueuealpha.ResourceTimeLimit{
				{Name: testGPUResource, LimitSeconds: 36000},
				{Name: corev1.ResourceCPU, LimitSeconds: 72000},
			},
		},
	}

	eff := ResolveEffectivePolicy(PolicyHierarchy{LocalQueue: pol})
	// Mutate source policy after composition.
	durMax = 1
	pol.Spec.InFlightLimit[0].LimitSeconds = 1

	if len(eff.InFlightPolicies) != 1 {
		t.Fatalf("len(InFlightPolicies) = %d, want 1", len(eff.InFlightPolicies))
	}
	got := eff.InFlightPolicies[0]
	if got.DurationMaxSeconds == nil || *got.DurationMaxSeconds != 7200 {
		t.Fatalf("DurationMaxSeconds mutated to %v, want 7200", got.DurationMaxSeconds)
	}
	// Limits must be sorted deterministically by ResourceName: cpu < nvidia.com/gpu.
	if len(got.Limits) != 2 || got.Limits[0].Name != corev1.ResourceCPU || got.Limits[1].LimitSeconds != 36000 {
		t.Fatalf("unexpected/mutated Limits: %+v", got.Limits)
	}
}
