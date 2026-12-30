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
	"fmt"
	"math"
	"sync"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus/testutil"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/utils/ptr"

	kueuealpha "sigs.k8s.io/kueue/apis/kueue/v1alpha1"
	kueue "sigs.k8s.io/kueue/apis/kueue/v1beta1"
	"sigs.k8s.io/kueue/pkg/constants"
	controllerconstants "sigs.k8s.io/kueue/pkg/controller/constants"
	"sigs.k8s.io/kueue/pkg/features"
	"sigs.k8s.io/kueue/pkg/hierarchy/walltime"
	"sigs.k8s.io/kueue/pkg/metrics"
	utiltesting "sigs.k8s.io/kueue/pkg/util/testing"
)

const testGPUResource corev1.ResourceName = "nvidia.com/gpu"

func enableInFlightGates(t *testing.T) {
	t.Helper()
	features.SetFeatureGateDuringTest(t, features.WalltimePolicy, true)
	features.SetFeatureGateDuringTest(t, features.InFlightResourceTimeQuotas, true)
}

func newTestCacheWithFakeClient(t *testing.T, cqs ...*kueue.ClusterQueue) *Cache {
	t.Helper()
	cl := utiltesting.NewClientBuilder().Build()
	c := New(cl)
	ctx := context.Background()
	for _, cq := range cqs {
		if err := c.AddClusterQueue(ctx, cq); err != nil {
			t.Fatalf("AddClusterQueue(%q) failed: %v", cq.Name, err)
		}
	}
	return c
}

func makeTestCQ(name, cohort string, labels map[string]string) *kueue.ClusterQueue {
	cq := utiltesting.MakeClusterQueue(name).
		Cohort(cohort).
		ResourceGroup(
			*utiltesting.MakeFlavorQuotas("default").
				Resource(corev1.ResourceCPU, "100").
				Resource(testGPUResource, "64").
				Obj(),
		).
		Obj()
	if labels != nil {
		cq.Labels = labels
	}
	return cq
}

func makeTargetRefPolicy(
	name string,
	kind kueuealpha.PolicyTargetKind,
	ns, targetName string,
	mode kueuealpha.EnforcementMode,
	limits ...kueuealpha.ResourceTimeLimit,
) *kueuealpha.WalltimePolicy {
	ref := &kueuealpha.PolicyTargetReference{
		Kind: kind,
		Name: targetName,
	}
	if ns != "" {
		ref.Namespace = ptr.To(ns)
	}
	return &kueuealpha.WalltimePolicy{
		ObjectMeta: metav1.ObjectMeta{Name: name},
		Spec: kueuealpha.WalltimePolicySpec{
			TargetRef:       ref,
			EnforcementMode: ptr.To(mode),
			Duration: &kueuealpha.DurationLimits{
				DefaultSeconds: ptr.To[int32](3600),
			},
			InFlightLimit: limits,
		},
	}
}

func makeTargetSelectorPolicy(
	name string,
	kind kueuealpha.PolicyTargetKind,
	matchLabels map[string]string,
	mode kueuealpha.EnforcementMode,
	limits ...kueuealpha.ResourceTimeLimit,
) *kueuealpha.WalltimePolicy {
	return &kueuealpha.WalltimePolicy{
		ObjectMeta: metav1.ObjectMeta{Name: name},
		Spec: kueuealpha.WalltimePolicySpec{
			TargetSelector: &kueuealpha.PolicyTargetSelector{
				Kind: kind,
				LabelSelector: metav1.LabelSelector{
					MatchLabels: matchLabels,
				},
			},
			EnforcementMode: ptr.To(mode),
			Duration: &kueuealpha.DurationLimits{
				DefaultSeconds: ptr.To[int32](3600),
			},
			InFlightLimit: limits,
		},
	}
}

func makeAdmittedWorkload(
	name, ns, lq, cq string,
	uid types.UID,
	gpuQty string,
	maxExecSec *int32,
	admittedAt time.Time,
	accumPastSec *int32,
) *kueue.Workload {
	return &kueue.Workload{
		ObjectMeta: metav1.ObjectMeta{
			Name:      name,
			Namespace: ns,
			UID:       uid,
		},
		Spec: kueue.WorkloadSpec{
			QueueName:                   lq,
			MaximumExecutionTimeSeconds: maxExecSec,
			PodSets: []kueue.PodSet{
				{
					Name:  "main",
					Count: 1,
					Template: corev1.PodTemplateSpec{
						Spec: corev1.PodSpec{
							Containers: []corev1.Container{
								{
									Name: "worker",
									Resources: corev1.ResourceRequirements{
										Requests: corev1.ResourceList{
											testGPUResource: resource.MustParse(gpuQty),
										},
									},
								},
							},
						},
					},
				},
			},
		},
		Status: kueue.WorkloadStatus{
			AccumulatedPastExexcutionTimeSeconds: accumPastSec,
			Admission: &kueue.Admission{
				ClusterQueue: kueue.ClusterQueueReference(cq),
				PodSetAssignments: []kueue.PodSetAssignment{
					{
						Name:  "main",
						Count: ptr.To[int32](1),
						Flavors: map[corev1.ResourceName]kueue.ResourceFlavorReference{
							testGPUResource: "default",
						},
						ResourceUsage: corev1.ResourceList{
							testGPUResource: resource.MustParse(gpuQty),
						},
					},
				},
			},
			Conditions: []metav1.Condition{
				{
					Type:               kueue.WorkloadQuotaReserved,
					Status:             metav1.ConditionTrue,
					LastTransitionTime: metav1.NewTime(admittedAt),
					Reason:             "QuotaReserved",
				},
				{
					Type:               kueue.WorkloadAdmitted,
					Status:             metav1.ConditionTrue,
					LastTransitionTime: metav1.NewTime(admittedAt),
					Reason:             "Admitted",
				},
			},
		},
	}
}

func makeCandidateWorkload(
	name, ns, lq string,
	gpuQty string,
	maxExecSec *int32,
	accumPastSec *int32,
) *kueue.Workload {
	return &kueue.Workload{
		ObjectMeta: metav1.ObjectMeta{
			Name:      name,
			Namespace: ns,
			UID:       types.UID("cand-" + ns + "-" + name),
		},
		Spec: kueue.WorkloadSpec{
			QueueName:                   lq,
			MaximumExecutionTimeSeconds: maxExecSec,
			PodSets: []kueue.PodSet{
				{
					Name:  "main",
					Count: 1,
					Template: corev1.PodTemplateSpec{
						Spec: corev1.PodSpec{
							Containers: []corev1.Container{
								{
									Name: "worker",
									Resources: corev1.ResourceRequirements{
										Requests: corev1.ResourceList{
											testGPUResource: resource.MustParse(gpuQty),
										},
									},
								},
							},
						},
					},
				},
			},
		},
		Status: kueue.WorkloadStatus{
			AccumulatedPastExexcutionTimeSeconds: accumPastSec,
		},
	}
}

func assertFloatNear(t *testing.T, label string, got, want float64) {
	t.Helper()
	if math.Abs(got-want) > 1e-6 {
		t.Fatalf("%s: got %v, want %v", label, got, want)
	}
}

func TestCacheInFlightWorkloadLifecycle(t *testing.T) {
	enableInFlightGates(t)
	metrics.Reset()
	t.Cleanup(metrics.Reset)

	t0 := time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC)
	cq := makeTestCQ("cq-main", "cohort-a", nil)
	c := newTestCacheWithFakeClient(t, cq)

	lqScope := walltime.NewInFlightScopeKey(kueuealpha.PolicyTargetKindLocalQueue, "team-a", "lq-1")
	cqScope := walltime.NewInFlightScopeKey(kueuealpha.PolicyTargetKindClusterQueue, "", "cq-main")
	cohortScope := walltime.NewInFlightScopeKey(kueuealpha.PolicyTargetKindCohort, "", "cohort-a")
	wpcScope := walltime.NewInFlightScopeKey(kueuealpha.PolicyTargetKindWorkloadPriorityClass, "", "qos-gold")

	wl := makeAdmittedWorkload("wl-1", "team-a", "lq-1", "cq-main", "uid-wl-1", "4", ptr.To[int32](3600), t0, nil)
	wl.Spec.PriorityClassSource = constants.WorkloadPriorityClassSource
	wl.Spec.PriorityClassName = "qos-gold"

	// 1. AssumeWorkload tracks the workload across all 4 scopes.
	if err := c.AssumeWorkload(wl); err != nil {
		t.Fatalf("AssumeWorkload failed: %v", err)
	}
	wantInitial := 4.0 * 3600.0
	for _, scope := range []walltime.InFlightScopeKey{lqScope, cqScope, cohortScope, wpcScope} {
		assertFloatNear(t, "after AssumeWorkload "+scope.String(), c.InFlightCommitted(scope, testGPUResource, t0), wantInitial)
	}

	// 2. ForgetWorkload clears committed resource-seconds back to 0.
	if err := c.ForgetWorkload(wl); err != nil {
		t.Fatalf("ForgetWorkload failed: %v", err)
	}
	for _, scope := range []walltime.InFlightScopeKey{lqScope, cqScope, cohortScope, wpcScope} {
		assertFloatNear(t, "after ForgetWorkload "+scope.String(), c.InFlightCommitted(scope, testGPUResource, t0), 0)
	}

	// 3. Assume -> AddOrUpdateWorkload (watch confirmation) must NOT double-count.
	if err := c.AssumeWorkload(wl); err != nil {
		t.Fatalf("second AssumeWorkload failed: %v", err)
	}
	if !c.AddOrUpdateWorkload(wl.DeepCopy()) {
		t.Fatal("AddOrUpdateWorkload returned false, want true")
	}
	if !c.AddOrUpdateWorkload(wl.DeepCopy()) {
		t.Fatal("idempotent AddOrUpdateWorkload returned false, want true")
	}
	for _, scope := range []walltime.InFlightScopeKey{lqScope, cqScope, cohortScope, wpcScope} {
		assertFloatNear(t, "after Assume+AddOrUpdate "+scope.String(), c.InFlightCommitted(scope, testGPUResource, t0), wantInitial)
	}

	// 4. Mid-execution decay check at t0 + 900s: 4 GPUs * 2700s = 10800.
	assertFloatNear(t, "mid-run decay", c.InFlightCommitted(cqScope, testGPUResource, t0.Add(900*time.Second)), 4.0*2700.0)

	// 5. UpdateWorkload marking Evicted=True immediately releases in-flight accounting.
	evictedWl := wl.DeepCopy()
	evictedWl.Status.Conditions = append(evictedWl.Status.Conditions, metav1.Condition{
		Type:               kueue.WorkloadEvicted,
		Status:             metav1.ConditionTrue,
		LastTransitionTime: metav1.NewTime(t0.Add(900 * time.Second)),
		Reason:             kueue.WorkloadEvictedByPreemption,
	})
	if err := c.UpdateWorkload(wl, evictedWl); err != nil {
		t.Fatalf("UpdateWorkload(evicted) failed: %v", err)
	}
	for _, scope := range []walltime.InFlightScopeKey{lqScope, cqScope, cohortScope, wpcScope} {
		assertFloatNear(t, "after Evicted update "+scope.String(), c.InFlightCommitted(scope, testGPUResource, t0.Add(900*time.Second)), 0)
	}

	// 6. AddOrUpdateWorkload marking Finished=True also removes in-flight accounting.
	if !c.AddOrUpdateWorkload(wl.DeepCopy()) {
		t.Fatal("re-add AddOrUpdateWorkload failed")
	}
	finishedWl := wl.DeepCopy()
	finishedWl.Status.Conditions = append(finishedWl.Status.Conditions, metav1.Condition{
		Type:               kueue.WorkloadFinished,
		Status:             metav1.ConditionTrue,
		LastTransitionTime: metav1.NewTime(t0.Add(1200 * time.Second)),
		Reason:             "Succeeded",
	})
	if !c.AddOrUpdateWorkload(finishedWl) {
		t.Fatal("AddOrUpdateWorkload(finished) returned false")
	}
	assertFloatNear(t, "after Finished update", c.InFlightCommitted(cqScope, testGPUResource, t0.Add(1200*time.Second)), 0)

	// 7. Re-add active workload and delete it with UID stripped to verify CQ lookup cleanup.
	if !c.AddOrUpdateWorkload(wl.DeepCopy()) {
		t.Fatal("re-add AddOrUpdateWorkload failed")
	}
	assertFloatNear(t, "after re-add", c.InFlightCommitted(cqScope, testGPUResource, t0), wantInitial)

	wlNoUID := wl.DeepCopy()
	wlNoUID.UID = ""
	if err := c.DeleteWorkload(wlNoUID); err != nil {
		t.Fatalf("DeleteWorkload failed: %v", err)
	}
	for _, scope := range []walltime.InFlightScopeKey{lqScope, cqScope, cohortScope, wpcScope} {
		assertFloatNear(t, "after DeleteWorkload "+scope.String(), c.InFlightCommitted(scope, testGPUResource, t0), 0)
	}
}

func makeQuotaReservedWorkload(
	name, ns, lq, cq string,
	uid types.UID,
	gpuQty string,
	maxExecSec *int32,
	reservedAt time.Time,
	accumPastSec *int32,
) *kueue.Workload {
	wl := makeAdmittedWorkload(name, ns, lq, cq, uid, gpuQty, maxExecSec, reservedAt, accumPastSec)
	// Keep only QuotaReserved=True (no Admitted=True condition yet), matching a
	// workload awaiting an AdmissionCheck such as ProvisioningRequest.
	wl.Status.Conditions = []metav1.Condition{
		{
			Type:               kueue.WorkloadQuotaReserved,
			Status:             metav1.ConditionTrue,
			LastTransitionTime: metav1.NewTime(reservedAt),
			Reason:             "QuotaReserved",
		},
	}
	return wl
}

func TestCacheInFlightQuotaReservedPendingAdmissionCheck(t *testing.T) {
	enableInFlightGates(t)
	metrics.Reset()
	t.Cleanup(metrics.Reset)

	t0 := time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC)
	cq := makeTestCQ("cq-ac", "cohort-ac-1", nil)
	c := newTestCacheWithFakeClient(t, cq)

	// Cap CQ to 20000 GPU-s: allows one 4-GPU 3600s job (14400 GPU-s), blocks a second (28800 > 20000).
	pol := makeTargetRefPolicy(
		"pol-cq-ac",
		kueuealpha.PolicyTargetKindClusterQueue,
		"",
		"cq-ac",
		kueuealpha.EnforcementModeEnforce,
		kueuealpha.ResourceTimeLimit{Name: testGPUResource, LimitSeconds: 20000},
	)
	if err := c.AddOrUpdateWalltimePolicy(pol); err != nil {
		t.Fatalf("AddOrUpdateWalltimePolicy failed: %v", err)
	}

	cqScope := walltime.NewInFlightScopeKey(kueuealpha.PolicyTargetKindClusterQueue, "", "cq-ac")
	cohort1Scope := walltime.NewInFlightScopeKey(kueuealpha.PolicyTargetKindCohort, "", "cohort-ac-1")
	cohort2Scope := walltime.NewInFlightScopeKey(kueuealpha.PolicyTargetKindCohort, "", "cohort-ac-2")

	// Cycle 1: reserve quota for wl-A while an AdmissionCheck (e.g. ProvisioningRequest) is pending.
	wlA := makeQuotaReservedWorkload("wl-a", "team-a", "lq-1", "cq-ac", "uid-ac-a", "4", ptr.To[int32](3600), t0, nil)
	if err := c.AssumeWorkload(wlA); err != nil {
		t.Fatalf("AssumeWorkload(wlA) failed: %v", err)
	}
	assertFloatNear(t, "committed after AssumeWorkload(QuotaReserved only)", c.InFlightCommitted(cqScope, testGPUResource, t0), 14400)

	// Watch confirmation while still QuotaReserved (not Admitted) must not double-count.
	if !c.AddOrUpdateWorkload(wlA.DeepCopy()) {
		t.Fatal("AddOrUpdateWorkload(wlA) returned false")
	}
	assertFloatNear(t, "committed after AddOrUpdateWorkload(QuotaReserved only)", c.InFlightCommitted(cqScope, testGPUResource, t0), 14400)

	// Cycle 2 at t0 + 60s: NewCycleView must reflect wl-A's commitment and block wl-B.
	tCycle2 := t0.Add(60 * time.Second)
	view2 := c.NewCycleView(tCycle2)
	gotGauge := testutil.ToFloat64(metrics.WalltimeInFlightCommittedResourceSeconds.WithLabelValues("ClusterQueue", "cq-ac", string(testGPUResource)))
	assertFloatNear(t, "gauge while awaiting AdmissionCheck", gotGauge, 14400)

	wlB := makeCandidateWorkload("wl-b", "team-a", "lq-1", "4", ptr.To[int32](3600), nil)
	resB := view2.Evaluate(wlB, "cq-ac", tCycle2)
	if resB.Allowed {
		t.Fatal("wl-B (14400 GPU-s) must be blocked in Cycle 2 while wl-A holds 14400 GPU-s quota reservation (limit 20000)")
	}
	if resB.Reason != constants.InFlightWalltimeLimitExceeded {
		t.Fatalf("got reason %q, want %q", resB.Reason, constants.InFlightWalltimeLimitExceeded)
	}

	// A smaller workload that fits within remaining headroom (14400 + 3600 <= 20000) is still allowed.
	wlSmall := makeCandidateWorkload("wl-small", "team-a", "lq-1", "1", ptr.To[int32](3600), nil)
	if resSmall := view2.Evaluate(wlSmall, "cq-ac", tCycle2); !resSmall.Allowed {
		t.Fatalf("wl-small (3600 GPU-s) should fit alongside wl-A (14400+3600 <= 20000), got: %s", resSmall.Message)
	}

	// Long AdmissionCheck wait (t0 + 7200s > maxExec=3600s): wl-A has not started running yet,
	// so its full commitment must NOT prematurely expire before Admitted=True.
	tLongWait := t0.Add(7200 * time.Second)
	viewLongWait := c.NewCycleView(tLongWait)
	if resBLate := viewLongWait.Evaluate(wlB, "cq-ac", tLongWait); resBLate.Allowed {
		t.Fatal("wl-A must not expire while still awaiting AdmissionCheck; wl-B must remain blocked")
	}

	// Reparenting CQ while wl-A is pending admission moves commitment to the new cohort with zero leak on the old cohort.
	if err := c.UpdateClusterQueue(makeTestCQ("cq-ac", "cohort-ac-2", nil)); err != nil {
		t.Fatalf("UpdateClusterQueue(reparent) failed: %v", err)
	}
	assertFloatNear(t, "old cohort after reparent while pending admission", c.InFlightCommitted(cohort1Scope, testGPUResource, tLongWait), 0)
	assertFloatNear(t, "new cohort after reparent while pending admission", c.InFlightCommitted(cohort2Scope, testGPUResource, tLongWait), 14400)

	// Once AdmissionCheck completes and wl-A transitions to Admitted=True at tAdmit,
	// burn-down begins from tAdmit without double-counting.
	tAdmit := tLongWait
	wlAAdmitted := makeAdmittedWorkload("wl-a", "team-a", "lq-1", "cq-ac", "uid-ac-a", "4", ptr.To[int32](3600), tAdmit, nil)
	if err := c.UpdateWorkload(wlA, wlAAdmitted); err != nil {
		t.Fatalf("UpdateWorkload(admitted) failed: %v", err)
	}
	assertFloatNear(t, "committed at admission transition", c.InFlightCommitted(cqScope, testGPUResource, tAdmit), 14400)
	assertFloatNear(t, "committed midway through run", c.InFlightCommitted(cqScope, testGPUResource, tAdmit.Add(1800*time.Second)), 7200)

	// After 2400s of execution, wl-A has 4*1200 = 4800 GPU-s left -> wl-B (14400) now fits (19200 <= 20000).
	tBurned := tAdmit.Add(2400 * time.Second)
	if resBurned := c.NewCycleView(tBurned).Evaluate(wlB, "cq-ac", tBurned); !resBurned.Allowed {
		t.Fatalf("wl-B should fit once wl-A burns down to 4800 GPU-s, got: %s", resBurned.Message)
	}
	// At tAdmit + 3600s, wl-A expires cleanly.
	assertFloatNear(t, "committed at expiry", c.InFlightCommitted(cqScope, testGPUResource, tAdmit.Add(3600*time.Second)), 0)

	// Verify ForgetWorkload on a QuotaReserved-not-Admitted workload immediately releases commitment.
	wlC := makeQuotaReservedWorkload("wl-c", "team-a", "lq-1", "cq-ac", "uid-ac-c", "4", ptr.To[int32](3600), t0, nil)
	if err := c.AssumeWorkload(wlC); err != nil {
		t.Fatalf("AssumeWorkload(wlC) failed: %v", err)
	}
	assertFloatNear(t, "committed after AssumeWorkload(wlC)", c.InFlightCommitted(cqScope, testGPUResource, tAdmit.Add(3600*time.Second)), 14400)
	if err := c.ForgetWorkload(wlC); err != nil {
		t.Fatalf("ForgetWorkload(wlC) failed: %v", err)
	}
	assertFloatNear(t, "committed after ForgetWorkload(wlC)", c.InFlightCommitted(cqScope, testGPUResource, tAdmit.Add(3600*time.Second)), 0)
}

func TestCacheInFlightPreemptedWorkloadReadmission(t *testing.T) {
	enableInFlightGates(t)
	metrics.Reset()
	t.Cleanup(metrics.Reset)

	t0 := time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC)
	cq := makeTestCQ("cq-preempt", "", nil)
	c := newTestCacheWithFakeClient(t, cq)

	// Cap ClusterQueue to 12000 GPU-seconds (allows 4 GPUs * 2600s = 10400, blocks 4 GPUs * 3600s = 14400).
	pol := makeTargetRefPolicy(
		"pol-cq",
		kueuealpha.PolicyTargetKindClusterQueue,
		"",
		"cq-preempt",
		kueuealpha.EnforcementModeEnforce,
		kueuealpha.ResourceTimeLimit{Name: testGPUResource, LimitSeconds: 12000},
	)
	if err := c.AddOrUpdateWalltimePolicy(pol); err != nil {
		t.Fatalf("AddOrUpdateWalltimePolicy failed: %v", err)
	}

	cqScope := walltime.NewInFlightScopeKey(kueuealpha.PolicyTargetKindClusterQueue, "", "cq-preempt")

	// Initial admission of a 2-GPU 3600s job (7200 GPU-s).
	wl := makeAdmittedWorkload("wl-preempted", "team-a", "lq-1", "cq-preempt", "uid-p1", "2", ptr.To[int32](3600), t0, nil)
	if !c.AddOrUpdateWorkload(wl) {
		t.Fatal("initial AddOrUpdateWorkload failed")
	}
	assertFloatNear(t, "initial committed", c.InFlightCommitted(cqScope, testGPUResource, t0), 7200)

	// Simulate preemption after 1000s of execution.
	if err := c.DeleteWorkload(wl); err != nil {
		t.Fatalf("DeleteWorkload on preemption failed: %v", err)
	}
	assertFloatNear(t, "after preemption removal", c.InFlightCommitted(cqScope, testGPUResource, t0.Add(1000*time.Second)), 0)

	// At t1 = t0 + 1500s, a 4-GPU workload with maxExec=3600s and accumulatedPast=1000s
	// has remaining budget = 2600s -> 4 * 2600 = 10400 <= 12000 (allowed!).
	t1 := t0.Add(1500 * time.Second)
	candReadmit := makeCandidateWorkload("wl-readmit", "team-a", "lq-1", "4", ptr.To[int32](3600), ptr.To[int32](1000))
	candFresh := makeCandidateWorkload("wl-fresh", "team-a", "lq-1", "4", ptr.To[int32](3600), nil)

	view := c.NewCycleView(t1)
	if res := view.Evaluate(candFresh, "cq-preempt", t1); res.Allowed {
		t.Fatal("fresh 4-GPU 3600s candidate (14400 GPU-s) should be blocked by 12000 limit")
	}
	if res := view.Evaluate(candReadmit, "cq-preempt", t1); !res.Allowed {
		t.Fatalf("preempted re-admission candidate (4 * 2600s = 10400 GPU-s) should be allowed, got: %s", res.Message)
	}

	// Re-admit with accumulatedPastExecutionTimeSeconds=1000 at t1.
	readmitted := makeAdmittedWorkload("wl-readmit", "team-a", "lq-1", "cq-preempt", "uid-p2", "4", ptr.To[int32](3600), t1, ptr.To[int32](1000))
	if err := c.AssumeWorkload(readmitted); err != nil {
		t.Fatalf("AssumeWorkload(readmitted) failed: %v", err)
	}

	assertFloatNear(t, "committed at t1", c.InFlightCommitted(cqScope, testGPUResource, t1), 10400)
	assertFloatNear(t, "committed at t1+600s", c.InFlightCommitted(cqScope, testGPUResource, t1.Add(600*time.Second)), 8000)
	// Expires at t1 + 2600s (not t1 + 3600s).
	assertFloatNear(t, "committed at t1+2600s", c.InFlightCommitted(cqScope, testGPUResource, t1.Add(2600*time.Second)), 0)
}

func TestCacheInFlightExpiredPurgingOnNewCycleView(t *testing.T) {
	enableInFlightGates(t)
	metrics.Reset()
	t.Cleanup(metrics.Reset)

	t0 := time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC)
	cq := makeTestCQ("cq-purge", "", nil)
	c := newTestCacheWithFakeClient(t, cq)

	pol := makeTargetRefPolicy(
		"pol-purge",
		kueuealpha.PolicyTargetKindClusterQueue,
		"",
		"cq-purge",
		kueuealpha.EnforcementModeEnforce,
		kueuealpha.ResourceTimeLimit{Name: testGPUResource, LimitSeconds: 5000},
	)
	if err := c.AddOrUpdateWalltimePolicy(pol); err != nil {
		t.Fatalf("AddOrUpdateWalltimePolicy failed: %v", err)
	}

	// Short job: 4 GPUs, 600s (expires at t0 + 600s). Not evicted after expiry!
	wShort := makeAdmittedWorkload("wl-short", "team-a", "lq-1", "cq-purge", "uid-short", "4", ptr.To[int32](600), t0, nil)
	// Long job: 2 GPUs, 3600s (expires at t0 + 3600s).
	wLong := makeAdmittedWorkload("wl-long", "team-a", "lq-1", "cq-purge", "uid-long", "2", ptr.To[int32](3600), t0, nil)

	if !c.AddOrUpdateWorkload(wShort) || !c.AddOrUpdateWorkload(wLong) {
		t.Fatal("failed to add workloads")
	}

	// At t0 + 300s: short = 4*300 = 1200, long = 2*3300 = 6600, total = 7800.
	c.NewCycleView(t0.Add(300 * time.Second))
	gotGauge := testutil.ToFloat64(metrics.WalltimeInFlightCommittedResourceSeconds.WithLabelValues("ClusterQueue", "cq-purge", string(testGPUResource)))
	assertFloatNear(t, "gauge at t0+300s", gotGauge, 7800)

	// Exact boundary t0 + 600s (expiresAt == now): wShort MUST be purged; only wLong (2*3000=6000) remains.
	c.NewCycleView(t0.Add(600 * time.Second))
	gotGauge = testutil.ToFloat64(metrics.WalltimeInFlightCommittedResourceSeconds.WithLabelValues("ClusterQueue", "cq-purge", string(testGPUResource)))
	assertFloatNear(t, "gauge at exact expiry boundary t0+600s", gotGauge, 6000)

	// At t0 + 1800s (wShort is 1200s past expiry and still present in Cache):
	// Committed must be exact 2 * 1800 = 3600 (NO negative term from wShort!).
	// A candidate needing 1500 GPU-s (3600 + 1500 = 5100 > 5000) must be BLOCKED;
	// if wShort had injected -4*1200 = -4800, candidate would have falsely passed!
	tLate := t0.Add(1800 * time.Second)
	viewLate := c.NewCycleView(tLate)
	gotGauge = testutil.ToFloat64(metrics.WalltimeInFlightCommittedResourceSeconds.WithLabelValues("ClusterQueue", "cq-purge", string(testGPUResource)))
	assertFloatNear(t, "gauge at t0+1800s (zero negative term)", gotGauge, 3600)

	candBlock := makeCandidateWorkload("cand-block", "team-a", "lq-1", "1", ptr.To[int32](1500), nil)
	resBlock := viewLate.Evaluate(candBlock, "cq-purge", tLate)
	if resBlock.Allowed {
		t.Fatal("candidate (1500 GPU-s) should be blocked when 3600 + 1500 > 5000; expired workload must not inject negative terms")
	}
	if resBlock.Reason != constants.InFlightWalltimeLimitExceeded {
		t.Fatalf("got reason %q, want %q", resBlock.Reason, constants.InFlightWalltimeLimitExceeded)
	}

	candFit := makeCandidateWorkload("cand-fit", "team-a", "lq-1", "1", ptr.To[int32](1400), nil)
	if resFit := viewLate.Evaluate(candFit, "cq-purge", tLate); !resFit.Allowed {
		t.Fatalf("candidate (1400 GPU-s) should fit (3600 + 1400 == 5000), got: %s", resFit.Message)
	}

	// At t0 + 3600s: both expired -> gauge drops cleanly to 0.
	c.NewCycleView(t0.Add(3600 * time.Second))
	gotGauge = testutil.ToFloat64(metrics.WalltimeInFlightCommittedResourceSeconds.WithLabelValues("ClusterQueue", "cq-purge", string(testGPUResource)))
	assertFloatNear(t, "gauge after all expired", gotGauge, 0)
}

func TestCacheInFlightAllFourScopesAndTargetSelector(t *testing.T) {
	enableInFlightGates(t)
	metrics.Reset()
	t.Cleanup(metrics.Reset)

	t0 := time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC)

	// Build 2-level cohort hierarchy:
	//   cq-1, cq-2 -> cohort-child -> cohort-root
	cq1 := makeTestCQ("cq-1", "cohort-child", map[string]string{"env": "prod"})
	cq2 := makeTestCQ("cq-2", "cohort-child", map[string]string{"env": "prod"})
	c := newTestCacheWithFakeClient(t, cq1, cq2)

	if err := c.AddOrUpdateCohort(&kueuealpha.Cohort{
		ObjectMeta: metav1.ObjectMeta{Name: "cohort-root", Labels: map[string]string{"org": "ml"}},
	}); err != nil {
		t.Fatalf("AddOrUpdateCohort(root) failed: %v", err)
	}
	if err := c.AddOrUpdateCohort(&kueuealpha.Cohort{
		ObjectMeta: metav1.ObjectMeta{Name: "cohort-child", Labels: map[string]string{"team": "train"}},
		Spec:       kueuealpha.CohortSpec{Parent: "cohort-root"},
	}); err != nil {
		t.Fatalf("AddOrUpdateCohort(child) failed: %v", err)
	}

	// Two LocalQueues matching the same targetSelector (tier=standard) must have independent budgets.
	lqA := &kueue.LocalQueue{
		ObjectMeta: metav1.ObjectMeta{Name: "lq-a", Namespace: "team-a", Labels: map[string]string{"tier": "standard"}},
		Spec:       kueue.LocalQueueSpec{ClusterQueue: "cq-1"},
	}
	lqB := &kueue.LocalQueue{
		ObjectMeta: metav1.ObjectMeta{Name: "lq-b", Namespace: "team-b", Labels: map[string]string{"tier": "standard"}},
		Spec:       kueue.LocalQueueSpec{ClusterQueue: "cq-1"},
	}
	if err := c.AddLocalQueue(lqA); err != nil {
		t.Fatalf("AddLocalQueue(lqA) failed: %v", err)
	}
	if err := c.AddLocalQueue(lqB); err != nil {
		t.Fatalf("AddLocalQueue(lqB) failed: %v", err)
	}

	// WorkloadPriorityClass with labels for targetSelector matching.
	wpcBatch := &kueue.WorkloadPriorityClass{
		ObjectMeta: metav1.ObjectMeta{Name: "qos-batch", Labels: map[string]string{"qos": "batch"}},
		Value:      100,
	}
	c.AddOrUpdateWorkloadPriorityClass(wpcBatch)

	// Policies for all 4 scope kinds:
	polLQ := makeTargetSelectorPolicy(
		"pol-lq-selector",
		kueuealpha.PolicyTargetKindLocalQueue,
		map[string]string{"tier": "standard"},
		kueuealpha.EnforcementModeEnforce,
		kueuealpha.ResourceTimeLimit{Name: testGPUResource, LimitSeconds: 10000},
	)
	polCQ := makeTargetSelectorPolicy(
		"pol-cq-selector",
		kueuealpha.PolicyTargetKindClusterQueue,
		map[string]string{"env": "prod"},
		kueuealpha.EnforcementModeEnforce,
		kueuealpha.ResourceTimeLimit{Name: testGPUResource, LimitSeconds: 20000},
	)
	polCohortRoot := makeTargetRefPolicy(
		"pol-cohort-root",
		kueuealpha.PolicyTargetKindCohort,
		"",
		"cohort-root",
		kueuealpha.EnforcementModeEnforce,
		kueuealpha.ResourceTimeLimit{Name: testGPUResource, LimitSeconds: 25000},
	)
	polWPC := makeTargetSelectorPolicy(
		"pol-wpc-selector",
		kueuealpha.PolicyTargetKindWorkloadPriorityClass,
		map[string]string{"qos": "batch"},
		kueuealpha.EnforcementModeEnforce,
		kueuealpha.ResourceTimeLimit{Name: testGPUResource, LimitSeconds: 15000},
	)

	for _, pol := range []*kueuealpha.WalltimePolicy{polLQ, polCQ, polCohortRoot, polWPC} {
		if err := c.AddOrUpdateWalltimePolicy(pol); err != nil {
			t.Fatalf("AddOrUpdateWalltimePolicy(%q) failed: %v", pol.Name, err)
		}
	}

	// Admit 1 workload in team-a/lq-a on cq-1 with qos-batch: 8 GPUs * 1000s = 8000 GPU-s.
	wl1 := makeAdmittedWorkload("wl-1", "team-a", "lq-a", "cq-1", "uid-1", "8", ptr.To[int32](1000), t0, nil)
	wl1.Spec.PriorityClassSource = constants.WorkloadPriorityClassSource
	wl1.Spec.PriorityClassName = "qos-batch"
	if !c.AddOrUpdateWorkload(wl1) {
		t.Fatal("AddOrUpdateWorkload(wl1) failed")
	}

	view := c.NewCycleView(t0)

	// (a) LocalQueue independent per-object scoping:
	candLQA := makeCandidateWorkload("cand-lqa", "team-a", "lq-a", "3", ptr.To[int32](1000), nil)
	resLQA := view.Evaluate(candLQA, "cq-1", t0)
	if resLQA.Allowed {
		t.Fatal("candidate in team-a/lq-a should be blocked by lq-a's 10000 limit")
	}
	if len(resLQA.EnforceViolations) != 1 || resLQA.EnforceViolations[0].Scope.Kind != kueuealpha.PolicyTargetKindLocalQueue {
		t.Fatalf("expected single LocalQueue violation, got %+v", resLQA.EnforceViolations)
	}

	// Same 3000 GPU-s candidate in team-b/lq-b MUST PASS (independent per-object budget).
	candLQB := makeCandidateWorkload("cand-lqb", "team-b", "lq-b", "3", ptr.To[int32](1000), nil)
	if resLQB := view.Evaluate(candLQB, "cq-1", t0); !resLQB.Allowed {
		t.Fatalf("candidate in team-b/lq-b should pass under independent targetSelector budget, got: %s", resLQB.Message)
	}

	// (b) WorkloadPriorityClass scoping (via label fallback when PriorityClassSource is empty):
	candWPC := makeCandidateWorkload("cand-wpc", "team-b", "lq-b", "8", ptr.To[int32](1000), nil)
	candWPC.Labels = map[string]string{controllerconstants.WorkloadPriorityClassLabel: "qos-batch"}
	resWPC := view.Evaluate(candWPC, "cq-1", t0)
	if resWPC.Allowed {
		t.Fatal("candidate with qos-batch label should be blocked by WorkloadPriorityClass 15000 limit")
	}
	if len(resWPC.EnforceViolations) != 1 || resWPC.EnforceViolations[0].Scope.Kind != kueuealpha.PolicyTargetKindWorkloadPriorityClass {
		t.Fatalf("expected single WorkloadPriorityClass violation, got %+v", resWPC.EnforceViolations)
	}

	// PodPriorityClassSource with same name must NOT trigger WorkloadPriorityClass policy.
	candPodPC := makeCandidateWorkload("cand-podpc", "team-b", "lq-b", "8", ptr.To[int32](1000), nil)
	candPodPC.Spec.PriorityClassSource = constants.PodPriorityClassSource
	candPodPC.Spec.PriorityClassName = "qos-batch"
	if resPodPC := view.Evaluate(candPodPC, "cq-1", t0); !resPodPC.Allowed {
		t.Fatalf("PodPriorityClassSource candidate should not match WorkloadPriorityClass policy, got: %s", resPodPC.Message)
	}

	// (c) Hierarchical Cohort ancestor scoping across sibling ClusterQueues:
	wl2 := makeAdmittedWorkload("wl-2", "team-c", "lq-c", "cq-2", "uid-2", "14", ptr.To[int32](1000), t0, nil)
	if !c.AddOrUpdateWorkload(wl2) {
		t.Fatal("AddOrUpdateWorkload(wl2) failed")
	}
	view2 := c.NewCycleView(t0)

	// Candidate on cq-2 needing 4000 GPU-s fits cq-2 (14000+4000 <= 20000)
	// but exceeds cohort-root (22000+4000 > 25000).
	candCohort := makeCandidateWorkload("cand-cohort", "team-c", "lq-c", "4", ptr.To[int32](1000), nil)
	resCohort := view2.Evaluate(candCohort, "cq-2", t0)
	if resCohort.Allowed {
		t.Fatal("candidate on cq-2 should be blocked by ancestor cohort-root 25000 limit")
	}
	if len(resCohort.EnforceViolations) != 1 || resCohort.EnforceViolations[0].Scope.Name != "cohort-root" {
		t.Fatalf("expected cohort-root violation, got %+v", resCohort.EnforceViolations)
	}

	// (d) Reparenting cq-2 out of cohort-child into cohort-other updates Cohort accounting immediately.
	cq2Updated := makeTestCQ("cq-2", "cohort-other", map[string]string{"env": "prod"})
	if err := c.UpdateClusterQueue(cq2Updated); err != nil {
		t.Fatalf("UpdateClusterQueue(cq-2) failed: %v", err)
	}
	cohortRootScope := walltime.NewInFlightScopeKey(kueuealpha.PolicyTargetKindCohort, "", "cohort-root")
	cohortOtherScope := walltime.NewInFlightScopeKey(kueuealpha.PolicyTargetKindCohort, "", "cohort-other")
	assertFloatNear(t, "cohort-root after reparent", c.InFlightCommitted(cohortRootScope, testGPUResource, t0), 8000)
	assertFloatNear(t, "cohort-other after reparent", c.InFlightCommitted(cohortOtherScope, testGPUResource, t0), 14000)

	// (e) Deleting cohort-child detaches cq-1 from cohort-root, reducing cohort-root to 0.
	c.DeleteCohort("cohort-child")
	assertFloatNear(t, "cohort-root after DeleteCohort(cohort-child)", c.InFlightCommitted(cohortRootScope, testGPUResource, t0), 0)

	// (f) UpdateLocalQueue label change removes team-a/lq-a from tier=standard selector.
	lqAUpdated := lqA.DeepCopy()
	lqAUpdated.Labels = map[string]string{"tier": "unlimited"}
	if err := c.UpdateLocalQueue(lqA, lqAUpdated); err != nil {
		t.Fatalf("UpdateLocalQueue failed: %v", err)
	}
	view3 := c.NewCycleView(t0)
	if res := view3.Evaluate(candLQA, "cq-1", t0); !res.Allowed {
		t.Fatalf("candidate in team-a/lq-a should pass after removing tier=standard label, got: %s", res.Message)
	}
}

func TestCacheInFlightAddClusterQueueReload(t *testing.T) {
	enableInFlightGates(t)
	metrics.Reset()
	t.Cleanup(metrics.Reset)

	t0 := time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC)
	lq := &kueue.LocalQueue{
		ObjectMeta: metav1.ObjectMeta{Name: "lq-boot", Namespace: "team-boot", Labels: map[string]string{"tier": "standard"}},
		Spec:       kueue.LocalQueueSpec{ClusterQueue: "cq-boot"},
	}
	wlActive := makeAdmittedWorkload("wl-active", "team-boot", "lq-boot", "cq-boot", "uid-boot-1", "4", ptr.To[int32](1000), t0, nil)
	wlFinished := makeAdmittedWorkload("wl-done", "team-boot", "lq-boot", "cq-boot", "uid-boot-2", "8", ptr.To[int32](1000), t0, nil)
	wlFinished.Status.Conditions = append(wlFinished.Status.Conditions, metav1.Condition{
		Type:               kueue.WorkloadFinished,
		Status:             metav1.ConditionTrue,
		LastTransitionTime: metav1.NewTime(t0),
		Reason:             "Succeeded",
	})

	cl := utiltesting.NewClientBuilder().
		WithObjects(lq, wlActive, wlFinished).
		Build()

	c := New(cl)
	pol := makeTargetSelectorPolicy(
		"pol-boot",
		kueuealpha.PolicyTargetKindLocalQueue,
		map[string]string{"tier": "standard"},
		kueuealpha.EnforcementModeEnforce,
		kueuealpha.ResourceTimeLimit{Name: testGPUResource, LimitSeconds: 5000},
	)
	if err := c.AddOrUpdateWalltimePolicy(pol); err != nil {
		t.Fatalf("AddOrUpdateWalltimePolicy failed: %v", err)
	}

	if err := c.AddClusterQueue(context.Background(), makeTestCQ("cq-boot", "", nil)); err != nil {
		t.Fatalf("AddClusterQueue failed: %v", err)
	}

	lqScope := walltime.NewInFlightScopeKey(kueuealpha.PolicyTargetKindLocalQueue, "team-boot", "lq-boot")
	assertFloatNear(t, "bootstrapped committed (active only)", c.InFlightCommitted(lqScope, testGPUResource, t0), 4000)

	// TargetSelector matched lq-boot's labels loaded during AddClusterQueue.
	cand := makeCandidateWorkload("cand-boot", "team-boot", "lq-boot", "2", ptr.To[int32](1000), nil)
	if res := c.NewCycleView(t0).Evaluate(cand, "cq-boot", t0); res.Allowed {
		t.Fatal("candidate (2000 GPU-s) should be blocked when bootstrapped 4000 + 2000 > 5000")
	}
}

func TestCacheInFlightCycleViewSnapshotIsolation(t *testing.T) {
	enableInFlightGates(t)
	metrics.Reset()
	t.Cleanup(metrics.Reset)

	t0 := time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC)
	cq := makeTestCQ("cq-iso", "", nil)
	c := newTestCacheWithFakeClient(t, cq)

	pol := makeTargetRefPolicy(
		"pol-iso",
		kueuealpha.PolicyTargetKindClusterQueue,
		"",
		"cq-iso",
		kueuealpha.EnforcementModeEnforce,
		kueuealpha.ResourceTimeLimit{Name: testGPUResource, LimitSeconds: 10000},
	)
	if err := c.AddOrUpdateWalltimePolicy(pol); err != nil {
		t.Fatalf("AddOrUpdateWalltimePolicy failed: %v", err)
	}

	cand1 := makeCandidateWorkload("cand-1", "team-a", "lq-1", "6", ptr.To[int32](1000), nil) // 6000 GPU-s
	cand2 := makeCandidateWorkload("cand-2", "team-a", "lq-1", "6", ptr.To[int32](1000), nil) // 6000 GPU-s

	view1 := c.NewCycleView(t0)
	if res := view1.Evaluate(cand1, "cq-iso", t0); !res.Allowed {
		t.Fatalf("cand1 should be allowed in fresh view1, got: %s", res.Message)
	}

	// Speculative RecordAdmitted mutates ONLY view1, NOT Cache!
	view1.RecordAdmitted(cand1, "cq-iso", t0)
	if res := view1.Evaluate(cand2, "cq-iso", t0); res.Allowed {
		t.Fatal("cand2 should be blocked in view1 after speculative RecordAdmitted(cand1) (6000+6000 > 10000)")
	}

	cqScope := walltime.NewInFlightScopeKey(kueuealpha.PolicyTargetKindClusterQueue, "", "cq-iso")
	assertFloatNear(t, "Cache committed untouched by speculative RecordAdmitted", c.InFlightCommitted(cqScope, testGPUResource, t0), 0)

	// A second view taken before AssumeWorkload/AddOrUpdateWorkload must NOT see cand1.
	view2 := c.NewCycleView(t0)
	if res := view2.Evaluate(cand2, "cq-iso", t0); !res.Allowed {
		t.Fatalf("cand2 should still be allowed in isolated view2 before AssumeWorkload, got: %s", res.Message)
	}

	// Mutating Cache after view2 was taken must NOT affect view2.
	wl1Admitted := makeAdmittedWorkload("cand-1", "team-a", "lq-1", "cq-iso", "uid-iso-1", "6", ptr.To[int32](1000), t0, nil)
	if err := c.AssumeWorkload(wl1Admitted); err != nil {
		t.Fatalf("AssumeWorkload failed: %v", err)
	}
	if res := view2.Evaluate(cand2, "cq-iso", t0); !res.Allowed {
		t.Fatalf("view2 must remain isolated from subsequent Cache AssumeWorkload, got: %s", res.Message)
	}

	// A fresh view3 taken AFTER AssumeWorkload MUST see wl1Admitted and block cand2.
	view3 := c.NewCycleView(t0)
	if res := view3.Evaluate(cand2, "cq-iso", t0); res.Allowed {
		t.Fatal("view3 taken after AssumeWorkload must see committed 6000 GPU-s and block cand2")
	}
}

func TestCacheInFlightMetricsReportingAndCleanup(t *testing.T) {
	enableInFlightGates(t)
	metrics.Reset()
	t.Cleanup(metrics.Reset)

	t0 := time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC)
	cq := makeTestCQ("cq-metrics", "cohort-m", nil)
	c := newTestCacheWithFakeClient(t, cq)

	lq := &kueue.LocalQueue{
		ObjectMeta: metav1.ObjectMeta{Name: "lq-m", Namespace: "team-m"},
		Spec:       kueue.LocalQueueSpec{ClusterQueue: "cq-metrics"},
	}
	if err := c.AddLocalQueue(lq); err != nil {
		t.Fatalf("AddLocalQueue failed: %v", err)
	}
	wpc := &kueue.WorkloadPriorityClass{
		ObjectMeta: metav1.ObjectMeta{Name: "qos-m"},
		Value:      50,
	}
	c.AddOrUpdateWorkloadPriorityClass(wpc)

	polCQ := makeTargetRefPolicy(
		"pol-cq-m",
		kueuealpha.PolicyTargetKindClusterQueue,
		"",
		"cq-metrics",
		kueuealpha.EnforcementModeEnforce,
		kueuealpha.ResourceTimeLimit{Name: testGPUResource, LimitSeconds: 50000},
		kueuealpha.ResourceTimeLimit{Name: corev1.ResourceCPU, LimitSeconds: 100000},
	)
	polLQ := makeTargetRefPolicy(
		"pol-lq-m",
		kueuealpha.PolicyTargetKindLocalQueue,
		"team-m",
		"lq-m",
		kueuealpha.EnforcementModeEnforce,
		kueuealpha.ResourceTimeLimit{Name: testGPUResource, LimitSeconds: 50000},
	)
	polCohort := makeTargetRefPolicy(
		"pol-cohort-m",
		kueuealpha.PolicyTargetKindCohort,
		"",
		"cohort-m",
		kueuealpha.EnforcementModeEnforce,
		kueuealpha.ResourceTimeLimit{Name: testGPUResource, LimitSeconds: 50000},
	)
	polWPC := makeTargetRefPolicy(
		"pol-wpc-m",
		kueuealpha.PolicyTargetKindWorkloadPriorityClass,
		"",
		"qos-m",
		kueuealpha.EnforcementModeEnforce,
		kueuealpha.ResourceTimeLimit{Name: testGPUResource, LimitSeconds: 50000},
	)

	for _, pol := range []*kueuealpha.WalltimePolicy{polCQ, polLQ, polCohort, polWPC} {
		if err := c.AddOrUpdateWalltimePolicy(pol); err != nil {
			t.Fatalf("AddOrUpdateWalltimePolicy(%q) failed: %v", pol.Name, err)
		}
	}

	wl := makeAdmittedWorkload("wl-m", "team-m", "lq-m", "cq-metrics", "uid-m", "4", ptr.To[int32](1000), t0, nil)
	wl.Spec.PriorityClassSource = constants.WorkloadPriorityClassSource
	wl.Spec.PriorityClassName = "qos-m"
	if !c.AddOrUpdateWorkload(wl) {
		t.Fatal("AddOrUpdateWorkload failed")
	}

	// Sync gauges via NewCycleView(t0): 5 governed series total
	// (CQ gpu + CQ cpu, LQ gpu, Cohort gpu, WPC gpu).
	c.NewCycleView(t0)
	if got := testutil.CollectAndCount(metrics.WalltimeInFlightCommittedResourceSeconds); got != 5 {
		t.Fatalf("CollectAndCount = %d, want 5", got)
	}
	assertFloatNear(t, "CQ gpu gauge", testutil.ToFloat64(metrics.WalltimeInFlightCommittedResourceSeconds.WithLabelValues("ClusterQueue", "cq-metrics", string(testGPUResource))), 4000)
	assertFloatNear(t, "CQ cpu gauge", testutil.ToFloat64(metrics.WalltimeInFlightCommittedResourceSeconds.WithLabelValues("ClusterQueue", "cq-metrics", string(corev1.ResourceCPU))), 0)
	assertFloatNear(t, "LQ gpu gauge", testutil.ToFloat64(metrics.WalltimeInFlightCommittedResourceSeconds.WithLabelValues("LocalQueue", "team-m/lq-m", string(testGPUResource))), 4000)
	assertFloatNear(t, "Cohort gpu gauge", testutil.ToFloat64(metrics.WalltimeInFlightCommittedResourceSeconds.WithLabelValues("Cohort", "cohort-m", string(testGPUResource))), 4000)
	assertFloatNear(t, "WPC gpu gauge", testutil.ToFloat64(metrics.WalltimeInFlightCommittedResourceSeconds.WithLabelValues("WorkloadPriorityClass", "qos-m", string(testGPUResource))), 4000)

	// Updating polCQ to drop CPU limit immediately prunes the CQ cpu series (5 -> 4).
	polCQUpdated := makeTargetRefPolicy(
		"pol-cq-m",
		kueuealpha.PolicyTargetKindClusterQueue,
		"",
		"cq-metrics",
		kueuealpha.EnforcementModeEnforce,
		kueuealpha.ResourceTimeLimit{Name: testGPUResource, LimitSeconds: 50000},
	)
	if err := c.AddOrUpdateWalltimePolicy(polCQUpdated); err != nil {
		t.Fatalf("AddOrUpdateWalltimePolicy(updated) failed: %v", err)
	}
	if got := testutil.CollectAndCount(metrics.WalltimeInFlightCommittedResourceSeconds); got != 4 {
		t.Fatalf("CollectAndCount after removing CPU limit = %d, want 4", got)
	}

	// Deleting polCQ immediately cleans up its gauge series (4 -> 3) and stops enforcing it.
	c.DeleteWalltimePolicy(polCQUpdated)
	if got := testutil.CollectAndCount(metrics.WalltimeInFlightCommittedResourceSeconds); got != 3 {
		t.Fatalf("CollectAndCount after DeleteWalltimePolicy(polCQ) = %d, want 3", got)
	}

	// Verify remaining policies still enforce, then delete them and confirm cleanup + non-enforcement.
	oversized := makeCandidateWorkload("wl-big", "team-m", "lq-m", "60", ptr.To[int32](1000), nil)
	if res := c.NewCycleView(t0).Evaluate(oversized, "cq-metrics", t0); res.Allowed {
		t.Fatal("oversized candidate should still be blocked while polLQ and polCohort are active")
	}

	c.DeleteWalltimePolicy(polLQ)
	c.DeleteWalltimePolicy(polCohort)
	c.DeleteWalltimePolicy(polWPC)

	if got := testutil.CollectAndCount(metrics.WalltimeInFlightCommittedResourceSeconds); got != 0 {
		t.Fatalf("CollectAndCount after deleting all policies = %d, want 0", got)
	}
	if res := c.NewCycleView(t0).Evaluate(oversized, "cq-metrics", t0); !res.Allowed {
		t.Fatalf("oversized candidate should be allowed after all policies deleted, got: %s", res.Message)
	}

	// Verify scope deletion cleanup for LocalQueue, WorkloadPriorityClass, ClusterQueue, and Cohort.
	if err := c.DeleteWorkload(wl); err != nil {
		t.Fatalf("DeleteWorkload failed: %v", err)
	}
	for _, pol := range []*kueuealpha.WalltimePolicy{polCQUpdated, polLQ, polCohort, polWPC} {
		if err := c.AddOrUpdateWalltimePolicy(pol); err != nil {
			t.Fatalf("re-add policy %q failed: %v", pol.Name, err)
		}
	}
	c.NewCycleView(t0)
	if got := testutil.CollectAndCount(metrics.WalltimeInFlightCommittedResourceSeconds); got != 4 {
		t.Fatalf("CollectAndCount after re-adding 4 policies = %d, want 4", got)
	}

	c.DeleteLocalQueue(lq)
	if got := testutil.CollectAndCount(metrics.WalltimeInFlightCommittedResourceSeconds); got != 3 {
		t.Fatalf("CollectAndCount after DeleteLocalQueue = %d, want 3", got)
	}
	c.DeleteWorkloadPriorityClass(wpc)
	if got := testutil.CollectAndCount(metrics.WalltimeInFlightCommittedResourceSeconds); got != 2 {
		t.Fatalf("CollectAndCount after DeleteWorkloadPriorityClass = %d, want 2", got)
	}
	c.DeleteClusterQueue(cq)
	// Deleting cq also cleans up its implicit cohort-m, removing both ClusterQueue and Cohort series.
	if got := testutil.CollectAndCount(metrics.WalltimeInFlightCommittedResourceSeconds); got != 0 {
		t.Fatalf("CollectAndCount after DeleteClusterQueue = %d, want 0", got)
	}
	// Subsequent NewCycleView must NOT re-publish deleted scopes.
	c.NewCycleView(t0)
	if got := testutil.CollectAndCount(metrics.WalltimeInFlightCommittedResourceSeconds); got != 0 {
		t.Fatalf("CollectAndCount after NewCycleView on deleted scopes = %d, want 0", got)
	}
}

func TestCacheInFlightAuditModeAndFeatureGateDisabled(t *testing.T) {
	metrics.Reset()
	t.Cleanup(metrics.Reset)

	t0 := time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC)

	gateCases := []struct {
		name     string
		walltime bool
		inFlight bool
	}{
		{name: "InFlightResourceTimeQuotas disabled", walltime: true, inFlight: false},
		{name: "WalltimePolicy prerequisite disabled", walltime: false, inFlight: true},
	}

	for _, tc := range gateCases {
		t.Run(tc.name, func(t *testing.T) {
			features.SetFeatureGateDuringTest(t, features.WalltimePolicy, tc.walltime)
			features.SetFeatureGateDuringTest(t, features.InFlightResourceTimeQuotas, tc.inFlight)
			metrics.Reset()

			cq := makeTestCQ("cq-off", "", nil)
			c := newTestCacheWithFakeClient(t, cq)

			pol := makeTargetRefPolicy(
				"pol-off",
				kueuealpha.PolicyTargetKindClusterQueue,
				"",
				"cq-off",
				kueuealpha.EnforcementModeEnforce,
				kueuealpha.ResourceTimeLimit{Name: testGPUResource, LimitSeconds: 1},
			)
			if err := c.AddOrUpdateWalltimePolicy(pol); err != nil {
				t.Fatalf("AddOrUpdateWalltimePolicy while disabled failed: %v", err)
			}

			wl := makeAdmittedWorkload("wl-off", "team-a", "lq-1", "cq-off", "uid-off", "4", ptr.To[int32](3600), t0, nil)
			if !c.AddOrUpdateWorkload(wl) {
				t.Fatal("AddOrUpdateWorkload failed")
			}
			if c.inFlight != nil {
				t.Fatal("expected c.inFlight to remain nil when InFlightResourceTimeQuotas is effectively disabled")
			}

			cqScope := walltime.NewInFlightScopeKey(kueuealpha.PolicyTargetKindClusterQueue, "", "cq-off")
			assertFloatNear(t, "committed while disabled", c.InFlightCommitted(cqScope, testGPUResource, t0), 0)

			cand := makeCandidateWorkload("cand-off", "team-a", "lq-1", "10", ptr.To[int32](3600), nil)
			view := c.NewCycleView(t0)
			if res := view.Evaluate(cand, "cq-off", t0); !res.Allowed {
				t.Fatalf("Evaluate should allow everything when disabled, got: %s", res.Message)
			}
			view.RecordAdmitted(cand, "cq-off", t0)
			if got := testutil.CollectAndCount(metrics.WalltimeInFlightCommittedResourceSeconds); got != 0 {
				t.Fatalf("expected 0 metrics when disabled, got %d", got)
			}
		})
	}

	t.Run("audit mode records audit violation without blocking", func(t *testing.T) {
		enableInFlightGates(t)
		metrics.Reset()

		cq := makeTestCQ("cq-audit", "", nil)
		c := newTestCacheWithFakeClient(t, cq)

		pol := makeTargetRefPolicy(
			"pol-audit",
			kueuealpha.PolicyTargetKindClusterQueue,
			"",
			"cq-audit",
			kueuealpha.EnforcementModeAudit,
			kueuealpha.ResourceTimeLimit{Name: testGPUResource, LimitSeconds: 1000},
		)
		if err := c.AddOrUpdateWalltimePolicy(pol); err != nil {
			t.Fatalf("AddOrUpdateWalltimePolicy failed: %v", err)
		}

		cand := makeCandidateWorkload("cand-audit", "team-a", "lq-1", "4", ptr.To[int32](1000), nil)
		res := c.NewCycleView(t0).Evaluate(cand, "cq-audit", t0)
		if !res.Allowed {
			t.Fatalf("Audit policy must not block admission, got: %s", res.Message)
		}
		if len(res.AuditViolations) != 1 {
			t.Fatalf("got %d AuditViolations, want 1", len(res.AuditViolations))
		}
	})
}

func TestCacheInFlightPolicyValidationAndCohortCycleSafety(t *testing.T) {
	enableInFlightGates(t)
	metrics.Reset()
	t.Cleanup(metrics.Reset)

	cq := makeTestCQ("cq-val", "cohort-cyc-a", nil)
	c := newTestCacheWithFakeClient(t, cq)

	// Invalid policies must be rejected without poisoning Cache.
	if err := c.AddOrUpdateWalltimePolicy(nil); err == nil {
		t.Fatal("expected error for nil WalltimePolicy")
	}
	if err := c.AddOrUpdateWalltimePolicy(&kueuealpha.WalltimePolicy{}); err == nil {
		t.Fatal("expected error for unnamed WalltimePolicy")
	}
	bothTargets := &kueuealpha.WalltimePolicy{
		ObjectMeta: metav1.ObjectMeta{Name: "pol-both"},
		Spec: kueuealpha.WalltimePolicySpec{
			TargetRef: &kueuealpha.PolicyTargetReference{
				Kind: kueuealpha.PolicyTargetKindClusterQueue,
				Name: "cq-val",
			},
			TargetSelector: &kueuealpha.PolicyTargetSelector{
				Kind:          kueuealpha.PolicyTargetKindClusterQueue,
				LabelSelector: metav1.LabelSelector{MatchLabels: map[string]string{"a": "b"}},
			},
		},
	}
	if err := c.AddOrUpdateWalltimePolicy(bothTargets); err == nil {
		t.Fatal("expected error for policy setting both targetRef and targetSelector")
	}
	badSelector := &kueuealpha.WalltimePolicy{
		ObjectMeta: metav1.ObjectMeta{Name: "pol-bad-sel"},
		Spec: kueuealpha.WalltimePolicySpec{
			TargetSelector: &kueuealpha.PolicyTargetSelector{
				Kind: kueuealpha.PolicyTargetKindClusterQueue,
				LabelSelector: metav1.LabelSelector{
					MatchExpressions: []metav1.LabelSelectorRequirement{
						{Key: "k", Operator: metav1.LabelSelectorOperator("InvalidOp"), Values: []string{"v"}},
					},
				},
			},
		},
	}
	if err := c.AddOrUpdateWalltimePolicy(badSelector); err == nil {
		t.Fatal("expected error for invalid labelSelector operator")
	}

	// Admit a workload before a cohort cycle is formed, then create a cohort cycle:
	// cohort-cyc-a -> cohort-cyc-b -> cohort-cyc-a.
	// Scope re-sync and NewCycleView must terminate cleanly without infinite recursion.
	t0 := time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC)
	wl := makeAdmittedWorkload("wl-cyc", "team-a", "lq-1", "cq-val", "uid-cyc", "2", ptr.To[int32](1000), t0, nil)
	if !c.AddOrUpdateWorkload(wl) {
		t.Fatal("AddOrUpdateWorkload failed")
	}
	if err := c.AddOrUpdateCohort(&kueuealpha.Cohort{
		ObjectMeta: metav1.ObjectMeta{Name: "cohort-cyc-a"},
		Spec:       kueuealpha.CohortSpec{Parent: "cohort-cyc-b"},
	}); err != nil {
		t.Fatalf("AddOrUpdateCohort(cohort-cyc-a) failed: %v", err)
	}
	// Creating the closing edge returns a cycle error from updateCohort, while leaving
	// the cyclic parent pointers in place in hm; in-flight scope traversal must stay safe.
	_ = c.AddOrUpdateCohort(&kueuealpha.Cohort{
		ObjectMeta: metav1.ObjectMeta{Name: "cohort-cyc-b"},
		Spec:       kueuealpha.CohortSpec{Parent: "cohort-cyc-a"},
	})

	pol := makeTargetRefPolicy(
		"pol-cyc",
		kueuealpha.PolicyTargetKindCohort,
		"",
		"cohort-cyc-b",
		kueuealpha.EnforcementModeEnforce,
		kueuealpha.ResourceTimeLimit{Name: testGPUResource, LimitSeconds: 1500},
	)
	if err := c.AddOrUpdateWalltimePolicy(pol); err != nil {
		t.Fatalf("AddOrUpdateWalltimePolicy failed: %v", err)
	}
	cand := makeCandidateWorkload("cand-cyc", "team-a", "lq-1", "1", ptr.To[int32](1000), nil)
	if res := c.NewCycleView(t0).Evaluate(cand, "cq-val", t0); res.Allowed {
		t.Fatal("expected cohort-cyc-b policy to still enforce without looping")
	}
}

func TestCacheInFlightConcurrentAccess(t *testing.T) {
	enableInFlightGates(t)
	metrics.Reset()
	t.Cleanup(metrics.Reset)

	t0 := time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC)
	cq := makeTestCQ("cq-conc", "cohort-conc", map[string]string{"tier": "prod"})
	c := newTestCacheWithFakeClient(t, cq)

	pol := makeTargetRefPolicy(
		"pol-conc",
		kueuealpha.PolicyTargetKindClusterQueue,
		"",
		"cq-conc",
		kueuealpha.EnforcementModeEnforce,
		kueuealpha.ResourceTimeLimit{Name: testGPUResource, LimitSeconds: 50000},
	)
	if err := c.AddOrUpdateWalltimePolicy(pol); err != nil {
		t.Fatalf("AddOrUpdateWalltimePolicy failed: %v", err)
	}

	var wg sync.WaitGroup
	// Concurrent workload writers.
	for g := range 4 {
		wg.Add(1)
		go func(worker int) {
			defer wg.Done()
			for i := range 25 {
				name := fmt.Sprintf("wl-%d-%d", worker, i)
				wl := makeAdmittedWorkload(name, "ns", "lq-1", "cq-conc", types.UID(name), "2", ptr.To[int32](600), t0.Add(time.Duration(i)*time.Second), nil)
				_ = c.AssumeWorkload(wl)
				c.AddOrUpdateWorkload(wl)
				_ = c.DeleteWorkload(wl)
			}
		}(g)
	}
	// Concurrent policy and label writers.
	wg.Add(1)
	go func() {
		defer wg.Done()
		for i := range 25 {
			p := makeTargetSelectorPolicy(
				fmt.Sprintf("pol-dyn-%d", i%3),
				kueuealpha.PolicyTargetKindLocalQueue,
				map[string]string{"tier": "dyn"},
				kueuealpha.EnforcementModeEnforce,
				kueuealpha.ResourceTimeLimit{Name: testGPUResource, LimitSeconds: 10000},
			)
			_ = c.AddOrUpdateWalltimePolicy(p)
			lq := &kueue.LocalQueue{
				ObjectMeta: metav1.ObjectMeta{Name: "lq-1", Namespace: "ns", Labels: map[string]string{"tier": "dyn"}},
				Spec:       kueue.LocalQueueSpec{ClusterQueue: "cq-conc"},
			}
			_ = c.AddLocalQueue(lq)
			c.DeleteWalltimePolicy(p)
		}
	}()
	// Concurrent scheduler readers using isolated cycle views.
	for g := range 4 {
		wg.Add(1)
		go func(reader int) {
			defer wg.Done()
			for i := range 25 {
				now := t0.Add(time.Duration(i*10) * time.Second)
				view := c.NewCycleView(now)
				cand := makeCandidateWorkload(fmt.Sprintf("cand-%d-%d", reader, i), "ns", "lq-1", "4", ptr.To[int32](1000), nil)
				_ = view.Evaluate(cand, "cq-conc", now)
				view.RecordAdmitted(cand, "cq-conc", now)
				_ = view.Evaluate(cand, "cq-conc", now)
			}
		}(g)
	}

	wg.Wait()
}
