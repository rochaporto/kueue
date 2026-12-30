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
	"sync"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	apimeta "k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/utils/ptr"

	kueuealpha "sigs.k8s.io/kueue/apis/kueue/v1alpha1"
	kueue "sigs.k8s.io/kueue/apis/kueue/v1beta1"
	"sigs.k8s.io/kueue/pkg/cache"
	"sigs.k8s.io/kueue/pkg/hierarchy/walltime"
	"sigs.k8s.io/kueue/pkg/workload"
)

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
	t0 := defaultTestNow
	waitDelta := 4*time.Minute + 50*time.Second
	wantAdmitTime := t0.Add(waitDelta)

	// wl-a is admitted in cq1 without PodsReady=True, so WaitForPodsReady blocks wl-b.
	// Cohort limit = 100h (360000s): wl-a holds 1*1h=1h, wl-b holds 4*15h=60h (admits),
	// wl-c needs 4*15h=60h -> held at Evaluate after wl-b admits, verifying Evaluate(wl-c)
	// uses post-WaitForPodsReady time (t0 + 4m50s) rather than stale startTime t0.
	wlA := makeAdmittedGPUWorkload("wl-a", "ns1", "lq1", "cq1", "1", ptr.To[int32](3600), 0, t0)
	wlB := makeGPUWorkload("wl-b", "ns1", "lq1", "4", ptr.To[int32](54000), 100, t0)
	wlC := makeGPUWorkload("wl-c", "ns2", "lq2", "4", ptr.To[int32](54000), 50, t0)

	var recEval *recordingInFlightEvaluator
	h := setupTwoCQCohortInFlightHarness(t, twoCQCohortSetup{
		cohort:     "shared",
		nominal:    "16",
		policyName: "shared-cap",
		limitSec:   360000,
		admitted:   []*kueue.Workload{wlA},
		queued:     []*kueue.Workload{wlB, wlC},
		cacheOpts:  []cache.Option{cache.WithPodsReadyTracking(true)},
		wrapEval: func(base walltime.InFlightEvaluator) walltime.InFlightEvaluator {
			recEval = &recordingInFlightEvaluator{delegate: base}
			return recEval
		},
	})

	cycleDone := make(chan struct{})
	go func() {
		defer close(cycleDone)
		h.sched.schedule(h.ctx)
		h.admitWG.Wait()
	}()

	// Wait until wl-b enters the WaitForPodsReady block (QuotaReserved=False, Reason="Waiting").
	waitForCondition(t, 2*time.Second, "wl-b waiting for PodsReady", func() bool {
		cond := apimeta.FindStatusCondition(h.getWorkload(t, "ns1", "wl-b").Status.Conditions, kueue.WorkloadQuotaReserved)
		return cond != nil && cond.Status == metav1.ConditionFalse && cond.Reason == "Waiting"
	})

	// Advance fake clock by 4m50s while blocked in WaitForPodsReady, then mark wl-a PodsReady=True.
	h.fakeClock.Step(waitDelta)
	wlAReady := wlA.DeepCopy()
	apimeta.SetStatusCondition(&wlAReady.Status.Conditions, metav1.Condition{
		Type:   kueue.WorkloadPodsReady,
		Status: metav1.ConditionTrue,
		Reason: kueue.WorkloadPodsReady,
	})
	if err := h.cqCache.UpdateWorkload(wlA, wlAReady); err != nil {
		t.Fatalf("UpdateWorkload(wlA, wlAReady): %v", err)
	}

	select {
	case <-cycleDone:
	case <-time.After(2 * time.Second):
		h.cancel()
		<-cycleDone
		t.Fatalf("timed out waiting for schedule cycle to complete after PodsReady unblock")
	}

	h.mu.Lock()
	gotB := h.admittedObjs["ns1/wl-b"]
	gotC := h.admittedObjs["ns2/wl-c"]
	h.mu.Unlock()
	if gotB == nil || gotC != nil {
		t.Fatalf("expected wl-b admitted and wl-c held, got wl-b=%v wl-c=%v", gotB != nil, gotC != nil)
	}

	admittedCond := apimeta.FindStatusCondition(gotB.Status.Conditions, kueue.WorkloadAdmitted)
	if admittedCond == nil || admittedCond.Status != metav1.ConditionTrue {
		t.Fatalf("wl-b Admitted condition = %+v, want True", admittedCond)
	}
	if admittedCond.LastTransitionTime.Time.Equal(t0) {
		t.Errorf("wl-b Admitted.LastTransitionTime = %v, must not be backdated to pre-WaitForPodsReady startTime %v", admittedCond.LastTransitionTime.Time, t0)
	}

	recEval.mu.Lock()
	defer recEval.mu.Unlock()
	var gotAdmitB, gotEvalC time.Time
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
