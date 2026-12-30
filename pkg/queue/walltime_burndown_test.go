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

package queue

import (
	"context"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/google/go-cmp/cmp"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/sets"
	testingclock "k8s.io/utils/clock/testing"

	kueuealpha "sigs.k8s.io/kueue/apis/kueue/v1alpha1"
	kueue "sigs.k8s.io/kueue/apis/kueue/v1beta1"
	"sigs.k8s.io/kueue/pkg/constants"
	utiltesting "sigs.k8s.io/kueue/pkg/util/testing"
)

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

func markInadmissible(t *testing.T, mgr *Manager, wls ...*kueue.Workload) {
	t.Helper()
	ctx := context.Background()
	for _, wl := range wls {
		if !mgr.AddOrUpdateWorkload(wl) {
			t.Fatalf("AddOrUpdateWorkload(%q) returned false", wl.Name)
		}
	}
	popped := mgr.Heads(ctx)
	if len(popped) != len(wls) {
		t.Fatalf("Heads() returned %d workloads, want %d", len(popped), len(wls))
	}
	for i := range popped {
		if !mgr.RequeueWorkload(ctx, &popped[i], RequeueReasonInFlightWalltimeLimit) {
			t.Fatalf("RequeueWorkload(%q) returned false", popped[i].Obj.Name)
		}
	}
}

func setupBurnDownTestManager(
	t *testing.T,
	fakeClock *testingclock.FakeClock,
	cqs []*kueue.ClusterQueue,
	lqs []*kueue.LocalQueue,
	workloads []*kueue.Workload,
	opts ...Option,
) (*Manager, context.CancelFunc, <-chan struct{}) {
	t.Helper()
	ns := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: defaultNamespace}}

	cl := utiltesting.NewFakeClient(ns)
	ctx, cancel := context.WithCancel(context.Background())

	allOpts := append([]Option{WithClock(fakeClock)}, opts...)
	mgr := NewManager(cl, nil, allOpts...)

	cleanUpDone := make(chan struct{})
	go func() {
		defer close(cleanUpDone)
		mgr.CleanUpOnContext(ctx)
	}()

	for _, cq := range cqs {
		if err := mgr.AddClusterQueue(ctx, cq); err != nil {
			cancel()
			<-cleanUpDone
			t.Fatalf("AddClusterQueue(%q): %v", cq.Name, err)
		}
	}
	for _, lq := range lqs {
		if err := mgr.AddLocalQueue(ctx, lq); err != nil {
			cancel()
			<-cleanUpDone
			t.Fatalf("AddLocalQueue(%q): %v", lq.Name, err)
		}
	}
	for _, wl := range workloads {
		if err := cl.Create(ctx, wl); err != nil {
			cancel()
			<-cleanUpDone
			t.Fatalf("client.Create(%q): %v", wl.Name, err)
		}
	}

	t.Cleanup(func() {
		cancel()
		<-cleanUpDone
	})

	return mgr, cancel, cleanUpDone
}

func TestBurnDownState_ClampingAndBoundaries(t *testing.T) {
	base := time.Date(2026, 12, 30, 12, 0, 0, 0, time.UTC)
	minInterval := constants.DefaultInFlightBurnDownMinRequeueInterval

	cases := map[string]struct {
		scopeKey    string
		cqName      kueue.ClusterQueueReference
		delta       time.Duration
		minInterval time.Duration
		wantChanged bool
		wantDelay   time.Duration
		wantLen     int
	}{
		"negative delta clamps to min interval": {
			scopeKey:    "lq:default/lq1",
			cqName:      "cq1",
			delta:       -10 * time.Second,
			minInterval: minInterval,
			wantChanged: true,
			wantDelay:   30 * time.Second,
			wantLen:     1,
		},
		"zero delta clamps to min interval": {
			scopeKey:    "lq:default/lq1",
			cqName:      "cq1",
			delta:       0,
			minInterval: minInterval,
			wantChanged: true,
			wantDelay:   30 * time.Second,
			wantLen:     1,
		},
		"sub-floor delta clamps to min interval": {
			scopeKey:    "lq:default/lq1",
			cqName:      "cq1",
			delta:       5 * time.Second,
			minInterval: minInterval,
			wantChanged: true,
			wantDelay:   30 * time.Second,
			wantLen:     1,
		},
		"one nanosecond below min interval clamps": {
			scopeKey:    "lq:default/lq1",
			cqName:      "cq1",
			delta:       minInterval - time.Nanosecond,
			minInterval: minInterval,
			wantChanged: true,
			wantDelay:   30 * time.Second,
			wantLen:     1,
		},
		"exact min interval preserved": {
			scopeKey:    "lq:default/lq1",
			cqName:      "cq1",
			delta:       minInterval,
			minInterval: minInterval,
			wantChanged: true,
			wantDelay:   30 * time.Second,
			wantLen:     1,
		},
		"above min interval preserved": {
			scopeKey:    "lq:default/lq1",
			cqName:      "cq1",
			delta:       45 * time.Second,
			minInterval: minInterval,
			wantChanged: true,
			wantDelay:   45 * time.Second,
			wantLen:     1,
		},
		"non-positive min interval falls back to default 30s": {
			scopeKey:    "lq:default/lq1",
			cqName:      "cq1",
			delta:       5 * time.Second,
			minInterval: 0,
			wantChanged: true,
			wantDelay:   constants.DefaultInFlightBurnDownMinRequeueInterval,
			wantLen:     1,
		},
		"empty scope key is ignored": {
			scopeKey:    "",
			cqName:      "cq1",
			delta:       60 * time.Second,
			minInterval: minInterval,
			wantChanged: false,
			wantLen:     0,
		},
		"empty cluster queue is ignored": {
			scopeKey:    "lq:default/lq1",
			cqName:      "",
			delta:       60 * time.Second,
			minInterval: minInterval,
			wantChanged: false,
			wantLen:     0,
		},
	}

	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			var state inFlightBurnDownState
			gotDeadline, gotChanged := state.schedule(tc.scopeKey, tc.cqName, base, tc.delta, tc.minInterval)
			if gotChanged != tc.wantChanged {
				t.Fatalf("schedule() changed = %t, want %t", gotChanged, tc.wantChanged)
			}
			if gotLen := state.len(); gotLen != tc.wantLen {
				t.Fatalf("state.len() = %d, want %d", gotLen, tc.wantLen)
			}
			if tc.wantLen > 0 {
				wantDeadline := base.Add(tc.wantDelay)
				if !gotDeadline.Equal(wantDeadline) {
					t.Errorf("schedule() deadline = %v, want %v", gotDeadline, wantDeadline)
				}
				// Verify exact popExpired boundary: 1ns before deadline pops nothing, at deadline pops cqName.
				if popped := state.popExpired(wantDeadline.Add(-time.Nanosecond)); popped.Len() != 0 {
					t.Errorf("popExpired(deadline-1ns) = %v, want empty", popped)
				}
				gotPopped := state.popExpired(wantDeadline)
				if diff := cmp.Diff(sets.New(string(tc.cqName)), gotPopped); diff != "" {
					t.Errorf("popExpired(deadline) mismatch (-want,+got):\n%s", diff)
				}
				if state.len() != 0 {
					t.Errorf("state.len() after popExpired = %d, want 0", state.len())
				}
			}
		})
	}
}

func TestBurnDownState_CoalescingAndCancellation(t *testing.T) {
	base := time.Date(2026, 12, 30, 12, 0, 0, 0, time.UTC)
	minInterval := constants.DefaultInFlightBurnDownMinRequeueInterval

	var state inFlightBurnDownState

	// Earlier deadline replaces later deadline and aggregates ClusterQueues.
	d1, changed := state.schedule("cohort:c1", "cq1", base, 120*time.Second, minInterval)
	if !changed || !d1.Equal(base.Add(120*time.Second)) {
		t.Fatalf("first schedule got (%v, %t), want (%v, true)", d1, changed, base.Add(120*time.Second))
	}
	d2, changed := state.schedule("cohort:c1", "cq2", base, 45*time.Second, minInterval)
	if !changed || !d2.Equal(base.Add(45*time.Second)) {
		t.Fatalf("earlier schedule got (%v, %t), want (%v, true)", d2, changed, base.Add(45*time.Second))
	}
	// Later deadline keeps earlier deadline while still aggregating cq3.
	d3, changed := state.schedule("cohort:c1", "cq3", base, 200*time.Second, minInterval)
	if changed || !d3.Equal(base.Add(45*time.Second)) {
		t.Fatalf("later schedule got (%v, %t), want (%v, false)", d3, changed, base.Add(45*time.Second))
	}
	if state.len() != 1 {
		t.Fatalf("state.len() = %d, want 1", state.len())
	}

	// Cancelling one CQ from a multi-CQ scope keeps the scope for remaining CQs.
	if removed := state.cancelClusterQueue("cq2"); removed {
		t.Fatalf("cancelClusterQueue(cq2) = true, want false while cq1 and cq3 remain")
	}
	if state.len() != 1 {
		t.Fatalf("state.len() = %d, want 1", state.len())
	}

	// Remaining CQs pop together at the coalesced 45s deadline.
	popped := state.popExpired(base.Add(45 * time.Second))
	if diff := cmp.Diff(sets.New("cq1", "cq3"), popped); diff != "" {
		t.Errorf("popExpired mismatch (-want,+got):\n%s", diff)
	}
	if state.len() != 0 {
		t.Fatalf("state.len() = %d, want 0", state.len())
	}

	// Cancelling the last CQ removes the scope entirely.
	state.schedule("cq:cq1", "cq1", base, 60*time.Second, minInterval)
	if removed := state.cancelClusterQueue("cq1"); !removed {
		t.Fatalf("cancelClusterQueue(cq1) = false, want true when last CQ removed")
	}
	if state.len() != 0 {
		t.Fatalf("state.len() = %d, want 0", state.len())
	}
	if _, ok := state.earliestDeadline(); ok {
		t.Fatalf("earliestDeadline() ok = true, want false on empty state")
	}

	// cancelScope removes multi-CQ scope completely.
	state.schedule("wpc:high", "cq1", base, 60*time.Second, minInterval)
	state.schedule("wpc:high", "cq2", base, 70*time.Second, minInterval)
	if !state.cancelScope("wpc:high") {
		t.Fatalf("cancelScope(wpc:high) = false, want true")
	}
	if state.cancelScope("wpc:high") {
		t.Fatalf("second cancelScope(wpc:high) = true, want false")
	}
}

func TestWithInFlightMinRequeueInterval(t *testing.T) {
	cases := map[string]struct {
		opts         []Option
		wantInterval time.Duration
	}{
		"default option uses 30s constant": {
			opts:         nil,
			wantInterval: constants.DefaultInFlightBurnDownMinRequeueInterval,
		},
		"custom positive interval": {
			opts:         []Option{WithInFlightMinRequeueInterval(10 * time.Second)},
			wantInterval: 10 * time.Second,
		},
		"sub-second positive interval for tests": {
			opts:         []Option{WithInFlightMinRequeueInterval(250 * time.Millisecond)},
			wantInterval: 250 * time.Millisecond,
		},
		"zero falls back to safe positive default": {
			opts:         []Option{WithInFlightMinRequeueInterval(0)},
			wantInterval: constants.DefaultInFlightBurnDownMinRequeueInterval,
		},
		"negative falls back to safe positive default": {
			opts:         []Option{WithInFlightMinRequeueInterval(-5 * time.Second)},
			wantInterval: constants.DefaultInFlightBurnDownMinRequeueInterval,
		},
		"nil clock ignored safely": {
			opts:         []Option{WithClock(nil)},
			wantInterval: constants.DefaultInFlightBurnDownMinRequeueInterval,
		},
	}

	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			mgr := NewManager(utiltesting.NewFakeClient(), nil, tc.opts...)
			if got := mgr.burnDown.minInterval; got != tc.wantInterval {
				t.Errorf("burnDown.minInterval = %v, want %v", got, tc.wantInterval)
			}
			if mgr.clock == nil {
				t.Errorf("manager.clock is nil, want non-nil clock")
			}
		})
	}
}

func TestScheduleInFlightBurnDown_ClampsToMinInterval(t *testing.T) {
	base := time.Date(2026, 12, 30, 12, 0, 0, 0, time.UTC)
	fakeClock := testingclock.NewFakeClock(base)

	cq := utiltesting.MakeClusterQueue("cq1").QueueingStrategy(kueue.BestEffortFIFO).Obj()
	lq := utiltesting.MakeLocalQueue("lq1", defaultNamespace).ClusterQueue("cq1").Obj()
	wl := utiltesting.MakeWorkload("wl1", defaultNamespace).Queue("lq1").Obj()

	mgr, _, _ := setupBurnDownTestManager(t, fakeClock, []*kueue.ClusterQueue{cq}, []*kueue.LocalQueue{lq}, []*kueue.Workload{wl})

	// Requeue wl1 as inadmissible due to in-flight walltime limit via Pop -> RequeueWorkload.
	markInadmissible(t, mgr, wl)
	if diff := cmp.Diff(map[string][]string{"cq1": {"default/wl1"}}, mgr.DumpInadmissible()); diff != "" {
		t.Fatalf("DumpInadmissible mismatch (-want,+got):\n%s", diff)
	}
	if got := mgr.Dump(); got != nil {
		t.Fatalf("Dump() = %v, want nil while held in inadmissibleWorkloads", got)
	}

	// Schedule with 5s delta under default 30s minRequeueInterval -> must clamp to 30s.
	mgr.ScheduleInFlightBurnDown("lq:default/lq1", "cq1", 5*time.Second)
	if !fakeClock.HasWaiters() {
		t.Fatalf("expected active timer waiter on fakeClock")
	}

	// Stepping 29s must NOT wake the workload.
	fakeClock.Step(29 * time.Second)
	if got := mgr.Dump(); got != nil {
		t.Fatalf("workload woken prematurely at 29s: Dump() = %v", got)
	}
	if got := mgr.burnDown.pendingScopeCount(); got != 1 {
		t.Fatalf("pendingScopeCount at 29s = %d, want 1", got)
	}

	// Stepping 1s more (30s total) must wake wl1 from inadmissibleWorkloads to active heap
	// and unblock a consumer waiting on Heads(ctx).
	headCtx, headCancel := context.WithCancel(context.Background())
	defer headCancel()
	headsCh := make(chan []kueue.Workload, 1)
	go func() {
		heads := mgr.Heads(headCtx)
		res := make([]kueue.Workload, 0, len(heads))
		for _, h := range heads {
			res = append(res, *h.Obj)
		}
		headsCh <- res
	}()

	fakeClock.Step(1 * time.Second)
	select {
	case heads := <-headsCh:
		if len(heads) != 1 || heads[0].Name != "wl1" {
			t.Fatalf("Heads() returned %v, want [wl1]", heads)
		}
	case <-time.After(2 * time.Second):
		t.Fatalf("timed out waiting for Heads() to wake at 30s")
	}
	if got := mgr.DumpInadmissible(); got != nil {
		t.Errorf("DumpInadmissible() after 30s = %v, want nil", got)
	}
	waitForCondition(t, 2*time.Second, "burn-down worker to stop when idle", func() bool {
		return !mgr.burnDown.isRunning()
	})
	if fakeClock.HasWaiters() {
		t.Errorf("fakeClock still has waiters after timer fired")
	}
	if got := mgr.burnDown.pendingScopeCount(); got != 0 {
		t.Errorf("pendingScopeCount = %d, want 0", got)
	}
}

func TestScheduleInFlightBurnDown_Coalescing(t *testing.T) {
	t.Run("earlier deadline replaces later deadline and fires once at 45s", func(t *testing.T) {
		base := time.Date(2026, 12, 30, 12, 0, 0, 0, time.UTC)
		fakeClock := testingclock.NewFakeClock(base)

		cq := utiltesting.MakeClusterQueue("cq1").QueueingStrategy(kueue.BestEffortFIFO).Obj()
		lq := utiltesting.MakeLocalQueue("lq1", defaultNamespace).ClusterQueue("cq1").Obj()
		wl := utiltesting.MakeWorkload("wl1", defaultNamespace).Queue("lq1").Obj()

		mgr, _, _ := setupBurnDownTestManager(t, fakeClock, []*kueue.ClusterQueue{cq}, []*kueue.LocalQueue{lq}, []*kueue.Workload{wl})
		ctx := context.Background()

		markInadmissible(t, mgr, wl)

		mgr.ScheduleInFlightBurnDown("cq:cq1", "cq1", 120*time.Second)
		mgr.ScheduleInFlightBurnDown("cq:cq1", "cq1", 45*time.Second)

		if got := mgr.burnDown.pendingScopeCount(); got != 1 {
			t.Fatalf("pendingScopeCount = %d, want 1", got)
		}

		// 44s: must not fire yet.
		fakeClock.Step(44 * time.Second)
		if got := mgr.Dump(); got != nil {
			t.Fatalf("workload woken prematurely at 44s: %v", got)
		}

		// 45s: must fire once.
		fakeClock.Step(1 * time.Second)
		waitForCondition(t, 2*time.Second, "wl1 to wake at 45s", func() bool {
			dump := mgr.Dump()
			return len(dump["cq1"]) == 1
		})
		waitForCondition(t, 2*time.Second, "worker idle after firing", func() bool {
			return !mgr.burnDown.isRunning()
		})

		// Pop and place wl1 back into inadmissibleWorkloads without rescheduling.
		// Advancing past the old 120s deadline must NOT trigger a second wakeup.
		popped := mgr.Heads(ctx)
		if len(popped) != 1 || !mgr.RequeueWorkload(ctx, &popped[0], RequeueReasonInFlightWalltimeLimit) {
			t.Fatalf("second RequeueWorkload failed")
		}
		fakeClock.Step(80 * time.Second)
		if got := mgr.Dump(); got != nil {
			t.Fatalf("stale 120s timer fired unexpectedly: Dump() = %v", got)
		}
		if fakeClock.HasWaiters() {
			t.Errorf("fakeClock still has waiters after coalesced timer fired")
		}
	})

	t.Run("later deadline keeps earlier deadline", func(t *testing.T) {
		base := time.Date(2026, 12, 30, 12, 0, 0, 0, time.UTC)
		fakeClock := testingclock.NewFakeClock(base)

		cq := utiltesting.MakeClusterQueue("cq1").QueueingStrategy(kueue.BestEffortFIFO).Obj()
		lq := utiltesting.MakeLocalQueue("lq1", defaultNamespace).ClusterQueue("cq1").Obj()
		wl := utiltesting.MakeWorkload("wl1", defaultNamespace).Queue("lq1").Obj()

		mgr, _, _ := setupBurnDownTestManager(t, fakeClock, []*kueue.ClusterQueue{cq}, []*kueue.LocalQueue{lq}, []*kueue.Workload{wl})

		markInadmissible(t, mgr, wl)

		mgr.ScheduleInFlightBurnDown("cq:cq1", "cq1", 45*time.Second)
		mgr.ScheduleInFlightBurnDown("cq:cq1", "cq1", 120*time.Second)

		fakeClock.Step(45 * time.Second)
		waitForCondition(t, 2*time.Second, "wl1 to wake at kept 45s deadline", func() bool {
			dump := mgr.Dump()
			return len(dump["cq1"]) == 1
		})
		if fakeClock.HasWaiters() {
			t.Errorf("fakeClock still has waiters after 45s timer fired")
		}
	})

	t.Run("non-positive delta clamps to minRequeueInterval", func(t *testing.T) {
		base := time.Date(2026, 12, 30, 12, 0, 0, 0, time.UTC)
		fakeClock := testingclock.NewFakeClock(base)

		cq := utiltesting.MakeClusterQueue("cq1").QueueingStrategy(kueue.BestEffortFIFO).Obj()
		lq := utiltesting.MakeLocalQueue("lq1", defaultNamespace).ClusterQueue("cq1").Obj()
		wl := utiltesting.MakeWorkload("wl1", defaultNamespace).Queue("lq1").Obj()

		mgr, _, _ := setupBurnDownTestManager(t, fakeClock, []*kueue.ClusterQueue{cq}, []*kueue.LocalQueue{lq}, []*kueue.Workload{wl})
		markInadmissible(t, mgr, wl)

		mgr.ScheduleInFlightBurnDown("cq:cq1", "cq1", -15*time.Second)
		fakeClock.Step(29 * time.Second)
		if got := mgr.Dump(); got != nil {
			t.Fatalf("woken prematurely at 29s for negative delta: %v", got)
		}
		fakeClock.Step(1 * time.Second)
		waitForCondition(t, 2*time.Second, "wl1 to wake at clamped 30s deadline", func() bool {
			dump := mgr.Dump()
			return len(dump["cq1"]) == 1
		})
	})

	t.Run("multiple independent scopes fire sequentially at their own deadlines", func(t *testing.T) {
		base := time.Date(2026, 12, 30, 12, 0, 0, 0, time.UTC)
		fakeClock := testingclock.NewFakeClock(base)

		cq1 := utiltesting.MakeClusterQueue("cq1").QueueingStrategy(kueue.BestEffortFIFO).Obj()
		cq2 := utiltesting.MakeClusterQueue("cq2").QueueingStrategy(kueue.BestEffortFIFO).Obj()
		lq1 := utiltesting.MakeLocalQueue("lq1", defaultNamespace).ClusterQueue("cq1").Obj()
		lq2 := utiltesting.MakeLocalQueue("lq2", defaultNamespace).ClusterQueue("cq2").Obj()
		wl1 := utiltesting.MakeWorkload("wl1", defaultNamespace).Queue("lq1").Obj()
		wl2 := utiltesting.MakeWorkload("wl2", defaultNamespace).Queue("lq2").Obj()

		mgr, _, _ := setupBurnDownTestManager(t, fakeClock,
			[]*kueue.ClusterQueue{cq1, cq2},
			[]*kueue.LocalQueue{lq1, lq2},
			[]*kueue.Workload{wl1, wl2},
		)
		markInadmissible(t, mgr, wl1, wl2)

		mgr.ScheduleInFlightBurnDown("scope:a", "cq1", 45*time.Second)
		mgr.ScheduleInFlightBurnDown("scope:b", "cq2", 90*time.Second)

		// At 45s: only cq1 wakes; cq2 stays inadmissible and still has a waiter.
		fakeClock.Step(45 * time.Second)
		waitForCondition(t, 2*time.Second, "cq1 to wake at 45s", func() bool {
			dump := mgr.Dump()
			return len(dump["cq1"]) == 1
		})
		if got := mgr.Dump()["cq2"]; len(got) != 0 {
			t.Fatalf("cq2 woken prematurely at 45s: %v", got)
		}
		if got := mgr.burnDown.pendingScopeCount(); got != 1 {
			t.Fatalf("pendingScopeCount at 45s = %d, want 1", got)
		}
		if !fakeClock.HasWaiters() {
			t.Fatalf("expected waiter for scope:b to be armed before cq1 wakeup")
		}

		// At 90s: cq2 wakes and no waiters remain.
		fakeClock.Step(45 * time.Second)
		waitForCondition(t, 2*time.Second, "cq2 to wake at 90s", func() bool {
			dump := mgr.Dump()
			return len(dump["cq2"]) == 1
		})
		waitForCondition(t, 2*time.Second, "worker idle after all scopes fired", func() bool {
			return !mgr.burnDown.isRunning()
		})
		if fakeClock.HasWaiters() {
			t.Errorf("fakeClock still has waiters after both scopes fired")
		}
	})

	t.Run("shared scope aggregates multiple ClusterQueues and wakes all together", func(t *testing.T) {
		base := time.Date(2026, 12, 30, 12, 0, 0, 0, time.UTC)
		fakeClock := testingclock.NewFakeClock(base)

		cq1 := utiltesting.MakeClusterQueue("cq1").QueueingStrategy(kueue.BestEffortFIFO).Obj()
		cq2 := utiltesting.MakeClusterQueue("cq2").QueueingStrategy(kueue.BestEffortFIFO).Obj()
		lq1 := utiltesting.MakeLocalQueue("lq1", defaultNamespace).ClusterQueue("cq1").Obj()
		lq2 := utiltesting.MakeLocalQueue("lq2", defaultNamespace).ClusterQueue("cq2").Obj()
		wl1 := utiltesting.MakeWorkload("wl1", defaultNamespace).Queue("lq1").Obj()
		wl2 := utiltesting.MakeWorkload("wl2", defaultNamespace).Queue("lq2").Obj()

		mgr, _, _ := setupBurnDownTestManager(t, fakeClock,
			[]*kueue.ClusterQueue{cq1, cq2},
			[]*kueue.LocalQueue{lq1, lq2},
			[]*kueue.Workload{wl1, wl2},
		)
		markInadmissible(t, mgr, wl1, wl2)

		mgr.ScheduleInFlightBurnDown("wpc:shared", "cq1", 90*time.Second)
		mgr.ScheduleInFlightBurnDown("wpc:shared", "cq2", 45*time.Second)

		fakeClock.Step(45 * time.Second)
		waitForCondition(t, 2*time.Second, "both cq1 and cq2 to wake at 45s", func() bool {
			dump := mgr.Dump()
			return len(dump["cq1"]) == 1 && len(dump["cq2"]) == 1
		})
		if fakeClock.HasWaiters() {
			t.Errorf("fakeClock still has waiters after shared scope fired")
		}
	})
}

func TestCancelInFlightBurnDown_EarlyOnCompletionAndEviction(t *testing.T) {
	t.Run("explicit CancelInFlightBurnDown cancels timer early", func(t *testing.T) {
		base := time.Date(2026, 12, 30, 12, 0, 0, 0, time.UTC)
		fakeClock := testingclock.NewFakeClock(base)

		cq := utiltesting.MakeClusterQueue("cq1").QueueingStrategy(kueue.BestEffortFIFO).Obj()
		lq := utiltesting.MakeLocalQueue("lq1", defaultNamespace).ClusterQueue("cq1").Obj()
		wl := utiltesting.MakeWorkload("wl1", defaultNamespace).Queue("lq1").Obj()

		mgr, _, _ := setupBurnDownTestManager(t, fakeClock, []*kueue.ClusterQueue{cq}, []*kueue.LocalQueue{lq}, []*kueue.Workload{wl})
		markInadmissible(t, mgr, wl)

		mgr.ScheduleInFlightBurnDown("lq:default/lq1", "cq1", 60*time.Second)
		if !fakeClock.HasWaiters() {
			t.Fatalf("expected waiter after schedule")
		}

		mgr.CancelInFlightBurnDown("lq:default/lq1")
		if fakeClock.HasWaiters() {
			t.Fatalf("fakeClock still has waiters after CancelInFlightBurnDown")
		}
		waitForCondition(t, 2*time.Second, "worker to stop after cancel", func() bool {
			return !mgr.burnDown.isRunning()
		})

		fakeClock.Step(120 * time.Second)
		if got := mgr.Dump(); got != nil {
			t.Fatalf("cancelled timer still woke workload: %v", got)
		}
	})

	t.Run("CancelInFlightBurnDownForClusterQueue removes only cancelled CQ from shared scope", func(t *testing.T) {
		base := time.Date(2026, 12, 30, 12, 0, 0, 0, time.UTC)
		fakeClock := testingclock.NewFakeClock(base)

		cq1 := utiltesting.MakeClusterQueue("cq1").QueueingStrategy(kueue.BestEffortFIFO).Obj()
		cq2 := utiltesting.MakeClusterQueue("cq2").QueueingStrategy(kueue.BestEffortFIFO).Obj()
		lq1 := utiltesting.MakeLocalQueue("lq1", defaultNamespace).ClusterQueue("cq1").Obj()
		lq2 := utiltesting.MakeLocalQueue("lq2", defaultNamespace).ClusterQueue("cq2").Obj()
		wl1 := utiltesting.MakeWorkload("wl1", defaultNamespace).Queue("lq1").Obj()
		wl2 := utiltesting.MakeWorkload("wl2", defaultNamespace).Queue("lq2").Obj()

		mgr, _, _ := setupBurnDownTestManager(t, fakeClock,
			[]*kueue.ClusterQueue{cq1, cq2},
			[]*kueue.LocalQueue{lq1, lq2},
			[]*kueue.Workload{wl1, wl2},
		)
		markInadmissible(t, mgr, wl1, wl2)

		mgr.ScheduleInFlightBurnDown("wpc:shared", "cq1", 60*time.Second)
		mgr.ScheduleInFlightBurnDown("wpc:shared", "cq2", 60*time.Second)

		mgr.CancelInFlightBurnDownForClusterQueue("cq1")
		if !fakeClock.HasWaiters() {
			t.Fatalf("expected waiter to remain for cq2")
		}

		fakeClock.Step(60 * time.Second)
		waitForCondition(t, 2*time.Second, "cq2 to wake at 60s", func() bool {
			dump := mgr.Dump()
			return len(dump["cq2"]) == 1
		})
		if got := mgr.Dump()["cq1"]; len(got) != 0 {
			t.Fatalf("cancelled cq1 should not have been woken: %v", got)
		}
		if fakeClock.HasWaiters() {
			t.Errorf("fakeClock still has waiters")
		}
	})

	t.Run("DeleteWorkload of non-blocking pending, deactivated, or previously-evicted workload preserves timer", func(t *testing.T) {
		cases := map[string]func() *kueue.Workload{
			"pending short-bypass workload": func() *kueue.Workload {
				return utiltesting.MakeWorkload("other-wl", defaultNamespace).
					Queue("lq1").
					Obj()
			},
			"previously-evicted pending workload": func() *kueue.Workload {
				return utiltesting.MakeWorkload("other-wl", defaultNamespace).
					Queue("lq1").
					Condition(metav1.Condition{
						Type:   kueue.WorkloadEvicted,
						Status: metav1.ConditionTrue,
						Reason: kueue.WorkloadEvictedByPreemption,
					}).
					Obj()
			},
			"deactivated pending workload": func() *kueue.Workload {
				return utiltesting.MakeWorkload("other-wl", defaultNamespace).
					Queue("lq1").
					Active(false).
					Obj()
			},
		}

		for name, makeWL := range cases {
			t.Run(name, func(t *testing.T) {
				base := time.Date(2026, 12, 30, 12, 0, 0, 0, time.UTC)
				fakeClock := testingclock.NewFakeClock(base)

				cq := utiltesting.MakeClusterQueue("cq1").QueueingStrategy(kueue.BestEffortFIFO).Obj()
				lq := utiltesting.MakeLocalQueue("lq1", defaultNamespace).ClusterQueue("cq1").Obj()
				blockedWl := utiltesting.MakeWorkload("blocked-wl", defaultNamespace).Queue("lq1").Obj()
				otherWl := makeWL()

				mgr, _, _ := setupBurnDownTestManager(t, fakeClock,
					[]*kueue.ClusterQueue{cq},
					[]*kueue.LocalQueue{lq},
					[]*kueue.Workload{blockedWl, otherWl},
				)
				markInadmissible(t, mgr, blockedWl)
				mgr.AddOrUpdateWorkload(otherWl)
				mgr.ScheduleInFlightBurnDown("lq:default/lq1", "cq1", 60*time.Second)

				mgr.DeleteWorkload(otherWl)

				if !fakeClock.HasWaiters() {
					t.Fatalf("timer was prematurely cancelled on DeleteWorkload(%s), stranding blocked-wl", name)
				}
				if got := mgr.burnDown.pendingScopeCount(); got != 1 {
					t.Fatalf("pendingScopeCount = %d, want 1", got)
				}

				fakeClock.Step(60 * time.Second)
				waitForCondition(t, 2*time.Second, "blocked-wl to wake at 60s", func() bool {
					dump := mgr.Dump()
					return len(dump["cq1"]) == 1 && dump["cq1"][0] == "default/blocked-wl"
				})
			})
		}
	})

	t.Run("UpdateWorkload on pending previously-evicted or deactivated workload preserves timer", func(t *testing.T) {
		for _, tc := range []struct {
			name   string
			update func(*kueue.Workload) *kueue.Workload
		}{
			{
				name: "previously preempted pending workload status update",
				update: func(old *kueue.Workload) *kueue.Workload {
					cp := old.DeepCopy()
					cp.Status.Conditions = append(cp.Status.Conditions, metav1.Condition{
						Type:   kueue.WorkloadEvicted,
						Status: metav1.ConditionTrue,
						Reason: kueue.WorkloadEvictedByPreemption,
					})
					return cp
				},
			},
			{
				name: "deactivated pending workload update",
				update: func(old *kueue.Workload) *kueue.Workload {
					cp := old.DeepCopy()
					active := false
					cp.Spec.Active = &active
					return cp
				},
			},
		} {
			t.Run(tc.name, func(t *testing.T) {
				base := time.Date(2026, 12, 30, 12, 0, 0, 0, time.UTC)
				fakeClock := testingclock.NewFakeClock(base)

				cq := utiltesting.MakeClusterQueue("cq1").QueueingStrategy(kueue.BestEffortFIFO).Obj()
				lq := utiltesting.MakeLocalQueue("lq1", defaultNamespace).ClusterQueue("cq1").Obj()
				blockedWl := utiltesting.MakeWorkload("blocked-wl", defaultNamespace).Queue("lq1").Obj()
				otherWl := utiltesting.MakeWorkload("other-pending", defaultNamespace).Queue("lq1").Obj()

				mgr, _, _ := setupBurnDownTestManager(t, fakeClock,
					[]*kueue.ClusterQueue{cq},
					[]*kueue.LocalQueue{lq},
					[]*kueue.Workload{blockedWl, otherWl},
				)
				markInadmissible(t, mgr, blockedWl)
				mgr.ScheduleInFlightBurnDown("cq:cq1", "cq1", 60*time.Second)

				mgr.UpdateWorkload(otherWl, tc.update(otherWl))

				if !fakeClock.HasWaiters() {
					t.Fatalf("timer was prematurely cancelled on UpdateWorkload(%s), stranding blocked-wl", tc.name)
				}
				if got := mgr.burnDown.pendingScopeCount(); got != 1 {
					t.Fatalf("pendingScopeCount = %d, want 1", got)
				}

				fakeClock.Step(60 * time.Second)
				waitForCondition(t, 2*time.Second, "blocked-wl to wake at 60s", func() bool {
					dump := mgr.Dump()
					for _, key := range dump["cq1"] {
						if key == "default/blocked-wl" {
							return true
						}
					}
					return false
				})
			})
		}
	})

	t.Run("QueueAssociatedInadmissibleWorkloadsAfter cancels timers on completion and eviction", func(t *testing.T) {
		for _, tc := range []struct {
			name   string
			makeWL func() *kueue.Workload
		}{
			{
				name: "finished admitted workload",
				makeWL: func() *kueue.Workload {
					return utiltesting.MakeWorkload("done-wl", defaultNamespace).
						Queue("lq1").
						ReserveQuota(utiltesting.MakeAdmission("cq1").Obj()).
						Finished().
						Obj()
				},
			},
			{
				name: "evicted admitted workload",
				makeWL: func() *kueue.Workload {
					return utiltesting.MakeWorkload("evicted-wl", defaultNamespace).
						Queue("lq1").
						ReserveQuota(utiltesting.MakeAdmission("cq1").Obj()).
						Condition(metav1.Condition{
							Type:   kueue.WorkloadEvicted,
							Status: metav1.ConditionTrue,
							Reason: kueue.WorkloadEvictedByPreemption,
						}).
						Obj()
				},
			},
		} {
			t.Run(tc.name, func(t *testing.T) {
				base := time.Date(2026, 12, 30, 12, 0, 0, 0, time.UTC)
				fakeClock := testingclock.NewFakeClock(base)

				cq := utiltesting.MakeClusterQueue("cq1").QueueingStrategy(kueue.BestEffortFIFO).Obj()
				lq := utiltesting.MakeLocalQueue("lq1", defaultNamespace).ClusterQueue("cq1").Obj()
				blockedWl := utiltesting.MakeWorkload("blocked-wl", defaultNamespace).Queue("lq1").Obj()

				mgr, _, _ := setupBurnDownTestManager(t, fakeClock,
					[]*kueue.ClusterQueue{cq},
					[]*kueue.LocalQueue{lq},
					[]*kueue.Workload{blockedWl},
				)
				markInadmissible(t, mgr, blockedWl)
				mgr.ScheduleInFlightBurnDown("lq:default/lq1", "cq1", 90*time.Second)

				mgr.QueueAssociatedInadmissibleWorkloadsAfter(context.Background(), tc.makeWL(), nil)

				if fakeClock.HasWaiters() {
					t.Fatalf("fakeClock still has waiters after QueueAssociatedInadmissibleWorkloadsAfter(%s)", tc.name)
				}
				if got := mgr.burnDown.pendingScopeCount(); got != 0 {
					t.Fatalf("pendingScopeCount = %d, want 0", got)
				}
				waitForCondition(t, 2*time.Second, "worker to stop after cancel", func() bool {
					return !mgr.burnDown.isRunning()
				})
				dump := mgr.Dump()
				if len(dump["cq1"]) != 1 || dump["cq1"][0] != "default/blocked-wl" {
					t.Fatalf("expected blocked-wl to be requeued immediately, got Dump() = %v", dump)
				}
			})
		}
	})

	t.Run("QueueAssociatedInadmissibleWorkloadsAfter resolves CQ from Admission when LocalQueue was deleted", func(t *testing.T) {
		base := time.Date(2026, 12, 30, 12, 0, 0, 0, time.UTC)
		fakeClock := testingclock.NewFakeClock(base)

		cq := utiltesting.MakeClusterQueue("cq1").QueueingStrategy(kueue.BestEffortFIFO).Obj()
		lq1 := utiltesting.MakeLocalQueue("lq1", defaultNamespace).ClusterQueue("cq1").Obj()
		lq2 := utiltesting.MakeLocalQueue("lq2", defaultNamespace).ClusterQueue("cq1").Obj()
		blockedWl := utiltesting.MakeWorkload("blocked-wl", defaultNamespace).Queue("lq2").Obj()
		finishedWl := utiltesting.MakeWorkload("done-wl", defaultNamespace).
			Queue("lq1").
			ReserveQuota(utiltesting.MakeAdmission("cq1").Obj()).
			Finished().
			Obj()

		mgr, _, _ := setupBurnDownTestManager(t, fakeClock,
			[]*kueue.ClusterQueue{cq},
			[]*kueue.LocalQueue{lq1, lq2},
			[]*kueue.Workload{blockedWl},
		)
		markInadmissible(t, mgr, blockedWl)
		mgr.ScheduleInFlightBurnDown("cq:cq1", "cq1", 90*time.Second)

		// Delete lq1 before finishedWl completes; blockedWl in sibling lq2 must still be requeued when cancelling timer.
		mgr.DeleteLocalQueue(lq1)
		if !fakeClock.HasWaiters() {
			t.Fatalf("deleting unrelated lq1 should not cancel cq1 timer while blocked-wl in lq2 remains inadmissible")
		}

		mgr.QueueAssociatedInadmissibleWorkloadsAfter(context.Background(), finishedWl, nil)

		if fakeClock.HasWaiters() {
			t.Fatalf("fakeClock still has waiters after QueueAssociatedInadmissibleWorkloadsAfter")
		}
		if got := mgr.burnDown.pendingScopeCount(); got != 0 {
			t.Fatalf("pendingScopeCount = %d, want 0", got)
		}
		dump := mgr.Dump()
		if len(dump["cq1"]) != 1 || dump["cq1"][0] != "default/blocked-wl" {
			t.Fatalf("expected blocked-wl in sibling lq2 to be requeued immediately, got Dump() = %v", dump)
		}
	})

	t.Run("QueueAssociatedInadmissibleWorkloadsAfter cancels timers across cohort", func(t *testing.T) {
		base := time.Date(2026, 12, 30, 12, 0, 0, 0, time.UTC)
		fakeClock := testingclock.NewFakeClock(base)

		cq1 := utiltesting.MakeClusterQueue("cq1").Cohort("alpha").QueueingStrategy(kueue.BestEffortFIFO).Obj()
		cq2 := utiltesting.MakeClusterQueue("cq2").Cohort("alpha").QueueingStrategy(kueue.BestEffortFIFO).Obj()
		lq1 := utiltesting.MakeLocalQueue("lq1", defaultNamespace).ClusterQueue("cq1").Obj()
		lq2 := utiltesting.MakeLocalQueue("lq2", defaultNamespace).ClusterQueue("cq2").Obj()
		wl1 := utiltesting.MakeWorkload("wl1", defaultNamespace).Queue("lq1").Obj()
		wl2 := utiltesting.MakeWorkload("wl2", defaultNamespace).Queue("lq2").Obj()
		finishedWl := utiltesting.MakeWorkload("done-wl", defaultNamespace).
			Queue("lq1").
			ReserveQuota(utiltesting.MakeAdmission("cq1").Obj()).
			Finished().
			Obj()

		mgr, _, _ := setupBurnDownTestManager(t, fakeClock,
			[]*kueue.ClusterQueue{cq1, cq2},
			[]*kueue.LocalQueue{lq1, lq2},
			[]*kueue.Workload{wl1, wl2},
		)
		ctx := context.Background()
		mgr.AddOrUpdateCohort(ctx, &kueuealpha.Cohort{ObjectMeta: metav1.ObjectMeta{Name: "alpha"}})
		markInadmissible(t, mgr, wl1, wl2)

		mgr.ScheduleInFlightBurnDown("cohort:alpha", "cq1", 90*time.Second)
		mgr.ScheduleInFlightBurnDown("cohort:alpha", "cq2", 90*time.Second)

		actionCalled := false
		mgr.QueueAssociatedInadmissibleWorkloadsAfter(ctx, finishedWl, func() {
			actionCalled = true
		})
		if !actionCalled {
			t.Fatalf("expected action callback to run")
		}
		if fakeClock.HasWaiters() {
			t.Fatalf("fakeClock still has waiters after QueueAssociatedInadmissibleWorkloadsAfter")
		}
		if got := mgr.burnDown.pendingScopeCount(); got != 0 {
			t.Fatalf("pendingScopeCount = %d, want 0", got)
		}
		// Both cohort CQs should already have their workloads queued back to active heap.
		dump := mgr.Dump()
		if len(dump["cq1"]) != 1 || len(dump["cq2"]) != 1 {
			t.Fatalf("expected both cohort CQs to be requeued immediately, got Dump() = %v", dump)
		}
	})

	t.Run("QueueAssociatedInadmissibleWorkloadsAfter preserves timer on cohort cycle", func(t *testing.T) {
		base := time.Date(2026, 12, 30, 12, 0, 0, 0, time.UTC)
		fakeClock := testingclock.NewFakeClock(base)

		cq1 := utiltesting.MakeClusterQueue("cq1").Cohort("alpha").QueueingStrategy(kueue.BestEffortFIFO).Obj()
		lq1 := utiltesting.MakeLocalQueue("lq1", defaultNamespace).ClusterQueue("cq1").Obj()
		wl1 := utiltesting.MakeWorkload("wl1", defaultNamespace).Queue("lq1").Obj()
		finishedWl := utiltesting.MakeWorkload("done-wl", defaultNamespace).
			Queue("lq1").
			ReserveQuota(utiltesting.MakeAdmission("cq1").Obj()).
			Finished().
			Obj()

		mgr, _, _ := setupBurnDownTestManager(t, fakeClock,
			[]*kueue.ClusterQueue{cq1},
			[]*kueue.LocalQueue{lq1},
			[]*kueue.Workload{wl1},
		)
		ctx := context.Background()
		mgr.AddOrUpdateCohort(ctx, &kueuealpha.Cohort{
			ObjectMeta: metav1.ObjectMeta{Name: "alpha"},
			Spec:       kueuealpha.CohortSpec{Parent: "beta"},
		})
		mgr.AddOrUpdateCohort(ctx, &kueuealpha.Cohort{
			ObjectMeta: metav1.ObjectMeta{Name: "beta"},
			Spec:       kueuealpha.CohortSpec{Parent: "alpha"},
		})
		markInadmissible(t, mgr, wl1)
		mgr.ScheduleInFlightBurnDown("cq:cq1", "cq1", 90*time.Second)

		mgr.QueueAssociatedInadmissibleWorkloadsAfter(ctx, finishedWl, nil)

		if !fakeClock.HasWaiters() {
			t.Fatalf("timer was cancelled despite cohort cycle aborting requeue")
		}
		if got := mgr.burnDown.pendingScopeCount(); got != 1 {
			t.Fatalf("pendingScopeCount = %d, want 1", got)
		}
	})

	t.Run("DeleteLocalQueue removing last inadmissible workload cancels orphaned timer", func(t *testing.T) {
		base := time.Date(2026, 12, 30, 12, 0, 0, 0, time.UTC)
		fakeClock := testingclock.NewFakeClock(base)

		cq := utiltesting.MakeClusterQueue("cq1").QueueingStrategy(kueue.BestEffortFIFO).Obj()
		lq := utiltesting.MakeLocalQueue("lq1", defaultNamespace).ClusterQueue("cq1").Obj()
		blockedWl := utiltesting.MakeWorkload("blocked-wl", defaultNamespace).Queue("lq1").Obj()

		mgr, _, _ := setupBurnDownTestManager(t, fakeClock, []*kueue.ClusterQueue{cq}, []*kueue.LocalQueue{lq}, []*kueue.Workload{blockedWl})
		markInadmissible(t, mgr, blockedWl)
		mgr.ScheduleInFlightBurnDown("lq:default/lq1", "cq1", 60*time.Second)

		mgr.DeleteLocalQueue(lq)

		if fakeClock.HasWaiters() {
			t.Fatalf("fakeClock still has waiters after DeleteLocalQueue removed last inadmissible workload")
		}
		if got := mgr.burnDown.pendingScopeCount(); got != 0 {
			t.Fatalf("pendingScopeCount = %d, want 0", got)
		}
	})

	t.Run("UpdateWorkload moving last inadmissible workload to another CQ cancels orphaned timer on old CQ", func(t *testing.T) {
		base := time.Date(2026, 12, 30, 12, 0, 0, 0, time.UTC)
		fakeClock := testingclock.NewFakeClock(base)

		cq1 := utiltesting.MakeClusterQueue("cq1").QueueingStrategy(kueue.BestEffortFIFO).Obj()
		cq2 := utiltesting.MakeClusterQueue("cq2").QueueingStrategy(kueue.BestEffortFIFO).Obj()
		lq1 := utiltesting.MakeLocalQueue("lq1", defaultNamespace).ClusterQueue("cq1").Obj()
		lq2 := utiltesting.MakeLocalQueue("lq2", defaultNamespace).ClusterQueue("cq2").Obj()
		blockedWl := utiltesting.MakeWorkload("blocked-wl", defaultNamespace).Queue("lq1").Obj()

		mgr, _, _ := setupBurnDownTestManager(t, fakeClock,
			[]*kueue.ClusterQueue{cq1, cq2},
			[]*kueue.LocalQueue{lq1, lq2},
			[]*kueue.Workload{blockedWl},
		)
		markInadmissible(t, mgr, blockedWl)
		mgr.ScheduleInFlightBurnDown("cq:cq1", "cq1", 60*time.Second)

		movedWl := blockedWl.DeepCopy()
		movedWl.Spec.QueueName = "lq2"
		mgr.UpdateWorkload(blockedWl, movedWl)

		if fakeClock.HasWaiters() {
			t.Fatalf("fakeClock still has waiters on cq1 after last inadmissible workload moved to cq2")
		}
		if got := mgr.burnDown.pendingScopeCount(); got != 0 {
			t.Fatalf("pendingScopeCount = %d, want 0", got)
		}
	})

	t.Run("DeleteWorkload of last inadmissible workload cancels orphaned timer", func(t *testing.T) {
		base := time.Date(2026, 12, 30, 12, 0, 0, 0, time.UTC)
		fakeClock := testingclock.NewFakeClock(base)

		cq := utiltesting.MakeClusterQueue("cq1").QueueingStrategy(kueue.BestEffortFIFO).Obj()
		lq := utiltesting.MakeLocalQueue("lq1", defaultNamespace).ClusterQueue("cq1").Obj()
		blockedWl := utiltesting.MakeWorkload("blocked-wl", defaultNamespace).Queue("lq1").Obj()

		mgr, _, _ := setupBurnDownTestManager(t, fakeClock, []*kueue.ClusterQueue{cq}, []*kueue.LocalQueue{lq}, []*kueue.Workload{blockedWl})
		markInadmissible(t, mgr, blockedWl)
		mgr.ScheduleInFlightBurnDown("lq:default/lq1", "cq1", 60*time.Second)

		mgr.DeleteWorkload(blockedWl)

		if fakeClock.HasWaiters() {
			t.Fatalf("fakeClock still has waiters after deleting the only inadmissible workload")
		}
		if got := mgr.burnDown.pendingScopeCount(); got != 0 {
			t.Fatalf("pendingScopeCount = %d, want 0", got)
		}
	})

	t.Run("DeleteClusterQueue cancels pending timers for deleted CQ", func(t *testing.T) {
		base := time.Date(2026, 12, 30, 12, 0, 0, 0, time.UTC)
		fakeClock := testingclock.NewFakeClock(base)

		cq := utiltesting.MakeClusterQueue("cq1").QueueingStrategy(kueue.BestEffortFIFO).Obj()
		mgr, _, _ := setupBurnDownTestManager(t, fakeClock, []*kueue.ClusterQueue{cq}, nil, nil)

		mgr.ScheduleInFlightBurnDown("cq:cq1", "cq1", 60*time.Second)
		if !fakeClock.HasWaiters() {
			t.Fatalf("expected active waiter")
		}
		mgr.DeleteClusterQueue(cq)
		if fakeClock.HasWaiters() {
			t.Fatalf("fakeClock still has waiters after DeleteClusterQueue")
		}
		if got := mgr.burnDown.pendingScopeCount(); got != 0 {
			t.Fatalf("pendingScopeCount = %d, want 0", got)
		}
	})
}

func TestInFlightBurnDown_ContextCancelNoLeaks(t *testing.T) {
	base := time.Date(2026, 12, 30, 12, 0, 0, 0, time.UTC)
	fakeClock := testingclock.NewFakeClock(base)

	cq1 := utiltesting.MakeClusterQueue("cq1").QueueingStrategy(kueue.BestEffortFIFO).Obj()
	cq2 := utiltesting.MakeClusterQueue("cq2").QueueingStrategy(kueue.BestEffortFIFO).Obj()
	lq1 := utiltesting.MakeLocalQueue("lq1", defaultNamespace).ClusterQueue("cq1").Obj()
	lq2 := utiltesting.MakeLocalQueue("lq2", defaultNamespace).ClusterQueue("cq2").Obj()
	wl1 := utiltesting.MakeWorkload("wl1", defaultNamespace).Queue("lq1").Obj()
	wl2 := utiltesting.MakeWorkload("wl2", defaultNamespace).Queue("lq2").Obj()

	mgr, cancel, cleanUpDone := setupBurnDownTestManager(t, fakeClock,
		[]*kueue.ClusterQueue{cq1, cq2},
		[]*kueue.LocalQueue{lq1, lq2},
		[]*kueue.Workload{wl1, wl2},
	)
	markInadmissible(t, mgr, wl1, wl2)

	mgr.ScheduleInFlightBurnDown("scope:1", "cq1", 45*time.Second)
	mgr.ScheduleInFlightBurnDown("scope:2", "cq2", 90*time.Second)
	if !fakeClock.HasWaiters() {
		t.Fatalf("expected active waiters before context cancel")
	}

	// Cancel manager context and wait for CleanUpOnContext to finish deterministically.
	cancel()
	select {
	case <-cleanUpDone:
	case <-time.After(2 * time.Second):
		t.Fatalf("CleanUpOnContext did not finish after context cancellation")
	}

	if fakeClock.HasWaiters() {
		t.Fatalf("fakeClock still has waiters after context cancellation")
	}
	if got := mgr.burnDown.pendingScopeCount(); got != 0 {
		t.Fatalf("pendingScopeCount after cancel = %d, want 0", got)
	}
	if mgr.burnDown.isRunning() {
		t.Fatalf("burn-down worker still running after context cancellation")
	}

	// Advancing past original deadlines must not wake any workloads.
	fakeClock.Step(120 * time.Second)
	if got := mgr.Dump(); got != nil {
		t.Fatalf("workloads woken after context cancel: %v", got)
	}

	// Scheduling after shutdown must be a safe no-op with zero leaked timers/goroutines.
	mgr.ScheduleInFlightBurnDown("scope:post-stop", "cq1", 30*time.Second)
	if fakeClock.HasWaiters() {
		t.Fatalf("schedule after stop created a leaked timer")
	}
	if mgr.burnDown.isRunning() {
		t.Fatalf("schedule after stop spawned a leaked worker goroutine")
	}
}

func TestInFlightBurnDown_ConcurrentStressRace(t *testing.T) {
	base := time.Date(2026, 12, 30, 12, 0, 0, 0, time.UTC)
	fakeClock := testingclock.NewFakeClock(base)

	cqs := []*kueue.ClusterQueue{
		utiltesting.MakeClusterQueue("cq0").QueueingStrategy(kueue.BestEffortFIFO).Obj(),
		utiltesting.MakeClusterQueue("cq1").QueueingStrategy(kueue.BestEffortFIFO).Obj(),
		utiltesting.MakeClusterQueue("cq2").QueueingStrategy(kueue.BestEffortFIFO).Obj(),
	}
	lqs := []*kueue.LocalQueue{
		utiltesting.MakeLocalQueue("lq0", defaultNamespace).ClusterQueue("cq0").Obj(),
		utiltesting.MakeLocalQueue("lq1", defaultNamespace).ClusterQueue("cq1").Obj(),
		utiltesting.MakeLocalQueue("lq2", defaultNamespace).ClusterQueue("cq2").Obj(),
	}
	wls := []*kueue.Workload{
		utiltesting.MakeWorkload("wl0", defaultNamespace).Queue("lq0").Obj(),
		utiltesting.MakeWorkload("wl1", defaultNamespace).Queue("lq1").Obj(),
		utiltesting.MakeWorkload("wl2", defaultNamespace).Queue("lq2").Obj(),
	}

	mgr, cancel, cleanUpDone := setupBurnDownTestManager(t, fakeClock, cqs, lqs, wls,
		WithInFlightMinRequeueInterval(5*time.Second),
	)

	var wg sync.WaitGroup
	for g := range 6 {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			cqRef := kueue.ClusterQueueReference(fmt.Sprintf("cq%d", id%3))
			scope := fmt.Sprintf("scope:%d", id%4)
			for i := range 40 {
				switch i % 4 {
				case 0:
					mgr.ScheduleInFlightBurnDown(scope, cqRef, time.Duration((i%5)+1)*5*time.Second)
				case 1:
					fakeClock.Step(5 * time.Second)
				case 2:
					mgr.CancelInFlightBurnDown(scope)
				case 3:
					wl := utiltesting.MakeWorkload(fmt.Sprintf("done-%d-%d", id, i), defaultNamespace).
						Queue(fmt.Sprintf("lq%d", id%3)).
						Active(false).
						Obj()
					mgr.DeleteWorkload(wl)
				}
			}
		}(g)
	}
	wg.Wait()

	cancel()
	select {
	case <-cleanUpDone:
	case <-time.After(2 * time.Second):
		t.Fatalf("CleanUpOnContext did not complete after concurrent stress")
	}

	if fakeClock.HasWaiters() {
		t.Fatalf("leaked timer waiters after stress teardown")
	}
	if mgr.burnDown.isRunning() {
		t.Fatalf("leaked worker goroutine after stress teardown")
	}
}
