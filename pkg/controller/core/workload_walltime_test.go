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

package core

import (
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus/testutil"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	testingclock "k8s.io/utils/clock/testing"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/event"

	kueue "sigs.k8s.io/kueue/apis/kueue/v1beta2"
	qcache "sigs.k8s.io/kueue/pkg/cache/queue"
	schdcache "sigs.k8s.io/kueue/pkg/cache/scheduler"
	"sigs.k8s.io/kueue/pkg/features"
	"sigs.k8s.io/kueue/pkg/metrics"
	"sigs.k8s.io/kueue/pkg/util/expectations"
	utiltesting "sigs.k8s.io/kueue/pkg/util/testing"
	utiltestingapi "sigs.k8s.io/kueue/pkg/util/testing/v1beta2"
	"sigs.k8s.io/kueue/pkg/workload"
)

func TestWorkloadWalltimeCleanupOnFinishDeleteAndEviction(t *testing.T) {
	features.SetFeatureGateDuringTest(t, features.WalltimePolicy, true)
	ctx, _ := utiltesting.ContextWithLog(t)
	now := time.Date(2026, 12, 28, 12, 0, 0, 0, time.UTC)

	newTestWorkload := func(name string) *kueue.Workload {
		wl := utiltestingapi.MakeWorkload(name, "default").
			Queue("lq-1").
			MaximumExecutionTimeSeconds(1800).
			ReserveQuotaAt(utiltestingapi.MakeAdmission("cq-1").Obj(), now.Add(-5*time.Minute)).
			AdmittedAt(true, now.Add(-5*time.Minute)).
			Obj()
		exp := metav1.NewTime(now.Add(25 * time.Minute))
		wl.Status.ExpiresAt = &exp
		return wl
	}

	t.Run("reconcileFinished clears metric and status.expiresAt", func(t *testing.T) {
		metrics.WorkloadWalltimeRemainingSeconds.Reset()
		wl := newTestWorkload("wl-finished")
		wl.Status.Conditions = append(wl.Status.Conditions, metav1.Condition{
			Type:               kueue.WorkloadFinished,
			Status:             metav1.ConditionTrue,
			Reason:             "Succeeded",
			LastTransitionTime: metav1.NewTime(now),
		})

		cl := utiltesting.NewClientBuilder().
			WithObjects(wl).
			WithStatusSubresource(&kueue.Workload{}).
			Build()
		cc := schdcache.New(cl)
		qm := qcache.NewManagerForUnitTests(cl, cc)
		r := NewWorkloadReconciler(cl, qm, cc, &utiltesting.EventRecorder{}, WithPreemptionExpectations(expectations.NewStore("preemptions")))
		r.clock = testingclock.NewFakeClock(now)

		metrics.ReportWorkloadWalltimeRemaining("default", "lq-1", "cq-1", "wl-finished", 600)
		if got := testutil.CollectAndCount(metrics.WorkloadWalltimeRemainingSeconds); got != 1 {
			t.Fatalf("expected 1 metric series before finish, got %d", got)
		}

		done, _, err := r.reconcileFinished(ctx, wl)
		if err != nil || !done {
			t.Fatalf("reconcileFinished returned done=%v err=%v", done, err)
		}

		if got := testutil.CollectAndCount(metrics.WorkloadWalltimeRemainingSeconds); got != 0 {
			t.Fatalf("expected walltime remaining metric to be cleared on finish, got %d series", got)
		}
		var updated kueue.Workload
		if err := cl.Get(ctx, types.NamespacedName{Namespace: "default", Name: "wl-finished"}, &updated); err != nil {
			t.Fatalf("Get finished workload: %v", err)
		}
		if updated.Status.ExpiresAt != nil {
			t.Fatalf("expected status.expiresAt to be cleared on finish, got %v", updated.Status.ExpiresAt)
		}
	})

	t.Run("handleDelete clears metric", func(t *testing.T) {
		metrics.WorkloadWalltimeRemainingSeconds.Reset()
		wl := newTestWorkload("wl-deleted")
		cl := utiltesting.NewClientBuilder().Build()
		cc := schdcache.New(cl)
		qm := qcache.NewManagerForUnitTests(cl, cc)
		r := NewWorkloadReconciler(cl, qm, cc, &utiltesting.EventRecorder{}, WithPreemptionExpectations(expectations.NewStore("preemptions")))

		metrics.ReportWorkloadWalltimeRemaining("default", "lq-1", "cq-1", "wl-deleted", 900)
		r.handleDelete(ctx, event.TypedDeleteEvent[*kueue.Workload]{Object: wl})

		if got := testutil.CollectAndCount(metrics.WorkloadWalltimeRemainingSeconds); got != 0 {
			t.Fatalf("expected walltime remaining metric to be cleared on delete, got %d series", got)
		}
	})

	t.Run("handleBackToPendingWorkload and reconcileMaxExecutionTime clear metric and expiresAt on eviction", func(t *testing.T) {
		metrics.WorkloadWalltimeRemainingSeconds.Reset()
		oldWL := newTestWorkload("wl-evicted")
		newWL := oldWL.DeepCopy()
		newWL.Status.Admission = nil
		newWL.Status.Conditions = []metav1.Condition{{
			Type:               kueue.WorkloadAdmitted,
			Status:             metav1.ConditionFalse,
			Reason:             "Preempted",
			LastTransitionTime: metav1.NewTime(now),
		}}

		cl := utiltesting.NewClientBuilder().
			WithObjects(newWL).
			WithStatusSubresource(&kueue.Workload{}).
			Build()
		cc := schdcache.New(cl)
		qm := qcache.NewManagerForUnitTests(cl, cc)
		r := NewWorkloadReconciler(cl, qm, cc, &utiltesting.EventRecorder{}, WithPreemptionExpectations(expectations.NewStore("preemptions")))
		r.clock = testingclock.NewFakeClock(now)

		metrics.ReportWorkloadWalltimeRemaining("default", "lq-1", "cq-1", "wl-evicted", 900)
		r.handleBackToPendingWorkload(ctx, oldWL, newWL, workload.Key(newWL))

		if got := testutil.CollectAndCount(metrics.WorkloadWalltimeRemainingSeconds); got != 0 {
			t.Fatalf("expected walltime remaining metric to be cleared on eviction, got %d series", got)
		}

		// Reconcile clears stale expiresAt when workload is no longer admitted.
		if _, err := r.reconcileMaxExecutionTime(ctx, newWL); err != nil {
			t.Fatalf("reconcileMaxExecutionTime: %v", err)
		}
		var updated kueue.Workload
		if err := cl.Get(ctx, types.NamespacedName{Namespace: "default", Name: "wl-evicted"}, &updated); err != nil {
			t.Fatalf("Get evicted workload: %v", err)
		}
		if updated.Status.ExpiresAt != nil {
			t.Fatalf("expected status.expiresAt to be cleared on eviction, got %v", updated.Status.ExpiresAt)
		}
	})

	t.Run("reconcileInactive clears expiresAt", func(t *testing.T) {
		metrics.WorkloadWalltimeRemainingSeconds.Reset()
		wl := newTestWorkload("wl-inactive")
		wl.Spec.Active = ptr.To(false)
		cl := utiltesting.NewClientBuilder().
			WithObjects(wl).
			WithStatusSubresource(&kueue.Workload{}).
			Build()
		cc := schdcache.New(cl)
		qm := qcache.NewManagerForUnitTests(cl, cc)
		r := NewWorkloadReconciler(cl, qm, cc, &utiltesting.EventRecorder{}, WithPreemptionExpectations(expectations.NewStore("preemptions")))
		r.clock = testingclock.NewFakeClock(now)

		metrics.ReportWorkloadWalltimeRemaining("default", "lq-1", "cq-1", "wl-inactive", 900)
		if _, _, err := r.reconcileInactive(ctx, wl); err != nil {
			t.Fatalf("reconcileInactive: %v", err)
		}
		if got := testutil.CollectAndCount(metrics.WorkloadWalltimeRemainingSeconds); got != 0 {
			t.Fatalf("expected walltime remaining metric to be cleared when inactive, got %d series", got)
		}
		var updated kueue.Workload
		if err := cl.Get(ctx, types.NamespacedName{Namespace: "default", Name: "wl-inactive"}, &updated); err != nil {
			t.Fatalf("Get inactive workload: %v", err)
		}
		if updated.Status.ExpiresAt != nil {
			t.Fatalf("expected status.expiresAt to be cleared when inactive, got %v", updated.Status.ExpiresAt)
		}
	})
}
