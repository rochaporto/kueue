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
	"errors"
	"fmt"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus/testutil"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	apimeta "k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/tools/reference"
	testingclock "k8s.io/utils/clock/testing"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
	"sigs.k8s.io/controller-runtime/pkg/event"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	kueue "sigs.k8s.io/kueue/apis/kueue/v1beta1"
	"sigs.k8s.io/kueue/pkg/cache"
	"sigs.k8s.io/kueue/pkg/constants"
	controllerconstants "sigs.k8s.io/kueue/pkg/controller/constants"
	"sigs.k8s.io/kueue/pkg/features"
	"sigs.k8s.io/kueue/pkg/metrics"
	"sigs.k8s.io/kueue/pkg/queue"
	utiltesting "sigs.k8s.io/kueue/pkg/util/testing"
	walltimeutil "sigs.k8s.io/kueue/pkg/util/walltime"
)

type fakeWalltimeEvaluator struct {
	mu       sync.Mutex
	leadTime time.Duration
	err      error
	calls    []resolveLeadTimeCall
}

type resolveLeadTimeCall struct {
	namespace         string
	queueName         string
	priorityClassName string
}

var _ walltimeutil.Evaluator = (*fakeWalltimeEvaluator)(nil)

func (f *fakeWalltimeEvaluator) Evaluate(_ context.Context, input walltimeutil.WorkloadInput) (walltimeutil.EvaluationResult, error) {
	return walltimeutil.NoopEvaluator{}.Evaluate(context.Background(), input)
}

func (f *fakeWalltimeEvaluator) ResolveWarningLeadTime(_ context.Context, namespace, queueName, priorityClassName string) (time.Duration, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.calls = append(f.calls, resolveLeadTimeCall{
		namespace:         namespace,
		queueName:         queueName,
		priorityClassName: priorityClassName,
	})
	if f.err != nil {
		return 0, f.err
	}
	return f.leadTime, nil
}

func (f *fakeWalltimeEvaluator) callCount() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return len(f.calls)
}

func (f *fakeWalltimeEvaluator) lastCall() resolveLeadTimeCall {
	f.mu.Lock()
	defer f.mu.Unlock()
	if len(f.calls) == 0 {
		return resolveLeadTimeCall{}
	}
	return f.calls[len(f.calls)-1]
}

type walltimeTestHarness struct {
	client         client.Client
	reconciler     *WorkloadReconciler
	recorder       *utiltesting.EventRecorder
	clock          *testingclock.FakeClock
	statusPatchCnt *atomic.Int32
	metaPatchCnt   *atomic.Int32
	cqCache        *cache.Cache
	qManager       *queue.Manager
	ctx            context.Context
	cancel         context.CancelFunc
}

func newWalltimeTestHarness(t *testing.T, now time.Time, objs []client.Object, opts ...Option) *walltimeTestHarness {
	t.Helper()

	t.Cleanup(metrics.WorkloadWalltimeRemainingSeconds.Reset)
	metrics.WorkloadWalltimeRemainingSeconds.Reset()

	var statusPatchCnt atomic.Int32
	var metaPatchCnt atomic.Int32
	clientBuilder := utiltesting.NewClientBuilder().
		WithObjects(objs...).
		WithStatusSubresource(objs...).
		WithInterceptorFuncs(interceptor.Funcs{
			Patch: func(ctx context.Context, clnt client.WithWatch, obj client.Object, patch client.Patch, patchOpts ...client.PatchOption) error {
				metaPatchCnt.Add(1)
				return clnt.Patch(ctx, obj, patch, patchOpts...)
			},
			SubResourcePatch: func(ctx context.Context, clnt client.Client, subResourceName string, obj client.Object, patch client.Patch, patchOpts ...client.SubResourcePatchOption) error {
				if subResourceName == "status" {
					statusPatchCnt.Add(1)
				}
				return utiltesting.TreatSSAAsStrategicMerge(ctx, clnt, subResourceName, obj, patch, patchOpts...)
			},
		})
	cl := clientBuilder.Build()
	recorder := &utiltesting.EventRecorder{}
	cqCache := cache.New(cl)
	qManager := queue.NewManager(cl, cqCache)
	rec := NewWorkloadReconciler(cl, qManager, cqCache, recorder, opts...)
	fakeClock := testingclock.NewFakeClock(now)
	rec.clock = fakeClock

	ctxWithLogger, _ := utiltesting.ContextWithLog(t)
	ctx, cancel := context.WithCancel(ctxWithLogger)
	t.Cleanup(cancel)

	return &walltimeTestHarness{
		client:         cl,
		reconciler:     rec,
		recorder:       recorder,
		clock:          fakeClock,
		statusPatchCnt: &statusPatchCnt,
		metaPatchCnt:   &metaPatchCnt,
		cqCache:        cqCache,
		qManager:       qManager,
		ctx:            ctx,
		cancel:         cancel,
	}
}

func (h *walltimeTestHarness) addQueuePair(t *testing.T, cqName, lqName, ns string, admissionChecks ...string) {
	t.Helper()
	cqBuilder := utiltesting.MakeClusterQueue(cqName)
	if len(admissionChecks) > 0 {
		cqBuilder = cqBuilder.AdmissionChecks(admissionChecks...)
	}
	cq := cqBuilder.Obj()
	lq := utiltesting.MakeLocalQueue(lqName, ns).ClusterQueue(cqName).Obj()
	if err := h.client.Create(h.ctx, cq); err != nil {
		t.Fatalf("create ClusterQueue %s: %v", cqName, err)
	}
	if err := h.cqCache.AddClusterQueue(h.ctx, cq); err != nil {
		t.Fatalf("add ClusterQueue %s to cache: %v", cqName, err)
	}
	if err := h.qManager.AddClusterQueue(h.ctx, cq); err != nil {
		t.Fatalf("add ClusterQueue %s to manager: %v", cqName, err)
	}
	if err := h.client.Create(h.ctx, lq); err != nil {
		t.Fatalf("create LocalQueue %s/%s: %v", ns, lqName, err)
	}
	if err := h.qManager.AddLocalQueue(h.ctx, lq); err != nil {
		t.Fatalf("add LocalQueue %s/%s to manager: %v", ns, lqName, err)
	}
}

func filterEventsByReason(events []utiltesting.EventRecord, reason string) []utiltesting.EventRecord {
	var out []utiltesting.EventRecord
	for _, ev := range events {
		if ev.Reason == reason {
			out = append(out, ev)
		}
	}
	return out
}

func TestWorkloadWalltimeFeatureGateDisabled(t *testing.T) {
	features.SetFeatureGateDuringTest(t, features.WalltimePolicy, false)

	t0 := time.Date(2026, 12, 30, 10, 0, 0, 0, time.UTC)
	wl := utiltesting.MakeWorkload("wl-disabled", "team-a").
		Queue("lq-a").
		ReserveQuota(utiltesting.MakeAdmission("cq-a").Obj()).
		AdmittedAt(true, t0).
		MaximumExecutionTimeSeconds(3600).
		ControllerReference(batchv1.SchemeGroupVersion.WithKind("Job"), "job-a", "uid-job-a").
		Obj()

	eval := &fakeWalltimeEvaluator{leadTime: 30 * time.Minute}
	h := newWalltimeTestHarness(t, t0.Add(45*time.Minute), []client.Object{wl}, WithWalltimeEvaluator(eval))
	h.addQueuePair(t, "cq-a", "lq-a", "team-a")

	res, err := h.reconciler.Reconcile(h.ctx, reconcile.Request{NamespacedName: client.ObjectKeyFromObject(wl)})
	if err != nil {
		t.Fatalf("Reconcile() error = %v, want nil", err)
	}
	if res.RequeueAfter != 15*time.Minute {
		t.Errorf("Reconcile() RequeueAfter = %v, want 15m", res.RequeueAfter)
	}

	got := &kueue.Workload{}
	if err := h.client.Get(h.ctx, client.ObjectKeyFromObject(wl), got); err != nil {
		t.Fatalf("Get() error = %v", err)
	}
	if got.Status.ExpiresAt != nil {
		t.Errorf("Status.ExpiresAt = %v, want nil when WalltimePolicy feature gate is disabled", got.Status.ExpiresAt)
	}
	if h.statusPatchCnt.Load() != 0 {
		t.Errorf("status patch count = %d, want 0", h.statusPatchCnt.Load())
	}
	if eval.callCount() != 0 {
		t.Errorf("evaluator call count = %d, want 0", eval.callCount())
	}
	if warnEvents := filterEventsByReason(h.recorder.RecordedEvents, controllerconstants.WalltimeExpiringSoon); len(warnEvents) != 0 {
		t.Errorf("unexpected WalltimeExpiringSoon events: %+v", warnEvents)
	}
	if gotSeries := testutil.CollectAndCount(metrics.WorkloadWalltimeRemainingSeconds); gotSeries != 0 {
		t.Errorf("WorkloadWalltimeRemainingSeconds series count = %d, want 0", gotSeries)
	}
}

func TestWorkloadWalltimeOmittedEvaluatorBackwardCompatible(t *testing.T) {
	features.SetFeatureGateDuringTest(t, features.WalltimePolicy, true)

	t0 := time.Date(2026, 12, 30, 10, 0, 0, 0, time.UTC)

	for name, opts := range map[string][]Option{
		"omitted":  nil,
		"nil eval": {WithWalltimeEvaluator(nil)},
	} {
		t.Run(name, func(t *testing.T) {
			wl := utiltesting.MakeWorkload("wl-noop", "team-a").
				Queue("lq-a").
				ReserveQuota(utiltesting.MakeAdmission("cq-a").Obj()).
				AdmittedAt(true, t0).
				MaximumExecutionTimeSeconds(1200).
				Obj()

			h := newWalltimeTestHarness(t, t0.Add(200*time.Second), []client.Object{wl}, opts...)
			h.addQueuePair(t, "cq-a", "lq-a", "team-a")

			res, err := h.reconciler.Reconcile(h.ctx, reconcile.Request{NamespacedName: client.ObjectKeyFromObject(wl)})
			if err != nil {
				t.Fatalf("first Reconcile() error = %v", err)
			}
			if res.RequeueAfter != 1000*time.Second {
				t.Errorf("RequeueAfter = %v, want 1000s", res.RequeueAfter)
			}
			if h.statusPatchCnt.Load() != 1 {
				t.Errorf("status patch count after first reconcile = %d, want 1", h.statusPatchCnt.Load())
			}

			got := &kueue.Workload{}
			if err := h.client.Get(h.ctx, client.ObjectKeyFromObject(wl), got); err != nil {
				t.Fatalf("Get() error = %v", err)
			}
			wantExpiry := t0.Add(1200 * time.Second)
			if got.Status.ExpiresAt == nil || !got.Status.ExpiresAt.Time.Equal(wantExpiry) {
				t.Fatalf("Status.ExpiresAt = %v, want %v", got.Status.ExpiresAt, wantExpiry)
			}
			if gotVal := testutil.ToFloat64(metrics.WorkloadWalltimeRemainingSeconds.WithLabelValues("team-a", "lq-a", "cq-a", "wl-noop")); gotVal != 1000 {
				t.Errorf("remaining metric = %v, want 1000", gotVal)
			}
			if warnEvents := filterEventsByReason(h.recorder.RecordedEvents, controllerconstants.WalltimeExpiringSoon); len(warnEvents) != 0 {
				t.Errorf("unexpected WalltimeExpiringSoon events with noop evaluator: %+v", warnEvents)
			}

			// Second reconcile must not issue another status patch.
			h.clock.Step(100 * time.Second)
			if _, err := h.reconciler.Reconcile(h.ctx, reconcile.Request{NamespacedName: client.ObjectKeyFromObject(wl)}); err != nil {
				t.Fatalf("second Reconcile() error = %v", err)
			}
			if h.statusPatchCnt.Load() != 1 {
				t.Errorf("status patch count after second reconcile = %d, want 1 (zero churn)", h.statusPatchCnt.Load())
			}
			if gotVal := testutil.ToFloat64(metrics.WorkloadWalltimeRemainingSeconds.WithLabelValues("team-a", "lq-a", "cq-a", "wl-noop")); gotVal != 900 {
				t.Errorf("remaining metric after second reconcile = %v, want 900", gotVal)
			}
		})
	}
}

func TestWorkloadWalltimeExpiresAtZeroChurnOnAdmissionTransition(t *testing.T) {
	features.SetFeatureGateDuringTest(t, features.WalltimePolicy, true)

	// Align fake clock with real wall clock truncated to seconds because
	// workload.SyncAdmittedCondition delegates LastTransitionTime to apimeta.SetStatusCondition.
	now := time.Now().Truncate(time.Second)
	wl := utiltesting.MakeWorkload("wl-admit", "team-a").
		Queue("lq-a").
		ReserveQuotaAt(utiltesting.MakeAdmission("cq-a").Obj(), now).
		AdmissionCheck(kueue.AdmissionCheckState{
			Name:  "check-1",
			State: kueue.CheckStateReady,
		}).
		MaximumExecutionTimeSeconds(3600).
		Obj()

	eval := &fakeWalltimeEvaluator{leadTime: 10 * time.Minute}
	h := newWalltimeTestHarness(t, now, []client.Object{wl}, WithWalltimeEvaluator(eval))
	h.addQueuePair(t, "cq-a", "lq-a", "team-a", "check-1")

	// First reconcile transitions QuotaReserved -> Admitted=True and stamps status.expiresAt once.
	res, err := h.reconciler.Reconcile(h.ctx, reconcile.Request{NamespacedName: client.ObjectKeyFromObject(wl)})
	if err != nil {
		t.Fatalf("admission Reconcile() error = %v", err)
	}
	if res.RequeueAfter <= 0 || res.RequeueAfter > 50*time.Minute+2*time.Second {
		t.Errorf("admission Reconcile() RequeueAfter = %v, want ~50m", res.RequeueAfter)
	}

	got := &kueue.Workload{}
	if err := h.client.Get(h.ctx, client.ObjectKeyFromObject(wl), got); err != nil {
		t.Fatalf("Get() error = %v", err)
	}
	admittedCond := apimeta.FindStatusCondition(got.Status.Conditions, kueue.WorkloadAdmitted)
	if admittedCond == nil || admittedCond.Status != metav1.ConditionTrue {
		t.Fatalf("expected Admitted=True condition, got %+v", got.Status.Conditions)
	}
	wantExpiry := admittedCond.LastTransitionTime.Time.UTC().Truncate(time.Second).Add(3600 * time.Second)
	if got.Status.ExpiresAt == nil || !got.Status.ExpiresAt.Time.Equal(wantExpiry) {
		t.Fatalf("Status.ExpiresAt = %v, want %v", got.Status.ExpiresAt, wantExpiry)
	}

	patchesAfterAdmit := h.statusPatchCnt.Load()
	// Expect 2 status patches on the admission transition reconcile:
	// 1 for ApplyAdmissionStatus (Admitted=True) + 1 for stamping status.expiresAt.
	if patchesAfterAdmit != 2 {
		t.Errorf("status patch count after admission transition = %d, want 2", patchesAfterAdmit)
	}

	// Subsequent reconciles must NOT issue any additional status patches.
	for i := 1; i <= 5; i++ {
		h.clock.Step(time.Minute)
		if _, err := h.reconciler.Reconcile(h.ctx, reconcile.Request{NamespacedName: client.ObjectKeyFromObject(wl)}); err != nil {
			t.Fatalf("subsequent Reconcile #%d error = %v", i, err)
		}
	}
	if gotPatches := h.statusPatchCnt.Load(); gotPatches != patchesAfterAdmit {
		t.Errorf("status patch count grew from %d to %d across subsequent reconciles (etcd write churn)", patchesAfterAdmit, gotPatches)
	}
}

func TestWorkloadWalltimeEvictionAndReadmission(t *testing.T) {
	features.SetFeatureGateDuringTest(t, features.WalltimePolicy, true)

	t0 := time.Date(2026, 12, 30, 10, 0, 0, 0, time.UTC)
	const maxExec int32 = 3600
	const t1 int32 = 600 // Ran 10 minutes before eviction.
	t2 := t0.Add(30 * time.Minute)

	wl := utiltesting.MakeWorkload("wl-readmit", "team-ml").
		Queue("lq-gpu").
		ReserveQuota(utiltesting.MakeAdmission("cq-gpu").Obj()).
		AdmittedAt(true, t0).
		MaximumExecutionTimeSeconds(maxExec).
		Obj()

	h := newWalltimeTestHarness(t, t0, []client.Object{wl})
	h.addQueuePair(t, "cq-gpu", "lq-gpu", "team-ml")
	key := client.ObjectKeyFromObject(wl)

	// 1. First admission stamps expiresAt = T0 + 3600s once.
	if _, err := h.reconciler.Reconcile(h.ctx, reconcile.Request{NamespacedName: key}); err != nil {
		t.Fatalf("initial Reconcile() error = %v", err)
	}
	got := &kueue.Workload{}
	if err := h.client.Get(h.ctx, key, got); err != nil {
		t.Fatalf("Get() error = %v", err)
	}
	wantFirstExpiry := t0.Add(time.Duration(maxExec) * time.Second)
	if got.Status.ExpiresAt == nil || !got.Status.ExpiresAt.Time.Equal(wantFirstExpiry) {
		t.Fatalf("first admission ExpiresAt = %v, want %v", got.Status.ExpiresAt, wantFirstExpiry)
	}
	if h.statusPatchCnt.Load() != 1 {
		t.Fatalf("status patch count after initial admission = %d, want 1", h.statusPatchCnt.Load())
	}
	if gotVal := testutil.ToFloat64(metrics.WorkloadWalltimeRemainingSeconds.WithLabelValues("team-ml", "lq-gpu", "cq-gpu", "wl-readmit")); gotVal != 3600 {
		t.Errorf("initial remaining metric = %v, want 3600", gotVal)
	}

	// 2. Subsequent reconcile while admitted issues 0 status patches.
	h.clock.SetTime(t0.Add(5 * time.Minute))
	if _, err := h.reconciler.Reconcile(h.ctx, reconcile.Request{NamespacedName: key}); err != nil {
		t.Fatalf("mid-run Reconcile() error = %v", err)
	}
	if h.statusPatchCnt.Load() != 1 {
		t.Fatalf("status patch count after mid-run reconcile = %d, want 1", h.statusPatchCnt.Load())
	}
	if gotVal := testutil.ToFloat64(metrics.WorkloadWalltimeRemainingSeconds.WithLabelValues("team-ml", "lq-gpu", "cq-gpu", "wl-readmit")); gotVal != 3300 {
		t.Errorf("mid-run remaining metric = %v, want 3300", gotVal)
	}

	// 3. Evict workload after T1=600s and unset quota reservation (AccumulatedPastExexcutionTimeSeconds = 600).
	h.clock.SetTime(t0.Add(time.Duration(t1) * time.Second))
	if err := h.client.Get(h.ctx, key, got); err != nil {
		t.Fatalf("Get() before eviction error = %v", err)
	}
	orig := got.DeepCopy()
	apimeta.SetStatusCondition(&got.Status.Conditions, metav1.Condition{
		Type:               kueue.WorkloadEvicted,
		Status:             metav1.ConditionTrue,
		Reason:             kueue.WorkloadEvictedByPreemption,
		Message:            "Preempted",
		LastTransitionTime: metav1.NewTime(h.clock.Now()),
	})
	got.Status.Admission = nil
	apimeta.SetStatusCondition(&got.Status.Conditions, metav1.Condition{
		Type:               kueue.WorkloadQuotaReserved,
		Status:             metav1.ConditionFalse,
		Reason:             "Pending",
		Message:            "Pending re-scheduling",
		LastTransitionTime: metav1.NewTime(h.clock.Now()),
	})
	apimeta.SetStatusCondition(&got.Status.Conditions, metav1.Condition{
		Type:               kueue.WorkloadAdmitted,
		Status:             metav1.ConditionFalse,
		Reason:             "NoReservation",
		Message:            "Evicted",
		LastTransitionTime: metav1.NewTime(h.clock.Now()),
	})
	got.Status.AccumulatedPastExexcutionTimeSeconds = ptr.To(t1)
	if err := h.client.Status().Patch(h.ctx, got, client.MergeFrom(orig)); err != nil {
		t.Fatalf("simulate eviction status patch error = %v", err)
	}

	patchesBeforeEvictReconcile := h.statusPatchCnt.Load()
	if _, err := h.reconciler.Reconcile(h.ctx, reconcile.Request{NamespacedName: key}); err != nil {
		t.Fatalf("post-eviction Reconcile() error = %v", err)
	}
	if err := h.client.Get(h.ctx, key, got); err != nil {
		t.Fatalf("Get() after eviction reconcile error = %v", err)
	}
	if got.Status.ExpiresAt != nil {
		t.Errorf("Status.ExpiresAt after eviction = %v, want nil", got.Status.ExpiresAt)
	}
	if h.statusPatchCnt.Load() != patchesBeforeEvictReconcile+1 {
		t.Errorf("expected exactly 1 status patch to clear expiresAt on eviction, got %d", h.statusPatchCnt.Load()-patchesBeforeEvictReconcile)
	}
	if series := testutil.CollectAndCount(metrics.WorkloadWalltimeRemainingSeconds); series != 0 {
		t.Errorf("WorkloadWalltimeRemainingSeconds series after eviction = %d, want 0", series)
	}

	// Reconciling again while pending must issue 0 status patches.
	patchesWhilePending := h.statusPatchCnt.Load()
	if _, err := h.reconciler.Reconcile(h.ctx, reconcile.Request{NamespacedName: key}); err != nil {
		t.Fatalf("pending Reconcile() error = %v", err)
	}
	if h.statusPatchCnt.Load() != patchesWhilePending {
		t.Errorf("unexpected status patch while pending: got %d, want %d", h.statusPatchCnt.Load(), patchesWhilePending)
	}

	// 4. Re-admit at T2 with accumulated T1=600s -> expiresAt = T2 + (3600 - 600) = T2 + 3000s.
	h.clock.SetTime(t2)
	if err := h.client.Get(h.ctx, key, got); err != nil {
		t.Fatalf("Get() before re-admission error = %v", err)
	}
	orig = got.DeepCopy()
	got.Status.Admission = utiltesting.MakeAdmission("cq-gpu").Obj()
	apimeta.SetStatusCondition(&got.Status.Conditions, metav1.Condition{
		Type:               kueue.WorkloadEvicted,
		Status:             metav1.ConditionFalse,
		Reason:             "QuotaReserved",
		Message:            "Previously preempted",
		LastTransitionTime: metav1.NewTime(t2),
	})
	apimeta.SetStatusCondition(&got.Status.Conditions, metav1.Condition{
		Type:               kueue.WorkloadQuotaReserved,
		Status:             metav1.ConditionTrue,
		Reason:             "QuotaReserved",
		Message:            "Quota reserved",
		LastTransitionTime: metav1.NewTime(t2),
	})
	apimeta.SetStatusCondition(&got.Status.Conditions, metav1.Condition{
		Type:               kueue.WorkloadAdmitted,
		Status:             metav1.ConditionTrue,
		Reason:             "Admitted",
		Message:            "Re-admitted",
		LastTransitionTime: metav1.NewTime(t2),
	})
	if err := h.client.Status().Patch(h.ctx, got, client.MergeFrom(orig)); err != nil {
		t.Fatalf("simulate re-admission status patch error = %v", err)
	}

	patchesBeforeReadmit := h.statusPatchCnt.Load()
	if _, err := h.reconciler.Reconcile(h.ctx, reconcile.Request{NamespacedName: key}); err != nil {
		t.Fatalf("re-admission Reconcile() error = %v", err)
	}
	if err := h.client.Get(h.ctx, key, got); err != nil {
		t.Fatalf("Get() after re-admission error = %v", err)
	}
	wantSecondExpiry := t2.Add(time.Duration(maxExec-t1) * time.Second)
	if got.Status.ExpiresAt == nil || !got.Status.ExpiresAt.Time.Equal(wantSecondExpiry) {
		t.Fatalf("re-admission ExpiresAt = %v, want %v (T2 + maxExec - T1)", got.Status.ExpiresAt, wantSecondExpiry)
	}
	if h.statusPatchCnt.Load() != patchesBeforeReadmit+1 {
		t.Errorf("expected exactly 1 status patch on re-admission, got %d", h.statusPatchCnt.Load()-patchesBeforeReadmit)
	}
	if gotVal := testutil.ToFloat64(metrics.WorkloadWalltimeRemainingSeconds.WithLabelValues("team-ml", "lq-gpu", "cq-gpu", "wl-readmit")); gotVal != 3000 {
		t.Errorf("re-admission remaining metric = %v, want 3000", gotVal)
	}

	// 5. Subsequent reconcile after re-admission must issue 0 status patches.
	patchesAfterReadmit := h.statusPatchCnt.Load()
	h.clock.Step(120 * time.Second)
	if _, err := h.reconciler.Reconcile(h.ctx, reconcile.Request{NamespacedName: key}); err != nil {
		t.Fatalf("post-readmission Reconcile() error = %v", err)
	}
	if h.statusPatchCnt.Load() != patchesAfterReadmit {
		t.Errorf("unexpected status patch on subsequent post-readmission reconcile: got %d, want %d", h.statusPatchCnt.Load(), patchesAfterReadmit)
	}
	if gotVal := testutil.ToFloat64(metrics.WorkloadWalltimeRemainingSeconds.WithLabelValues("team-ml", "lq-gpu", "cq-gpu", "wl-readmit")); gotVal != 2880 {
		t.Errorf("post-readmission remaining metric = %v, want 2880", gotVal)
	}
}

func TestWorkloadWalltimePreExpiryWarningDeduplicationAndOwnerEvent(t *testing.T) {
	features.SetFeatureGateDuringTest(t, features.WalltimePolicy, true)

	t0 := time.Date(2026, 12, 30, 10, 0, 0, 0, time.UTC)
	jobSetGVK := schema.GroupVersionKind{Group: "jobset.x-k8s.io", Version: "v1alpha2", Kind: "JobSet"}
	wl := utiltesting.MakeWorkload("wl-warn", "team-ml").
		UID("uid-wl-1").
		Queue("lq-h100").
		ReserveQuota(utiltesting.MakeAdmission("cq-h100").Obj()).
		AdmittedAt(true, t0).
		MaximumExecutionTimeSeconds(3600).
		ControllerReference(jobSetGVK, "llama-train-42", "uid-jobset-42").
		Obj()

	eval := &fakeWalltimeEvaluator{leadTime: 15 * time.Minute}
	h := newWalltimeTestHarness(t, t0, []client.Object{wl}, WithWalltimeEvaluator(eval))
	h.addQueuePair(t, "cq-h100", "lq-h100", "team-ml")
	key := client.ObjectKeyFromObject(wl)

	// Verify that an unstructured owner reference for an unregistered CRD (JobSet)
	// resolves cleanly via client-go's reference.GetReference without needing the CRD in scheme.
	owner := metav1.GetControllerOf(wl)
	ownerUnstructured := &unstructured.Unstructured{}
	ownerUnstructured.SetAPIVersion(owner.APIVersion)
	ownerUnstructured.SetKind(owner.Kind)
	ownerUnstructured.SetNamespace(wl.Namespace)
	ownerUnstructured.SetName(owner.Name)
	ownerUnstructured.SetUID(owner.UID)
	objRef, refErr := reference.GetReference(runtime.NewScheme(), ownerUnstructured)
	if refErr != nil {
		t.Fatalf("reference.GetReference(emptyScheme, ownerUnstructured) error = %v", refErr)
	}
	if objRef.Kind != "JobSet" || objRef.APIVersion != "jobset.x-k8s.io/v1alpha2" || objRef.Name != "llama-train-42" || objRef.Namespace != "team-ml" || objRef.UID != "uid-jobset-42" {
		t.Fatalf("unexpected ObjectReference: %+v", objRef)
	}

	// 1. At T0: before warning threshold -> schedule single requeue at expiresAt - warningLeadTime (45m).
	res, err := h.reconciler.Reconcile(h.ctx, reconcile.Request{NamespacedName: key})
	if err != nil {
		t.Fatalf("T0 Reconcile() error = %v", err)
	}
	if res.RequeueAfter != 45*time.Minute {
		t.Errorf("T0 RequeueAfter = %v, want 45m", res.RequeueAfter)
	}
	if warnEvents := filterEventsByReason(h.recorder.RecordedEvents, controllerconstants.WalltimeExpiringSoon); len(warnEvents) != 0 {
		t.Errorf("T0 unexpected warning events: %+v", warnEvents)
	}
	if gotVal := testutil.ToFloat64(metrics.WorkloadWalltimeRemainingSeconds.WithLabelValues("team-ml", "lq-h100", "cq-h100", "wl-warn")); gotVal != 3600 {
		t.Errorf("T0 remaining metric = %v, want 3600", gotVal)
	}

	// 2. 1 second before warning threshold -> still no warning, requeue in 1s.
	h.clock.SetTime(t0.Add(45*time.Minute - time.Second))
	res, err = h.reconciler.Reconcile(h.ctx, reconcile.Request{NamespacedName: key})
	if err != nil {
		t.Fatalf("T0+44m59s Reconcile() error = %v", err)
	}
	if res.RequeueAfter != time.Second {
		t.Errorf("T0+44m59s RequeueAfter = %v, want 1s", res.RequeueAfter)
	}
	if warnEvents := filterEventsByReason(h.recorder.RecordedEvents, controllerconstants.WalltimeExpiringSoon); len(warnEvents) != 0 {
		t.Errorf("T0+44m59s unexpected warning events: %+v", warnEvents)
	}

	// 3. Exactly at expiresAt - warningLeadTime (T0 + 45m) -> emit exactly 1 warning on Workload and 1 on owner JobSet.
	patchesBeforeWarn := h.statusPatchCnt.Load()
	metaBeforeWarn := h.metaPatchCnt.Load()
	h.clock.SetTime(t0.Add(45 * time.Minute))
	res, err = h.reconciler.Reconcile(h.ctx, reconcile.Request{NamespacedName: key})
	if err != nil {
		t.Fatalf("T0+45m Reconcile() error = %v", err)
	}
	if res.RequeueAfter != 15*time.Minute {
		t.Errorf("T0+45m RequeueAfter = %v, want 15m", res.RequeueAfter)
	}
	if h.statusPatchCnt.Load() != patchesBeforeWarn {
		t.Errorf("warning emission must not write to Workload status: status patch count = %d, want %d", h.statusPatchCnt.Load(), patchesBeforeWarn)
	}
	if h.metaPatchCnt.Load() != metaBeforeWarn+1 {
		t.Errorf("warning emission should persist dedup annotation once: meta patch count = %d, want %d", h.metaPatchCnt.Load(), metaBeforeWarn+1)
	}
	warnedWL := &kueue.Workload{}
	if err := h.client.Get(h.ctx, key, warnedWL); err != nil {
		t.Fatalf("Get() after warning error = %v", err)
	}
	if gotEpoch := warnedWL.Annotations[walltimeWarningEpochAnnotation]; gotEpoch != t0.Format(time.RFC3339) {
		t.Errorf("persisted warning epoch annotation = %q, want %q", gotEpoch, t0.Format(time.RFC3339))
	}
	warnEvents := filterEventsByReason(h.recorder.RecordedEvents, controllerconstants.WalltimeExpiringSoon)
	if len(warnEvents) != 2 {
		t.Fatalf("expected 2 WalltimeExpiringSoon events (Workload + owner JobSet), got %d: %+v", len(warnEvents), warnEvents)
	}
	wantKeys := []types.NamespacedName{
		{Namespace: "team-ml", Name: "wl-warn"},
		{Namespace: "team-ml", Name: "llama-train-42"},
	}
	for i, wantKey := range wantKeys {
		ev := warnEvents[i]
		if ev.Key != wantKey {
			t.Errorf("warnEvents[%d].Key = %v, want %v", i, ev.Key, wantKey)
		}
		if ev.EventType != corev1.EventTypeWarning {
			t.Errorf("warnEvents[%d].EventType = %q, want %q", i, ev.EventType, corev1.EventTypeWarning)
		}
		if !strings.Contains(ev.Message, "15m0s") || !strings.Contains(ev.Message, "2026-12-30T11:00:00Z") {
			t.Errorf("warnEvents[%d].Message = %q, want remaining and expiresAt RFC3339", i, ev.Message)
		}
	}
	if gotVal := testutil.ToFloat64(metrics.WorkloadWalltimeRemainingSeconds.WithLabelValues("team-ml", "lq-h100", "cq-h100", "wl-warn")); gotVal != 900 {
		t.Errorf("T0+45m remaining metric = %v, want 900", gotVal)
	}

	// 4. Subsequent reconciles within the same admission epoch must NOT emit duplicate warnings.
	for _, offset := range []time.Duration{48 * time.Minute, 52 * time.Minute, 58 * time.Minute} {
		h.clock.SetTime(t0.Add(offset))
		res, err = h.reconciler.Reconcile(h.ctx, reconcile.Request{NamespacedName: key})
		if err != nil {
			t.Fatalf("T0+%v Reconcile() error = %v", offset, err)
		}
		wantRemaining := time.Hour - offset
		if res.RequeueAfter != wantRemaining {
			t.Errorf("T0+%v RequeueAfter = %v, want %v", offset, res.RequeueAfter, wantRemaining)
		}
	}
	if gotWarn := filterEventsByReason(h.recorder.RecordedEvents, controllerconstants.WalltimeExpiringSoon); len(gotWarn) != 2 {
		t.Fatalf("duplicate WalltimeExpiringSoon events emitted in same epoch: got %d, want 2", len(gotWarn))
	}
	if gotVal := testutil.ToFloat64(metrics.WorkloadWalltimeRemainingSeconds.WithLabelValues("team-ml", "lq-h100", "cq-h100", "wl-warn")); gotVal != 120 {
		t.Errorf("T0+58m remaining metric = %v, want 120", gotVal)
	}

	// 5. New admission epoch after preemption/re-admission (with remaining 600s <= 900s leadTime) emits once for the new epoch.
	t2 := t0.Add(90 * time.Minute)
	h.clock.SetTime(t2)
	got := &kueue.Workload{}
	if err := h.client.Get(h.ctx, key, got); err != nil {
		t.Fatalf("Get() error = %v", err)
	}
	orig := got.DeepCopy()
	got.Status.AccumulatedPastExexcutionTimeSeconds = ptr.To[int32](3000)
	apimeta.SetStatusCondition(&got.Status.Conditions, metav1.Condition{
		Type:               kueue.WorkloadAdmitted,
		Status:             metav1.ConditionTrue,
		Reason:             "Admitted",
		Message:            "Re-admitted",
		LastTransitionTime: metav1.NewTime(t2),
	})
	// Force LastTransitionTime update even though status stayed True in synthetic test patch.
	for i := range got.Status.Conditions {
		if got.Status.Conditions[i].Type == kueue.WorkloadAdmitted {
			got.Status.Conditions[i].LastTransitionTime = metav1.NewTime(t2)
		}
	}
	if err := h.client.Status().Patch(h.ctx, got, client.MergeFrom(orig)); err != nil {
		t.Fatalf("patch new admission epoch error = %v", err)
	}

	if _, err := h.reconciler.Reconcile(h.ctx, reconcile.Request{NamespacedName: key}); err != nil {
		t.Fatalf("new epoch first Reconcile() error = %v", err)
	}
	if gotWarn := filterEventsByReason(h.recorder.RecordedEvents, controllerconstants.WalltimeExpiringSoon); len(gotWarn) != 4 {
		t.Fatalf("expected 4 total warning events (2 per epoch), got %d", len(gotWarn))
	}
	// Second reconcile in new epoch must not emit again.
	h.clock.Step(time.Minute)
	if _, err := h.reconciler.Reconcile(h.ctx, reconcile.Request{NamespacedName: key}); err != nil {
		t.Fatalf("new epoch second Reconcile() error = %v", err)
	}
	if gotWarn := filterEventsByReason(h.recorder.RecordedEvents, controllerconstants.WalltimeExpiringSoon); len(gotWarn) != 4 {
		t.Fatalf("duplicate warning event emitted in second epoch: got %d, want 4", len(gotWarn))
	}
}

func TestWorkloadWalltimeStandaloneWorkloadNoOwnerEvent(t *testing.T) {
	features.SetFeatureGateDuringTest(t, features.WalltimePolicy, true)

	t0 := time.Date(2026, 12, 30, 10, 0, 0, 0, time.UTC)
	wl := utiltesting.MakeWorkload("wl-standalone", "team-a").
		Queue("lq-a").
		ReserveQuota(utiltesting.MakeAdmission("cq-a").Obj()).
		AdmittedAt(true, t0).
		MaximumExecutionTimeSeconds(600).
		Obj()

	eval := &fakeWalltimeEvaluator{leadTime: 10 * time.Minute}
	h := newWalltimeTestHarness(t, t0, []client.Object{wl}, WithWalltimeEvaluator(eval))
	h.addQueuePair(t, "cq-a", "lq-a", "team-a")

	if _, err := h.reconciler.Reconcile(h.ctx, reconcile.Request{NamespacedName: client.ObjectKeyFromObject(wl)}); err != nil {
		t.Fatalf("Reconcile() error = %v", err)
	}
	warnEvents := filterEventsByReason(h.recorder.RecordedEvents, controllerconstants.WalltimeExpiringSoon)
	if len(warnEvents) != 1 {
		t.Fatalf("expected 1 WalltimeExpiringSoon event for standalone workload, got %d: %+v", len(warnEvents), warnEvents)
	}
	if warnEvents[0].Key != (types.NamespacedName{Namespace: "team-a", Name: "wl-standalone"}) {
		t.Errorf("event key = %v, want team-a/wl-standalone", warnEvents[0].Key)
	}
}

func TestWorkloadWalltimeMetricCleanupOnFinishEvictDelete(t *testing.T) {
	features.SetFeatureGateDuringTest(t, features.WalltimePolicy, true)

	t0 := time.Date(2026, 12, 30, 10, 0, 0, 0, time.UTC)

	setupWithSibling := func(t *testing.T) (*walltimeTestHarness, *kueue.Workload, *kueue.Workload) {
		t.Helper()
		target := utiltesting.MakeWorkload("wl-target", "team-a").
			Queue("lq-a").
			ReserveQuota(utiltesting.MakeAdmission("cq-a").Obj()).
			AdmittedAt(true, t0).
			MaximumExecutionTimeSeconds(3600).
			Obj()
		sibling := utiltesting.MakeWorkload("wl-sibling", "team-a").
			Queue("lq-a").
			ReserveQuota(utiltesting.MakeAdmission("cq-a").Obj()).
			AdmittedAt(true, t0).
			MaximumExecutionTimeSeconds(3600).
			Obj()
		h := newWalltimeTestHarness(t, t0, []client.Object{target, sibling})
		h.addQueuePair(t, "cq-a", "lq-a", "team-a")
		if _, err := h.reconciler.Reconcile(h.ctx, reconcile.Request{NamespacedName: client.ObjectKeyFromObject(target)}); err != nil {
			t.Fatalf("reconcile target: %v", err)
		}
		if _, err := h.reconciler.Reconcile(h.ctx, reconcile.Request{NamespacedName: client.ObjectKeyFromObject(sibling)}); err != nil {
			t.Fatalf("reconcile sibling: %v", err)
		}
		if got := testutil.CollectAndCount(metrics.WorkloadWalltimeRemainingSeconds); got != 2 {
			t.Fatalf("initial metric series count = %d, want 2", got)
		}
		return h, target, sibling
	}

	assertOnlySiblingRemains := func(t *testing.T) {
		t.Helper()
		if got := testutil.CollectAndCount(metrics.WorkloadWalltimeRemainingSeconds); got != 1 {
			t.Errorf("metric series count = %d, want 1 (only sibling)", got)
		}
		if gotVal := testutil.ToFloat64(metrics.WorkloadWalltimeRemainingSeconds.WithLabelValues("team-a", "lq-a", "cq-a", "wl-sibling")); gotVal != 3600 {
			t.Errorf("sibling metric = %v, want 3600", gotVal)
		}
	}

	t.Run("finished via Reconcile", func(t *testing.T) {
		h, target, _ := setupWithSibling(t)
		got := &kueue.Workload{}
		if err := h.client.Get(h.ctx, client.ObjectKeyFromObject(target), got); err != nil {
			t.Fatalf("Get: %v", err)
		}
		orig := got.DeepCopy()
		apimeta.SetStatusCondition(&got.Status.Conditions, metav1.Condition{
			Type:    kueue.WorkloadFinished,
			Status:  metav1.ConditionTrue,
			Reason:  "Succeeded",
			Message: "Job completed",
		})
		if err := h.client.Status().Patch(h.ctx, got, client.MergeFrom(orig)); err != nil {
			t.Fatalf("patch finished: %v", err)
		}
		if _, err := h.reconciler.Reconcile(h.ctx, reconcile.Request{NamespacedName: client.ObjectKeyFromObject(target)}); err != nil {
			t.Fatalf("Reconcile: %v", err)
		}
		assertOnlySiblingRemains(t)
	})

	t.Run("finished via Update predicate", func(t *testing.T) {
		h, target, _ := setupWithSibling(t)
		finished := target.DeepCopy()
		apimeta.SetStatusCondition(&finished.Status.Conditions, metav1.Condition{
			Type:    kueue.WorkloadFinished,
			Status:  metav1.ConditionTrue,
			Reason:  "Succeeded",
			Message: "Job completed",
		})
		h.reconciler.Update(event.UpdateEvent{ObjectOld: target, ObjectNew: finished})
		assertOnlySiblingRemains(t)
	})

	t.Run("evicted via Reconcile (deactivated)", func(t *testing.T) {
		h, target, _ := setupWithSibling(t)
		got := &kueue.Workload{}
		if err := h.client.Get(h.ctx, client.ObjectKeyFromObject(target), got); err != nil {
			t.Fatalf("Get: %v", err)
		}
		got.Spec.Active = ptr.To(false)
		if err := h.client.Update(h.ctx, got); err != nil {
			t.Fatalf("Update active=false: %v", err)
		}
		if _, err := h.reconciler.Reconcile(h.ctx, reconcile.Request{NamespacedName: client.ObjectKeyFromObject(target)}); err != nil {
			t.Fatalf("Reconcile: %v", err)
		}
		assertOnlySiblingRemains(t)
		if err := h.client.Get(h.ctx, client.ObjectKeyFromObject(target), got); err != nil {
			t.Fatalf("Get after deactivation: %v", err)
		}
		if got.Status.ExpiresAt != nil {
			t.Errorf("Status.ExpiresAt after deactivation eviction = %v, want nil", got.Status.ExpiresAt)
		}
	})

	t.Run("maximum execution time exceeded via Reconcile", func(t *testing.T) {
		h, target, _ := setupWithSibling(t)
		h.clock.SetTime(t0.Add(3600 * time.Second))
		if _, err := h.reconciler.Reconcile(h.ctx, reconcile.Request{NamespacedName: client.ObjectKeyFromObject(target)}); err != nil {
			t.Fatalf("Reconcile at expiry: %v", err)
		}
		assertOnlySiblingRemains(t)
		got := &kueue.Workload{}
		if err := h.client.Get(h.ctx, client.ObjectKeyFromObject(target), got); err != nil {
			t.Fatalf("Get after expiry: %v", err)
		}
		if !apimeta.IsStatusConditionTrue(got.Status.Conditions, kueue.WorkloadDeactivationTarget) {
			t.Errorf("expected WorkloadDeactivationTarget=True at expiry")
		}
		if got.Status.ExpiresAt != nil {
			t.Errorf("Status.ExpiresAt after expiry deactivation = %v, want nil", got.Status.ExpiresAt)
		}
		if warnEvents := filterEventsByReason(h.recorder.RecordedEvents, controllerconstants.WalltimeExpiringSoon); len(warnEvents) != 0 {
			t.Errorf("must not emit WalltimeExpiringSoon after MaximumExecutionTimeExceeded: %+v", warnEvents)
		}
	})

	t.Run("deleted via Delete predicate", func(t *testing.T) {
		h, target, _ := setupWithSibling(t)
		h.reconciler.Delete(event.DeleteEvent{Object: target})
		assertOnlySiblingRemains(t)
	})

	t.Run("deleted via Reconcile NotFound", func(t *testing.T) {
		h, target, _ := setupWithSibling(t)
		if err := h.client.Delete(h.ctx, target); err != nil {
			t.Fatalf("Delete: %v", err)
		}
		if _, err := h.reconciler.Reconcile(h.ctx, reconcile.Request{NamespacedName: client.ObjectKeyFromObject(target)}); err != nil {
			t.Fatalf("Reconcile NotFound: %v", err)
		}
		assertOnlySiblingRemains(t)
	})

	t.Run("evicted via Update predicate", func(t *testing.T) {
		h, target, _ := setupWithSibling(t)
		evicted := target.DeepCopy()
		apimeta.SetStatusCondition(&evicted.Status.Conditions, metav1.Condition{
			Type:    kueue.WorkloadEvicted,
			Status:  metav1.ConditionTrue,
			Reason:  kueue.WorkloadEvictedByPreemption,
			Message: "Preempted",
		})
		h.reconciler.Update(event.UpdateEvent{ObjectOld: target, ObjectNew: evicted})
		assertOnlySiblingRemains(t)
	})

	t.Run("evicted via LocalQueue HoldAndDrain", func(t *testing.T) {
		h, target, _ := setupWithSibling(t)
		lq := &kueue.LocalQueue{}
		if err := h.client.Get(h.ctx, types.NamespacedName{Namespace: "team-a", Name: "lq-a"}, lq); err != nil {
			t.Fatalf("Get LocalQueue: %v", err)
		}
		lq.Spec.StopPolicy = ptr.To(kueue.HoldAndDrain)
		if err := h.client.Update(h.ctx, lq); err != nil {
			t.Fatalf("Update LocalQueue StopPolicy: %v", err)
		}
		if _, err := h.reconciler.Reconcile(h.ctx, reconcile.Request{NamespacedName: client.ObjectKeyFromObject(target)}); err != nil {
			t.Fatalf("Reconcile HoldAndDrain: %v", err)
		}
		assertOnlySiblingRemains(t)
		got := &kueue.Workload{}
		if err := h.client.Get(h.ctx, client.ObjectKeyFromObject(target), got); err != nil {
			t.Fatalf("Get target: %v", err)
		}
		if got.Status.ExpiresAt != nil {
			t.Errorf("Status.ExpiresAt after HoldAndDrain eviction = %v, want nil", got.Status.ExpiresAt)
		}
	})

	t.Run("terminating workload with finalizer removed via Reconcile", func(t *testing.T) {
		h, target, _ := setupWithSibling(t)
		got := &kueue.Workload{}
		if err := h.client.Get(h.ctx, client.ObjectKeyFromObject(target), got); err != nil {
			t.Fatalf("Get target: %v", err)
		}
		got.Finalizers = append(got.Finalizers, kueue.ResourceInUseFinalizerName)
		if err := h.client.Update(h.ctx, got); err != nil {
			t.Fatalf("add finalizer: %v", err)
		}
		if err := h.client.Delete(h.ctx, got); err != nil {
			t.Fatalf("Delete with finalizer: %v", err)
		}
		if _, err := h.reconciler.Reconcile(h.ctx, reconcile.Request{NamespacedName: client.ObjectKeyFromObject(target)}); err != nil {
			t.Fatalf("Reconcile terminating: %v", err)
		}
		assertOnlySiblingRemains(t)
	})
}

func TestWorkloadWalltimeNoMaxExecTimeAndPodsReadyCoexistence(t *testing.T) {
	features.SetFeatureGateDuringTest(t, features.WalltimePolicy, true)

	t0 := time.Date(2026, 12, 30, 10, 0, 0, 0, time.UTC)

	t.Run("admitted workload without maximumExecutionTimeSeconds is a no-op", func(t *testing.T) {
		wl := utiltesting.MakeWorkload("wl-unbounded", "team-a").
			Queue("lq-a").
			ReserveQuota(utiltesting.MakeAdmission("cq-a").Obj()).
			AdmittedAt(true, t0).
			Obj()
		eval := &fakeWalltimeEvaluator{leadTime: 10 * time.Minute}
		h := newWalltimeTestHarness(t, t0, []client.Object{wl}, WithWalltimeEvaluator(eval))
		h.addQueuePair(t, "cq-a", "lq-a", "team-a")

		res, err := h.reconciler.Reconcile(h.ctx, reconcile.Request{NamespacedName: client.ObjectKeyFromObject(wl)})
		if err != nil {
			t.Fatalf("Reconcile() error = %v", err)
		}
		if res.RequeueAfter != 0 {
			t.Errorf("RequeueAfter = %v, want 0", res.RequeueAfter)
		}
		if h.statusPatchCnt.Load() != 0 {
			t.Errorf("status patch count = %d, want 0", h.statusPatchCnt.Load())
		}
		if eval.callCount() != 0 {
			t.Errorf("evaluator call count = %d, want 0", eval.callCount())
		}
		if series := testutil.CollectAndCount(metrics.WorkloadWalltimeRemainingSeconds); series != 0 {
			t.Errorf("metric series count = %d, want 0", series)
		}
	})

	t.Run("podsReady timeout shorter than warningLeadTime takes precedence in RequeueAfter", func(t *testing.T) {
		wl := utiltesting.MakeWorkload("wl-podsready", "team-a").
			Queue("lq-a").
			ReserveQuota(utiltesting.MakeAdmission("cq-a").Obj()).
			AdmittedAt(true, t0).
			MaximumExecutionTimeSeconds(3600).
			Obj()
		eval := &fakeWalltimeEvaluator{leadTime: 15 * time.Minute}
		h := newWalltimeTestHarness(
			t,
			t0,
			[]client.Object{wl},
			WithWalltimeEvaluator(eval),
			WithWaitForPodsReady(&waitForPodsReadyConfig{timeout: 5 * time.Minute}),
		)
		h.addQueuePair(t, "cq-a", "lq-a", "team-a")

		res, err := h.reconciler.Reconcile(h.ctx, reconcile.Request{NamespacedName: client.ObjectKeyFromObject(wl)})
		if err != nil {
			t.Fatalf("Reconcile() error = %v", err)
		}
		if res.RequeueAfter != 5*time.Minute {
			t.Errorf("RequeueAfter = %v, want 5m (min of podsReady 5m and warning 45m)", res.RequeueAfter)
		}
	})

	t.Run("status patch failure returns error and preserves original ExpiresAt in memory", func(t *testing.T) {
		t.Cleanup(metrics.WorkloadWalltimeRemainingSeconds.Reset)
		metrics.WorkloadWalltimeRemainingSeconds.Reset()

		wl := utiltesting.MakeWorkload("wl-patch-err", "team-a").
			Queue("lq-a").
			ReserveQuota(utiltesting.MakeAdmission("cq-a").Obj()).
			AdmittedAt(true, t0).
			MaximumExecutionTimeSeconds(3600).
			Obj()
		patchErr := errors.New("apiserver unavailable")
		cl := utiltesting.NewClientBuilder().
			WithObjects(wl).
			WithStatusSubresource(wl).
			WithInterceptorFuncs(interceptor.Funcs{
				SubResourcePatch: func(ctx context.Context, clnt client.Client, subResourceName string, obj client.Object, patch client.Patch, opts ...client.SubResourcePatchOption) error {
					return patchErr
				},
			}).
			Build()
		cqCache := cache.New(cl)
		qManager := queue.NewManager(cl, cqCache)
		rec := NewWorkloadReconciler(cl, qManager, cqCache, &utiltesting.EventRecorder{})
		rec.clock = testingclock.NewFakeClock(t0)

		ctxWithLogger, _ := utiltesting.ContextWithLog(t)
		desired := metav1.NewTime(t0.Add(time.Hour))
		err := rec.syncWorkloadExpiresAt(ctxWithLogger, wl, &desired)
		if !errors.Is(err, patchErr) {
			t.Fatalf("syncWorkloadExpiresAt() error = %v, want %v", err, patchErr)
		}
		if wl.Status.ExpiresAt != nil {
			t.Errorf("wl.Status.ExpiresAt = %v, want nil restored on patch error", wl.Status.ExpiresAt)
		}
	})
}

func TestWorkloadWalltimePriorityClassSourceAndEvaluatorError(t *testing.T) {
	features.SetFeatureGateDuringTest(t, features.WalltimePolicy, true)

	t0 := time.Date(2026, 12, 30, 10, 0, 0, 0, time.UTC)

	t.Run("WorkloadPriorityClassSource passes priorityClassName", func(t *testing.T) {
		wl := utiltesting.MakeWorkload("wl-wpc", "team-a").
			Queue("lq-a").
			PriorityClass("qos-high").
			PriorityClassSource(constants.WorkloadPriorityClassSource).
			ReserveQuota(utiltesting.MakeAdmission("cq-a").Obj()).
			AdmittedAt(true, t0).
			MaximumExecutionTimeSeconds(3600).
			Obj()
		eval := &fakeWalltimeEvaluator{leadTime: 10 * time.Minute}
		h := newWalltimeTestHarness(t, t0, []client.Object{wl}, WithWalltimeEvaluator(eval))
		h.addQueuePair(t, "cq-a", "lq-a", "team-a")

		if _, err := h.reconciler.Reconcile(h.ctx, reconcile.Request{NamespacedName: client.ObjectKeyFromObject(wl)}); err != nil {
			t.Fatalf("Reconcile() error = %v", err)
		}
		gotCall := eval.lastCall()
		if gotCall.namespace != "team-a" || gotCall.queueName != "lq-a" || gotCall.priorityClassName != "qos-high" {
			t.Errorf("ResolveWarningLeadTime call = %+v, want {team-a lq-a qos-high}", gotCall)
		}
	})

	t.Run("PodPriorityClassSource does not pass pod priorityClassName as WorkloadPriorityClass", func(t *testing.T) {
		wl := utiltesting.MakeWorkload("wl-podpc", "team-a").
			Queue("lq-a").
			PriorityClass("system-cluster-critical").
			PriorityClassSource(constants.PodPriorityClassSource).
			ReserveQuota(utiltesting.MakeAdmission("cq-a").Obj()).
			AdmittedAt(true, t0).
			MaximumExecutionTimeSeconds(3600).
			Obj()
		eval := &fakeWalltimeEvaluator{leadTime: 10 * time.Minute}
		h := newWalltimeTestHarness(t, t0, []client.Object{wl}, WithWalltimeEvaluator(eval))
		h.addQueuePair(t, "cq-a", "lq-a", "team-a")

		if _, err := h.reconciler.Reconcile(h.ctx, reconcile.Request{NamespacedName: client.ObjectKeyFromObject(wl)}); err != nil {
			t.Fatalf("Reconcile() error = %v", err)
		}
		if got := eval.lastCall().priorityClassName; got != "" {
			t.Errorf("priorityClassName = %q, want empty for PodPriorityClassSource", got)
		}
	})

	t.Run("empty PriorityClassSource falls back to WorkloadPriorityClassLabel", func(t *testing.T) {
		wl := utiltesting.MakeWorkload("wl-labelpc", "team-a").
			Queue("lq-a").
			Label(controllerconstants.WorkloadPriorityClassLabel, "qos-batch").
			ReserveQuota(utiltesting.MakeAdmission("cq-a").Obj()).
			AdmittedAt(true, t0).
			MaximumExecutionTimeSeconds(3600).
			Obj()
		eval := &fakeWalltimeEvaluator{leadTime: 10 * time.Minute}
		h := newWalltimeTestHarness(t, t0, []client.Object{wl}, WithWalltimeEvaluator(eval))
		h.addQueuePair(t, "cq-a", "lq-a", "team-a")

		if _, err := h.reconciler.Reconcile(h.ctx, reconcile.Request{NamespacedName: client.ObjectKeyFromObject(wl)}); err != nil {
			t.Fatalf("Reconcile() error = %v", err)
		}
		if got := eval.lastCall().priorityClassName; got != "qos-batch" {
			t.Errorf("priorityClassName = %q, want %q", got, "qos-batch")
		}
	})

	t.Run("evaluator error still stamps expiresAt and updates metric then returns error for retry", func(t *testing.T) {
		wl := utiltesting.MakeWorkload("wl-err", "team-a").
			Queue("lq-a").
			ReserveQuota(utiltesting.MakeAdmission("cq-a").Obj()).
			AdmittedAt(true, t0).
			MaximumExecutionTimeSeconds(3600).
			Obj()
		evalErr := errors.New("cache sync unavailable")
		eval := &fakeWalltimeEvaluator{err: evalErr}
		h := newWalltimeTestHarness(t, t0, []client.Object{wl}, WithWalltimeEvaluator(eval))
		h.addQueuePair(t, "cq-a", "lq-a", "team-a")

		_, err := h.reconciler.Reconcile(h.ctx, reconcile.Request{NamespacedName: client.ObjectKeyFromObject(wl)})
		if !errors.Is(err, evalErr) {
			t.Fatalf("Reconcile() error = %v, want wrapped %v", err, evalErr)
		}
		got := &kueue.Workload{}
		if err := h.client.Get(h.ctx, client.ObjectKeyFromObject(wl), got); err != nil {
			t.Fatalf("Get: %v", err)
		}
		if got.Status.ExpiresAt == nil || !got.Status.ExpiresAt.Time.Equal(t0.Add(time.Hour)) {
			t.Errorf("Status.ExpiresAt = %v, want %v even when evaluator fails", got.Status.ExpiresAt, t0.Add(time.Hour))
		}
		if gotVal := testutil.ToFloat64(metrics.WorkloadWalltimeRemainingSeconds.WithLabelValues("team-a", "lq-a", "cq-a", "wl-err")); gotVal != 3600 {
			t.Errorf("remaining metric = %v, want 3600", gotVal)
		}
	})
}

func TestWalltimeWarningTrackerConcurrency(t *testing.T) {
	tracker := newWalltimeWarningTracker()
	t0 := time.Date(2026, 12, 30, 10, 0, 0, 0, time.UTC)
	t1 := t0.Add(time.Minute)

	var wg sync.WaitGroup
	for g := 0; g < 16; g++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			key := types.NamespacedName{Namespace: "ns", Name: fmt.Sprintf("wl-%d", id%4)}
			epoch := walltimeWarningEpoch{uid: types.UID(fmt.Sprintf("uid-%d", id%4)), admittedAt: t0}
			for i := 0; i < 100; i++ {
				tracker.markWarned(key, epoch)
				_ = tracker.hasWarned(key, epoch)
				if i%10 == 0 {
					tracker.clear(key)
				}
			}
			// End each goroutine with a deterministic marked state for its key.
			tracker.markWarned(key, epoch)
		}(g)
	}
	wg.Wait()

	for i := 0; i < 4; i++ {
		key := types.NamespacedName{Namespace: "ns", Name: fmt.Sprintf("wl-%d", i)}
		epoch := walltimeWarningEpoch{uid: types.UID(fmt.Sprintf("uid-%d", i)), admittedAt: t0}
		otherEpoch := walltimeWarningEpoch{uid: types.UID(fmt.Sprintf("uid-%d", i)), admittedAt: t1}

		if !tracker.hasWarned(key, epoch) {
			t.Errorf("hasWarned(%v, %+v) = false, want true after concurrent marking", key, epoch)
		}
		if tracker.hasWarned(key, otherEpoch) {
			t.Errorf("hasWarned(%v, %+v) = true, want false for different admittedAt", key, otherEpoch)
		}
		tracker.clear(key)
		if tracker.hasWarned(key, epoch) {
			t.Errorf("hasWarned(%v, %+v) = true, want false after clear", key, epoch)
		}
	}
}

func TestWorkloadWalltimeWarningDeduplicationSurvivesRestart(t *testing.T) {
	features.SetFeatureGateDuringTest(t, features.WalltimePolicy, true)

	t0 := time.Date(2026, 12, 30, 10, 0, 0, 0, time.UTC)
	jobSetGVK := schema.GroupVersionKind{Group: "jobset.x-k8s.io", Version: "v1alpha2", Kind: "JobSet"}
	wl := utiltesting.MakeWorkload("wl-restart", "team-ml").
		UID("uid-wl-restart").
		Queue("lq-h100").
		ReserveQuota(utiltesting.MakeAdmission("cq-h100").Obj()).
		AdmittedAt(true, t0).
		MaximumExecutionTimeSeconds(3600).
		ControllerReference(jobSetGVK, "train-jobset", "uid-jobset-restart").
		Obj()

	eval := &fakeWalltimeEvaluator{leadTime: 15 * time.Minute}
	h := newWalltimeTestHarness(t, t0, []client.Object{wl}, WithWalltimeEvaluator(eval))
	h.addQueuePair(t, "cq-h100", "lq-h100", "team-ml")
	key := client.ObjectKeyFromObject(wl)

	// 1. Initial reconcile at T0 stamps status.expiresAt; no warning yet.
	if _, err := h.reconciler.Reconcile(h.ctx, reconcile.Request{NamespacedName: key}); err != nil {
		t.Fatalf("T0 Reconcile() error = %v", err)
	}
	if h.metaPatchCnt.Load() != 0 {
		t.Fatalf("T0 meta patch count = %d, want 0", h.metaPatchCnt.Load())
	}

	// 2. At T0+45m, first controller emits WalltimeExpiringSoon pair and persists epoch marker.
	h.clock.SetTime(t0.Add(45 * time.Minute))
	if _, err := h.reconciler.Reconcile(h.ctx, reconcile.Request{NamespacedName: key}); err != nil {
		t.Fatalf("T0+45m Reconcile() error = %v", err)
	}
	if warnEvents := filterEventsByReason(h.recorder.RecordedEvents, controllerconstants.WalltimeExpiringSoon); len(warnEvents) != 2 {
		t.Fatalf("T0+45m expected 2 WalltimeExpiringSoon events, got %d: %+v", len(warnEvents), warnEvents)
	}

	// 3. Simulate controller restart / leadership failover at T0+50m:
	// create a brand-new WorkloadReconciler with an empty in-memory tracker and fresh EventRecorder.
	restartedRecorder := &utiltesting.EventRecorder{}
	restartedReconciler := NewWorkloadReconciler(h.client, h.qManager, h.cqCache, restartedRecorder, WithWalltimeEvaluator(eval))
	restartedClock := testingclock.NewFakeClock(t0.Add(50 * time.Minute))
	restartedReconciler.clock = restartedClock

	statusBeforeRestart := h.statusPatchCnt.Load()
	metaBeforeRestart := h.metaPatchCnt.Load()
	res, err := restartedReconciler.Reconcile(h.ctx, reconcile.Request{NamespacedName: key})
	if err != nil {
		t.Fatalf("restarted Reconcile() at T0+50m error = %v", err)
	}
	if res.RequeueAfter != 10*time.Minute {
		t.Errorf("restarted Reconcile() RequeueAfter = %v, want 10m", res.RequeueAfter)
	}
	if warnEvents := filterEventsByReason(restartedRecorder.RecordedEvents, controllerconstants.WalltimeExpiringSoon); len(warnEvents) != 0 {
		t.Fatalf("restarted controller emitted duplicate WalltimeExpiringSoon events for same epoch: %+v", warnEvents)
	}
	if h.statusPatchCnt.Load() != statusBeforeRestart {
		t.Errorf("restarted reconcile issued unexpected status patch: got %d, want %d", h.statusPatchCnt.Load(), statusBeforeRestart)
	}
	if h.metaPatchCnt.Load() != metaBeforeRestart {
		t.Errorf("restarted reconcile issued unexpected metadata patch: got %d, want %d", h.metaPatchCnt.Load(), metaBeforeRestart)
	}
	if gotVal := testutil.ToFloat64(metrics.WorkloadWalltimeRemainingSeconds.WithLabelValues("team-ml", "lq-h100", "cq-h100", "wl-restart")); gotVal != 600 {
		t.Errorf("restarted remaining metric = %v, want 600", gotVal)
	}

	// 4. Stale informer cache object (missing the annotation) in restartedReconciler
	// must still be suppressed because the in-memory cache was backfilled on step 3.
	staleWL := &kueue.Workload{}
	if err := h.client.Get(h.ctx, key, staleWL); err != nil {
		t.Fatalf("Get() error = %v", err)
	}
	staleWL.Annotations = nil
	if _, err := restartedReconciler.reconcileWalltime(h.ctx, staleWL); err != nil {
		t.Fatalf("reconcileWalltime(staleWL) error = %v", err)
	}
	if warnEvents := filterEventsByReason(restartedRecorder.RecordedEvents, controllerconstants.WalltimeExpiringSoon); len(warnEvents) != 0 {
		t.Fatalf("stale cache copy caused duplicate WalltimeExpiringSoon events: %+v", warnEvents)
	}

	// 5. Eviction clears both status.expiresAt and persisted warning annotation;
	// re-admission at T2 emits once for the new epoch and survives a second restart.
	got := &kueue.Workload{}
	if err := h.client.Get(h.ctx, key, got); err != nil {
		t.Fatalf("Get() before eviction error = %v", err)
	}
	orig := got.DeepCopy()
	apimeta.SetStatusCondition(&got.Status.Conditions, metav1.Condition{
		Type:               kueue.WorkloadEvicted,
		Status:             metav1.ConditionTrue,
		Reason:             kueue.WorkloadEvictedByPreemption,
		Message:            "Preempted",
		LastTransitionTime: metav1.NewTime(t0.Add(50 * time.Minute)),
	})
	got.Status.Admission = nil
	apimeta.SetStatusCondition(&got.Status.Conditions, metav1.Condition{
		Type:               kueue.WorkloadQuotaReserved,
		Status:             metav1.ConditionFalse,
		Reason:             "Pending",
		Message:            "Evicted",
		LastTransitionTime: metav1.NewTime(t0.Add(50 * time.Minute)),
	})
	apimeta.SetStatusCondition(&got.Status.Conditions, metav1.Condition{
		Type:               kueue.WorkloadAdmitted,
		Status:             metav1.ConditionFalse,
		Reason:             "NoReservation",
		Message:            "Evicted",
		LastTransitionTime: metav1.NewTime(t0.Add(50 * time.Minute)),
	})
	got.Status.AccumulatedPastExexcutionTimeSeconds = ptr.To[int32](3000)
	if err := h.client.Status().Patch(h.ctx, got, client.MergeFrom(orig)); err != nil {
		t.Fatalf("patch eviction error = %v", err)
	}
	if _, err := restartedReconciler.Reconcile(h.ctx, reconcile.Request{NamespacedName: key}); err != nil {
		t.Fatalf("eviction Reconcile() error = %v", err)
	}
	if err := h.client.Get(h.ctx, key, got); err != nil {
		t.Fatalf("Get() after eviction error = %v", err)
	}
	if got.Status.ExpiresAt != nil {
		t.Errorf("ExpiresAt after eviction = %v, want nil", got.Status.ExpiresAt)
	}
	if _, exists := got.Annotations[walltimeWarningEpochAnnotation]; exists {
		t.Errorf("warning epoch annotation still present after eviction: %v", got.Annotations)
	}

	// Re-admit at T2 with 600s remaining (<= 15m warningLeadTime).
	t2 := t0.Add(90 * time.Minute)
	restartedClock.SetTime(t2)
	orig = got.DeepCopy()
	got.Status.Admission = utiltesting.MakeAdmission("cq-h100").Obj()
	apimeta.SetStatusCondition(&got.Status.Conditions, metav1.Condition{
		Type:               kueue.WorkloadEvicted,
		Status:             metav1.ConditionFalse,
		Reason:             "QuotaReserved",
		Message:            "Re-admitted",
		LastTransitionTime: metav1.NewTime(t2),
	})
	apimeta.SetStatusCondition(&got.Status.Conditions, metav1.Condition{
		Type:               kueue.WorkloadQuotaReserved,
		Status:             metav1.ConditionTrue,
		Reason:             "QuotaReserved",
		Message:            "Re-admitted",
		LastTransitionTime: metav1.NewTime(t2),
	})
	apimeta.SetStatusCondition(&got.Status.Conditions, metav1.Condition{
		Type:               kueue.WorkloadAdmitted,
		Status:             metav1.ConditionTrue,
		Reason:             "Admitted",
		Message:            "Re-admitted",
		LastTransitionTime: metav1.NewTime(t2),
	})
	for i := range got.Status.Conditions {
		if got.Status.Conditions[i].Type == kueue.WorkloadAdmitted {
			got.Status.Conditions[i].LastTransitionTime = metav1.NewTime(t2)
		}
	}
	if err := h.client.Status().Patch(h.ctx, got, client.MergeFrom(orig)); err != nil {
		t.Fatalf("patch re-admission error = %v", err)
	}
	if _, err := restartedReconciler.Reconcile(h.ctx, reconcile.Request{NamespacedName: key}); err != nil {
		t.Fatalf("re-admission Reconcile() error = %v", err)
	}
	if warnEvents := filterEventsByReason(restartedRecorder.RecordedEvents, controllerconstants.WalltimeExpiringSoon); len(warnEvents) != 2 {
		t.Fatalf("new epoch expected 2 WalltimeExpiringSoon events, got %d: %+v", len(warnEvents), warnEvents)
	}

	// Second restart in epoch T2 must also suppress duplicates.
	thirdRecorder := &utiltesting.EventRecorder{}
	thirdReconciler := NewWorkloadReconciler(h.client, h.qManager, h.cqCache, thirdRecorder, WithWalltimeEvaluator(eval))
	thirdReconciler.clock = testingclock.NewFakeClock(t2.Add(2 * time.Minute))
	if _, err := thirdReconciler.Reconcile(h.ctx, reconcile.Request{NamespacedName: key}); err != nil {
		t.Fatalf("third controller Reconcile() error = %v", err)
	}
	if warnEvents := filterEventsByReason(thirdRecorder.RecordedEvents, controllerconstants.WalltimeExpiringSoon); len(warnEvents) != 0 {
		t.Fatalf("third controller emitted duplicate events after restart in epoch T2: %+v", warnEvents)
	}
}

func TestWorkloadWalltimeWarningAnnotationPatchErrorRetry(t *testing.T) {
	features.SetFeatureGateDuringTest(t, features.WalltimePolicy, true)
	t.Cleanup(metrics.WorkloadWalltimeRemainingSeconds.Reset)
	metrics.WorkloadWalltimeRemainingSeconds.Reset()

	t0 := time.Date(2026, 12, 30, 10, 0, 0, 0, time.UTC)
	wl := utiltesting.MakeWorkload("wl-meta-err", "team-a").
		Queue("lq-a").
		ReserveQuota(utiltesting.MakeAdmission("cq-a").Obj()).
		AdmittedAt(true, t0).
		MaximumExecutionTimeSeconds(3600).
		Obj()

	patchErr := errors.New("transient apiserver metadata patch failure")
	var failMetaPatch atomic.Bool
	failMetaPatch.Store(true)

	cl := utiltesting.NewClientBuilder().
		WithObjects(wl).
		WithStatusSubresource(wl).
		WithInterceptorFuncs(interceptor.Funcs{
			Patch: func(ctx context.Context, clnt client.WithWatch, obj client.Object, patch client.Patch, opts ...client.PatchOption) error {
				if failMetaPatch.Load() {
					return patchErr
				}
				return clnt.Patch(ctx, obj, patch, opts...)
			},
			SubResourcePatch: utiltesting.TreatSSAAsStrategicMerge,
		}).
		Build()

	ctxWithLogger, _ := utiltesting.ContextWithLog(t)
	ctx, cancel := context.WithCancel(ctxWithLogger)
	defer cancel()

	cq := utiltesting.MakeClusterQueue("cq-a").Obj()
	lq := utiltesting.MakeLocalQueue("lq-a", "team-a").ClusterQueue("cq-a").Obj()
	if err := cl.Create(ctx, cq); err != nil {
		t.Fatalf("create cq: %v", err)
	}
	if err := cl.Create(ctx, lq); err != nil {
		t.Fatalf("create lq: %v", err)
	}

	cqCache := cache.New(cl)
	if err := cqCache.AddClusterQueue(ctx, cq); err != nil {
		t.Fatalf("add cq to cache: %v", err)
	}
	qManager := queue.NewManager(cl, cqCache)
	if err := qManager.AddClusterQueue(ctx, cq); err != nil {
		t.Fatalf("add cq to manager: %v", err)
	}
	if err := qManager.AddLocalQueue(ctx, lq); err != nil {
		t.Fatalf("add lq to manager: %v", err)
	}

	recorder := &utiltesting.EventRecorder{}
	eval := &fakeWalltimeEvaluator{leadTime: 15 * time.Minute}
	rec := NewWorkloadReconciler(cl, qManager, cqCache, recorder, WithWalltimeEvaluator(eval))
	rec.clock = testingclock.NewFakeClock(t0.Add(45 * time.Minute))

	key := client.ObjectKeyFromObject(wl)

	// 1. Metadata patch fails: returns wrapped error, does not emit event, does not poison cache.
	_, err := rec.Reconcile(ctx, reconcile.Request{NamespacedName: key})
	if !errors.Is(err, patchErr) {
		t.Fatalf("first Reconcile() error = %v, want wrapped %v", err, patchErr)
	}
	if warnEvents := filterEventsByReason(recorder.RecordedEvents, controllerconstants.WalltimeExpiringSoon); len(warnEvents) != 0 {
		t.Fatalf("expected 0 events when annotation persistence fails, got %+v", warnEvents)
	}

	// 2. Once metadata patch recovers, retry persists annotation and emits exactly once.
	failMetaPatch.Store(false)
	if _, err := rec.Reconcile(ctx, reconcile.Request{NamespacedName: key}); err != nil {
		t.Fatalf("retry Reconcile() error = %v", err)
	}
	if warnEvents := filterEventsByReason(recorder.RecordedEvents, controllerconstants.WalltimeExpiringSoon); len(warnEvents) != 1 {
		t.Fatalf("expected 1 WalltimeExpiringSoon event after recovery, got %d: %+v", len(warnEvents), warnEvents)
	}
	got := &kueue.Workload{}
	if err := cl.Get(ctx, key, got); err != nil {
		t.Fatalf("Get() error = %v", err)
	}
	if gotEpoch := got.Annotations[walltimeWarningEpochAnnotation]; gotEpoch != t0.Format(time.RFC3339) {
		t.Errorf("persisted warning epoch = %q, want %q", gotEpoch, t0.Format(time.RFC3339))
	}
}
