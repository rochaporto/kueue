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
	"fmt"
	"sync"
	"time"

	corev1 "k8s.io/api/core/v1"
	apimeta "k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"

	kueue "sigs.k8s.io/kueue/apis/kueue/v1beta1"
	"sigs.k8s.io/kueue/pkg/constants"
	controllerconstants "sigs.k8s.io/kueue/pkg/controller/constants"
	"sigs.k8s.io/kueue/pkg/metrics"
	walltimeutil "sigs.k8s.io/kueue/pkg/util/walltime"
	"sigs.k8s.io/kueue/pkg/workload"
)

// walltimeWarningEpoch uniquely identifies a single admission epoch of a Workload
// so that WalltimeExpiringSoon events are emitted at most once per admission.
type walltimeWarningEpoch struct {
	uid        types.UID
	admittedAt time.Time
}

// walltimeWarningTracker tracks which workloads have already emitted a
// WalltimeExpiringSoon event in their current admission epoch.
// All methods are safe for concurrent use.
type walltimeWarningTracker struct {
	mu      sync.Mutex
	emitted map[types.NamespacedName]walltimeWarningEpoch
}

func newWalltimeWarningTracker() *walltimeWarningTracker {
	return &walltimeWarningTracker{
		emitted: make(map[types.NamespacedName]walltimeWarningEpoch),
	}
}

func (t *walltimeWarningTracker) hasWarned(key types.NamespacedName, epoch walltimeWarningEpoch) bool {
	if t == nil {
		return false
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	prev, ok := t.emitted[key]
	return ok && prev.uid == epoch.uid && prev.admittedAt.Equal(epoch.admittedAt)
}

func (t *walltimeWarningTracker) markWarned(key types.NamespacedName, epoch walltimeWarningEpoch) {
	if t == nil {
		return
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	t.emitted[key] = epoch
}

func (t *walltimeWarningTracker) clear(key types.NamespacedName) {
	if t == nil {
		return
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	delete(t.emitted, key)
}

func (r *WorkloadReconciler) getWalltimeEvaluator() walltimeutil.Evaluator {
	if r.walltimeEvaluator == nil {
		return walltimeutil.NoopEvaluator{}
	}
	return r.walltimeEvaluator
}

// reconcileWalltime manages Workload.status.expiresAt, the remaining walltime
// Prometheus gauge, and pre-expiry WalltimeExpiringSoon Kubernetes Events when
// the WalltimePolicy feature gate is enabled.
func (r *WorkloadReconciler) reconcileWalltime(ctx context.Context, wl *kueue.Workload) (time.Duration, error) {
	if !workload.IsAdmitted(wl) ||
		!workload.IsActive(wl) ||
		workload.IsEvicted(wl) ||
		!wl.DeletionTimestamp.IsZero() ||
		apimeta.IsStatusConditionTrue(wl.Status.Conditions, kueue.WorkloadDeactivationTarget) ||
		apimeta.IsStatusConditionTrue(wl.Status.Conditions, kueue.WorkloadFinished) {
		return 0, r.clearWalltimeOnNonRunning(ctx, wl)
	}

	expiresAt, ok := workload.ComputeExpiresAt(wl)
	if !ok {
		return 0, r.clearWalltimeOnNonRunning(ctx, wl)
	}

	// Stamp static Workload.status.expiresAt once per Admitted transition.
	if err := r.syncWorkloadExpiresAt(ctx, wl, &expiresAt); err != nil {
		return 0, err
	}

	// Update Prometheus gauge kueue_workload_walltime_remaining_seconds.
	now := r.clock.Now()
	remaining, _ := workload.RemainingExecutionTime(wl, now)
	metrics.ReportWorkloadWalltimeRemaining(
		wl.Namespace,
		wl.Spec.QueueName,
		r.clusterQueueNameForWorkload(wl),
		wl.Name,
		remaining,
	)

	// Resolve effective warningLeadTime from the walltime policy evaluator.
	warningLeadTime, err := r.getWalltimeEvaluator().ResolveWarningLeadTime(
		ctx,
		wl.Namespace,
		wl.Spec.QueueName,
		workloadPriorityClassName(wl),
	)
	if err != nil {
		return 0, fmt.Errorf("resolving walltime warning lead time: %w", err)
	}

	// Emit a deduplicated WalltimeExpiringSoon Warning Event per admission epoch.
	epoch := walltimeWarningEpochFor(wl)
	key := types.NamespacedName{Namespace: wl.Namespace, Name: wl.Name}
	warned := r.walltimeWarnings.hasWarned(key, epoch)
	if !warned && workload.ShouldEmitExpiryWarning(expiresAt.Time, warningLeadTime, now) {
		r.emitWalltimeExpiringSoon(wl, expiresAt, remaining)
		r.walltimeWarnings.markWarned(key, epoch)
		warned = true
	}

	return workload.NextExpiryRequeueDelay(expiresAt.Time, warningLeadTime, warned, now), nil
}

// syncWorkloadExpiresAt patches Workload.status.expiresAt using a minimal JSON
// merge patch only when the stored timestamp differs from desired.
func (r *WorkloadReconciler) syncWorkloadExpiresAt(ctx context.Context, wl *kueue.Workload, desired *metav1.Time) error {
	if workload.ExpiresAtEqual(wl.Status.ExpiresAt, desired) {
		return nil
	}
	orig := wl.DeepCopy()
	if desired == nil {
		wl.Status.ExpiresAt = nil
	} else {
		ts := *desired
		wl.Status.ExpiresAt = &ts
	}
	if err := r.client.Status().Patch(ctx, wl, client.MergeFrom(orig)); err != nil {
		wl.Status.ExpiresAt = orig.Status.ExpiresAt
		return err
	}
	return nil
}

// clearWalltimeOnNonRunning deletes runtime walltime observability (metric series
// and deduplication epoch) and clears Workload.status.expiresAt if set.
func (r *WorkloadReconciler) clearWalltimeOnNonRunning(ctx context.Context, wl *kueue.Workload) error {
	r.clearWalltimeRuntimeState(wl.Namespace, wl.Name)
	return r.syncWorkloadExpiresAt(ctx, wl, nil)
}

// clearWalltimeRuntimeState deletes the Prometheus gauge series and warning
// deduplication entry for a workload without issuing any API server writes.
func (r *WorkloadReconciler) clearWalltimeRuntimeState(namespace, name string) {
	metrics.ClearWorkloadWalltimeRemaining(namespace, name)
	r.walltimeWarnings.clear(types.NamespacedName{Namespace: namespace, Name: name})
}

func (r *WorkloadReconciler) emitWalltimeExpiringSoon(wl *kueue.Workload, expiresAt metav1.Time, remaining time.Duration) {
	if r.recorder == nil {
		return
	}
	msg := fmt.Sprintf(
		"Workload %s walltime expiring soon: %s remaining (expiresAt=%s)",
		wl.Name,
		remaining.Truncate(time.Second),
		expiresAt.Time.UTC().Format(time.RFC3339),
	)
	r.recorder.Event(wl, corev1.EventTypeWarning, controllerconstants.WalltimeExpiringSoon, msg)

	if owner := metav1.GetControllerOf(wl); owner != nil && owner.APIVersion != "" && owner.Kind != "" && owner.Name != "" {
		ownerObj := &unstructured.Unstructured{}
		ownerObj.SetAPIVersion(owner.APIVersion)
		ownerObj.SetKind(owner.Kind)
		ownerObj.SetNamespace(wl.Namespace)
		ownerObj.SetName(owner.Name)
		ownerObj.SetUID(owner.UID)
		r.recorder.Event(ownerObj, corev1.EventTypeWarning, controllerconstants.WalltimeExpiringSoon, msg)
	}
}

func (r *WorkloadReconciler) clusterQueueNameForWorkload(wl *kueue.Workload) string {
	if wl.Status.Admission != nil {
		return string(wl.Status.Admission.ClusterQueue)
	}
	if r.queues != nil {
		cqName, _ := r.queues.ClusterQueueForWorkload(wl)
		return cqName
	}
	return ""
}

func walltimeWarningEpochFor(wl *kueue.Workload) walltimeWarningEpoch {
	var admittedAt time.Time
	if cond := apimeta.FindStatusCondition(wl.Status.Conditions, kueue.WorkloadAdmitted); cond != nil {
		admittedAt = cond.LastTransitionTime.Time.UTC().Truncate(time.Second)
	}
	return walltimeWarningEpoch{
		uid:        wl.UID,
		admittedAt: admittedAt,
	}
}

func workloadPriorityClassName(wl *kueue.Workload) string {
	if wl.Spec.PriorityClassSource == constants.WorkloadPriorityClassSource {
		return wl.Spec.PriorityClassName
	}
	if wl.Spec.PriorityClassSource == "" {
		if labelWPC := wl.Labels[controllerconstants.WorkloadPriorityClassLabel]; labelWPC != "" {
			return labelWPC
		}
		return wl.Spec.PriorityClassName
	}
	return ""
}

func minNonZeroDuration(durations ...time.Duration) time.Duration {
	var res time.Duration
	for _, d := range durations {
		if d <= 0 {
			continue
		}
		if res == 0 || d < res {
			res = d
		}
	}
	return res
}
