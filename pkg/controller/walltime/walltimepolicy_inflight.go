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

	"github.com/go-logr/logr"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/equality"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/sets"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/event"
	"sigs.k8s.io/controller-runtime/pkg/predicate"

	kueuealpha "sigs.k8s.io/kueue/apis/kueue/v1alpha1"
	kueuebeta "sigs.k8s.io/kueue/apis/kueue/v1beta1"
	"sigs.k8s.io/kueue/pkg/cache"
	"sigs.k8s.io/kueue/pkg/features"
	"sigs.k8s.io/kueue/pkg/queue"
)

// InFlightPolicyCache is the narrow subset of pkg/cache.Cache synchronized by
// WalltimePolicyReconciler when InFlightResourceTimeQuotas is enabled.
type InFlightPolicyCache interface {
	AddOrUpdateWalltimePolicy(policy *kueuealpha.WalltimePolicy) error
	DeleteWalltimePolicy(policy *kueuealpha.WalltimePolicy)
	AddOrUpdateWorkloadPriorityClass(wpc *kueuebeta.WorkloadPriorityClass)
	DeleteWorkloadPriorityClass(wpc *kueuebeta.WorkloadPriorityClass)
}

// InFlightQueueManager is the narrow subset of pkg/queue.Manager notified by
// WalltimePolicyReconciler when a WalltimePolicy relaxes or removes an
// inFlightLimit so held workloads unblock immediately.
type InFlightQueueManager interface {
	QueueInadmissibleWorkloads(ctx context.Context, cqNames sets.Set[string])
	CancelInFlightBurnDownForClusterQueue(cqName kueuebeta.ClusterQueueReference)
}

var (
	_ InFlightPolicyCache  = (*cache.Cache)(nil)
	_ InFlightQueueManager = (*queue.Manager)(nil)
)

// WithCache configures the cache synchronized with WalltimePolicy and
// WorkloadPriorityClass events for inFlightLimit evaluation.
func WithCache(c InFlightPolicyCache) Option {
	return func(o *options) {
		o.cache = c
	}
}

// WithQueues configures the queue manager notified when WalltimePolicy changes
// relax or remove an inFlightLimit so held workloads are requeued immediately.
func WithQueues(q InFlightQueueManager) Option {
	return func(o *options) {
		o.qManager = q
	}
}

// walltimePolicyPredicate filters primary WalltimePolicy watch events so
// status-only updates never re-trigger reconciliation loops, while acting as
// the sole serialized writer keeping Cache and queue.Manager synchronized on
// Create, Update, and Delete when InFlightResourceTimeQuotas is enabled.
// Reconcile intentionally never mutates Cache so an in-flight reconcile holding
// a pre-delete snapshot can never resurrect a deleted WalltimePolicy.
func (r *WalltimePolicyReconciler) walltimePolicyPredicate() predicate.Predicate {
	return predicate.Funcs{
		CreateFunc: func(e event.CreateEvent) bool {
			if !features.Enabled(features.WalltimePolicy) {
				return false
			}
			if wp, ok := e.Object.(*kueuealpha.WalltimePolicy); ok && wp != nil {
				r.syncWalltimePolicyInFlightOnCreate(wp)
			}
			return true
		},
		UpdateFunc: func(e event.UpdateEvent) bool {
			if !features.Enabled(features.WalltimePolicy) {
				return false
			}
			oldWP, okOld := e.ObjectOld.(*kueuealpha.WalltimePolicy)
			newWP, okNew := e.ObjectNew.(*kueuealpha.WalltimePolicy)
			if !okOld || !okNew {
				return false
			}
			specChanged := !equality.Semantic.DeepEqual(oldWP.Spec, newWP.Spec)
			deletingChanged := oldWP.DeletionTimestamp.IsZero() != newWP.DeletionTimestamp.IsZero()
			if !specChanged && !deletingChanged {
				return false
			}
			r.syncWalltimePolicyInFlightOnUpdate(context.Background(), oldWP, newWP)
			return true
		},
		DeleteFunc: func(e event.DeleteEvent) bool {
			if wp, ok := e.Object.(*kueuealpha.WalltimePolicy); ok && wp != nil {
				r.syncWalltimePolicyInFlightOnDelete(context.Background(), wp)
			}
			// Sibling re-reconciliation on delete is handled by siblingPolicyHandler.
			return false
		},
		GenericFunc: func(_ event.GenericEvent) bool {
			return features.Enabled(features.WalltimePolicy)
		},
	}
}

func (r *WalltimePolicyReconciler) syncWalltimePolicyInFlightOnCreate(wp *kueuealpha.WalltimePolicy) {
	if !features.InFlightResourceTimeQuotasEnabled() || r.cache == nil || wp == nil {
		return
	}
	if !wp.DeletionTimestamp.IsZero() {
		r.cache.DeleteWalltimePolicy(wp)
		return
	}
	if err := r.cache.AddOrUpdateWalltimePolicy(wp); err != nil {
		r.log.Error(err, "Failed to sync WalltimePolicy to cache on create", "walltimePolicy", wp.Name)
	}
}

func (r *WalltimePolicyReconciler) syncWalltimePolicyInFlightOnUpdate(ctx context.Context, oldWP, newWP *kueuealpha.WalltimePolicy) {
	if !features.InFlightResourceTimeQuotasEnabled() || newWP == nil {
		return
	}
	if !newWP.DeletionTimestamp.IsZero() {
		if r.cache != nil {
			r.cache.DeleteWalltimePolicy(newWP)
		}
		if hasEnforcedInFlightLimit(oldWP) {
			r.requeueInFlightForPolicy(ctx, oldWP)
		}
		return
	}

	if r.cache != nil {
		if err := r.cache.AddOrUpdateWalltimePolicy(newWP); err != nil {
			r.log.Error(err, "Failed to sync WalltimePolicy to cache on update", "walltimePolicy", newWP.Name)
		}
	}
	if inFlightPolicyRelaxed(oldWP, newWP) {
		r.requeueInFlightForPolicy(ctx, oldWP)
	}
}

func (r *WalltimePolicyReconciler) syncWalltimePolicyInFlightOnDelete(ctx context.Context, wp *kueuealpha.WalltimePolicy) {
	if !features.InFlightResourceTimeQuotasEnabled() || wp == nil {
		return
	}
	if r.cache != nil {
		r.cache.DeleteWalltimePolicy(wp)
	}
	if hasEnforcedInFlightLimit(wp) {
		r.requeueInFlightForPolicy(ctx, wp)
	}
}

func (r *WalltimePolicyReconciler) requeueInFlightForPolicy(ctx context.Context, wp *kueuealpha.WalltimePolicy) {
	if r.qManager == nil || wp == nil {
		return
	}
	cqNames := r.affectedClusterQueuesForPolicy(ctx, wp)
	requeueClusterQueues(ctx, r.qManager, cqNames)
}

func requeueClusterQueues(ctx context.Context, qManager InFlightQueueManager, cqNames sets.Set[string]) {
	if qManager == nil || len(cqNames) == 0 {
		return
	}
	for cqName := range cqNames {
		qManager.CancelInFlightBurnDownForClusterQueue(kueuebeta.ClusterQueueReference(cqName))
	}
	qManager.QueueInadmissibleWorkloads(ctx, cqNames)
}

func effectiveEnforcementMode(wp *kueuealpha.WalltimePolicy) kueuealpha.EnforcementMode {
	if wp == nil || wp.Spec.EnforcementMode == nil || *wp.Spec.EnforcementMode == "" {
		return kueuealpha.EnforcementModeEnforce
	}
	return *wp.Spec.EnforcementMode
}

func hasEnforcedInFlightLimit(wp *kueuealpha.WalltimePolicy) bool {
	if wp == nil || len(wp.Spec.InFlightLimit) == 0 {
		return false
	}
	return effectiveEnforcementMode(wp) == kueuealpha.EnforcementModeEnforce
}

// inFlightPolicyRelaxed reports whether updating oldWP to newWP could unblock
// any workload previously held by oldWP's enforced inFlightLimit.
func inFlightPolicyRelaxed(oldWP, newWP *kueuealpha.WalltimePolicy) bool {
	if !hasEnforcedInFlightLimit(oldWP) {
		return false
	}
	if !hasEnforcedInFlightLimit(newWP) {
		return true
	}
	if !equality.Semantic.DeepEqual(oldWP.Spec.TargetRef, newWP.Spec.TargetRef) ||
		!equality.Semantic.DeepEqual(oldWP.Spec.TargetSelector, newWP.Spec.TargetSelector) {
		return true
	}

	newLimits := make(map[corev1.ResourceName]int64, len(newWP.Spec.InFlightLimit))
	for _, entry := range newWP.Spec.InFlightLimit {
		newLimits[entry.Name] = entry.LimitSeconds
	}
	for _, oldEntry := range oldWP.Spec.InFlightLimit {
		newLimit, exists := newLimits[oldEntry.Name]
		if !exists || newLimit > oldEntry.LimitSeconds {
			return true
		}
	}
	return false
}

// affectedClusterQueuesForPolicy resolves the set of ClusterQueue names whose
// inadmissible workloads could have been governed by wp.
func (r *WalltimePolicyReconciler) affectedClusterQueuesForPolicy(ctx context.Context, wp *kueuealpha.WalltimePolicy) sets.Set[string] {
	kind, hasTarget, err := policyTargetKind(wp)
	if err != nil || !hasTarget {
		return nil
	}

	out := sets.New[string]()
	switch kind {
	case kueuealpha.PolicyTargetKindClusterQueue:
		if wp.Spec.TargetRef != nil && wp.Spec.TargetRef.Name != "" {
			out.Insert(wp.Spec.TargetRef.Name)
			return out
		}
		if r.client == nil {
			return nil
		}
		var list kueuebeta.ClusterQueueList
		if err := r.client.List(ctx, &list); err != nil {
			r.log.Error(err, "Could not list ClusterQueues for WalltimePolicy requeue", "walltimePolicy", wp.Name)
			return nil
		}
		for i := range list.Items {
			cq := &list.Items[i]
			matched, matchErr := matchesTargetObject(wp, kind, cq)
			if matchErr != nil || matched {
				out.Insert(cq.Name)
			}
		}

	case kueuealpha.PolicyTargetKindLocalQueue:
		if r.client == nil {
			return nil
		}
		if wp.Spec.TargetRef != nil && wp.Spec.TargetRef.Name != "" {
			var lq kueuebeta.LocalQueue
			key := types.NamespacedName{
				Namespace: ptr.Deref(wp.Spec.TargetRef.Namespace, ""),
				Name:      wp.Spec.TargetRef.Name,
			}
			if err := r.client.Get(ctx, key, &lq); err != nil {
				if !apierrors.IsNotFound(err) {
					r.log.Error(err, "Could not get LocalQueue for WalltimePolicy requeue", "walltimePolicy", wp.Name, "localQueue", key)
				}
				return nil
			}
			if lq.Spec.ClusterQueue != "" {
				out.Insert(string(lq.Spec.ClusterQueue))
			}
			return out
		}
		var list kueuebeta.LocalQueueList
		if err := r.client.List(ctx, &list); err != nil {
			r.log.Error(err, "Could not list LocalQueues for WalltimePolicy requeue", "walltimePolicy", wp.Name)
			return nil
		}
		for i := range list.Items {
			lq := &list.Items[i]
			if lq.Spec.ClusterQueue == "" {
				continue
			}
			matched, matchErr := matchesTargetObject(wp, kind, lq)
			if matchErr != nil || matched {
				out.Insert(string(lq.Spec.ClusterQueue))
			}
		}

	case kueuealpha.PolicyTargetKindCohort:
		if r.client == nil {
			return nil
		}
		var cohorts kueuealpha.CohortList
		if err := r.client.List(ctx, &cohorts); err != nil {
			r.log.Error(err, "Could not list Cohorts for WalltimePolicy requeue", "walltimePolicy", wp.Name)
			return nil
		}
		cohortParents := make(map[string]string, len(cohorts.Items))
		matchedCohorts := sets.New[string]()
		if wp.Spec.TargetRef != nil && wp.Spec.TargetRef.Name != "" {
			matchedCohorts.Insert(wp.Spec.TargetRef.Name)
		}
		for i := range cohorts.Items {
			cohort := &cohorts.Items[i]
			if cohort.Spec.Parent != "" {
				cohortParents[cohort.Name] = string(cohort.Spec.Parent)
			}
			if wp.Spec.TargetSelector != nil {
				matched, matchErr := matchesTargetObject(wp, kind, cohort)
				if matchErr != nil || matched {
					matchedCohorts.Insert(cohort.Name)
				}
			}
		}
		if matchedCohorts.Len() == 0 {
			return nil
		}
		var cqs kueuebeta.ClusterQueueList
		if err := r.client.List(ctx, &cqs); err != nil {
			r.log.Error(err, "Could not list ClusterQueues for Cohort WalltimePolicy requeue", "walltimePolicy", wp.Name)
			return nil
		}
		for i := range cqs.Items {
			cq := &cqs.Items[i]
			if cohortChainMatches(string(cq.Spec.Cohort), cohortParents, matchedCohorts) {
				out.Insert(cq.Name)
			}
		}

	case kueuealpha.PolicyTargetKindWorkloadPriorityClass:
		return listAllClusterQueueNames(ctx, r.client, r.log)
	}

	return out
}

func cohortChainMatches(startCohort string, parents map[string]string, targets sets.Set[string]) bool {
	if startCohort == "" || len(targets) == 0 {
		return false
	}
	visited := sets.New[string]()
	for curr := startCohort; curr != "" && !visited.Has(curr); curr = parents[curr] {
		visited.Insert(curr)
		if targets.Has(curr) {
			return true
		}
	}
	return false
}

func listAllClusterQueueNames(ctx context.Context, c client.Reader, log logr.Logger) sets.Set[string] {
	if c == nil {
		return nil
	}
	var list kueuebeta.ClusterQueueList
	if err := c.List(ctx, &list); err != nil {
		log.Error(err, "Could not list ClusterQueues for WalltimePolicy requeue")
		return nil
	}
	out := sets.New[string]()
	for i := range list.Items {
		out.Insert(list.Items[i].Name)
	}
	return out
}

func (h *targetEventHandler) syncWorkloadPriorityClassCreate(obj client.Object) {
	if h.kind != kueuealpha.PolicyTargetKindWorkloadPriorityClass || !features.InFlightResourceTimeQuotasEnabled() || h.cache == nil {
		return
	}
	if wpc, ok := obj.(*kueuebeta.WorkloadPriorityClass); ok && wpc != nil {
		h.cache.AddOrUpdateWorkloadPriorityClass(wpc)
	}
}

func (h *targetEventHandler) syncWorkloadPriorityClassUpdate(ctx context.Context, oldObj, newObj client.Object) {
	if h.kind != kueuealpha.PolicyTargetKindWorkloadPriorityClass || !features.InFlightResourceTimeQuotasEnabled() {
		return
	}
	newWPC, ok := newObj.(*kueuebeta.WorkloadPriorityClass)
	if !ok || newWPC == nil {
		return
	}
	if h.cache != nil {
		h.cache.AddOrUpdateWorkloadPriorityClass(newWPC)
	}
	if h.qManager != nil && oldObj != nil {
		cqNames := listAllClusterQueueNames(ctx, h.client, h.log)
		requeueClusterQueues(ctx, h.qManager, cqNames)
	}
}

func (h *targetEventHandler) syncWorkloadPriorityClassDelete(ctx context.Context, obj client.Object) {
	if h.kind != kueuealpha.PolicyTargetKindWorkloadPriorityClass || !features.InFlightResourceTimeQuotasEnabled() {
		return
	}
	wpc, ok := obj.(*kueuebeta.WorkloadPriorityClass)
	if !ok || wpc == nil {
		return
	}
	if h.cache != nil {
		h.cache.DeleteWorkloadPriorityClass(wpc)
	}
	if h.qManager != nil {
		cqNames := listAllClusterQueueNames(ctx, h.client, h.log)
		requeueClusterQueues(ctx, h.qManager, cqNames)
	}
}
