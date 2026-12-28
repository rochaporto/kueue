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
	"context"
	"fmt"
	"slices"
	"strings"

	"github.com/go-logr/logr"
	apimeta "k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/utils/clock"
	"k8s.io/utils/ptr"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/builder"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/handler"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	config "sigs.k8s.io/kueue/apis/config/v1beta2"
	kueue "sigs.k8s.io/kueue/apis/kueue/v1beta2"
	"sigs.k8s.io/kueue/pkg/constants"
	"sigs.k8s.io/kueue/pkg/metrics"
	"sigs.k8s.io/kueue/pkg/util/roletracker"
	"sigs.k8s.io/kueue/pkg/walltime"
)

// WalltimePolicyReconciler reconciles WalltimePolicy objects, maintaining the in-memory
// walltime.Store and updating Active / PolicyConflict status conditions.
type WalltimePolicyReconciler struct {
	client      client.Client
	store       *walltime.Store
	clock       clock.Clock
	roleTracker *roletracker.RoleTracker
}

func NewWalltimePolicyReconciler(c client.Client, store *walltime.Store, roleTracker *roletracker.RoleTracker) *WalltimePolicyReconciler {
	return &WalltimePolicyReconciler{
		client:      c,
		store:       store,
		clock:       clock.RealClock{},
		roleTracker: roleTracker,
	}
}

// +kubebuilder:rbac:groups=kueue.x-k8s.io,resources=walltimepolicies,verbs=get;list;watch
// +kubebuilder:rbac:groups=kueue.x-k8s.io,resources=walltimepolicies/status,verbs=get;update;patch

func (r *WalltimePolicyReconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	log := ctrl.LoggerFrom(ctx)
	log.V(3).Info("Reconciling WalltimePolicy")

	var wp kueue.WalltimePolicy
	if err := r.client.Get(ctx, req.NamespacedName, &wp); err != nil {
		if client.IgnoreNotFound(err) == nil {
			r.store.Delete(req.Name)
			return ctrl.Result{}, nil
		}
		return ctrl.Result{}, err
	}

	// Sync all policies into the in-memory store and evaluate global conflicts.
	policies, err := walltime.ListPoliciesFromClient(ctx, r.client)
	if err != nil {
		return ctrl.Result{}, err
	}
	for _, p := range policies {
		r.store.Upsert(p)
	}

	targets, err := r.listAllTargets(ctx)
	if err != nil {
		return ctrl.Result{}, err
	}
	matchedCounts, conflictsByPolicy := walltime.DetectConflicts(policies, targets)

	matched := matchedCounts[wp.Name]
	conflicts := conflictsByPolicy[wp.Name]

	orig := wp.DeepCopy()
	wp.Status.MatchedTargets = ptr.To(matched)
	wp.Status.ConflictingTargets = conflicts

	now := metav1.NewTime(r.clock.Now())
	if len(conflicts) > 0 {
		apimeta.SetStatusCondition(&wp.Status.Conditions, metav1.Condition{
			Type:               kueue.WalltimePolicyConflict,
			Status:             metav1.ConditionTrue,
			Reason:             "OverlappingPolicies",
			Message:            fmt.Sprintf("Policy overlaps with another WalltimePolicy on targets: %s", strings.Join(conflicts, ", ")),
			ObservedGeneration: wp.Generation,
			LastTransitionTime: now,
		})
		apimeta.SetStatusCondition(&wp.Status.Conditions, metav1.Condition{
			Type:               kueue.WalltimePolicyActive,
			Status:             metav1.ConditionFalse,
			Reason:             "PolicyConflict",
			Message:            "Policy has overlapping target matches and fails closed on conflicting targets",
			ObservedGeneration: wp.Generation,
			LastTransitionTime: now,
		})
		metrics.ReportWalltimePolicyDecision(wp.Name, string(walltime.EffectiveEnforcementMode(&wp)), "conflict", "PolicyConflict")
	} else {
		apimeta.SetStatusCondition(&wp.Status.Conditions, metav1.Condition{
			Type:               kueue.WalltimePolicyConflict,
			Status:             metav1.ConditionFalse,
			Reason:             "NoConflict",
			Message:            "No overlapping WalltimePolicy matches detected",
			ObservedGeneration: wp.Generation,
			LastTransitionTime: now,
		})
		apimeta.SetStatusCondition(&wp.Status.Conditions, metav1.Condition{
			Type:               kueue.WalltimePolicyActive,
			Status:             metav1.ConditionTrue,
			Reason:             "Ready",
			Message:            fmt.Sprintf("Policy is active (%s mode) matching %d target(s)", walltime.EffectiveEnforcementMode(&wp), matched),
			ObservedGeneration: wp.Generation,
			LastTransitionTime: now,
		})
	}

	if !ptr.Equal(wp.Status.MatchedTargets, orig.Status.MatchedTargets) ||
		!slices.Equal(wp.Status.ConflictingTargets, orig.Status.ConflictingTargets) ||
		!conditionsEqual(wp.Status.Conditions, orig.Status.Conditions) {
		if err := r.client.Status().Update(ctx, &wp); err != nil {
			return ctrl.Result{}, err
		}
	}

	return ctrl.Result{}, nil
}

func (r *WalltimePolicyReconciler) listAllTargets(ctx context.Context) ([]walltime.TargetObject, error) {
	var targets []walltime.TargetObject

	var lqs kueue.LocalQueueList
	if err := r.client.List(ctx, &lqs); err != nil {
		return nil, err
	}
	for i := range lqs.Items {
		lq := &lqs.Items[i]
		targets = append(targets, walltime.TargetObject{
			Kind:      kueue.PolicyTargetKindLocalQueue,
			Namespace: lq.Namespace,
			Name:      lq.Name,
			Labels:    lq.Labels,
		})
	}

	var cqs kueue.ClusterQueueList
	if err := r.client.List(ctx, &cqs); err != nil {
		return nil, err
	}
	for i := range cqs.Items {
		cq := &cqs.Items[i]
		targets = append(targets, walltime.TargetObject{
			Kind:   kueue.PolicyTargetKindClusterQueue,
			Name:   cq.Name,
			Labels: cq.Labels,
		})
	}

	var cohorts kueue.CohortList
	if err := r.client.List(ctx, &cohorts); err != nil {
		return nil, err
	}
	for i := range cohorts.Items {
		c := &cohorts.Items[i]
		targets = append(targets, walltime.TargetObject{
			Kind:   kueue.PolicyTargetKindCohort,
			Name:   c.Name,
			Labels: c.Labels,
		})
	}

	var wpcs kueue.WorkloadPriorityClassList
	if err := r.client.List(ctx, &wpcs); err != nil {
		return nil, err
	}
	for i := range wpcs.Items {
		wpc := &wpcs.Items[i]
		targets = append(targets, walltime.TargetObject{
			Kind:   kueue.PolicyTargetKindWorkloadPriorityClass,
			Name:   wpc.Name,
			Labels: wpc.Labels,
		})
	}

	return targets, nil
}

func (r *WalltimePolicyReconciler) enqueueAllPolicies(ctx context.Context, _ client.Object) []reconcile.Request {
	var list kueue.WalltimePolicyList
	if err := r.client.List(ctx, &list); err != nil {
		return nil
	}
	reqs := make([]reconcile.Request, 0, len(list.Items))
	for i := range list.Items {
		reqs = append(reqs, reconcile.Request{NamespacedName: types.NamespacedName{Name: list.Items[i].Name}})
	}
	return reqs
}

func (r *WalltimePolicyReconciler) SetupWithManager(mgr ctrl.Manager, cfg *config.Configuration) error {
	enqueueAll := handler.EnqueueRequestsFromMapFunc(r.enqueueAllPolicies)
	return builder.TypedControllerManagedBy[reconcile.Request](mgr).
		Named(constants.WalltimePolicyControllerName).
		For(&kueue.WalltimePolicy{}).
		Watches(&kueue.LocalQueue{}, enqueueAll).
		Watches(&kueue.ClusterQueue{}, enqueueAll).
		Watches(&kueue.Cohort{}, enqueueAll).
		Watches(&kueue.WorkloadPriorityClass{}, enqueueAll).
		WithLogConstructor(roletracker.NewLogConstructor(r.roleTracker, constants.WalltimePolicyControllerName)).
		Complete(r)
}

func conditionsEqual(a, b []metav1.Condition) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i].Type != b[i].Type || a[i].Status != b[i].Status || a[i].Reason != b[i].Reason || a[i].Message != b[i].Message {
			return false
		}
	}
	return true
}

var _ logr.Logger // keep logr available if needed
