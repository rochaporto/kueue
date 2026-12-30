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
	"cmp"
	"context"
	"errors"
	"fmt"
	"maps"
	"math"
	"slices"
	"strings"

	"github.com/go-logr/logr"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/equality"
	apimeta "k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/sets"
	"k8s.io/client-go/tools/record"
	"k8s.io/client-go/util/workqueue"
	"k8s.io/klog/v2"
	"k8s.io/utils/clock"
	"k8s.io/utils/ptr"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/builder"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/event"
	"sigs.k8s.io/controller-runtime/pkg/handler"
	"sigs.k8s.io/controller-runtime/pkg/predicate"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	kueuealpha "sigs.k8s.io/kueue/apis/kueue/v1alpha1"
	kueuebeta "sigs.k8s.io/kueue/apis/kueue/v1beta1"
	"sigs.k8s.io/kueue/pkg/controller/constants"
	"sigs.k8s.io/kueue/pkg/features"
	hierarchywalltime "sigs.k8s.io/kueue/pkg/hierarchy/walltime"
	utilclient "sigs.k8s.io/kueue/pkg/util/client"
)

const (
	// ControllerName is the default controller name registered with controller-runtime.
	ControllerName = "walltimepolicy"

	// maxConflictingTargets matches WalltimePolicyStatus.ConflictingTargets +kubebuilder:validation:MaxItems=256.
	maxConflictingTargets = 256

	// maxConditionMessageLength matches Kubernetes metav1.Condition.Message maximum length.
	maxConditionMessageLength = 32768

	noConflictMessage = "No overlapping WalltimePolicies found"
)

type options struct {
	clock          clock.Clock
	log            logr.Logger
	controllerName string
	cache          InFlightPolicyCache
	qManager       InFlightQueueManager
}

// Option configures WalltimePolicyReconciler.
type Option func(*options)

// WithClock overrides the clock used for condition timestamps.
func WithClock(c clock.Clock) Option {
	return func(o *options) {
		if c != nil {
			o.clock = c
		}
	}
}

// WithLogger overrides the default logger used by the reconciler and watch handlers.
func WithLogger(log logr.Logger) Option {
	return func(o *options) {
		o.log = log
	}
}

// WithControllerName overrides the controller name used when registering with the manager.
func WithControllerName(name string) Option {
	return func(o *options) {
		if name != "" {
			o.controllerName = name
		}
	}
}

// WalltimePolicyReconciler reconciles WalltimePolicy status conditions, matched target counts,
// and PolicyConflict overlap detection across Cohort, ClusterQueue, LocalQueue, and
// WorkloadPriorityClass targets.
type WalltimePolicyReconciler struct {
	client         client.Client
	recorder       record.EventRecorder
	clock          clock.Clock
	log            logr.Logger
	controllerName string
	cache          InFlightPolicyCache
	qManager       InFlightQueueManager
}

var _ reconcile.Reconciler = (*WalltimePolicyReconciler)(nil)

// NewReconciler constructs a WalltimePolicyReconciler.
func NewReconciler(client client.Client, record record.EventRecorder, opts ...Option) *WalltimePolicyReconciler {
	cfg := options{
		clock:          clock.RealClock{},
		log:            ctrl.Log.WithName("walltimepolicy-reconciler"),
		controllerName: ControllerName,
	}
	for _, opt := range opts {
		if opt != nil {
			opt(&cfg)
		}
	}
	return &WalltimePolicyReconciler{
		client:         client,
		recorder:       record,
		clock:          cfg.clock,
		log:            cfg.log,
		controllerName: cfg.controllerName,
		cache:          cfg.cache,
		qManager:       cfg.qManager,
	}
}

// SetupWithManager registers the WalltimePolicyReconciler and watches for WalltimePolicy
// as well as Cohort, ClusterQueue, LocalQueue, and WorkloadPriorityClass targets.
func (r *WalltimePolicyReconciler) SetupWithManager(mgr ctrl.Manager) error {
	if !features.Enabled(features.WalltimePolicy) {
		r.log.V(2).Info("WalltimePolicy feature gate is disabled; skipping WalltimePolicy controller setup")
		return nil
	}
	if mgr == nil {
		return errors.New("manager must not be nil")
	}

	c := r.client
	if c == nil {
		c = mgr.GetClient()
		r.client = c
	}

	return ctrl.NewControllerManagedBy(mgr).
		Named(r.controllerName).
		For(&kueuealpha.WalltimePolicy{}, builder.WithPredicates(r.walltimePolicyPredicate())).
		Watches(&kueuealpha.WalltimePolicy{}, &siblingPolicyHandler{
			client: c,
			log:    r.log,
		}).
		Watches(&kueuealpha.Cohort{}, &targetEventHandler{
			client: c,
			log:    r.log,
			kind:   kueuealpha.PolicyTargetKindCohort,
		}).
		Watches(&kueuebeta.ClusterQueue{}, &targetEventHandler{
			client: c,
			log:    r.log,
			kind:   kueuealpha.PolicyTargetKindClusterQueue,
		}).
		Watches(&kueuebeta.LocalQueue{}, &targetEventHandler{
			client: c,
			log:    r.log,
			kind:   kueuealpha.PolicyTargetKindLocalQueue,
		}).
		Watches(&kueuebeta.WorkloadPriorityClass{}, &targetEventHandler{
			client:   c,
			log:      r.log,
			kind:     kueuealpha.PolicyTargetKindWorkloadPriorityClass,
			cache:    r.cache,
			qManager: r.qManager,
		}).
		Complete(r)
}

// +kubebuilder:rbac:groups="",resources=events,verbs=create;watch;update;patch
// +kubebuilder:rbac:groups=kueue.x-k8s.io,resources=walltimepolicies,verbs=get;list;watch
// +kubebuilder:rbac:groups=kueue.x-k8s.io,resources=walltimepolicies/status,verbs=get;update;patch
// +kubebuilder:rbac:groups=kueue.x-k8s.io,resources=cohorts,verbs=get;list;watch
// +kubebuilder:rbac:groups=kueue.x-k8s.io,resources=clusterqueues,verbs=get;list;watch
// +kubebuilder:rbac:groups=kueue.x-k8s.io,resources=localqueues,verbs=get;list;watch
// +kubebuilder:rbac:groups=kueue.x-k8s.io,resources=workloadpriorityclasses,verbs=get;list;watch

// Reconcile evaluates all targets for the requested WalltimePolicy, detects overlaps with sibling
// WalltimePolicies via pkg/hierarchy/walltime, and patches status only when changed.
func (r *WalltimePolicyReconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	if !features.Enabled(features.WalltimePolicy) {
		return ctrl.Result{}, nil
	}
	if r.client == nil {
		return ctrl.Result{}, errors.New("walltime policy reconciler has nil client")
	}

	var policy kueuealpha.WalltimePolicy
	if err := r.client.Get(ctx, req.NamespacedName, &policy); err != nil {
		if client.IgnoreNotFound(err) == nil && features.InFlightResourceTimeQuotasEnabled() && r.cache != nil {
			r.cache.DeleteWalltimePolicy(&kueuealpha.WalltimePolicy{
				ObjectMeta: metav1.ObjectMeta{Name: req.Name},
			})
		}
		return ctrl.Result{}, client.IgnoreNotFound(err)
	}

	log := ctrl.LoggerFrom(ctx).WithValues("walltimePolicy", klog.KObj(&policy))
	ctx = ctrl.LoggerInto(ctx, log)
	log.V(2).Info("Reconciling WalltimePolicy")

	if !policy.DeletionTimestamp.IsZero() {
		if features.InFlightResourceTimeQuotasEnabled() && r.cache != nil {
			r.cache.DeleteWalltimePolicy(&policy)
		}
		return ctrl.Result{}, nil
	}

	if features.InFlightResourceTimeQuotasEnabled() && r.cache != nil {
		if err := r.cache.AddOrUpdateWalltimePolicy(&policy); err != nil {
			log.Error(err, "Failed to sync WalltimePolicy to cache during reconcile")
		}
	}

	targetKind, hasTarget, err := policyTargetKind(&policy)
	if err != nil {
		return ctrl.Result{}, err
	}

	var (
		sameKindPolicies []kueuealpha.WalltimePolicy
		targets          []targetDescriptor
	)
	if hasTarget {
		var policyList kueuealpha.WalltimePolicyList
		if err := r.client.List(ctx, &policyList, client.MatchingFields{TargetKindKey: string(targetKind)}); err != nil {
			return ctrl.Result{}, fmt.Errorf("listing WalltimePolicies for target kind %s: %w", targetKind, err)
		}
		sameKindPolicies = policyList.Items

		targets, err = r.listTargets(ctx, targetKind)
		if err != nil {
			return ctrl.Result{}, err
		}
	}

	eval, err := evaluatePolicyStatus(&policy, targetKind, sameKindPolicies, targets, metav1.NewTime(r.clock.Now()))
	if err != nil {
		return ctrl.Result{}, err
	}

	if err := r.patchStatusIfChanged(ctx, &policy, eval); err != nil {
		return ctrl.Result{}, client.IgnoreNotFound(err)
	}
	return ctrl.Result{}, nil
}

type targetDescriptor struct {
	kind      kueuealpha.PolicyTargetKind
	namespace string
	name      string
	labels    map[string]string
}

type policyEvaluation struct {
	matchedTargets     int32
	conflictingTargets []string
	condition          metav1.Condition
}

func policyTargetKind(policy *kueuealpha.WalltimePolicy) (kueuealpha.PolicyTargetKind, bool, error) {
	if policy == nil {
		return "", false, errors.New("walltime policy must not be nil")
	}

	hasRef := policy.Spec.TargetRef != nil
	hasSel := policy.Spec.TargetSelector != nil
	if hasRef && hasSel {
		return "", false, fmt.Errorf("walltime policy %q has both targetRef and targetSelector set", policy.Name)
	}
	if !hasRef && !hasSel {
		return "", false, nil
	}

	var kind kueuealpha.PolicyTargetKind
	if hasRef {
		kind = policy.Spec.TargetRef.Kind
	} else {
		kind = policy.Spec.TargetSelector.Kind
	}

	switch kind {
	case kueuealpha.PolicyTargetKindCohort,
		kueuealpha.PolicyTargetKindClusterQueue,
		kueuealpha.PolicyTargetKindLocalQueue,
		kueuealpha.PolicyTargetKindWorkloadPriorityClass:
		return kind, true, nil
	default:
		return "", false, fmt.Errorf("walltime policy %q has unsupported target kind %q", policy.Name, kind)
	}
}

func (r *WalltimePolicyReconciler) listTargets(ctx context.Context, kind kueuealpha.PolicyTargetKind) ([]targetDescriptor, error) {
	var targets []targetDescriptor

	switch kind {
	case kueuealpha.PolicyTargetKindCohort:
		var list kueuealpha.CohortList
		if err := r.client.List(ctx, &list); err != nil {
			return nil, fmt.Errorf("listing Cohorts: %w", err)
		}
		targets = make([]targetDescriptor, 0, len(list.Items))
		for i := range list.Items {
			targets = append(targets, targetDescriptor{
				kind:   kind,
				name:   list.Items[i].Name,
				labels: list.Items[i].Labels,
			})
		}

	case kueuealpha.PolicyTargetKindClusterQueue:
		var list kueuebeta.ClusterQueueList
		if err := r.client.List(ctx, &list); err != nil {
			return nil, fmt.Errorf("listing ClusterQueues: %w", err)
		}
		targets = make([]targetDescriptor, 0, len(list.Items))
		for i := range list.Items {
			targets = append(targets, targetDescriptor{
				kind:   kind,
				name:   list.Items[i].Name,
				labels: list.Items[i].Labels,
			})
		}

	case kueuealpha.PolicyTargetKindLocalQueue:
		var list kueuebeta.LocalQueueList
		if err := r.client.List(ctx, &list); err != nil {
			return nil, fmt.Errorf("listing LocalQueues: %w", err)
		}
		targets = make([]targetDescriptor, 0, len(list.Items))
		for i := range list.Items {
			targets = append(targets, targetDescriptor{
				kind:      kind,
				namespace: list.Items[i].Namespace,
				name:      list.Items[i].Name,
				labels:    list.Items[i].Labels,
			})
		}

	case kueuealpha.PolicyTargetKindWorkloadPriorityClass:
		var list kueuebeta.WorkloadPriorityClassList
		if err := r.client.List(ctx, &list); err != nil {
			return nil, fmt.Errorf("listing WorkloadPriorityClasses: %w", err)
		}
		targets = make([]targetDescriptor, 0, len(list.Items))
		for i := range list.Items {
			targets = append(targets, targetDescriptor{
				kind:   kind,
				name:   list.Items[i].Name,
				labels: list.Items[i].Labels,
			})
		}

	default:
		return nil, fmt.Errorf("unsupported target kind %q", kind)
	}

	slices.SortFunc(targets, func(a, b targetDescriptor) int {
		if c := cmp.Compare(a.namespace, b.namespace); c != 0 {
			return c
		}
		return cmp.Compare(a.name, b.name)
	})
	return targets, nil
}

// evaluatePolicyStatus is a pure function that evaluates target matches and conflicts
// using pkg/hierarchy/walltime.MatchesTarget and DetectTargetConflicts.
func evaluatePolicyStatus(
	policy *kueuealpha.WalltimePolicy,
	targetKind kueuealpha.PolicyTargetKind,
	sameKindPolicies []kueuealpha.WalltimePolicy,
	targets []targetDescriptor,
	now metav1.Time,
) (policyEvaluation, error) {
	if targetKind == "" {
		return policyEvaluation{
			matchedTargets: 0,
			condition: metav1.Condition{
				Type:               constants.PolicyConflictCondition,
				Status:             metav1.ConditionFalse,
				Reason:             constants.PolicyConflictReasonNoConflict,
				Message:            noConflictMessage,
				ObservedGeneration: policy.Generation,
				LastTransitionTime: now,
			},
		}, nil
	}

	// Validate policy targeting (including labelSelector syntax) even when zero targets exist.
	if _, err := hierarchywalltime.MatchesTarget(policy, targetKind, "", "", nil); err != nil {
		return policyEvaluation{}, err
	}

	activePolicies := buildActivePolicies(policy, sameKindPolicies)

	var (
		matchedCount          int
		matchedExistingTarget bool
		conflicts             []hierarchywalltime.PolicyConflict
	)
	for i := range targets {
		t := targets[i]
		matched, err := hierarchywalltime.MatchesTarget(policy, t.kind, t.namespace, t.name, t.labels)
		if err != nil {
			return policyEvaluation{}, err
		}
		if !matched {
			continue
		}

		matchedCount++
		matchedExistingTarget = true

		conflict, err := hierarchywalltime.DetectTargetConflicts(activePolicies, t.kind, t.namespace, t.name, t.labels)
		if err != nil {
			return policyEvaluation{}, err
		}
		if conflict != nil {
			conflicts = append(conflicts, *conflict)
		}
	}

	// When a targetRef points to a target not currently present in the cluster (or an implicit Cohort),
	// still detect direct targetRef-vs-targetRef conflicts symmetrically across both policies.
	if policy.Spec.TargetRef != nil && !matchedExistingTarget {
		ref := policy.Spec.TargetRef
		refNS := ptr.Deref(ref.Namespace, "")
		refOnlyPolicies := filterTargetRefPolicies(activePolicies)
		conflict, err := hierarchywalltime.DetectTargetConflicts(refOnlyPolicies, ref.Kind, refNS, ref.Name, nil)
		if err != nil {
			return policyEvaluation{}, err
		}
		if conflict != nil {
			conflicts = append(conflicts, *conflict)
		}
	}

	slices.SortFunc(conflicts, func(a, b hierarchywalltime.PolicyConflict) int {
		return cmp.Compare(a.TargetKey(), b.TargetKey())
	})

	var matchedTargets32 int32
	if matchedCount >= math.MaxInt32 {
		matchedTargets32 = math.MaxInt32
	} else {
		matchedTargets32 = int32(matchedCount)
	}

	if len(conflicts) == 0 {
		return policyEvaluation{
			matchedTargets: matchedTargets32,
			condition: metav1.Condition{
				Type:               constants.PolicyConflictCondition,
				Status:             metav1.ConditionFalse,
				Reason:             constants.PolicyConflictReasonNoConflict,
				Message:            noConflictMessage,
				ObservedGeneration: policy.Generation,
				LastTransitionTime: now,
			},
		}, nil
	}

	targetKeys := make([]string, 0, min(len(conflicts), maxConflictingTargets))
	seenKeys := sets.New[string]()
	for i := range conflicts {
		key := conflicts[i].TargetKey()
		if seenKeys.Has(key) {
			continue
		}
		seenKeys.Insert(key)
		if len(targetKeys) < maxConflictingTargets {
			targetKeys = append(targetKeys, key)
		}
	}

	return policyEvaluation{
		matchedTargets:     matchedTargets32,
		conflictingTargets: targetKeys,
		condition: metav1.Condition{
			Type:               constants.PolicyConflictCondition,
			Status:             metav1.ConditionTrue,
			Reason:             constants.PolicyConflictReasonOverlappingTarget,
			Message:            formatConflictMessage(conflicts),
			ObservedGeneration: policy.Generation,
			LastTransitionTime: now,
		},
	}, nil
}

// buildActivePolicies ensures the reconciled policy's latest spec is included and excludes
// terminating policies from conflict evaluation.
func buildActivePolicies(policy *kueuealpha.WalltimePolicy, sameKindPolicies []kueuealpha.WalltimePolicy) []kueuealpha.WalltimePolicy {
	active := make([]kueuealpha.WalltimePolicy, 0, len(sameKindPolicies)+1)
	replacedSelf := false
	for i := range sameKindPolicies {
		p := sameKindPolicies[i]
		if p.Name == policy.Name {
			active = append(active, *policy)
			replacedSelf = true
			continue
		}
		if !p.DeletionTimestamp.IsZero() {
			continue
		}
		active = append(active, p)
	}
	if !replacedSelf {
		active = append(active, *policy)
	}
	return active
}

func filterTargetRefPolicies(policies []kueuealpha.WalltimePolicy) []kueuealpha.WalltimePolicy {
	var out []kueuealpha.WalltimePolicy
	for i := range policies {
		if policies[i].Spec.TargetRef != nil && policies[i].Spec.TargetSelector == nil {
			out = append(out, policies[i])
		}
	}
	return out
}

func formatConflictMessage(conflicts []hierarchywalltime.PolicyConflict) string {
	var b strings.Builder
	for i := range conflicts {
		msg := conflicts[i].Message()
		sep := ""
		if i > 0 {
			sep = "; "
		}
		remaining := len(conflicts) - i
		suffix := fmt.Sprintf("; ... and %d more conflicts", remaining)
		if b.Len()+len(sep)+len(msg) > maxConditionMessageLength {
			if i == 0 {
				return msg[:maxConditionMessageLength]
			}
			if b.Len()+len(suffix) <= maxConditionMessageLength {
				b.WriteString(suffix)
			}
			return b.String()
		}
		if remaining > 1 && b.Len()+len(sep)+len(msg)+len(fmt.Sprintf("; ... and %d more conflicts", remaining-1)) > maxConditionMessageLength {
			if i > 0 && b.Len()+len(suffix) <= maxConditionMessageLength {
				b.WriteString(suffix)
				return b.String()
			}
		}
		b.WriteString(sep)
		b.WriteString(msg)
	}
	return b.String()
}

func (r *WalltimePolicyReconciler) patchStatusIfChanged(ctx context.Context, policy *kueuealpha.WalltimePolicy, eval policyEvaluation) error {
	prevConflict := apimeta.IsStatusConditionTrue(policy.Status.Conditions, constants.PolicyConflictCondition)
	statusChanged := false

	err := utilclient.PatchStatus(ctx, r.client, policy, func() (bool, error) {
		before := policy.Status.DeepCopy()
		policy.Status.MatchedTargets = ptr.To(eval.matchedTargets)
		policy.Status.ConflictingTargets = eval.conflictingTargets
		apimeta.SetStatusCondition(&policy.Status.Conditions, eval.condition)
		if equality.Semantic.DeepEqual(before, &policy.Status) {
			return false, nil
		}
		statusChanged = true
		return true, nil
	})
	if err != nil {
		return err
	}

	if statusChanged && r.recorder != nil {
		if eval.condition.Status == metav1.ConditionTrue {
			r.recorder.Eventf(policy, corev1.EventTypeWarning, constants.PolicyConflictCondition, "%s", eval.condition.Message)
		} else if prevConflict {
			r.recorder.Eventf(policy, corev1.EventTypeNormal, constants.PolicyConflictReasonNoConflict, "%s", eval.condition.Message)
		}
	}
	return nil
}

// walltimePolicySpecPredicate filters primary WalltimePolicy watch events so status-only
// updates never re-trigger reconciliation loops.
func walltimePolicySpecPredicate() predicate.Predicate {
	return (&WalltimePolicyReconciler{}).walltimePolicyPredicate()
}

// siblingPolicyHandler re-enqueues sibling WalltimePolicies targeting the same Kueue API kind
// whenever a WalltimePolicy is created, spec-updated, or deleted.
type siblingPolicyHandler struct {
	client client.Client
	log    logr.Logger
}

var _ handler.EventHandler = (*siblingPolicyHandler)(nil)

func (h *siblingPolicyHandler) Create(ctx context.Context, e event.CreateEvent, q workqueue.TypedRateLimitingInterface[reconcile.Request]) {
	if !features.Enabled(features.WalltimePolicy) {
		return
	}
	wp, ok := e.Object.(*kueuealpha.WalltimePolicy)
	if !ok || wp == nil {
		return
	}
	h.enqueueSiblings(ctx, IndexWalltimePolicyTargetKind(wp), wp.Name, q)
}

func (h *siblingPolicyHandler) Update(ctx context.Context, e event.UpdateEvent, q workqueue.TypedRateLimitingInterface[reconcile.Request]) {
	if !features.Enabled(features.WalltimePolicy) {
		return
	}
	oldWP, okOld := e.ObjectOld.(*kueuealpha.WalltimePolicy)
	newWP, okNew := e.ObjectNew.(*kueuealpha.WalltimePolicy)
	if !okOld || !okNew || oldWP == nil || newWP == nil {
		return
	}
	if equality.Semantic.DeepEqual(oldWP.Spec, newWP.Spec) &&
		oldWP.DeletionTimestamp.IsZero() == newWP.DeletionTimestamp.IsZero() {
		return
	}

	kinds := sets.New[string]()
	kinds.Insert(IndexWalltimePolicyTargetKind(oldWP)...)
	kinds.Insert(IndexWalltimePolicyTargetKind(newWP)...)
	h.enqueueSiblings(ctx, sets.List(kinds), newWP.Name, q)
}

func (h *siblingPolicyHandler) Delete(ctx context.Context, e event.DeleteEvent, q workqueue.TypedRateLimitingInterface[reconcile.Request]) {
	if !features.Enabled(features.WalltimePolicy) {
		return
	}
	wp, ok := e.Object.(*kueuealpha.WalltimePolicy)
	if !ok || wp == nil {
		return
	}
	h.enqueueSiblings(ctx, IndexWalltimePolicyTargetKind(wp), wp.Name, q)
}

func (h *siblingPolicyHandler) Generic(_ context.Context, _ event.GenericEvent, _ workqueue.TypedRateLimitingInterface[reconcile.Request]) {
}

func (h *siblingPolicyHandler) enqueueSiblings(
	ctx context.Context,
	kinds []string,
	excludeName string,
	q workqueue.TypedRateLimitingInterface[reconcile.Request],
) {
	seen := sets.New[string]()
	for _, kind := range kinds {
		var list kueuealpha.WalltimePolicyList
		if err := h.client.List(ctx, &list, client.MatchingFields{TargetKindKey: kind}); err != nil {
			h.log.Error(err, "Could not list sibling WalltimePolicies", "targetKind", kind)
			continue
		}
		for i := range list.Items {
			name := list.Items[i].Name
			if name == excludeName || seen.Has(name) {
				continue
			}
			seen.Insert(name)
			q.Add(reconcile.Request{NamespacedName: types.NamespacedName{Name: name}})
		}
	}
}

// targetEventHandler watches a Kueue target resource kind (Cohort, ClusterQueue, LocalQueue,
// or WorkloadPriorityClass) and enqueues all WalltimePolicies affected by target creation,
// deletion, or label updates.
type targetEventHandler struct {
	client   client.Client
	log      logr.Logger
	kind     kueuealpha.PolicyTargetKind
	cache    InFlightPolicyCache
	qManager InFlightQueueManager
}

var _ handler.EventHandler = (*targetEventHandler)(nil)

func (h *targetEventHandler) Create(ctx context.Context, e event.CreateEvent, q workqueue.TypedRateLimitingInterface[reconcile.Request]) {
	if !features.Enabled(features.WalltimePolicy) || e.Object == nil {
		return
	}
	h.syncWorkloadPriorityClassCreate(e.Object)
	h.enqueueMatchingPolicies(ctx, e.Object, nil, q)
}

func (h *targetEventHandler) Update(ctx context.Context, e event.UpdateEvent, q workqueue.TypedRateLimitingInterface[reconcile.Request]) {
	if !features.Enabled(features.WalltimePolicy) || e.ObjectOld == nil || e.ObjectNew == nil {
		return
	}
	if maps.Equal(e.ObjectOld.GetLabels(), e.ObjectNew.GetLabels()) {
		return
	}
	h.syncWorkloadPriorityClassUpdate(ctx, e.ObjectOld, e.ObjectNew)
	h.enqueueMatchingPolicies(ctx, e.ObjectOld, e.ObjectNew, q)
}

func (h *targetEventHandler) Delete(ctx context.Context, e event.DeleteEvent, q workqueue.TypedRateLimitingInterface[reconcile.Request]) {
	if !features.Enabled(features.WalltimePolicy) || e.Object == nil {
		return
	}
	h.syncWorkloadPriorityClassDelete(ctx, e.Object)
	h.enqueueMatchingPolicies(ctx, e.Object, nil, q)
}

func (h *targetEventHandler) Generic(_ context.Context, _ event.GenericEvent, _ workqueue.TypedRateLimitingInterface[reconcile.Request]) {
}

func (h *targetEventHandler) enqueueMatchingPolicies(
	ctx context.Context,
	objA, objB client.Object,
	q workqueue.TypedRateLimitingInterface[reconcile.Request],
) {
	var list kueuealpha.WalltimePolicyList
	if err := h.client.List(ctx, &list, client.MatchingFields{TargetKindKey: string(h.kind)}); err != nil {
		h.log.Error(err, "Could not list WalltimePolicies for target event", "targetKind", h.kind)
		return
	}

	for i := range list.Items {
		policy := &list.Items[i]
		matchA, errA := matchesTargetObject(policy, h.kind, objA)
		matchB, errB := matchesTargetObject(policy, h.kind, objB)
		if matchA || matchB || errA != nil || errB != nil {
			q.Add(reconcile.Request{NamespacedName: types.NamespacedName{Name: policy.Name}})
		}
	}
}

func matchesTargetObject(policy *kueuealpha.WalltimePolicy, kind kueuealpha.PolicyTargetKind, obj client.Object) (bool, error) {
	if obj == nil {
		return false, nil
	}
	return hierarchywalltime.MatchesTarget(policy, kind, obj.GetNamespace(), obj.GetName(), obj.GetLabels())
}
