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

package inflight

import (
	"fmt"
	"math"
	"math/big"
	"slices"
	"strings"
	"sync"
	"time"

	corev1 "k8s.io/api/core/v1"
	apimeta "k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/utils/ptr"

	kueuealpha "sigs.k8s.io/kueue/apis/kueue/v1alpha1"
	kueue "sigs.k8s.io/kueue/apis/kueue/v1beta1"
	"sigs.k8s.io/kueue/pkg/cache"
	kueueconstants "sigs.k8s.io/kueue/pkg/constants"
	controllerconsts "sigs.k8s.io/kueue/pkg/controller/constants"
	hierarchywalltime "sigs.k8s.io/kueue/pkg/hierarchy/walltime"
	"sigs.k8s.io/kueue/pkg/metrics"
	"sigs.k8s.io/kueue/pkg/resources"
	"sigs.k8s.io/kueue/pkg/workload"
)

// AuditHold records a non-blocking Audit-mode in-flight quota overage for metrics.
type AuditHold struct {
	PolicyName string
	Scope      ScopeKey
	Resource   corev1.ResourceName
	Message    string
}

// EnforceHold records a blocking Enforce-mode in-flight quota overage.
type EnforceHold struct {
	PolicyName    string
	Scope         ScopeKey
	Resource      corev1.ResourceName
	Message       string
	ClearDelta    time.Duration
	Schedulable   bool
	Unsatisfiable bool
}

// Decision captures the full outcome of evaluating a candidate workload against
// all governing WalltimePolicy inFlightLimit scopes.
type Decision struct {
	Blocked        bool
	Message        string
	BlockingScopes []ScopeKey
	EnforceHolds   []EnforceHold
	AuditHolds     []AuditHold
	ClearDelta     time.Duration
	Schedulable    bool
	Unsatisfiable  bool
}

type scopeRule struct {
	scope            ScopeKey
	policyName       string
	mode             kueuealpha.EnforcementMode
	limits           map[corev1.ResourceName]int64
	sortedResources  []corev1.ResourceName
	legacyMaxSeconds *int32
	conflict         *hierarchywalltime.PolicyConflict
}

type scopeState struct {
	rule             *scopeRule
	accumulators     map[corev1.ResourceName]*ResourceAccumulator
	unboundedWorklds map[string]struct{}
}

// MetricsTracker remembers which (scope_kind, scope_name, resource) gauge label
// tuples were published in the previous scheduling cycle so deleted policies or
// scopes are cleaned up without leaking stale Prometheus series.
type MetricsTracker struct {
	mu        sync.Mutex
	published map[metricKey]struct{}
}

type metricKey struct {
	kind     string
	name     string
	resource string
}

// NewMetricsTracker constructs an empty MetricsTracker.
func NewMetricsTracker() *MetricsTracker {
	return &MetricsTracker{
		published: make(map[metricKey]struct{}),
	}
}

// Clear removes all previously published in-flight committed resource-seconds
// gauge series from Prometheus.
func (m *MetricsTracker) Clear() {
	if m == nil {
		return
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	for k := range m.published {
		metrics.ClearWalltimeInFlightCommittedResource(k.kind, k.name, k.resource)
	}
	clear(m.published)
}

// CycleEvaluator evaluates inFlightLimit across all governed scopes for a single
// scheduling cycle using an immutable cache.Snapshot.
type CycleEvaluator struct {
	snap   *cache.Snapshot
	scopes map[ScopeKey]*scopeState
}

// NewCycleEvaluator builds per-scope min-heap accumulators for every governed
// inFlightLimit scope in snap. Returns nil when snap has no WalltimePolicies
// with inFlightLimit configured (fast-path zero overhead).
func NewCycleEvaluator(snap *cache.Snapshot, now time.Time) *CycleEvaluator {
	if snap == nil || len(snap.WalltimePolicies) == 0 {
		return nil
	}
	if !hasAnyInFlightPolicy(snap.WalltimePolicies) {
		return nil
	}

	ev := &CycleEvaluator{
		snap:   snap,
		scopes: make(map[ScopeKey]*scopeState),
	}
	ev.resolveAllScopes()
	if len(ev.scopes) == 0 {
		return nil
	}
	ev.populateFromSnapshot(now)
	return ev
}

func hasAnyInFlightPolicy(policies []kueuealpha.WalltimePolicy) bool {
	for i := range policies {
		if len(policies[i].Spec.InFlightLimit) > 0 {
			return true
		}
	}
	return false
}

func (e *CycleEvaluator) resolveAllScopes() {
	// 1. Cohorts (both explicit Cohort objects and implicit cohorts referenced by CQs).
	for cohortName, cohortSnap := range e.snap.Cohorts {
		e.registerScopeRule(kueuealpha.PolicyTargetKindCohort, "", cohortName, cohortSnap.Labels)
	}
	// 2. ClusterQueues and their LocalQueues.
	for cqName, cqSnap := range e.snap.ClusterQueues {
		e.registerScopeRule(kueuealpha.PolicyTargetKindClusterQueue, "", cqName, cqSnap.Labels)
		for lqKey, lqLabels := range cqSnap.LocalQueueLabels {
			ns, name := splitQueueKey(lqKey)
			e.registerScopeRule(kueuealpha.PolicyTargetKindLocalQueue, ns, name, lqLabels)
		}
		// Also include LocalQueues referenced by in-flight workloads even if the
		// LocalQueue object wasn't registered in LocalQueueLabels (e.g. synthetic tests).
		for _, wi := range cqSnap.Workloads {
			if wi == nil || wi.Obj == nil || wi.Obj.Spec.QueueName == "" {
				continue
			}
			lqKey := workload.QueueKey(wi.Obj)
			if _, ok := cqSnap.LocalQueueLabels[lqKey]; !ok {
				e.registerScopeRule(kueuealpha.PolicyTargetKindLocalQueue, wi.Obj.Namespace, wi.Obj.Spec.QueueName, nil)
			}
		}
	}
	// 3. WorkloadPriorityClasses.
	for wpcName, wpcLabels := range e.snap.WorkloadPriorityClassLabels {
		e.registerScopeRule(kueuealpha.PolicyTargetKindWorkloadPriorityClass, "", wpcName, wpcLabels)
	}
}

func (e *CycleEvaluator) registerScopeRule(kind kueuealpha.PolicyTargetKind, namespace, name string, labels map[string]string) {
	if name == "" {
		return
	}
	scopeKey := ScopeKey{Kind: kind, Name: canonicalTargetName(namespace, name)}
	if _, exists := e.scopes[scopeKey]; exists {
		return
	}

	rule := matchScopeRule(e.snap.WalltimePolicies, kind, namespace, name, labels)
	if rule == nil {
		return
	}

	accums := make(map[corev1.ResourceName]*ResourceAccumulator, len(rule.limits))
	for resName := range rule.limits {
		accums[resName] = NewResourceAccumulator()
	}
	e.scopes[scopeKey] = &scopeState{
		rule:             rule,
		accumulators:     accums,
		unboundedWorklds: make(map[string]struct{}),
	}
}

func matchScopeRule(
	policies []kueuealpha.WalltimePolicy,
	kind kueuealpha.PolicyTargetKind,
	namespace, name string,
	labels map[string]string,
) *scopeRule {
	var matched []*kueuealpha.WalltimePolicy
	for i := range policies {
		ok, err := hierarchywalltime.MatchesTarget(&policies[i], kind, namespace, name, labels)
		if err != nil || !ok {
			continue
		}
		matched = append(matched, &policies[i])
	}
	if len(matched) == 0 {
		return nil
	}

	// Only govern scopes where at least one matched policy configures inFlightLimit.
	hasInFlight := false
	for _, p := range matched {
		if len(p.Spec.InFlightLimit) > 0 {
			hasInFlight = true
			break
		}
	}
	if !hasInFlight {
		return nil
	}

	scope := ScopeKey{Kind: kind, Name: canonicalTargetName(namespace, name)}
	if len(matched) > 1 {
		conflict, _ := hierarchywalltime.DetectTargetConflicts(policies, kind, namespace, name, labels)
		if conflict != nil {
			return &scopeRule{
				scope:      scope,
				policyName: strings.Join(conflict.PolicyNames, ","),
				mode:       conflict.EffectiveEnforcementMode(),
				conflict:   conflict,
			}
		}
	}

	p := matched[0]
	mode := kueuealpha.EnforcementModeEnforce
	if p.Spec.EnforcementMode != nil && *p.Spec.EnforcementMode == kueuealpha.EnforcementModeAudit {
		mode = kueuealpha.EnforcementModeAudit
	}
	limits := make(map[corev1.ResourceName]int64, len(p.Spec.InFlightLimit))
	sortedRes := make([]corev1.ResourceName, 0, len(p.Spec.InFlightLimit))
	for _, lim := range p.Spec.InFlightLimit {
		limits[lim.Name] = lim.LimitSeconds
		sortedRes = append(sortedRes, lim.Name)
	}
	slices.Sort(sortedRes)

	var legacyMax *int32
	if p.Spec.Duration != nil && p.Spec.Duration.MaxSeconds != nil && *p.Spec.Duration.MaxSeconds > 0 {
		v := *p.Spec.Duration.MaxSeconds
		legacyMax = &v
	}

	return &scopeRule{
		scope:            scope,
		policyName:       p.Name,
		mode:             mode,
		limits:           limits,
		sortedResources:  sortedRes,
		legacyMaxSeconds: legacyMax,
	}
}

func (e *CycleEvaluator) populateFromSnapshot(now time.Time) {
	for cqName, cqSnap := range e.snap.ClusterQueues {
		cohorts := CohortAncestorsFromSnapshot(e.snap, cqName)
		for _, wi := range cqSnap.Workloads {
			if wi == nil || wi.Obj == nil {
				continue
			}
			reqs := SumPodSetRequests(wi.TotalRequests)
			e.addInFlightWorkload(wi.Obj, reqs, cqName, cohorts, now)
		}
	}
}

// RecordAssumed incrementally records a workload assumed during the current
// scheduling cycle so subsequent candidates evaluated in the same cycle observe
// its committed resource-time immediately.
func (e *CycleEvaluator) RecordAssumed(wl *kueue.Workload, reqs resources.Requests, cqName string, now time.Time) {
	if e == nil || wl == nil {
		return
	}
	cohorts := CohortAncestorsFromSnapshot(e.snap, cqName)
	e.addInFlightWorkload(wl, reqs, cqName, cohorts, now)
}

func (e *CycleEvaluator) addInFlightWorkload(
	wl *kueue.Workload,
	reqs resources.Requests,
	cqName string,
	cohorts []string,
	now time.Time,
) {
	wlKey := workload.Key(wl)
	wpcName := WorkloadPriorityClassName(wl)

	// Ensure WPC/LQ scopes not pre-populated in metadata maps are still matched by targetRef if present.
	if wpcName != "" {
		e.registerScopeRule(kueuealpha.PolicyTargetKindWorkloadPriorityClass, "", wpcName, e.snap.WorkloadPriorityClassLabels[wpcName])
	}
	if wl.Spec.QueueName != "" {
		var lqLabels map[string]string
		if cqSnap := e.snap.ClusterQueues[cqName]; cqSnap != nil {
			lqLabels = cqSnap.LocalQueueLabels[workload.QueueKey(wl)]
		}
		e.registerScopeRule(kueuealpha.PolicyTargetKindLocalQueue, wl.Namespace, wl.Spec.QueueName, lqLabels)
	}

	scopes := WorkloadScopes(wl, cqName, cohorts)
	for _, sk := range scopes {
		st, ok := e.scopes[sk]
		if !ok || st.rule.conflict != nil {
			continue
		}
		addWorkloadToScope(st, wl, wlKey, reqs, now)
	}
}

func addWorkloadToScope(st *scopeState, wl *kueue.Workload, wlKey string, reqs resources.Requests, now time.Time) {
	admittedCond := apimeta.FindStatusCondition(wl.Status.Conditions, kueue.WorkloadAdmitted)
	isAdmitted := admittedCond != nil && admittedCond.Status == metav1.ConditionTrue && !admittedCond.LastTransitionTime.IsZero()
	accumSec := max(int64(0), int64(ptr.Deref(wl.Status.AccumulatedPastExexcutionTimeSeconds, 0)))

	// Determine effective max execution time (native or legacy fallback via duration.maxSeconds).
	var maxExecSec int64
	bounded := false
	if wl.Spec.MaximumExecutionTimeSeconds != nil && *wl.Spec.MaximumExecutionTimeSeconds > 0 {
		maxExecSec = int64(*wl.Spec.MaximumExecutionTimeSeconds)
		bounded = true
	} else if st.rule.legacyMaxSeconds != nil && *st.rule.legacyMaxSeconds > 0 {
		maxExecSec = int64(*st.rule.legacyMaxSeconds)
		bounded = true
	}

	if !bounded {
		// Legacy unbounded workload with no duration.maxSeconds fallback: record only
		// if it consumes at least one resource governed by this scope's inFlightLimit.
		for resName := range st.rule.limits {
			if reqs[resName] > 0 {
				st.unboundedWorklds[wlKey] = struct{}{}
				break
			}
		}
		return
	}

	if isAdmitted {
		var expiresAt time.Time
		if wl.Spec.MaximumExecutionTimeSeconds != nil && *wl.Spec.MaximumExecutionTimeSeconds > 0 {
			exp, ok := workload.ComputeExpiresAt(wl)
			if !ok {
				return
			}
			expiresAt = exp.Time
		} else {
			remBudget := max(int64(0), maxExecSec-accumSec)
			admittedAt := admittedCond.LastTransitionTime.Time.UTC().Truncate(time.Second)
			expiresAt = admittedAt.Add(time.Duration(remBudget) * time.Second)
		}
		if !expiresAt.After(now) {
			// Already expired before eviction: contributes 0, never negative.
			return
		}
		for resName, acc := range st.accumulators {
			if qty := reqs[resName]; qty > 0 {
				acc.UpsertBurning(wlKey, qty, expiresAt)
			}
		}
		return
	}

	// QuotaReserved-only workload (Admitted=False, e.g. pending AdmissionChecks):
	// count conservatively with full remaining budget and zero burn rate until Admitted.
	remBudgetSec := max(int64(0), maxExecSec-accumSec)
	if remBudgetSec <= 0 {
		return
	}
	remDuration := time.Duration(remBudgetSec) * time.Second
	for resName, acc := range st.accumulators {
		if qty := reqs[resName]; qty > 0 {
			acc.UpsertReserved(wlKey, qty, remDuration)
		}
	}
}

// EvaluateCandidate evaluates a candidate workload against all governing
// inFlightLimit scopes along its LocalQueue -> ClusterQueue -> Cohort ancestors
// -> WorkloadPriorityClass chain.
func (e *CycleEvaluator) EvaluateCandidate(
	wi *workload.Info,
	candidateReqs resources.Requests,
	cqName string,
	now time.Time,
) Decision {
	if e == nil || wi == nil || wi.Obj == nil {
		return Decision{}
	}
	wl := wi.Obj

	// Ensure candidate's WPC and LQ scopes are registered (handles targetRef matches
	// even when no in-flight workload existed in that scope yet).
	if wpcName := WorkloadPriorityClassName(wl); wpcName != "" {
		e.registerScopeRule(kueuealpha.PolicyTargetKindWorkloadPriorityClass, "", wpcName, e.snap.WorkloadPriorityClassLabels[wpcName])
	}
	if wl.Spec.QueueName != "" {
		var lqLabels map[string]string
		if cqSnap := e.snap.ClusterQueues[cqName]; cqSnap != nil {
			lqLabels = cqSnap.LocalQueueLabels[workload.QueueKey(wl)]
		}
		e.registerScopeRule(kueuealpha.PolicyTargetKindLocalQueue, wl.Namespace, wl.Spec.QueueName, lqLabels)
	}

	cohorts := CohortAncestorsFromSnapshot(e.snap, cqName)
	scopes := WorkloadScopes(wl, cqName, cohorts)

	var (
		decision           Decision
		blockingScopeSeen  = make(map[ScopeKey]struct{})
		allEnforceSched    = true
		maxClearDelta      time.Duration
		enforceMessages    []string
	)

	for _, sk := range scopes {
		st, ok := e.scopes[sk]
		if !ok {
			continue
		}
		rule := st.rule

		// 1. Handle overlapping policy conflicts on this scope.
		if rule.conflict != nil {
			msg := rule.conflict.Message()
			if rule.mode == kueuealpha.EnforcementModeAudit {
				decision.AuditHolds = append(decision.AuditHolds, AuditHold{
					PolicyName: rule.policyName,
					Scope:      sk,
					Message:    msg,
				})
				continue
			}
			hold := EnforceHold{
				PolicyName:    rule.policyName,
				Scope:         sk,
				Message:       msg,
				Unsatisfiable: true,
			}
			decision.EnforceHolds = append(decision.EnforceHolds, hold)
			decision.Blocked = true
			decision.Unsatisfiable = true
			allEnforceSched = false
			enforceMessages = append(enforceMessages, msg)
			if _, seen := blockingScopeSeen[sk]; !seen {
				blockingScopeSeen[sk] = struct{}{}
				decision.BlockingScopes = append(decision.BlockingScopes, sk)
			}
			continue
		}

		// 2. Check legacy unbounded in-flight workloads blocking this scope.
		if len(st.unboundedWorklds) > 0 {
			legacyNames := make([]string, 0, len(st.unboundedWorklds))
			for k := range st.unboundedWorklds {
				legacyNames = append(legacyNames, k)
			}
			slices.Sort(legacyNames)
			msg := fmt.Sprintf(
				"In-flight limit on %s %s (policy %s) blocked by legacy unbounded workload(s) %s until they finish",
				sk.Kind, sk.Name, rule.policyName, strings.Join(legacyNames, ", "),
			)
			if rule.mode == kueuealpha.EnforcementModeAudit {
				decision.AuditHolds = append(decision.AuditHolds, AuditHold{
					PolicyName: rule.policyName,
					Scope:      sk,
					Message:    msg,
				})
				continue
			}
			decision.EnforceHolds = append(decision.EnforceHolds, EnforceHold{
				PolicyName:    rule.policyName,
				Scope:         sk,
				Message:       msg,
				Unsatisfiable: true,
			})
			decision.Blocked = true
			decision.Unsatisfiable = true
			allEnforceSched = false
			enforceMessages = append(enforceMessages, msg)
			if _, seen := blockingScopeSeen[sk]; !seen {
				blockingScopeSeen[sk] = struct{}{}
				decision.BlockingScopes = append(decision.BlockingScopes, sk)
			}
			continue
		}

		// 3. Evaluate each governed resource in deterministic sorted order.
		for _, resName := range rule.sortedResources {
			reqUnits := candidateReqs[resName]
			if reqUnits <= 0 {
				continue
			}

			// Candidate with nil maximumExecutionTimeSeconds cannot satisfy Enforce inFlightLimit.
			if wl.Spec.MaximumExecutionTimeSeconds == nil || *wl.Spec.MaximumExecutionTimeSeconds <= 0 {
				msg := fmt.Sprintf(
					"Workload has unbounded maximumExecutionTimeSeconds and cannot satisfy %s in-flight limit on %s %s (policy %s)",
					resName, sk.Kind, sk.Name, rule.policyName,
				)
				if rule.mode == kueuealpha.EnforcementModeAudit {
					decision.AuditHolds = append(decision.AuditHolds, AuditHold{
						PolicyName: rule.policyName,
						Scope:      sk,
						Resource:   resName,
						Message:    msg,
					})
					continue
				}
				decision.EnforceHolds = append(decision.EnforceHolds, EnforceHold{
					PolicyName:    rule.policyName,
					Scope:         sk,
					Resource:      resName,
					Message:       msg,
					Unsatisfiable: true,
				})
				decision.Blocked = true
				decision.Unsatisfiable = true
				allEnforceSched = false
				enforceMessages = append(enforceMessages, msg)
				if _, seen := blockingScopeSeen[sk]; !seen {
					blockingScopeSeen[sk] = struct{}{}
					decision.BlockingScopes = append(decision.BlockingScopes, sk)
				}
				continue
			}

			remExec := CandidateRemainingExecTime(wl)
			cost := CostToScaledNanos(reqUnits, remExec)
			limitSeconds := rule.limits[resName]
			limitScaled := LimitToScaledNanos(resName, limitSeconds)
			acc := st.accumulators[resName]
			committed := acc.CommittedScaledNanos(now)

			projected := new(big.Int).Add(committed, cost)
			if projected.Cmp(limitScaled) <= 0 {
				continue
			}

			excess := new(big.Int).Sub(projected, limitScaled)
			unsatisfiable := cost.Cmp(limitScaled) > 0

			var (
				msg         string
				clearDelta  time.Duration
				schedulable bool
			)
			if unsatisfiable {
				msg = fmt.Sprintf(
					"Candidate %s %s alone exceeds %s in-flight limit on %s %s (policy %s)",
					resName,
					formatResourceSeconds(resName, cost),
					formatResourceSeconds(resName, limitScaled),
					sk.Kind, sk.Name, rule.policyName,
				)
			} else {
				clearDelta, schedulable = acc.PiecewiseClearanceDelta(excess, now)
				msg = fmt.Sprintf(
					"In-flight %s %s + %s exceeds %s limit on %s %s (policy %s); retrying when %s clears",
					resName,
					formatResourceSeconds(resName, committed),
					formatResourceSeconds(resName, cost),
					formatResourceSeconds(resName, limitScaled),
					sk.Kind, sk.Name, rule.policyName,
					formatResourceSeconds(resName, excess),
				)
			}

			if rule.mode == kueuealpha.EnforcementModeAudit {
				decision.AuditHolds = append(decision.AuditHolds, AuditHold{
					PolicyName: rule.policyName,
					Scope:      sk,
					Resource:   resName,
					Message:    msg,
				})
				continue
			}

			decision.EnforceHolds = append(decision.EnforceHolds, EnforceHold{
				PolicyName:    rule.policyName,
				Scope:         sk,
				Resource:      resName,
				Message:       msg,
				ClearDelta:    clearDelta,
				Schedulable:   schedulable,
				Unsatisfiable: unsatisfiable,
			})
			decision.Blocked = true
			if unsatisfiable {
				decision.Unsatisfiable = true
			}
			if !schedulable {
				allEnforceSched = false
			} else if clearDelta > maxClearDelta {
				maxClearDelta = clearDelta
			}
			enforceMessages = append(enforceMessages, msg)
			if _, seen := blockingScopeSeen[sk]; !seen {
				blockingScopeSeen[sk] = struct{}{}
				decision.BlockingScopes = append(decision.BlockingScopes, sk)
			}
		}
	}

	if decision.Blocked {
		decision.Message = strings.Join(enforceMessages, "; ")
		if allEnforceSched && maxClearDelta > 0 {
			decision.Schedulable = true
			decision.ClearDelta = maxClearDelta
		}
	}
	return decision
}

// PublishMetrics reports live kueue_walltime_inflight_committed_resource_seconds
// gauges for every governed (scope, resource) pair and removes any stale series
// from previous cycles.
func (e *CycleEvaluator) PublishMetrics(now time.Time, tracker *MetricsTracker) {
	if tracker == nil {
		return
	}
	if e == nil {
		tracker.Clear()
		return
	}

	current := make(map[metricKey]float64)
	for sk, st := range e.scopes {
		if st.rule.conflict != nil {
			continue
		}
		for _, resName := range st.rule.sortedResources {
			acc := st.accumulators[resName]
			val := acc.CommittedSeconds(resName, now)
			k := metricKey{
				kind:     string(sk.Kind),
				name:     sk.Name,
				resource: string(resName),
			}
			current[k] = val
		}
	}

	tracker.mu.Lock()
	defer tracker.mu.Unlock()
	for prev := range tracker.published {
		if _, exists := current[prev]; !exists {
			metrics.ClearWalltimeInFlightCommittedResource(prev.kind, prev.name, prev.resource)
			delete(tracker.published, prev)
		}
	}
	for k, val := range current {
		metrics.ReportWalltimeInFlightCommittedResourceSeconds(k.kind, k.name, k.resource, val)
		tracker.published[k] = struct{}{}
	}
}

// CandidateRemainingExecTime returns max(0, maximumExecutionTimeSeconds - accumulatedPastExecutionTimeSeconds)
// for a candidate workload being evaluated for (re-)admission.
func CandidateRemainingExecTime(wl *kueue.Workload) time.Duration {
	if wl == nil || wl.Spec.MaximumExecutionTimeSeconds == nil || *wl.Spec.MaximumExecutionTimeSeconds <= 0 {
		return 0
	}
	maxSec := int64(*wl.Spec.MaximumExecutionTimeSeconds)
	accumSec := max(int64(0), int64(ptr.Deref(wl.Status.AccumulatedPastExexcutionTimeSeconds, 0)))
	remSec := max(int64(0), maxSec-accumSec)
	return time.Duration(remSec) * time.Second
}

// SumPodSetRequests sums resource requests across all PodSetResources.
func SumPodSetRequests(psrs []workload.PodSetResources) resources.Requests {
	total := make(resources.Requests)
	for _, psr := range psrs {
		total.Add(psr.Requests)
	}
	return total
}

// SumFlavorResourceQuantities collapses flavor-keyed usage into resource totals.
func SumFlavorResourceQuantities(frq resources.FlavorResourceQuantities) resources.Requests {
	total := make(resources.Requests)
	for fr, qty := range frq {
		total[fr.Resource] += qty
	}
	return total
}

// CohortAncestorsFromSnapshot returns the ordered cohort ancestry (child -> root)
// for cqName, guarding against cycles.
func CohortAncestorsFromSnapshot(snap *cache.Snapshot, cqName string) []string {
	if snap == nil {
		return nil
	}
	cq := snap.ClusterQueues[cqName]
	if cq == nil || !cq.HasParent() {
		return nil
	}
	var ancestors []string
	visited := make(map[string]struct{})
	for cur := cq.Parent(); cur != nil; cur = cur.Parent() {
		if _, seen := visited[cur.Name]; seen {
			break
		}
		visited[cur.Name] = struct{}{}
		ancestors = append(ancestors, cur.Name)
		if !cur.HasParent() {
			break
		}
	}
	return ancestors
}

// WorkloadScopes returns the ordered ScopeKeys governing a workload:
// LocalQueue -> ClusterQueue -> Cohort ancestors (child -> root) -> WorkloadPriorityClass.
func WorkloadScopes(wl *kueue.Workload, cqName string, cohorts []string) []ScopeKey {
	scopes := make([]ScopeKey, 0, 3+len(cohorts))
	if wl != nil && wl.Spec.QueueName != "" {
		scopes = append(scopes, ScopeKey{
			Kind: kueuealpha.PolicyTargetKindLocalQueue,
			Name: workload.QueueKey(wl),
		})
	}
	if cqName != "" {
		scopes = append(scopes, ScopeKey{
			Kind: kueuealpha.PolicyTargetKindClusterQueue,
			Name: cqName,
		})
	}
	for _, c := range cohorts {
		if c != "" {
			scopes = append(scopes, ScopeKey{
				Kind: kueuealpha.PolicyTargetKindCohort,
				Name: c,
			})
		}
	}
	if wpc := WorkloadPriorityClassName(wl); wpc != "" {
		scopes = append(scopes, ScopeKey{
			Kind: kueuealpha.PolicyTargetKindWorkloadPriorityClass,
			Name: wpc,
		})
	}
	return scopes
}

// WorkloadPriorityClassName extracts the WorkloadPriorityClass name from wl,
// returning empty string when the workload uses a Pod PriorityClass or none.
func WorkloadPriorityClassName(wl *kueue.Workload) string {
	if wl == nil {
		return ""
	}
	if wl.Spec.PriorityClassName != "" {
		if wl.Spec.PriorityClassSource == kueueconstants.PodPriorityClassSource {
			return ""
		}
		return wl.Spec.PriorityClassName
	}
	return wl.GetLabels()[controllerconsts.WorkloadPriorityClassLabel]
}

func canonicalTargetName(namespace, name string) string {
	if namespace != "" {
		return namespace + "/" + name
	}
	return name
}

func splitQueueKey(lqKey string) (string, string) {
	if ns, name, ok := strings.Cut(lqKey, "/"); ok {
		return ns, name
	}
	return "", lqKey
}

func formatResourceSeconds(resource corev1.ResourceName, scaledNanos *big.Int) string {
	secs := ScaledNanosToSeconds(resource, scaledNanos)
	if secs >= 3600 {
		hours := secs / 3600
		if math.Abs(hours-math.Round(hours)) < 1e-6 {
			return fmt.Sprintf("%.0fh", math.Round(hours))
		}
		return fmt.Sprintf("%.2fh", hours)
	}
	if math.Abs(secs-math.Round(secs)) < 1e-6 {
		return fmt.Sprintf("%.0fs", math.Round(secs))
	}
	return fmt.Sprintf("%.2fs", secs)
}
