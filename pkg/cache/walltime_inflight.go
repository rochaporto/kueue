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
	"errors"
	"fmt"
	"maps"
	"strings"
	"time"

	corev1 "k8s.io/api/core/v1"
	apimeta "k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	kueuealpha "sigs.k8s.io/kueue/apis/kueue/v1alpha1"
	kueue "sigs.k8s.io/kueue/apis/kueue/v1beta1"
	"sigs.k8s.io/kueue/pkg/constants"
	controllerconstants "sigs.k8s.io/kueue/pkg/controller/constants"
	"sigs.k8s.io/kueue/pkg/features"
	"sigs.k8s.io/kueue/pkg/hierarchy/walltime"
	"sigs.k8s.io/kueue/pkg/metrics"
	"sigs.k8s.io/kueue/pkg/workload"
)

var _ walltime.InFlightEvaluator = (*Cache)(nil)

type inFlightMetricKey struct {
	scope    walltime.InFlightScopeKey
	resource corev1.ResourceName
}

type pendingAdmissionEntry struct {
	wl     *kueue.Workload
	scopes []walltime.InFlightScopeKey
}

// inFlightCacheState holds the live in-flight resource-time accounting state,
// cached WalltimePolicies, target object labels, and published Prometheus
// gauge series. All fields are guarded by Cache.RWMutex.
type inFlightCacheState struct {
	accounting       *walltime.InFlightAccounting
	pendingAdmission map[string]pendingAdmissionEntry
	policies         map[string]*kueuealpha.WalltimePolicy
	scopeLabels      map[walltime.InFlightScopeKey]map[string]string
	publishedSeries  map[inFlightMetricKey]struct{}
}

func newInFlightCacheState() *inFlightCacheState {
	return &inFlightCacheState{
		accounting:       walltime.NewInFlightAccounting(),
		pendingAdmission: make(map[string]pendingAdmissionEntry),
		policies:         make(map[string]*kueuealpha.WalltimePolicy),
		scopeLabels:      make(map[walltime.InFlightScopeKey]map[string]string),
		publishedSeries:  make(map[inFlightMetricKey]struct{}),
	}
}

type noopInFlightCycleView struct{}

func (noopInFlightCycleView) Evaluate(*kueue.Workload, kueue.ClusterQueueReference, time.Time) walltime.EvaluationResult {
	return walltime.EvaluationResult{Allowed: true}
}

func (noopInFlightCycleView) RecordAdmitted(*kueue.Workload, kueue.ClusterQueueReference, time.Time) {
}

// inFlightPolicySnapshot is an immutable point-in-time snapshot of policies,
// object labels, and cohort parent edges used by an InFlightCycleView so
// scheduling cycles evaluate without holding Cache's lock.
type inFlightPolicySnapshot struct {
	policies      []kueuealpha.WalltimePolicy
	scopeLabels   map[walltime.InFlightScopeKey]map[string]string
	cqParents     map[string]string
	cohortParents map[string]string
}

func (s *inFlightPolicySnapshot) scopedPoliciesFor(wl *kueue.Workload, cqName kueue.ClusterQueueReference) []walltime.ScopedInFlightPolicy {
	if s == nil || wl == nil || len(s.policies) == 0 {
		return nil
	}
	targets := s.targetsFor(wl, cqName)
	if len(targets) == 0 {
		return nil
	}
	resolved, _, err := walltime.ResolveScopedInFlightPolicies(s.policies, targets)
	if err != nil {
		return nil
	}
	return resolved
}

func (s *inFlightPolicySnapshot) targetsFor(wl *kueue.Workload, cqName kueue.ClusterQueueReference) []walltime.PolicyTarget {
	targets := make([]walltime.PolicyTarget, 0, 4)

	if wl.Namespace != "" && wl.Spec.QueueName != "" {
		scope := walltime.NewInFlightScopeKey(kueuealpha.PolicyTargetKindLocalQueue, wl.Namespace, wl.Spec.QueueName)
		targets = append(targets, walltime.PolicyTarget{
			Scope:  scope,
			Labels: s.scopeLabels[scope],
		})
	}

	if cqName != "" {
		cqKey := string(cqName)
		scope := walltime.NewInFlightScopeKey(kueuealpha.PolicyTargetKindClusterQueue, "", cqKey)
		targets = append(targets, walltime.PolicyTarget{
			Scope:  scope,
			Labels: s.scopeLabels[scope],
		})

		visited := make(map[string]struct{})
		for cohortName := s.cqParents[cqKey]; cohortName != ""; cohortName = s.cohortParents[cohortName] {
			if _, seen := visited[cohortName]; seen {
				break
			}
			visited[cohortName] = struct{}{}
			cohortScope := walltime.NewInFlightScopeKey(kueuealpha.PolicyTargetKindCohort, "", cohortName)
			targets = append(targets, walltime.PolicyTarget{
				Scope:  cohortScope,
				Labels: s.scopeLabels[cohortScope],
			})
		}
	}

	if wpcName := workloadPriorityClassName(wl); wpcName != "" {
		scope := walltime.NewInFlightScopeKey(kueuealpha.PolicyTargetKindWorkloadPriorityClass, "", wpcName)
		targets = append(targets, walltime.PolicyTarget{
			Scope:  scope,
			Labels: s.scopeLabels[scope],
		})
	}

	return targets
}

// AddOrUpdateWalltimePolicy stores or updates a WalltimePolicy in Cache for
// in-flight resource-time quota evaluation and immediately prunes any stale
// Prometheus gauge series that are no longer governed.
func (c *Cache) AddOrUpdateWalltimePolicy(policy *kueuealpha.WalltimePolicy) error {
	if !features.InFlightResourceTimeQuotasEnabled() {
		return nil
	}
	if err := validateWalltimePolicyTarget(policy); err != nil {
		return err
	}
	cp := policy.DeepCopy()

	c.Lock()
	defer c.Unlock()

	state := c.ensureInFlightLocked()
	state.policies[cp.Name] = cp
	c.pruneStaleInFlightMetricsLocked()
	return nil
}

// DeleteWalltimePolicy removes a WalltimePolicy from Cache and immediately
// cleans up any Prometheus gauge series that are no longer governed.
func (c *Cache) DeleteWalltimePolicy(policy *kueuealpha.WalltimePolicy) {
	if !features.InFlightResourceTimeQuotasEnabled() || policy == nil || policy.Name == "" {
		return
	}

	c.Lock()
	defer c.Unlock()

	if c.inFlight == nil {
		return
	}
	delete(c.inFlight.policies, policy.Name)
	c.pruneStaleInFlightMetricsLocked()
}

// AddOrUpdateWorkloadPriorityClass records WorkloadPriorityClass metadata and
// labels in Cache so targetSelector WalltimePolicies targeting
// WorkloadPriorityClass scopes resolve accurately.
func (c *Cache) AddOrUpdateWorkloadPriorityClass(wpc *kueue.WorkloadPriorityClass) {
	if !features.InFlightResourceTimeQuotasEnabled() || wpc == nil || wpc.Name == "" {
		return
	}

	c.Lock()
	defer c.Unlock()

	scope := walltime.NewInFlightScopeKey(kueuealpha.PolicyTargetKindWorkloadPriorityClass, "", wpc.Name)
	c.setScopeLabelsLocked(scope, wpc.Labels)
	c.pruneStaleInFlightMetricsLocked()
}

// DeleteWorkloadPriorityClass removes WorkloadPriorityClass metadata from Cache
// and cleans up any stale Prometheus gauge series for that scope.
func (c *Cache) DeleteWorkloadPriorityClass(wpc *kueue.WorkloadPriorityClass) {
	if !features.InFlightResourceTimeQuotasEnabled() || wpc == nil || wpc.Name == "" {
		return
	}

	c.Lock()
	defer c.Unlock()

	if c.inFlight == nil {
		return
	}
	scope := walltime.NewInFlightScopeKey(kueuealpha.PolicyTargetKindWorkloadPriorityClass, "", wpc.Name)
	c.deleteScopeLabelsLocked(scope)
	c.pruneStaleInFlightMetricsLocked()
}

// NewCycleView implements walltime.InFlightEvaluator.
//
// It purges expired entries (expiresAt <= now) from live in-flight accounting,
// synchronizes kueue_walltime_inflight_committed_resource_seconds gauges for
// all governed scopes, and returns an isolated cycle view safe for concurrent
// scheduler evaluation and speculative RecordAdmitted calls without holding
// Cache's lock.
func (c *Cache) NewCycleView(now time.Time) walltime.InFlightCycleView {
	if !features.InFlightResourceTimeQuotasEnabled() {
		return noopInFlightCycleView{}
	}

	c.Lock()
	defer c.Unlock()

	if c.inFlight == nil {
		return noopInFlightCycleView{}
	}

	c.anchorPendingAdmissionLocked(now)
	c.syncInFlightMetricsLocked(now)

	snap := c.snapshotInFlightPoliciesLocked()
	if snap == nil {
		return noopInFlightCycleView{}
	}

	return walltime.NewInFlightEvaluator(c.inFlight.accounting, snap.scopedPoliciesFor).NewCycleView(now)
}

// InFlightCommitted purges expired entries in scope at now and returns the
// live committed resource-seconds for res. Returns 0 when the feature gate is
// disabled or the scope has no active committed resource-time.
func (c *Cache) InFlightCommitted(scope walltime.InFlightScopeKey, res corev1.ResourceName, now time.Time) float64 {
	if !features.InFlightResourceTimeQuotasEnabled() {
		return 0
	}

	c.Lock()
	defer c.Unlock()

	if c.inFlight == nil {
		return 0
	}
	c.anchorPendingAdmissionLocked(now)
	return c.inFlight.accounting.Committed(scope, res, now)
}

func (c *Cache) ensureInFlightLocked() *inFlightCacheState {
	if c.inFlight == nil {
		c.inFlight = newInFlightCacheState()
	}
	return c.inFlight
}

func (c *Cache) setScopeLabelsLocked(scope walltime.InFlightScopeKey, lbls map[string]string) {
	if !features.InFlightResourceTimeQuotasEnabled() || !scope.Valid() {
		return
	}
	state := c.ensureInFlightLocked()
	var cloned map[string]string
	if len(lbls) > 0 {
		cloned = maps.Clone(lbls)
	}
	state.scopeLabels[scope] = cloned
}

func (c *Cache) deleteScopeLabelsLocked(scope walltime.InFlightScopeKey) {
	if !features.InFlightResourceTimeQuotasEnabled() || c.inFlight == nil {
		return
	}
	delete(c.inFlight.scopeLabels, scope)
}

func (c *Cache) syncWorkloadInFlightLocked(w *kueue.Workload, cq *clusterQueue) {
	if !features.InFlightResourceTimeQuotasEnabled() {
		return
	}
	if !isTrackableInFlightWorkload(w) {
		c.removeWorkloadFromInFlightLocked(w)
		return
	}
	scopes := c.scopesForWorkloadLocked(w, cq)
	if len(scopes) == 0 {
		c.removeWorkloadFromInFlightLocked(w)
		return
	}
	state := c.ensureInFlightLocked()
	key := walltime.WorkloadKey(w)
	if hasAdmittedTransitionTime(w) {
		delete(state.pendingAdmission, key)
		state.accounting.AddWorkload(w, scopes)
		return
	}
	// Workload holds QuotaReserved=True without an active Admitted=True
	// transition (e.g. awaiting an AdmissionCheck such as ProvisioningRequest).
	// Hold its full remaining execution-time commitment until it transitions to
	// Admitted=True or is forgotten/evicted/deleted. Remove any prior anchored
	// accounting entry so scope reparenting cannot leave stale scopes behind.
	state.accounting.RemoveWorkloadByKey(key)
	state.pendingAdmission[key] = pendingAdmissionEntry{
		wl:     w.DeepCopy(),
		scopes: scopes,
	}
}

func (c *Cache) anchorPendingAdmissionLocked(now time.Time) {
	if c.inFlight == nil || len(c.inFlight.pendingAdmission) == 0 {
		return
	}
	for _, entry := range c.inFlight.pendingAdmission {
		c.inFlight.accounting.AddWorkloadAt(entry.wl, entry.scopes, now)
	}
}

func (c *Cache) removeWorkloadObjFromInFlightLocked(w *kueue.Workload) {
	if c.inFlight == nil || w == nil {
		return
	}
	if key := walltime.WorkloadKey(w); key != "" {
		delete(c.inFlight.pendingAdmission, key)
	}
	c.inFlight.accounting.RemoveWorkload(w)
}

func (c *Cache) removeWorkloadFromInFlightLocked(w *kueue.Workload) {
	if !features.InFlightResourceTimeQuotasEnabled() || c.inFlight == nil || w == nil {
		return
	}
	c.removeWorkloadObjFromInFlightLocked(w)
}

// removeWorkloadFromInFlightFromCQLocked removes both the incoming workload
// reference and any cached workload.Info object stored in cq.Workloads so
// removal succeeds even if a deletion event omits metadata.uid.
func (c *Cache) removeWorkloadFromInFlightFromCQLocked(cq *clusterQueue, w *kueue.Workload) {
	if !features.InFlightResourceTimeQuotasEnabled() || c.inFlight == nil || w == nil {
		return
	}
	if cq != nil {
		if wi, exists := cq.Workloads[workload.Key(w)]; exists && wi != nil && wi.Obj != nil {
			c.removeWorkloadObjFromInFlightLocked(wi.Obj)
		}
	}
	c.removeWorkloadObjFromInFlightLocked(w)
}

func (c *Cache) removeClusterQueueWorkloadsInFlightLocked(cq *clusterQueue) {
	if !features.InFlightResourceTimeQuotasEnabled() || c.inFlight == nil || cq == nil {
		return
	}
	for _, wi := range cq.Workloads {
		if wi != nil && wi.Obj != nil {
			c.removeWorkloadObjFromInFlightLocked(wi.Obj)
		}
	}
}

func (c *Cache) resyncClusterQueueWorkloadsInFlightLocked(cq *clusterQueue) {
	if !features.InFlightResourceTimeQuotasEnabled() || cq == nil {
		return
	}
	for _, wi := range cq.Workloads {
		if wi != nil && wi.Obj != nil {
			c.syncWorkloadInFlightLocked(wi.Obj, cq)
		}
	}
}

func (c *Cache) resyncAllWorkloadsInFlightLocked() {
	if !features.InFlightResourceTimeQuotasEnabled() {
		return
	}
	for _, cq := range c.hm.ClusterQueues {
		c.resyncClusterQueueWorkloadsInFlightLocked(cq)
	}
}

func (c *Cache) scopesForWorkloadLocked(w *kueue.Workload, cq *clusterQueue) []walltime.InFlightScopeKey {
	if w == nil {
		return nil
	}
	scopes := make([]walltime.InFlightScopeKey, 0, 4)

	if w.Namespace != "" && w.Spec.QueueName != "" {
		scopes = append(scopes, walltime.NewInFlightScopeKey(kueuealpha.PolicyTargetKindLocalQueue, w.Namespace, w.Spec.QueueName))
	}
	if cq != nil && cq.Name != "" {
		scopes = append(scopes, walltime.NewInFlightScopeKey(kueuealpha.PolicyTargetKindClusterQueue, "", cq.Name))
		visited := make(map[string]struct{})
		for curr := cq.Parent(); curr != nil; curr = curr.Parent() {
			if _, seen := visited[curr.Name]; seen {
				break
			}
			visited[curr.Name] = struct{}{}
			scopes = append(scopes, walltime.NewInFlightScopeKey(kueuealpha.PolicyTargetKindCohort, "", curr.Name))
			if !curr.HasParent() {
				break
			}
		}
	}
	if wpcName := workloadPriorityClassName(w); wpcName != "" {
		scopes = append(scopes, walltime.NewInFlightScopeKey(kueuealpha.PolicyTargetKindWorkloadPriorityClass, "", wpcName))
	}
	return scopes
}

func (c *Cache) snapshotInFlightPoliciesLocked() *inFlightPolicySnapshot {
	if c.inFlight == nil || len(c.inFlight.policies) == 0 {
		return nil
	}
	policies := make([]kueuealpha.WalltimePolicy, 0, len(c.inFlight.policies))
	for _, pol := range c.inFlight.policies {
		policies = append(policies, *pol)
	}
	scopeLabels := make(map[walltime.InFlightScopeKey]map[string]string, len(c.inFlight.scopeLabels))
	for k, v := range c.inFlight.scopeLabels {
		scopeLabels[k] = v
	}
	cqParents := make(map[string]string, len(c.hm.ClusterQueues))
	for name, cq := range c.hm.ClusterQueues {
		if cq.HasParent() {
			cqParents[name] = cq.Parent().Name
		}
	}
	cohortParents := make(map[string]string, len(c.hm.Cohorts))
	for name, cohort := range c.hm.Cohorts {
		if cohort.HasParent() {
			cohortParents[name] = cohort.Parent().Name
		}
	}
	return &inFlightPolicySnapshot{
		policies:      policies,
		scopeLabels:   scopeLabels,
		cqParents:     cqParents,
		cohortParents: cohortParents,
	}
}

func (c *Cache) syncInFlightMetricsLocked(now time.Time) {
	if c.inFlight == nil {
		return
	}
	committed := c.inFlight.accounting.SnapshotCommitted(now)
	desired := c.governedInFlightSeriesLocked(committed)

	for key := range desired {
		var val float64
		if resMap, ok := committed[key.scope]; ok {
			val = resMap[key.resource]
		}
		metrics.ReportWalltimeInFlightCommitted(string(key.scope.Kind), key.scope.ScopeName(), string(key.resource), val)
	}

	for key := range c.inFlight.publishedSeries {
		if _, keep := desired[key]; !keep {
			metrics.DeleteWalltimeInFlightCommitted(string(key.scope.Kind), key.scope.ScopeName(), string(key.resource))
		}
	}
	c.inFlight.publishedSeries = desired
}

func (c *Cache) pruneStaleInFlightMetricsLocked() {
	if !features.InFlightResourceTimeQuotasEnabled() || c.inFlight == nil || len(c.inFlight.publishedSeries) == 0 {
		return
	}
	desired := c.governedInFlightSeriesLocked(nil)
	for key := range c.inFlight.publishedSeries {
		if _, keep := desired[key]; !keep {
			metrics.DeleteWalltimeInFlightCommitted(string(key.scope.Kind), key.scope.ScopeName(), string(key.resource))
			delete(c.inFlight.publishedSeries, key)
		}
	}
}

func (c *Cache) clearScopeMetricsLocked(scope walltime.InFlightScopeKey) {
	if !features.InFlightResourceTimeQuotasEnabled() || c.inFlight == nil || !scope.Valid() {
		return
	}
	metrics.ClearWalltimeInFlightScope(string(scope.Kind), scope.ScopeName())
	for key := range c.inFlight.publishedSeries {
		if key.scope == scope {
			delete(c.inFlight.publishedSeries, key)
		}
	}
}

func (c *Cache) governedInFlightSeriesLocked(
	committed map[walltime.InFlightScopeKey]map[corev1.ResourceName]float64,
) map[inFlightMetricKey]struct{} {
	desired := make(map[inFlightMetricKey]struct{})
	if c.inFlight == nil || len(c.inFlight.policies) == 0 {
		return desired
	}

	candidates := make(map[walltime.InFlightScopeKey]struct{})
	for name, cq := range c.hm.ClusterQueues {
		candidates[walltime.NewInFlightScopeKey(kueuealpha.PolicyTargetKindClusterQueue, "", name)] = struct{}{}
		for lqKey := range cq.localQueues {
			if ns, lqName, ok := strings.Cut(lqKey, "/"); ok && ns != "" && lqName != "" {
				candidates[walltime.NewInFlightScopeKey(kueuealpha.PolicyTargetKindLocalQueue, ns, lqName)] = struct{}{}
			}
		}
		for _, wi := range cq.Workloads {
			if wi == nil || wi.Obj == nil || !isTrackableInFlightWorkload(wi.Obj) {
				continue
			}
			for _, scope := range c.scopesForWorkloadLocked(wi.Obj, cq) {
				candidates[scope] = struct{}{}
			}
		}
	}
	for name := range c.hm.Cohorts {
		candidates[walltime.NewInFlightScopeKey(kueuealpha.PolicyTargetKindCohort, "", name)] = struct{}{}
	}
	for scope := range c.inFlight.scopeLabels {
		candidates[scope] = struct{}{}
	}
	for scope := range committed {
		candidates[scope] = struct{}{}
	}

	if len(candidates) == 0 {
		return desired
	}

	targets := make([]walltime.PolicyTarget, 0, len(candidates))
	for scope := range candidates {
		if !scope.Valid() {
			continue
		}
		targets = append(targets, walltime.PolicyTarget{
			Scope:  scope,
			Labels: c.inFlight.scopeLabels[scope],
		})
	}

	policies := make([]kueuealpha.WalltimePolicy, 0, len(c.inFlight.policies))
	for _, pol := range c.inFlight.policies {
		policies = append(policies, *pol)
	}

	resolved, _, err := walltime.ResolveScopedInFlightPolicies(policies, targets)
	if err != nil {
		return desired
	}
	for _, pol := range resolved {
		for _, lim := range pol.Limits {
			desired[inFlightMetricKey{scope: pol.Scope, resource: lim.Name}] = struct{}{}
		}
	}
	return desired
}

func isTrackableInFlightWorkload(w *kueue.Workload) bool {
	if w == nil {
		return false
	}
	if !workload.HasQuotaReservation(w) {
		return false
	}
	if workload.IsFinished(w) || workload.IsEvicted(w) {
		return false
	}
	return true
}

func hasAdmittedTransitionTime(w *kueue.Workload) bool {
	if w == nil {
		return false
	}
	cond := apimeta.FindStatusCondition(w.Status.Conditions, kueue.WorkloadAdmitted)
	return cond != nil && cond.Status == metav1.ConditionTrue && !cond.LastTransitionTime.IsZero()
}

func workloadPriorityClassName(wl *kueue.Workload) string {
	if wl == nil {
		return ""
	}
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

func validateWalltimePolicyTarget(policy *kueuealpha.WalltimePolicy) error {
	if policy == nil {
		return errors.New("walltime policy must not be nil")
	}
	if policy.Name == "" {
		return errors.New("walltime policy name must not be empty")
	}
	if policy.Spec.TargetRef != nil && policy.Spec.TargetSelector != nil {
		return fmt.Errorf("walltime policy %q has both targetRef and targetSelector set", policy.Name)
	}
	if policy.Spec.TargetSelector != nil {
		if _, err := metav1.LabelSelectorAsSelector(&policy.Spec.TargetSelector.LabelSelector); err != nil {
			return fmt.Errorf("walltime policy %q has invalid targetSelector: %w", policy.Name, err)
		}
	}
	return nil
}
