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
	"container/heap"
	"fmt"
	"math"
	"math/big"
	"strings"
	"time"

	corev1 "k8s.io/api/core/v1"
	apimeta "k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/utils/ptr"

	kueuealpha "sigs.k8s.io/kueue/apis/kueue/v1alpha1"
	kueuebeta "sigs.k8s.io/kueue/apis/kueue/v1beta1"
	"sigs.k8s.io/kueue/pkg/constants"
	"sigs.k8s.io/kueue/pkg/util/limitrange"
	utilresource "sigs.k8s.io/kueue/pkg/util/resource"
)

const (
	// quantityNanoScale scales resource quantities by 10^9 so all standard
	// Kubernetes SI/binary quantities (from nano up to exabytes) are represented
	// as exact arbitrary-precision integers without float rounding or int64 overflow.
	quantityNanoScale = 9
)

var (
	bigOne             = big.NewInt(1)
	bigTen             = big.NewInt(10)
	bigNano            = big.NewInt(1_000_000_000) // 10^9 (ns/s and nano-units/unit)
	bigNanoSquared     *big.Int
	bigHourScaled      *big.Int
	bigMaxDurationSecs = big.NewInt(math.MaxInt64 / int64(time.Second))
	pow10Table         [19]*big.Int
)

func init() {
	pow10Table[0] = big.NewInt(1)
	for i := 1; i < len(pow10Table); i++ {
		pow10Table[i] = new(big.Int).Mul(pow10Table[i-1], bigTen)
	}
	// 10^18: 1 base resource-second in (nano-units * nanoseconds).
	bigNanoSquared = new(big.Int).Mul(bigNano, bigNano)
	// 3600 * 10^18: 1 base resource-hour in (nano-units * nanoseconds).
	bigHourScaled = new(big.Int).Mul(big.NewInt(3600), bigNanoSquared)
}

// WorkloadKey returns the stable identity key used by InFlightAccounting to
// deduplicate and remove tracked workloads. It prefers metadata.uid when set
// and falls back to "<namespace>/<name>".
func WorkloadKey(wl *kueuebeta.Workload) string {
	if wl == nil {
		return ""
	}
	if wl.UID != "" {
		return string(wl.UID)
	}
	return wl.Namespace + "/" + wl.Name
}

// CandidateRemainingExecutionTime computes the remaining execution time for a
// candidate workload prior to admission:
//
//	candidateRemaining = max(0, maximumExecutionTimeSeconds - max(0, accumulatedPastExexcutionTimeSeconds))
//
// It returns (0, false) if wl is nil or wl.Spec.MaximumExecutionTimeSeconds is nil.
func CandidateRemainingExecutionTime(wl *kueuebeta.Workload) (time.Duration, bool) {
	if wl == nil || wl.Spec.MaximumExecutionTimeSeconds == nil {
		return 0, false
	}
	remSec := remainingBudgetSeconds(int64(*wl.Spec.MaximumExecutionTimeSeconds), workloadAccumulatedPastSeconds(wl))
	return time.Duration(remSec) * time.Second, true
}

// AdmittedWorkloadExpiresAt computes the expiry timestamp for an admitted
// bounded workload:
//
//	expiresAt = admittedTransition + max(0, maximumExecutionTimeSeconds - max(0, accumulatedPastExexcutionTimeSeconds))
//
// It returns (zero, false) if wl is nil, wl.Spec.MaximumExecutionTimeSeconds is
// nil, or wl has no Admitted=True condition with a non-zero LastTransitionTime.
func AdmittedWorkloadExpiresAt(wl *kueuebeta.Workload) (time.Time, bool) {
	if wl == nil || wl.Spec.MaximumExecutionTimeSeconds == nil {
		return time.Time{}, false
	}
	admittedAt, ok := admittedTransitionTime(wl)
	if !ok {
		return time.Time{}, false
	}
	remSec := remainingBudgetSeconds(int64(*wl.Spec.MaximumExecutionTimeSeconds), workloadAccumulatedPastSeconds(wl))
	return admittedAt.Add(time.Duration(remSec) * time.Second), true
}

// AdmittedWorkloadRemaining computes the remaining execution time for an
// admitted bounded workload at time now:
//
//	remaining(now) = max(0, expiresAt - now)
//
// It returns (0, false) if AdmittedWorkloadExpiresAt returns false.
func AdmittedWorkloadRemaining(wl *kueuebeta.Workload, now time.Time) (time.Duration, bool) {
	expiresAt, ok := AdmittedWorkloadExpiresAt(wl)
	if !ok {
		return 0, false
	}
	rem := expiresAt.Sub(now)
	if rem < 0 {
		return 0, true
	}
	return rem, true
}

func admittedTransitionTime(wl *kueuebeta.Workload) (time.Time, bool) {
	if wl == nil {
		return time.Time{}, false
	}
	cond := apimeta.FindStatusCondition(wl.Status.Conditions, kueuebeta.WorkloadAdmitted)
	if cond == nil || cond.Status != metav1.ConditionTrue || cond.LastTransitionTime.IsZero() {
		return time.Time{}, false
	}
	return cond.LastTransitionTime.Time.UTC(), true
}

func workloadAccumulatedPastSeconds(wl *kueuebeta.Workload) int64 {
	if wl == nil {
		return 0
	}
	accum := int64(ptr.Deref(wl.Status.AccumulatedPastExexcutionTimeSeconds, 0))
	if accum < 0 {
		return 0
	}
	return accum
}

func remainingBudgetSeconds(maxExecSec, accumulatedPastSec int64) int64 {
	if accumulatedPastSec < 0 {
		accumulatedPastSec = 0
	}
	rem := maxExecSec - accumulatedPastSec
	if rem < 0 {
		return 0
	}
	return rem
}

// InFlightViolation captures a single inFlightLimit breach (under Enforce or
// Audit mode) along with exact burn-down metadata for requeue timer scheduling.
type InFlightViolation struct {
	PolicyName         string
	Scope              InFlightScopeKey
	EnforcementMode    kueuealpha.EnforcementMode
	Resource           corev1.ResourceName
	LimitSeconds       int64
	CommittedSeconds   float64
	CandidateSeconds   float64
	ExcessSeconds      float64
	ActiveTRES         float64
	DeltaT             time.Duration
	CanBurnDown        bool
	LegacyUnbounded    bool
	CandidateUnbounded bool
	Message            string
}

// EvaluationResult is the deterministic outcome of evaluating a candidate
// workload against all governing ScopedInFlightPolicies at a specific time now.
type EvaluationResult struct {
	// Allowed is true iff EnforceViolations is empty. AuditViolations never block.
	Allowed bool

	// Reason is constants.InFlightWalltimeLimitExceeded when !Allowed, or empty otherwise.
	Reason string

	// EnforceViolations lists all blocking violations from Enforce-mode policies.
	EnforceViolations []InFlightViolation

	// AuditViolations lists all non-blocking violations from Audit-mode policies.
	AuditViolations []InFlightViolation

	// Message is an actionable diagnostic summarizing all EnforceViolations.
	Message string
}

// InFlightEvaluator creates isolated per-scheduling-cycle views over the
// in-flight resource-time accounting state.
type InFlightEvaluator interface {
	NewCycleView(now time.Time) InFlightCycleView
}

// InFlightCycleView evaluates candidate workloads and records speculative
// within-cycle admissions without mutating the live cache until admission commits.
type InFlightCycleView interface {
	Evaluate(wl *kueuebeta.Workload, cqName kueuebeta.ClusterQueueReference, now time.Time) EvaluationResult
	RecordAdmitted(wl *kueuebeta.Workload, cqName kueuebeta.ClusterQueueReference, now time.Time)
}

// ScopedPolicyProvider resolves all governing ScopedInFlightPolicy bindings for
// a workload targeting cqName.
type ScopedPolicyProvider func(wl *kueuebeta.Workload, cqName kueuebeta.ClusterQueueReference) []ScopedInFlightPolicy

// heapEntry represents a bounded admitted workload tracked inside a single
// scope's expiration-ordered min-heap.
type heapEntry struct {
	key         string
	expiresAt   time.Time
	expiresAtNs *big.Int
	// resources maps resource name to requested quantity in exact nano-units.
	// Treated as immutable once created so Clone can share the map safely.
	resources map[corev1.ResourceName]*big.Int
	heapIdx   int
}

type expiryMinHeap []*heapEntry

func (h expiryMinHeap) Len() int { return len(h) }

func (h expiryMinHeap) Less(i, j int) bool {
	if h[i].expiresAt.Equal(h[j].expiresAt) {
		return h[i].key < h[j].key
	}
	return h[i].expiresAt.Before(h[j].expiresAt)
}

func (h expiryMinHeap) Swap(i, j int) {
	h[i], h[j] = h[j], h[i]
	h[i].heapIdx = i
	h[j].heapIdx = j
}

func (h *expiryMinHeap) Push(x any) {
	entry := x.(*heapEntry)
	entry.heapIdx = len(*h)
	*h = append(*h, entry)
}

func (h *expiryMinHeap) Pop() any {
	old := *h
	n := len(old)
	entry := old[n-1]
	old[n-1] = nil
	entry.heapIdx = -1
	*h = old[:n-1]
	return entry
}

// unboundedEntry represents a legacy admitted workload with
// spec.maximumExecutionTimeSeconds == nil.
type unboundedEntry struct {
	key                string
	admittedAt         time.Time
	accumulatedPastSec int64
	// resources maps resource name to requested quantity in exact nano-units.
	// Treated as immutable once created so Clone can share the map safely.
	resources map[corev1.ResourceName]*big.Int
}

type scopeState struct {
	heap           expiryMinHeap
	bounded        map[string]*heapEntry
	unbounded      map[string]*unboundedEntry
	sumTRES        map[corev1.ResourceName]*big.Int
	sumTRESxExpiry map[corev1.ResourceName]*big.Int
}

func newScopeState() *scopeState {
	return &scopeState{
		bounded:        make(map[string]*heapEntry),
		unbounded:      make(map[string]*unboundedEntry),
		sumTRES:        make(map[corev1.ResourceName]*big.Int),
		sumTRESxExpiry: make(map[corev1.ResourceName]*big.Int),
	}
}

func (s *scopeState) empty() bool {
	return len(s.bounded) == 0 && len(s.unbounded) == 0
}

func (s *scopeState) addBounded(entry *heapEntry) {
	s.bounded[entry.key] = entry
	heap.Push(&s.heap, entry)
	for res, qty := range entry.resources {
		sumQ, ok := s.sumTRES[res]
		if !ok {
			sumQ = new(big.Int)
			s.sumTRES[res] = sumQ
		}
		sumQ.Add(sumQ, qty)

		term := new(big.Int).Mul(qty, entry.expiresAtNs)
		sumQE, ok := s.sumTRESxExpiry[res]
		if !ok {
			sumQE = new(big.Int)
			s.sumTRESxExpiry[res] = sumQE
		}
		sumQE.Add(sumQE, term)
	}
}

func (s *scopeState) subtractBoundedAccumulators(entry *heapEntry) {
	for res, qty := range entry.resources {
		if sumQ, ok := s.sumTRES[res]; ok {
			sumQ.Sub(sumQ, qty)
			if sumQ.Sign() == 0 {
				delete(s.sumTRES, res)
			}
		}
		if sumQE, ok := s.sumTRESxExpiry[res]; ok {
			term := new(big.Int).Mul(qty, entry.expiresAtNs)
			sumQE.Sub(sumQE, term)
			if sumQE.Sign() == 0 {
				delete(s.sumTRESxExpiry, res)
			}
		}
	}
}

func (s *scopeState) removeBounded(key string) {
	entry, ok := s.bounded[key]
	if !ok {
		return
	}
	delete(s.bounded, key)
	if entry.heapIdx >= 0 && entry.heapIdx < len(s.heap) {
		heap.Remove(&s.heap, entry.heapIdx)
	}
	s.subtractBoundedAccumulators(entry)
}

func (s *scopeState) purgeExpired(now time.Time) int {
	purged := 0
	for len(s.heap) > 0 && !s.heap[0].expiresAt.After(now) {
		entry := heap.Pop(&s.heap).(*heapEntry)
		delete(s.bounded, entry.key)
		s.subtractBoundedAccumulators(entry)
		purged++
	}
	return purged
}

// committedScaledAt returns (committedScaled, activeTRES) for resource res
// assuming purgeExpired(now) has already been called for this scope.
func (s *scopeState) committedScaledAt(res corev1.ResourceName, nowNs *big.Int) (*big.Int, *big.Int) {
	sumQ, ok := s.sumTRES[res]
	if !ok || sumQ.Sign() <= 0 {
		return new(big.Int), new(big.Int)
	}
	sumQE := s.sumTRESxExpiry[res]
	if sumQE == nil {
		return new(big.Int), new(big.Int).Set(sumQ)
	}
	// committed = sum(TRES * expiresAt) - now * sum(TRES)
	nowTerm := new(big.Int).Mul(nowNs, sumQ)
	committed := new(big.Int).Sub(sumQE, nowTerm)
	if committed.Sign() < 0 {
		// Defensive guard against clock skew below zero; after purgeExpired(now),
		// every remaining entry has expiresAt > now so committed is strictly > 0.
		committed.SetInt64(0)
	}
	return committed, new(big.Int).Set(sumQ)
}

func (s *scopeState) clone() *scopeState {
	cp := &scopeState{
		heap:           make(expiryMinHeap, len(s.heap)),
		bounded:        make(map[string]*heapEntry, len(s.bounded)),
		unbounded:      make(map[string]*unboundedEntry, len(s.unbounded)),
		sumTRES:        make(map[corev1.ResourceName]*big.Int, len(s.sumTRES)),
		sumTRESxExpiry: make(map[corev1.ResourceName]*big.Int, len(s.sumTRESxExpiry)),
	}
	for i, e := range s.heap {
		ecp := &heapEntry{
			key:         e.key,
			expiresAt:   e.expiresAt,
			expiresAtNs: e.expiresAtNs, // immutable
			resources:   e.resources,   // immutable
			heapIdx:     i,
		}
		cp.heap[i] = ecp
		cp.bounded[ecp.key] = ecp
	}
	for k, u := range s.unbounded {
		cp.unbounded[k] = &unboundedEntry{
			key:                u.key,
			admittedAt:         u.admittedAt,
			accumulatedPastSec: u.accumulatedPastSec,
			resources:          u.resources, // immutable
		}
	}
	for res, v := range s.sumTRES {
		cp.sumTRES[res] = new(big.Int).Set(v)
	}
	for res, v := range s.sumTRESxExpiry {
		cp.sumTRESxExpiry[res] = new(big.Int).Set(v)
	}
	return cp
}

type trackedWorkload struct {
	scopes []InFlightScopeKey
}

// InFlightAccounting is a pure, deterministic in-flight resource-time
// accounting engine (Slurm GrpTRESRunMins).
//
// Each governed scope pairs incremental overflow-safe big.Int accumulators
// (sumTRES, sumTRESxExpiry) with an expiration-ordered min-heap. Before
// evaluating or snapshotting a scope at time now, PurgeExpired pops every entry
// with expiresAt <= now so expired-but-not-yet-evicted workloads never inject
// negative terms into Committed(r, now).
//
// InFlightAccounting is not internally synchronized; callers (such as pkg/cache)
// serialize mutations under their own lock and use Clone / NewCycleView for
// isolated concurrent evaluation.
type InFlightAccounting struct {
	scopes    map[InFlightScopeKey]*scopeState
	workloads map[string]*trackedWorkload
}

// NewInFlightAccounting constructs an empty InFlightAccounting engine.
func NewInFlightAccounting() *InFlightAccounting {
	return &InFlightAccounting{
		scopes:    make(map[InFlightScopeKey]*scopeState),
		workloads: make(map[string]*trackedWorkload),
	}
}

// AddWorkload idempotently tracks an admitted workload across the given scopes.
// If wl is already tracked (by WorkloadKey), its prior state is atomically
// replaced without double-counting. If wl is nil or lacks an Admitted=True
// condition with a non-zero LastTransitionTime, any prior tracking for wl is
// removed.
func (a *InFlightAccounting) AddWorkload(wl *kueuebeta.Workload, scopes []InFlightScopeKey) {
	if a == nil || wl == nil {
		return
	}
	admittedAt, ok := admittedTransitionTime(wl)
	if !ok {
		a.RemoveWorkload(wl)
		return
	}
	a.AddWorkloadAt(wl, scopes, admittedAt)
}

// AddWorkloadAt idempotently tracks a workload across scopes using an explicit
// admission timestamp admittedAt. Used by speculative within-cycle admission
// tracking (RecordAdmitted) where the candidate does not yet carry an
// Admitted=True status condition.
func (a *InFlightAccounting) AddWorkloadAt(wl *kueuebeta.Workload, scopes []InFlightScopeKey, admittedAt time.Time) {
	if a == nil || wl == nil {
		return
	}
	key := WorkloadKey(wl)
	if key == "" {
		return
	}

	// Ensure idempotency by removing any prior tracking for this workload first.
	a.RemoveWorkloadByKey(key)

	uniqueScopes := deduplicateValidScopes(scopes)
	if len(uniqueScopes) == 0 {
		return
	}

	resourcesNano := workloadResourcesNano(wl)
	if len(resourcesNano) == 0 {
		return
	}

	admittedUTC := admittedAt.UTC()
	accumSec := workloadAccumulatedPastSeconds(wl)

	if wl.Spec.MaximumExecutionTimeSeconds == nil {
		for _, scope := range uniqueScopes {
			st := a.getOrCreateScope(scope)
			st.unbounded[key] = &unboundedEntry{
				key:                key,
				admittedAt:         admittedUTC,
				accumulatedPastSec: accumSec,
				resources:          resourcesNano,
			}
		}
		a.workloads[key] = &trackedWorkload{scopes: uniqueScopes}
		return
	}

	remSec := remainingBudgetSeconds(int64(*wl.Spec.MaximumExecutionTimeSeconds), accumSec)
	expiresAt := admittedUTC.Add(time.Duration(remSec) * time.Second)
	expiresAtNs := timeToNanoBig(expiresAt)

	for _, scope := range uniqueScopes {
		st := a.getOrCreateScope(scope)
		st.addBounded(&heapEntry{
			key:         key,
			expiresAt:   expiresAt,
			expiresAtNs: expiresAtNs,
			resources:   resourcesNano,
			heapIdx:     -1,
		})
	}
	a.workloads[key] = &trackedWorkload{scopes: uniqueScopes}
}

// UpdateWorkload idempotently updates a tracked workload's resources, scopes,
// or expiry state.
func (a *InFlightAccounting) UpdateWorkload(wl *kueuebeta.Workload, scopes []InFlightScopeKey) {
	a.AddWorkload(wl, scopes)
}

// RemoveWorkload removes wl from all scopes where it is currently tracked.
// Calling RemoveWorkload on an untracked or already-purged workload is a no-op.
func (a *InFlightAccounting) RemoveWorkload(wl *kueuebeta.Workload) {
	if a == nil || wl == nil {
		return
	}
	a.RemoveWorkloadByKey(WorkloadKey(wl))
}

// RemoveWorkloadByKey removes the workload identified by key from all scopes.
func (a *InFlightAccounting) RemoveWorkloadByKey(key string) {
	if a == nil || key == "" {
		return
	}
	rec, ok := a.workloads[key]
	if !ok {
		return
	}
	delete(a.workloads, key)

	for _, scope := range rec.scopes {
		st, exists := a.scopes[scope]
		if !exists {
			continue
		}
		st.removeBounded(key)
		delete(st.unbounded, key)
		if st.empty() {
			delete(a.scopes, scope)
		}
	}
}

// PurgeExpired pops all bounded entries with expiresAt <= now across every
// tracked scope, updating incremental accumulators in amortized O(1) per entry.
// Returns the total number of scope-entries purged.
func (a *InFlightAccounting) PurgeExpired(now time.Time) int {
	if a == nil {
		return 0
	}
	total := 0
	for scope, st := range a.scopes {
		total += st.purgeExpired(now)
		if st.empty() {
			delete(a.scopes, scope)
		}
	}
	return total
}

// PurgeScopeExpired pops all bounded entries with expiresAt <= now in scope.
func (a *InFlightAccounting) PurgeScopeExpired(scope InFlightScopeKey, now time.Time) int {
	if a == nil {
		return 0
	}
	st, ok := a.scopes[scope]
	if !ok {
		return 0
	}
	purged := st.purgeExpired(now)
	if st.empty() {
		delete(a.scopes, scope)
	}
	return purged
}

// Committed purges expired entries in scope at now and returns the exact live
// committed resource-seconds for res as a float64.
func (a *InFlightAccounting) Committed(scope InFlightScopeKey, res corev1.ResourceName, now time.Time) float64 {
	if a == nil {
		return 0
	}
	a.PurgeScopeExpired(scope, now)
	st, ok := a.scopes[scope]
	if !ok {
		return 0
	}
	committedScaled, _ := st.committedScaledAt(res, timeToNanoBig(now))
	return scaledToFloat64(committedScaled)
}

// SnapshotCommitted purges expired entries at now across all tracked scopes and
// returns the current committed resource-seconds per (InFlightScopeKey, ResourceName)
// for Prometheus gauge synchronization.
func (a *InFlightAccounting) SnapshotCommitted(now time.Time) map[InFlightScopeKey]map[corev1.ResourceName]float64 {
	out := make(map[InFlightScopeKey]map[corev1.ResourceName]float64)
	if a == nil {
		return out
	}
	a.PurgeExpired(now)
	nowNs := timeToNanoBig(now)

	for scope, st := range a.scopes {
		if len(st.sumTRES) == 0 {
			continue
		}
		resMap := make(map[corev1.ResourceName]float64, len(st.sumTRES))
		for res := range st.sumTRES {
			committedScaled, _ := st.committedScaledAt(res, nowNs)
			if committedScaled.Sign() > 0 {
				resMap[res] = scaledToFloat64(committedScaled)
			}
		}
		if len(resMap) > 0 {
			out[scope] = resMap
		}
	}
	return out
}

// Clone returns a deep, isolated copy of a without mutating a. Safe to call
// under a read lock.
func (a *InFlightAccounting) Clone() *InFlightAccounting {
	cp := NewInFlightAccounting()
	if a == nil {
		return cp
	}
	for scope, st := range a.scopes {
		cp.scopes[scope] = st.clone()
	}
	for key, rec := range a.workloads {
		scopesCopy := make([]InFlightScopeKey, len(rec.scopes))
		copy(scopesCopy, rec.scopes)
		cp.workloads[key] = &trackedWorkload{scopes: scopesCopy}
	}
	return cp
}

// Evaluate checks whether candidate satisfies every governing policy in
// scopedPolicies at time now.
//
// Evaluation is conjunctive across all Enforce policies (every Enforce policy
// across LocalQueue -> ClusterQueue -> Cohort ancestors -> WorkloadPriorityClass
// must pass for Allowed to be true) and independently records Audit violations
// without blocking admission.
func (a *InFlightAccounting) Evaluate(
	candidate *kueuebeta.Workload,
	scopedPolicies []ScopedInFlightPolicy,
	now time.Time,
) EvaluationResult {
	res := EvaluationResult{Allowed: true}
	if candidate == nil || len(scopedPolicies) == 0 {
		return res
	}

	candidateRes := workloadResourcesNano(candidate)
	if len(candidateRes) == 0 {
		return res
	}

	candidateRemDur, candidateBounded := CandidateRemainingExecutionTime(candidate)
	candidateAccumSec := workloadAccumulatedPastSeconds(candidate)
	nowNs := timeToNanoBig(now)

	var (
		enforceViolations []InFlightViolation
		auditViolations   []InFlightViolation
	)

	recordViolation := func(v InFlightViolation) {
		if v.EnforcementMode == kueuealpha.EnforcementModeAudit {
			auditViolations = append(auditViolations, v)
		} else {
			enforceViolations = append(enforceViolations, v)
		}
	}

	for _, pol := range scopedPolicies {
		if len(pol.Limits) == 0 {
			continue
		}
		mode := pol.EffectiveEnforcementMode()
		scope := NewInFlightScopeKey(pol.Scope.Kind, pol.Scope.Namespace, pol.Scope.Name)

		// Purge all entries with expiresAt <= now before reading accumulators.
		if a != nil {
			a.PurgeScopeExpired(scope, now)
		}
		var st *scopeState
		if a != nil {
			st = a.scopes[scope]
		}

		for _, lim := range pol.Limits {
			candQty, ok := candidateRes[lim.Name]
			if !ok || candQty.Sign() <= 0 {
				continue
			}

			// Determine candidate remaining execution time in nanoseconds.
			var candRemNs *big.Int
			if candidateBounded {
				candRemNs = big.NewInt(candidateRemDur.Nanoseconds())
			} else if pol.DurationMaxSeconds != nil && *pol.DurationMaxSeconds > 0 {
				remSec := remainingBudgetSeconds(int64(*pol.DurationMaxSeconds), candidateAccumSec)
				candRemNs = new(big.Int).Mul(big.NewInt(remSec), bigNano)
			} else {
				recordViolation(InFlightViolation{
					PolicyName:         pol.PolicyName,
					Scope:              scope,
					EnforcementMode:    mode,
					Resource:           lim.Name,
					LimitSeconds:       lim.LimitSeconds,
					CanBurnDown:        false,
					CandidateUnbounded: true,
					Message: fmt.Sprintf(
						"In-flight %s blocked because candidate workload has no maximumExecutionTimeSeconds and no duration.maxSeconds configured (scope %s, policy %s)",
						lim.Name, scope.String(), pol.PolicyName,
					),
				})
				continue
			}

			// Read bounded committed resource-time and activeTRES for this scope/resource.
			var (
				committedScaled = new(big.Int)
				activeTRES      = new(big.Int)
			)
			if st != nil {
				committedScaled, activeTRES = st.committedScaledAt(lim.Name, nowNs)
			}

			// Conservatively account for any legacy unbounded admitted workloads in scope.
			if st != nil && len(st.unbounded) > 0 {
				unboundedCount := 0
				for _, u := range st.unbounded {
					uQty, hasRes := u.resources[lim.Name]
					if !hasRes || uQty.Sign() <= 0 {
						continue
					}
					unboundedCount++
					if pol.DurationMaxSeconds != nil && *pol.DurationMaxSeconds > 0 {
						uBudgetSec := remainingBudgetSeconds(int64(*pol.DurationMaxSeconds), u.accumulatedPastSec)
						var uRemNs *big.Int
						if !u.admittedAt.IsZero() {
							uExpiresAt := u.admittedAt.Add(time.Duration(uBudgetSec) * time.Second)
							uExpiresNs := timeToNanoBig(uExpiresAt)
							uRemNs = new(big.Int).Sub(uExpiresNs, nowNs)
						} else {
							uRemNs = new(big.Int).Mul(big.NewInt(uBudgetSec), bigNano)
						}
						if uRemNs.Sign() > 0 {
							committedScaled.Add(committedScaled, new(big.Int).Mul(uQty, uRemNs))
							activeTRES.Add(activeTRES, uQty)
						}
					}
				}
				if unboundedCount > 0 && (pol.DurationMaxSeconds == nil || *pol.DurationMaxSeconds <= 0) {
					recordViolation(InFlightViolation{
						PolicyName:       pol.PolicyName,
						Scope:            scope,
						EnforcementMode:  mode,
						Resource:         lim.Name,
						LimitSeconds:     lim.LimitSeconds,
						CommittedSeconds: scaledToFloat64(committedScaled),
						ActiveTRES:       nanoToFloat64(activeTRES),
						CanBurnDown:      false,
						LegacyUnbounded:  true,
						Message: fmt.Sprintf(
							"In-flight %s blocked by %d legacy unbounded admitted workload(s) without maximumExecutionTimeSeconds and no duration.maxSeconds configured (scope %s, policy %s)",
							lim.Name, unboundedCount, scope.String(), pol.PolicyName,
						),
					})
					continue
				}
			}

			// Compute candidate contribution, projected total, and limit in 10^-18 resource-seconds.
			candidateScaled := new(big.Int).Mul(candQty, candRemNs)
			limitScaled := new(big.Int).Mul(big.NewInt(lim.LimitSeconds), bigNanoSquared)
			projectedScaled := new(big.Int).Add(committedScaled, candidateScaled)

			if projectedScaled.Cmp(limitScaled) > 0 {
				excessScaled := new(big.Int).Sub(projectedScaled, limitScaled)
				canBurnDown := false
				var deltaT time.Duration
				if activeTRES.Sign() > 0 && candidateScaled.Cmp(limitScaled) <= 0 {
					canBurnDown = true
					deltaT = ceilSecondsDuration(excessScaled, activeTRES)
				}

				msg := formatInFlightViolationMessage(
					lim.Name,
					scope,
					pol.PolicyName,
					committedScaled,
					candidateScaled,
					limitScaled,
					excessScaled,
					canBurnDown,
				)

				recordViolation(InFlightViolation{
					PolicyName:       pol.PolicyName,
					Scope:            scope,
					EnforcementMode:  mode,
					Resource:         lim.Name,
					LimitSeconds:     lim.LimitSeconds,
					CommittedSeconds: scaledToFloat64(committedScaled),
					CandidateSeconds: scaledToFloat64(candidateScaled),
					ExcessSeconds:    scaledToFloat64(excessScaled),
					ActiveTRES:       nanoToFloat64(activeTRES),
					DeltaT:           deltaT,
					CanBurnDown:      canBurnDown,
					Message:          msg,
				})
			}
		}
	}

	res.EnforceViolations = enforceViolations
	res.AuditViolations = auditViolations
	if len(enforceViolations) > 0 {
		res.Allowed = false
		res.Reason = constants.InFlightWalltimeLimitExceeded
		msgs := make([]string, len(enforceViolations))
		for i, v := range enforceViolations {
			msgs[i] = v.Message
		}
		res.Message = strings.Join(msgs, "; ")
	}
	return res
}

func (a *InFlightAccounting) getOrCreateScope(scope InFlightScopeKey) *scopeState {
	st, ok := a.scopes[scope]
	if !ok {
		st = newScopeState()
		a.scopes[scope] = st
	}
	return st
}

// inFlightEvaluator implements InFlightEvaluator over a base InFlightAccounting
// instance and a ScopedPolicyProvider.
type inFlightEvaluator struct {
	base     *InFlightAccounting
	provider ScopedPolicyProvider
}

// NewInFlightEvaluator constructs an InFlightEvaluator that spawns isolated
// cycle overlays from base without mutating base during NewCycleView, Evaluate,
// or speculative RecordAdmitted calls.
func NewInFlightEvaluator(base *InFlightAccounting, provider ScopedPolicyProvider) InFlightEvaluator {
	return &inFlightEvaluator{
		base:     base,
		provider: provider,
	}
}

func (e *inFlightEvaluator) NewCycleView(now time.Time) InFlightCycleView {
	overlay := e.base.Clone()
	overlay.PurgeExpired(now)
	return &inFlightCycleView{
		overlay:  overlay,
		provider: e.provider,
	}
}

type inFlightCycleView struct {
	overlay  *InFlightAccounting
	provider ScopedPolicyProvider
}

func (v *inFlightCycleView) Evaluate(wl *kueuebeta.Workload, cqName kueuebeta.ClusterQueueReference, now time.Time) EvaluationResult {
	if v == nil || wl == nil || v.provider == nil {
		return EvaluationResult{Allowed: true}
	}
	policies := v.provider(wl, cqName)
	if len(policies) == 0 {
		return EvaluationResult{Allowed: true}
	}
	return v.overlay.Evaluate(wl, policies, now)
}

func (v *inFlightCycleView) RecordAdmitted(wl *kueuebeta.Workload, cqName kueuebeta.ClusterQueueReference, now time.Time) {
	if v == nil || wl == nil || v.provider == nil {
		return
	}
	policies := v.provider(wl, cqName)
	if len(policies) == 0 {
		return
	}
	scopes := make([]InFlightScopeKey, 0, len(policies))
	for _, pol := range policies {
		scopes = append(scopes, pol.Scope)
	}
	v.overlay.AddWorkloadAt(wl, scopes, now)
}

func deduplicateValidScopes(scopes []InFlightScopeKey) []InFlightScopeKey {
	if len(scopes) == 0 {
		return nil
	}
	seen := make(map[InFlightScopeKey]struct{}, len(scopes))
	out := make([]InFlightScopeKey, 0, len(scopes))
	for _, raw := range scopes {
		s := NewInFlightScopeKey(raw.Kind, raw.Namespace, raw.Name)
		if !s.Valid() {
			continue
		}
		if _, dup := seen[s]; dup {
			continue
		}
		seen[s] = struct{}{}
		out = append(out, s)
	}
	return out
}

// workloadResourcesNano extracts total requested resources for wl as exact
// positive *big.Int quantities in nano-units (10^-9 of base resource unit).
// It never mutates wl.
func workloadResourcesNano(wl *kueuebeta.Workload) map[corev1.ResourceName]*big.Int {
	if wl == nil {
		return nil
	}

	reclaimable := make(map[string]int32, len(wl.Status.ReclaimablePods))
	for _, rp := range wl.Status.ReclaimablePods {
		if rp.Count > 0 {
			reclaimable[rp.Name] = rp.Count
		}
	}

	podSetCounts := make(map[string]int32, len(wl.Spec.PodSets))
	for i := range wl.Spec.PodSets {
		podSetCounts[wl.Spec.PodSets[i].Name] = wl.Spec.PodSets[i].Count
	}

	totals := make(map[corev1.ResourceName]*big.Int)
	addScaled := func(res corev1.ResourceName, qty resource.Quantity, mul, div int64) {
		if mul <= 0 || div <= 0 {
			return
		}
		qNano := quantityToNanoBig(qty)
		if qNano == nil || qNano.Sign() <= 0 {
			return
		}
		if mul != div {
			qNano.Mul(qNano, big.NewInt(mul))
			if div != 1 {
				qNano.Quo(qNano, big.NewInt(div))
			}
		}
		if qNano.Sign() <= 0 {
			return
		}
		if existing, ok := totals[res]; ok {
			existing.Add(existing, qNano)
		} else {
			totals[res] = qNano
		}
	}

	// Prefer admitted PodSetAssignments.ResourceUsage when populated.
	if wl.Status.Admission != nil && len(wl.Status.Admission.PodSetAssignments) > 0 {
		hasUsage := false
		for _, psa := range wl.Status.Admission.PodSetAssignments {
			if len(psa.ResourceUsage) > 0 {
				hasUsage = true
				break
			}
		}
		if hasUsage {
			for _, psa := range wl.Status.Admission.PodSetAssignments {
				admittedCount := ptr.Deref(psa.Count, podSetCounts[psa.Name])
				totalCount := podSetCounts[psa.Name]
				countAfterReclaim := totalCount - reclaimable[psa.Name]
				if countAfterReclaim < 0 {
					countAfterReclaim = 0
				}

				mul, div := int64(1), int64(1)
				if admittedCount > 0 && totalCount > 0 && countAfterReclaim < admittedCount {
					mul = int64(countAfterReclaim)
					div = int64(admittedCount)
				}
				for res, qty := range psa.ResourceUsage {
					addScaled(res, qty, mul, div)
				}
			}
			if len(totals) == 0 {
				return nil
			}
			return totals
		}
	}

	// Fall back to Spec.PodSets (candidates and admitted workloads without ResourceUsage).
	for i := range wl.Spec.PodSets {
		ps := &wl.Spec.PodSets[i]
		effectiveCount := ps.Count - reclaimable[ps.Name]
		if effectiveCount <= 0 {
			continue
		}
		perPod := podSpecEffectiveRequests(&ps.Template.Spec)
		for res, qty := range perPod {
			addScaled(res, qty, int64(effectiveCount), 1)
		}
	}

	if len(totals) == 0 {
		return nil
	}
	return totals
}

// podSpecEffectiveRequests computes per-pod resource requests matching Kueue's
// limits-as-missing-requests semantics without mutating spec.
func podSpecEffectiveRequests(spec *corev1.PodSpec) corev1.ResourceList {
	hasLimits := false
	for i := range spec.Containers {
		if len(spec.Containers[i].Resources.Limits) > 0 {
			hasLimits = true
			break
		}
	}
	if !hasLimits {
		for i := range spec.InitContainers {
			if len(spec.InitContainers[i].Resources.Limits) > 0 {
				hasLimits = true
				break
			}
		}
	}
	if !hasLimits {
		return limitrange.TotalRequests(spec)
	}

	podCopy := &corev1.PodSpec{
		Containers:     make([]corev1.Container, len(spec.Containers)),
		InitContainers: make([]corev1.Container, len(spec.InitContainers)),
		Overhead:       spec.Overhead,
	}
	for i := range spec.Containers {
		podCopy.Containers[i].Resources.Requests = utilresource.MergeResourceListKeepFirst(
			spec.Containers[i].Resources.Requests,
			spec.Containers[i].Resources.Limits,
		)
	}
	for i := range spec.InitContainers {
		podCopy.InitContainers[i].RestartPolicy = spec.InitContainers[i].RestartPolicy
		podCopy.InitContainers[i].Resources.Requests = utilresource.MergeResourceListKeepFirst(
			spec.InitContainers[i].Resources.Requests,
			spec.InitContainers[i].Resources.Limits,
		)
	}
	return limitrange.TotalRequests(podCopy)
}

// quantityToNanoBig converts qty into an exact *big.Int scaled by 10^9
// (nano-units of the base resource). Returns nil for zero or negative quantities.
func quantityToNanoBig(qty resource.Quantity) *big.Int {
	if qty.Sign() <= 0 {
		return nil
	}
	dec := qty.AsDec()
	unscaled := new(big.Int).Set(dec.UnscaledBig())
	if unscaled.Sign() <= 0 {
		return nil
	}
	scale := int(dec.Scale())
	shift := quantityNanoScale - scale
	if shift >= 0 {
		return unscaled.Mul(unscaled, pow10Big(shift))
	}
	// Sub-nanoscale quantities (scale > 9) do not occur in valid Kubernetes specs;
	// round up conservatively so we never undercount.
	div := pow10Big(-shift)
	quot, rem := new(big.Int).QuoRem(unscaled, div, new(big.Int))
	if rem.Sign() > 0 {
		quot.Add(quot, bigOne)
	}
	return quot
}

func pow10Big(n int) *big.Int {
	if n < len(pow10Table) {
		return pow10Table[n]
	}
	return new(big.Int).Exp(bigTen, big.NewInt(int64(n)), nil)
}

// timeToNanoBig converts t into exact Unix nanoseconds as a *big.Int so
// arbitrary timestamps multiplied by multi-TiB quantities never overflow int64.
func timeToNanoBig(t time.Time) *big.Int {
	ns := new(big.Int).Mul(big.NewInt(t.Unix()), bigNano)
	ns.Add(ns, big.NewInt(int64(t.Nanosecond())))
	return ns
}

// ceilSecondsDuration computes ceil(excessScaled / (activeTRES * 1e9)) as a
// whole-second time.Duration, safely clamped against time.Duration overflow.
func ceilSecondsDuration(excessScaled, activeTRES *big.Int) time.Duration {
	if excessScaled == nil || excessScaled.Sign() <= 0 || activeTRES == nil || activeTRES.Sign() <= 0 {
		return 0
	}
	denom := new(big.Int).Mul(activeTRES, bigNano)
	quot, rem := new(big.Int).QuoRem(excessScaled, denom, new(big.Int))
	if rem.Sign() > 0 {
		quot.Add(quot, bigOne)
	}
	if quot.Cmp(bigMaxDurationSecs) > 0 {
		return time.Duration(math.MaxInt64/int64(time.Second)) * time.Second
	}
	return time.Duration(quot.Int64()) * time.Second
}

func scaledToFloat64(scaled *big.Int) float64 {
	if scaled == nil || scaled.Sign() == 0 {
		return 0
	}
	r := new(big.Rat).SetFrac(scaled, bigNanoSquared)
	f, _ := r.Float64()
	return f
}

func nanoToFloat64(nano *big.Int) float64 {
	if nano == nil || nano.Sign() == 0 {
		return 0
	}
	r := new(big.Rat).SetFrac(nano, bigNano)
	f, _ := r.Float64()
	return f
}

func formatResourceTime(scaled *big.Int) string {
	if scaled == nil || scaled.Sign() == 0 {
		return "0s"
	}
	// Format exact whole resource-hours (>= 1h) concisely as "<N>h" matching EDD examples.
	if scaled.Cmp(bigHourScaled) >= 0 {
		hours, rem := new(big.Int).QuoRem(scaled, bigHourScaled, new(big.Int))
		if rem.Sign() == 0 {
			return hours.String() + "h"
		}
	}
	return formatScaledBigInt(scaled, 18, bigNanoSquared) + "s"
}

func formatInFlightViolationMessage(
	res corev1.ResourceName,
	scope InFlightScopeKey,
	policyName string,
	committedScaled, candidateScaled, limitScaled, excessScaled *big.Int,
	canBurnDown bool,
) string {
	if canBurnDown {
		return fmt.Sprintf(
			"In-flight %s %s + %s exceeds %s limit (scope %s, policy %s); retrying when %s clears",
			res,
			formatResourceTime(committedScaled),
			formatResourceTime(candidateScaled),
			formatResourceTime(limitScaled),
			scope.String(),
			policyName,
			formatResourceTime(excessScaled),
		)
	}
	return fmt.Sprintf(
		"In-flight %s %s + %s exceeds %s limit (scope %s, policy %s); cannot clear via burn-down",
		res,
		formatResourceTime(committedScaled),
		formatResourceTime(candidateScaled),
		formatResourceTime(limitScaled),
		scope.String(),
		policyName,
	)
}
