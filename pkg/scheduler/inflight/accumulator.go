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
	"container/heap"
	"math"
	"math/big"
	"slices"
	"time"

	corev1 "k8s.io/api/core/v1"

	kueuealpha "sigs.k8s.io/kueue/apis/kueue/v1alpha1"
)

const nanosPerSecond int64 = int64(time.Second)

// ScopeKey uniquely identifies a WalltimePolicy target scope for in-flight
// resource-time accounting and metrics.
//
// Name is "<namespace>/<name>" for LocalQueue scopes and "<name>" for
// cluster-scoped kinds (ClusterQueue, Cohort, WorkloadPriorityClass).
type ScopeKey struct {
	Kind kueuealpha.PolicyTargetKind
	Name string
}

// UnitScale returns the divisor converting Kueue's internal integer request units
// (pkg/resources.Requests) to canonical Kubernetes resource units.
// CPU is stored in MilliCPU (scale 1000); all other resources are stored in whole units (scale 1).
func UnitScale(resource corev1.ResourceName) int64 {
	if resource == corev1.ResourceCPU {
		return 1000
	}
	return 1
}

// LimitToScaledNanos converts a WalltimePolicy limitSeconds value for resource into
// exact scaled resource-nanoseconds (reqUnits * nanos) without int64 overflow.
func LimitToScaledNanos(resource corev1.ResourceName, limitSeconds int64) *big.Int {
	if limitSeconds <= 0 {
		return new(big.Int)
	}
	out := big.NewInt(limitSeconds)
	out.Mul(out, big.NewInt(UnitScale(resource)))
	out.Mul(out, big.NewInt(nanosPerSecond))
	return out
}

// CostToScaledNanos computes reqUnits * remainingDuration as exact scaled
// resource-nanoseconds. Non-positive inputs yield 0.
func CostToScaledNanos(reqUnits int64, remaining time.Duration) *big.Int {
	if reqUnits <= 0 || remaining <= 0 {
		return new(big.Int)
	}
	out := big.NewInt(reqUnits)
	out.Mul(out, big.NewInt(int64(remaining)))
	return out
}

// ScaledNanosToSeconds converts exact scaled resource-nanoseconds into canonical
// floating-point resource-seconds for Prometheus gauges and diagnostics.
func ScaledNanosToSeconds(resource corev1.ResourceName, scaledNanos *big.Int) float64 {
	if scaledNanos == nil || scaledNanos.Sign() <= 0 {
		return 0
	}
	denom := big.NewInt(UnitScale(resource))
	denom.Mul(denom, big.NewInt(nanosPerSecond))
	f, _ := new(big.Rat).SetFrac(scaledNanos, denom).Float64()
	return f
}

func timeToUnixNanoBig(t time.Time) *big.Int {
	sec := big.NewInt(t.Unix())
	sec.Mul(sec, big.NewInt(nanosPerSecond))
	sec.Add(sec, big.NewInt(int64(t.Nanosecond())))
	return sec
}

type burningEntry struct {
	key            string
	requestedUnits int64
	expiresAt      time.Time
	expiresAtNano  *big.Int
	heapIdx        int
}

type expiryMinHeap []*burningEntry

func (h expiryMinHeap) Len() int { return len(h) }
func (h expiryMinHeap) Less(i, j int) bool {
	if !h[i].expiresAt.Equal(h[j].expiresAt) {
		return h[i].expiresAt.Before(h[j].expiresAt)
	}
	return h[i].key < h[j].key
}
func (h expiryMinHeap) Swap(i, j int) {
	h[i], h[j] = h[j], h[i]
	h[i].heapIdx = i
	h[j].heapIdx = j
}
func (h *expiryMinHeap) Push(x any) {
	e := x.(*burningEntry)
	e.heapIdx = len(*h)
	*h = append(*h, e)
}
func (h *expiryMinHeap) Pop() any {
	old := *h
	n := len(old)
	e := old[n-1]
	old[n-1] = nil
	e.heapIdx = -1
	*h = old[:n-1]
	return e
}

type reservedEntry struct {
	requestedUnits  int64
	remainingBudget time.Duration
	costScaledNanos *big.Int
}

// ResourceAccumulator maintains exact in-flight committed resource-time for a
// single (scope, resource) pair in amortized O(1) evaluation time.
//
// Actively burning Admitted workloads are indexed in an expiration-ordered
// min-heap paired with incremental exact sums of:
//   - activeRate           = sum(requested(w, r))
//   - activeWeightedExpiry = sum(requested(w, r) * expiresAtUnixNano(w))
//
// Before any read at time now, PurgeExpired(now) pops all entries with
// expiresAt <= now so expired-but-not-yet-evicted workloads never inject
// negative terms into the linear sum.
//
// QuotaReserved-only workloads (Admitted=False) are tracked separately in
// reservedCommitted with full remaining budget and zero burn rate until admitted.
type ResourceAccumulator struct {
	burningHeap          expiryMinHeap
	burningByKey         map[string]*burningEntry
	activeRate           *big.Int
	activeWeightedExpiry *big.Int

	reservedByKey     map[string]reservedEntry
	reservedCommitted *big.Int
}

// NewResourceAccumulator constructs an empty ResourceAccumulator.
func NewResourceAccumulator() *ResourceAccumulator {
	return &ResourceAccumulator{
		burningByKey:         make(map[string]*burningEntry),
		activeRate:           new(big.Int),
		activeWeightedExpiry: new(big.Int),
		reservedByKey:        make(map[string]reservedEntry),
		reservedCommitted:    new(big.Int),
	}
}

// UpsertBurning registers or updates an actively burning Admitted workload.
// If reqUnits <= 0, the workload is removed from the accumulator.
func (a *ResourceAccumulator) UpsertBurning(wlKey string, reqUnits int64, expiresAt time.Time) {
	a.Remove(wlKey)
	if reqUnits <= 0 {
		return
	}
	expNano := timeToUnixNanoBig(expiresAt)
	e := &burningEntry{
		key:            wlKey,
		requestedUnits: reqUnits,
		expiresAt:      expiresAt,
		expiresAtNano:  expNano,
	}
	heap.Push(&a.burningHeap, e)
	a.burningByKey[wlKey] = e

	reqBig := big.NewInt(reqUnits)
	a.activeRate.Add(a.activeRate, reqBig)
	weighted := new(big.Int).Mul(reqBig, expNano)
	a.activeWeightedExpiry.Add(a.activeWeightedExpiry, weighted)
}

// UpsertReserved registers or updates a QuotaReserved-only (non-burning) workload.
// If reqUnits <= 0 or remainingBudget <= 0, the workload is removed from the accumulator.
func (a *ResourceAccumulator) UpsertReserved(wlKey string, reqUnits int64, remainingBudget time.Duration) {
	a.Remove(wlKey)
	if reqUnits <= 0 || remainingBudget <= 0 {
		return
	}
	cost := CostToScaledNanos(reqUnits, remainingBudget)
	a.reservedByKey[wlKey] = reservedEntry{
		requestedUnits:  reqUnits,
		remainingBudget: remainingBudget,
		costScaledNanos: cost,
	}
	a.reservedCommitted.Add(a.reservedCommitted, cost)
}

// Remove deletes wlKey from both burning and reserved sets if present.
func (a *ResourceAccumulator) Remove(wlKey string) {
	if e, ok := a.burningByKey[wlKey]; ok {
		a.removeBurningEntry(e)
	}
	if r, ok := a.reservedByKey[wlKey]; ok {
		a.reservedCommitted.Sub(a.reservedCommitted, r.costScaledNanos)
		delete(a.reservedByKey, wlKey)
	}
}

func (a *ResourceAccumulator) removeBurningEntry(e *burningEntry) {
	if e.heapIdx >= 0 && e.heapIdx < len(a.burningHeap) {
		heap.Remove(&a.burningHeap, e.heapIdx)
	}
	delete(a.burningByKey, e.key)
	reqBig := big.NewInt(e.requestedUnits)
	a.activeRate.Sub(a.activeRate, reqBig)
	weighted := new(big.Int).Mul(reqBig, e.expiresAtNano)
	a.activeWeightedExpiry.Sub(a.activeWeightedExpiry, weighted)
}

// PurgeExpired removes all actively burning entries with expiresAt <= now so
// expired-but-not-yet-evicted workloads contribute exactly 0 and never inject
// negative terms into cached linear accumulators.
func (a *ResourceAccumulator) PurgeExpired(now time.Time) {
	for len(a.burningHeap) > 0 && !a.burningHeap[0].expiresAt.After(now) {
		e := heap.Pop(&a.burningHeap).(*burningEntry)
		delete(a.burningByKey, e.key)
		reqBig := big.NewInt(e.requestedUnits)
		a.activeRate.Sub(a.activeRate, reqBig)
		weighted := new(big.Int).Mul(reqBig, e.expiresAtNano)
		a.activeWeightedExpiry.Sub(a.activeWeightedExpiry, weighted)
	}
}

// CommittedScaledNanos returns the exact committed resource-time at now in
// scaled resource-nanoseconds after purging any entries with expiresAt <= now.
func (a *ResourceAccumulator) CommittedScaledNanos(now time.Time) *big.Int {
	a.PurgeExpired(now)
	total := new(big.Int).Set(a.reservedCommitted)
	if a.activeRate.Sign() > 0 {
		nowNano := timeToUnixNanoBig(now)
		sub := new(big.Int).Mul(nowNano, a.activeRate)
		active := new(big.Int).Sub(a.activeWeightedExpiry, sub)
		if active.Sign() > 0 {
			total.Add(total, active)
		}
	}
	return total
}

// DirectCommittedScaledNanos computes sum(req * max(0, remainingExecTime)) by
// direct summation without using cached linear accumulators. Intended for
// differential equivalence verification against CommittedScaledNanos.
func (a *ResourceAccumulator) DirectCommittedScaledNanos(now time.Time) *big.Int {
	total := new(big.Int)
	for _, r := range a.reservedByKey {
		total.Add(total, r.costScaledNanos)
	}
	for _, e := range a.burningByKey {
		rem := e.expiresAt.Sub(now)
		if rem > 0 {
			total.Add(total, CostToScaledNanos(e.requestedUnits, rem))
		}
	}
	return total
}

// CommittedSeconds returns the live committed resource-seconds at now.
func (a *ResourceAccumulator) CommittedSeconds(resource corev1.ResourceName, now time.Time) float64 {
	return ScaledNanosToSeconds(resource, a.CommittedScaledNanos(now))
}

// PiecewiseClearanceDelta computes the exact minimum duration dt >= 0 required
// for actively burning Admitted workloads to burn down excessScaledNanos via
// piecewise integration across expiration boundaries t_0 = now < t_1 <= ... <= t_k.
//
// QuotaReserved-only workloads have zero burn rate and do not contribute to R.
// Returns (0, false) if excessScaledNanos > 0 cannot be cleared by actively
// burning workloads alone (e.g. active burn rate is 0 or remaining excess is
// held solely by QuotaReserved-only workloads).
func (a *ResourceAccumulator) PiecewiseClearanceDelta(excessScaledNanos *big.Int, now time.Time) (time.Duration, bool) {
	if excessScaledNanos == nil || excessScaledNanos.Sign() <= 0 {
		return 0, true
	}

	a.PurgeExpired(now)
	if len(a.burningHeap) == 0 || a.activeRate.Sign() <= 0 {
		return 0, false
	}

	// Copy and sort active burning entries by ascending expiresAt without mutating
	// the live heap. This only executes on rejected candidates, never on the fast pass path.
	ordered := make([]*burningEntry, len(a.burningHeap))
	copy(ordered, a.burningHeap)
	slices.SortFunc(ordered, func(x, y *burningEntry) int {
		if x.expiresAt.Before(y.expiresAt) {
			return -1
		}
		if x.expiresAt.After(y.expiresAt) {
			return 1
		}
		return 0
	})

	remainingExcess := new(big.Int).Set(excessScaledNanos)
	burnRate := new(big.Int).Set(a.activeRate)
	tPrev := now

	for i := 0; i < len(ordered) && burnRate.Sign() > 0; {
		tNext := ordered[i].expiresAt
		if tNext.After(tPrev) {
			dtNanos := new(big.Int).Sub(timeToUnixNanoBig(tNext), timeToUnixNanoBig(tPrev))
			maxBurn := new(big.Int).Mul(burnRate, dtNanos)
			if remainingExcess.Cmp(maxBurn) <= 0 {
				// Exact ceiling division: ceil(remainingExcess / burnRate).
				stepNanos := new(big.Int).Add(remainingExcess, burnRate)
				stepNanos.Sub(stepNanos, big.NewInt(1))
				stepNanos.Quo(stepNanos, burnRate)

				elapsed := new(big.Int).Sub(timeToUnixNanoBig(tPrev), timeToUnixNanoBig(now))
				elapsed.Add(elapsed, stepNanos)
				return bigNanosToDuration(elapsed), true
			}
			remainingExcess.Sub(remainingExcess, maxBurn)
			tPrev = tNext
		}

		// Drop all workloads expiring at tNext from the active burn rate.
		for i < len(ordered) && ordered[i].expiresAt.Equal(tNext) {
			burnRate.Sub(burnRate, big.NewInt(ordered[i].requestedUnits))
			i++
		}
	}

	// All actively burning workloads expired while excess > 0 still remains.
	return 0, false
}

func bigNanosToDuration(nanos *big.Int) time.Duration {
	if nanos == nil || nanos.Sign() <= 0 {
		return 0
	}
	if !nanos.IsInt64() {
		return time.Duration(math.MaxInt64)
	}
	return time.Duration(nanos.Int64())
}
