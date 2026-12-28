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

package walltime

import (
	"fmt"
	"math/big"
	"slices"
	"time"

	corev1 "k8s.io/api/core/v1"
	apimeta "k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/utils/ptr"

	kueue "sigs.k8s.io/kueue/apis/kueue/v1beta2"
)

// RemainingExecutionTime deterministically computes the remaining execution time
// for an Admitted workload with MaximumExecutionTimeSeconds set:
//
//	remaining = (MaximumExecutionTimeSeconds - AccumulatedPastExecutionTimeSeconds) - (now - Admitted.LastTransitionTime)
//
// Returns 0 and ok=false if the workload is not currently Admitted or has no execution limit.
func RemainingExecutionTime(wl *kueue.Workload, now time.Time) (time.Duration, bool) {
	if wl == nil || wl.Spec.MaximumExecutionTimeSeconds == nil {
		return 0, false
	}
	admittedCond := apimeta.FindStatusCondition(wl.Status.Conditions, kueue.WorkloadAdmitted)
	if admittedCond == nil || admittedCond.Status != metav1.ConditionTrue {
		return 0, false
	}
	budget := time.Duration(*wl.Spec.MaximumExecutionTimeSeconds-ptr.Deref(wl.Status.AccumulatedPastExecutionTimeSeconds, 0)) * time.Second
	elapsed := now.Sub(admittedCond.LastTransitionTime.Time)
	if elapsed < 0 {
		elapsed = 0
	}
	remaining := budget - elapsed
	if remaining < 0 {
		remaining = 0
	}
	return remaining, true
}

// ComputeExpiresAt calculates the static expiry timestamp for an Admitted workload.
// Returns nil if the workload is not Admitted or has no MaximumExecutionTimeSeconds.
func ComputeExpiresAt(wl *kueue.Workload) *metav1.Time {
	if wl == nil || wl.Spec.MaximumExecutionTimeSeconds == nil {
		return nil
	}
	admittedCond := apimeta.FindStatusCondition(wl.Status.Conditions, kueue.WorkloadAdmitted)
	if admittedCond == nil || admittedCond.Status != metav1.ConditionTrue {
		return nil
	}
	budget := time.Duration(*wl.Spec.MaximumExecutionTimeSeconds-ptr.Deref(wl.Status.AccumulatedPastExecutionTimeSeconds, 0)) * time.Second
	if budget < 0 {
		budget = 0
	}
	t := metav1.NewTime(admittedCond.LastTransitionTime.Time.Add(budget))
	return &t
}

// InFlightCheckResult describes the outcome of evaluating WalltimePolicy inFlightLimits
// (Slurm GrpTRESRunMins) for a candidate workload.
type InFlightCheckResult struct {
	Allowed             bool
	Message             string
	BlockingPolicy      string
	BlockingScope       string
	BlockingResource    corev1.ResourceName
	EarliestClearAfter  time.Duration
	CommittedByScopeRes map[string]map[corev1.ResourceName]float64
	Decisions           []DecisionRecord
}

// WorkloadMatchesScope reports whether an admitted workload belongs to the given policy scope.
func WorkloadMatchesScope(wl *kueue.Workload, h TargetHierarchy, scope ScopedInFlightLimit) bool {
	switch scope.ScopeKind {
	case kueue.PolicyTargetKindLocalQueue:
		return wl.Namespace == scope.ScopeNamespace && string(wl.Spec.QueueName) == scope.ScopeName
	case kueue.PolicyTargetKindClusterQueue:
		return h.ClusterQueue != nil && h.ClusterQueue.Name == scope.ScopeName
	case kueue.PolicyTargetKindCohort:
		for _, c := range h.Cohorts {
			if c.Name == scope.ScopeName {
				return true
			}
		}
		return false
	case kueue.PolicyTargetKindWorkloadPriorityClass:
		return h.WorkloadPriorityClass != nil && h.WorkloadPriorityClass.Name == scope.ScopeName
	default:
		return false
	}
}

// EvaluateInFlightLimits evaluates all applicable ScopedInFlightLimits for candidate
// against the currently admitted workloads.
//
// For every scope and resource r in inFlightLimit:
//
//	Committed(r) = sum_{w in Admitted(scope)} requested(w, r) * max(0, remainingExecTime(w))
//	admissible iff Committed(r) + requested(candidate, r) * remainingBudget(candidate) <= inFlightLimit[r]
func EvaluateInFlightLimits(
	now time.Time,
	candidate *kueue.Workload,
	scopedLimits []ScopedInFlightLimit,
	admittedWorkloads []*kueue.Workload,
	hierarchyOf func(*kueue.Workload) TargetHierarchy,
) InFlightCheckResult {
	res := InFlightCheckResult{
		Allowed:             true,
		CommittedByScopeRes: make(map[string]map[corev1.ResourceName]float64),
	}
	if len(scopedLimits) == 0 || candidate == nil || candidate.Spec.MaximumExecutionTimeSeconds == nil {
		return res
	}

	candidateBudgetSecs := int64(*candidate.Spec.MaximumExecutionTimeSeconds - ptr.Deref(candidate.Status.AccumulatedPastExecutionTimeSeconds, 0))
	if candidateBudgetSecs <= 0 {
		return res
	}
	candidateResources := CalculateWorkloadResources(candidate.Spec.PodSets)

	for _, scope := range scopedLimits {
		scopeKey := scope.ScopeKey()
		if _, ok := res.CommittedByScopeRes[scopeKey]; !ok {
			res.CommittedByScopeRes[scopeKey] = make(map[corev1.ResourceName]float64)
		}

		// Sort resource names for deterministic error messages.
		resNames := make([]string, 0, len(scope.Limits))
		for r := range scope.Limits {
			resNames = append(resNames, string(r))
		}
		slices.Sort(resNames)

		// Track committed milli-resource-seconds and active burn rate (milli-resources/sec)
		// for each resource in this scope so we can estimate earliest burn-down clearance.
		committed := make(map[corev1.ResourceName]*big.Int, len(scope.Limits))
		burnRateMilli := make(map[corev1.ResourceName]*big.Int, len(scope.Limits))
		for _, rn := range resNames {
			r := corev1.ResourceName(rn)
			committed[r] = big.NewInt(0)
			burnRateMilli[r] = big.NewInt(0)
		}

		for _, aw := range admittedWorkloads {
			if aw == nil || (aw.Namespace == candidate.Namespace && aw.Name == candidate.Name) {
				continue
			}
			rem, ok := RemainingExecutionTime(aw, now)
			if !ok || rem <= 0 {
				continue
			}
			awHierarchy := hierarchyOf(aw)
			if !WorkloadMatchesScope(aw, awHierarchy, scope) {
				continue
			}
			awRes := CalculateWorkloadResources(aw.Spec.PodSets)
			remSecs := int64(rem / time.Second)
			if remSecs <= 0 {
				continue
			}
			for _, rn := range resNames {
				r := corev1.ResourceName(rn)
				q, hasRes := awRes[r]
				if !hasRes || q.Sign() <= 0 {
					continue
				}
				committed[r].Add(committed[r], ComputeResourceSeconds(q, remSecs))
				burnRateMilli[r].Add(burnRateMilli[r], big.NewInt(q.MilliValue()))
			}
		}

		for _, rn := range resNames {
			r := corev1.ResourceName(rn)
			// Record live committed resource-seconds for Prometheus gauge.
			committedFloat, _ := new(big.Float).Quo(new(big.Float).SetInt(committed[r]), big.NewFloat(1000)).Float64()
			res.CommittedByScopeRes[scopeKey][r] = committedFloat

			candQ, hasRes := candidateResources[r]
			if !hasRes || candQ.Sign() <= 0 {
				continue
			}
			candRT := ComputeResourceSeconds(candQ, candidateBudgetSecs)
			limitRT := LimitToMilliResourceSeconds(scope.Limits[r])
			projected := new(big.Int).Add(committed[r], candRT)

			if projected.Cmp(limitRT) > 0 {
				overage := new(big.Int).Sub(projected, limitRT)
				msg := fmt.Sprintf(
					"In-flight %s %s + %s exceeds %s limit (policy %s, scope %s); retrying when %s clears",
					r,
					FormatResourceDuration(committed[r]),
					FormatResourceDuration(candRT),
					FormatDuration(scope.Limits[r]),
					scope.PolicyName,
					scopeKey,
					FormatResourceDuration(overage),
				)

				if scope.Mode == kueue.EnforcementModeAudit {
					res.Decisions = append(res.Decisions, DecisionRecord{
						Policy: scope.PolicyName,
						Mode:   kueue.EnforcementModeAudit,
						Action: "hold",
						Reason: kueue.WorkloadQuotaReservedReasonInFlightWalltimeLimitExceeded,
					})
					continue
				}

				res.Allowed = false
				res.Message = msg
				res.BlockingPolicy = scope.PolicyName
				res.BlockingScope = scopeKey
				res.BlockingResource = r
				res.Decisions = append(res.Decisions, DecisionRecord{
					Policy: scope.PolicyName,
					Mode:   kueue.EnforcementModeEnforce,
					Action: "hold",
					Reason: kueue.WorkloadQuotaReservedReasonInFlightWalltimeLimitExceeded,
				})

				// Estimate earliest time when burn-down clears the overage:
				// clearSeconds = ceil(overageMilliResourceSecs / burnRateMilliResourcesPerSec).
				if burnRateMilli[r].Sign() > 0 {
					clearSecs := new(big.Int).Quo(
						new(big.Int).Add(overage, new(big.Int).Sub(burnRateMilli[r], big.NewInt(1))),
						burnRateMilli[r],
					)
					if clearSecs.IsInt64() && clearSecs.Int64() > 0 {
						d := time.Duration(clearSecs.Int64()) * time.Second
						if res.EarliestClearAfter == 0 || d < res.EarliestClearAfter {
							res.EarliestClearAfter = d
						}
					}
				}
				return res
			}
		}
	}

	return res
}
