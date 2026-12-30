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

package workload

import (
	"time"

	apimeta "k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/utils/ptr"

	kueue "sigs.k8s.io/kueue/apis/kueue/v1beta1"
)

// ComputeExpiresAt computes the static UTC RFC3339-precision expiry timestamp
// for an admitted Workload with spec.maximumExecutionTimeSeconds configured:
//
//	expiresAt = admittedAt + max(0, maximumExecutionTimeSeconds - max(0, accumulatedPastExecutionTimeSeconds))
//
// It returns (zero, false) if wl is nil, not currently Admitted, has a zero
// Admitted LastTransitionTime, or does not have a positive maximumExecutionTimeSeconds.
func ComputeExpiresAt(wl *kueue.Workload) (metav1.Time, bool) {
	if wl == nil || wl.Spec.MaximumExecutionTimeSeconds == nil || *wl.Spec.MaximumExecutionTimeSeconds <= 0 {
		return metav1.Time{}, false
	}

	admittedCond := apimeta.FindStatusCondition(wl.Status.Conditions, kueue.WorkloadAdmitted)
	if admittedCond == nil || admittedCond.Status != metav1.ConditionTrue || admittedCond.LastTransitionTime.IsZero() {
		return metav1.Time{}, false
	}

	maxExecSec := int64(*wl.Spec.MaximumExecutionTimeSeconds)
	accumulatedSec := int64(ptr.Deref(wl.Status.AccumulatedPastExexcutionTimeSeconds, 0))
	if accumulatedSec < 0 {
		accumulatedSec = 0
	}

	remainingBudgetSec := maxExecSec - accumulatedSec
	if remainingBudgetSec < 0 {
		remainingBudgetSec = 0
	}

	// Kubernetes serializes metav1.Time as RFC3339 with whole-second precision.
	// Truncating to seconds keeps in-memory and API-server timestamps identical.
	admittedAt := admittedCond.LastTransitionTime.Time.UTC().Truncate(time.Second)
	expiresAt := admittedAt.Add(time.Duration(remainingBudgetSec) * time.Second)
	return metav1.NewTime(expiresAt), true
}

// ExpiresAtEqual reports whether two optional ExpiresAt timestamps represent
// the same instant at Kubernetes RFC3339 second precision.
func ExpiresAtEqual(a, b *metav1.Time) bool {
	if a == nil && b == nil {
		return true
	}
	if a == nil || b == nil {
		return false
	}
	return a.Time.UTC().Truncate(time.Second).Equal(b.Time.UTC().Truncate(time.Second))
}

// RemainingExecutionTime computes the remaining execution time for an admitted
// Workload at now, clamped to zero once now reaches or passes the expiry time.
// It returns (0, false) when the Workload has no active expiry (ComputeExpiresAt
// returns false).
func RemainingExecutionTime(wl *kueue.Workload, now time.Time) (time.Duration, bool) {
	expiresAt, ok := ComputeExpiresAt(wl)
	if !ok {
		return 0, false
	}
	remaining := expiresAt.Time.Sub(now)
	if remaining < 0 {
		return 0, true
	}
	return remaining, true
}

// ShouldEmitExpiryWarning reports whether a pre-expiry WalltimeExpiringSoon
// warning is due at now (i.e., warningLeadTime > 0 and now >= expiresAt - warningLeadTime).
func ShouldEmitExpiryWarning(expiresAt time.Time, warningLeadTime time.Duration, now time.Time) bool {
	if expiresAt.IsZero() || warningLeadTime <= 0 {
		return false
	}
	warningAt := expiresAt.Add(-warningLeadTime)
	return !now.Before(warningAt)
}

// NextExpiryRequeueDelay returns the next requeue delay needed for walltime
// pre-expiry warning or expiry enforcement relative to now:
//   - Returns 0 if expiresAt is zero or already reached (now >= expiresAt).
//   - If warningLeadTime > 0, !warningEmitted, and now < expiresAt - warningLeadTime,
//     returns (expiresAt - warningLeadTime) - now.
//   - Otherwise returns expiresAt - now.
func NextExpiryRequeueDelay(expiresAt time.Time, warningLeadTime time.Duration, warningEmitted bool, now time.Time) time.Duration {
	if expiresAt.IsZero() {
		return 0
	}
	untilExpiry := expiresAt.Sub(now)
	if untilExpiry <= 0 {
		return 0
	}
	if warningLeadTime > 0 && !warningEmitted {
		untilWarning := expiresAt.Add(-warningLeadTime).Sub(now)
		if untilWarning > 0 {
			return untilWarning
		}
	}
	return untilExpiry
}
