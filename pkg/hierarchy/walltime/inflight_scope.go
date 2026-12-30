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
	"fmt"
	"slices"
	"strings"

	kueuealpha "sigs.k8s.io/kueue/apis/kueue/v1alpha1"
)

// InFlightScopeKey strongly identifies a single Kueue target object governed by
// an inFlightLimit policy. When a WalltimePolicy uses targetSelector, each
// matched object receives its own distinct InFlightScopeKey so per-object
// in-flight budgets never bleed across targets.
type InFlightScopeKey struct {
	Kind      kueuealpha.PolicyTargetKind
	Namespace string
	Name      string
}

// NewInFlightScopeKey constructs a normalized InFlightScopeKey.
// Namespace is preserved only for LocalQueue targets and cleared for
// cluster-scoped target kinds (Cohort, ClusterQueue, WorkloadPriorityClass).
func NewInFlightScopeKey(kind kueuealpha.PolicyTargetKind, namespace, name string) InFlightScopeKey {
	if kind != kueuealpha.PolicyTargetKindLocalQueue {
		namespace = ""
	}
	return InFlightScopeKey{
		Kind:      kind,
		Namespace: namespace,
		Name:      name,
	}
}

// Valid reports whether k identifies a valid Kueue policy target scope.
func (k InFlightScopeKey) Valid() bool {
	if k.Name == "" {
		return false
	}
	switch k.Kind {
	case kueuealpha.PolicyTargetKindLocalQueue:
		return k.Namespace != ""
	case kueuealpha.PolicyTargetKindCohort,
		kueuealpha.PolicyTargetKindClusterQueue,
		kueuealpha.PolicyTargetKindWorkloadPriorityClass:
		return k.Namespace == ""
	default:
		return false
	}
}

// ScopeName returns the canonical target name without the Kind prefix:
// "<namespace>/<name>" for namespaced targets (LocalQueue) or "<name>" for
// cluster-scoped targets. This matches Prometheus scope_name labels and
// PolicyConflict.TargetKey().
func (k InFlightScopeKey) ScopeName() string {
	if k.Namespace != "" {
		return k.Namespace + "/" + k.Name
	}
	return k.Name
}

// String returns a canonical, collision-free string representation suitable for
// timer keying, map indexing, and diagnostics (e.g. "LocalQueue:team-a/lq-1" or
// "ClusterQueue:shared").
func (k InFlightScopeKey) String() string {
	return string(k.Kind) + ":" + k.ScopeName()
}

// ScopedInFlightPolicy binds a single WalltimePolicy's spec.inFlightLimit rules
// to the concrete target object (Scope) it governs.
type ScopedInFlightPolicy struct {
	PolicyName         string
	Scope              InFlightScopeKey
	EnforcementMode    kueuealpha.EnforcementMode
	Limits             []kueuealpha.ResourceTimeLimit
	DurationMaxSeconds *int32
}

// EffectiveEnforcementMode returns the normalized enforcement mode for the
// policy, defaulting fail-closed to Enforce when unset.
func (p ScopedInFlightPolicy) EffectiveEnforcementMode() kueuealpha.EnforcementMode {
	if p.EnforcementMode == kueuealpha.EnforcementModeAudit {
		return kueuealpha.EnforcementModeAudit
	}
	return kueuealpha.EnforcementModeEnforce
}

// Clone returns a defensive copy of p.
func (p ScopedInFlightPolicy) Clone() ScopedInFlightPolicy {
	cp := ScopedInFlightPolicy{
		PolicyName:      p.PolicyName,
		Scope:           p.Scope,
		EnforcementMode: p.EffectiveEnforcementMode(),
	}
	if len(p.Limits) > 0 {
		cp.Limits = make([]kueuealpha.ResourceTimeLimit, len(p.Limits))
		copy(cp.Limits, p.Limits)
	}
	if p.DurationMaxSeconds != nil {
		v := *p.DurationMaxSeconds
		cp.DurationMaxSeconds = &v
	}
	return cp
}

// PolicyTarget identifies a concrete Kueue object and its labels for pure
// in-memory policy matching without Kubernetes API I/O.
type PolicyTarget struct {
	Scope  InFlightScopeKey
	Labels map[string]string
}

// ResolveScopedInFlightPolicies purely matches policies against the ordered
// target chain (typically LocalQueue -> ClusterQueue -> Cohort ancestors ->
// WorkloadPriorityClass) using KEP 1A's MatchesTarget/matchPolicies rules.
//
// Each matched target whose WalltimePolicy configures spec.inFlightLimit
// receives an independent ScopedInFlightPolicy keyed by that target's concrete
// InFlightScopeKey (ensuring targetSelector matches never share a budget).
// Overlapping matches on the same target are reported in conflicts and omitted
// from the returned policies (matching KEP 1A fail-closed semantics).
func ResolveScopedInFlightPolicies(
	policies []kueuealpha.WalltimePolicy,
	targets []PolicyTarget,
) ([]ScopedInFlightPolicy, []PolicyConflict, error) {
	if len(targets) == 0 {
		return nil, nil, nil
	}

	var (
		resolved  []ScopedInFlightPolicy
		conflicts []PolicyConflict
	)

	for _, target := range targets {
		scope := NewInFlightScopeKey(target.Scope.Kind, target.Scope.Namespace, target.Scope.Name)
		if !scope.Valid() {
			return nil, nil, fmt.Errorf("invalid in-flight policy target scope %q", target.Scope.String())
		}
		matched, conflict, err := matchPolicies(policies, scope.Kind, scope.Namespace, scope.Name, target.Labels)
		if err != nil {
			return nil, nil, err
		}
		if conflict != nil {
			conflicts = append(conflicts, *conflict)
			continue
		}
		if len(matched) == 1 {
			if binding, ok := buildScopedInFlightPolicy(&matched[0], scope); ok {
				resolved = append(resolved, binding)
			}
		}
	}

	return resolved, conflicts, nil
}

func buildScopedInFlightPolicy(policy *kueuealpha.WalltimePolicy, scope InFlightScopeKey) (ScopedInFlightPolicy, bool) {
	if policy == nil || len(policy.Spec.InFlightLimit) == 0 {
		return ScopedInFlightPolicy{}, false
	}

	resolvedScope := NewInFlightScopeKey(scope.Kind, scope.Namespace, scope.Name)
	if !resolvedScope.Valid() && policy.Spec.TargetRef != nil {
		ns := ""
		if policy.Spec.TargetRef.Namespace != nil {
			ns = *policy.Spec.TargetRef.Namespace
		}
		resolvedScope = NewInFlightScopeKey(policy.Spec.TargetRef.Kind, ns, policy.Spec.TargetRef.Name)
	}

	limits := make([]kueuealpha.ResourceTimeLimit, len(policy.Spec.InFlightLimit))
	copy(limits, policy.Spec.InFlightLimit)
	slices.SortFunc(limits, func(a, b kueuealpha.ResourceTimeLimit) int {
		return strings.Compare(string(a.Name), string(b.Name))
	})

	var durMax *int32
	if policy.Spec.Duration != nil && policy.Spec.Duration.MaxSeconds != nil {
		v := *policy.Spec.Duration.MaxSeconds
		durMax = &v
	}

	return ScopedInFlightPolicy{
		PolicyName:         policy.Name,
		Scope:              resolvedScope,
		EnforcementMode:    normalizeEnforcementMode(policy.Spec.EnforcementMode),
		Limits:             limits,
		DurationMaxSeconds: durMax,
	}, true
}
