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
	"errors"
	"fmt"
	"slices"
	"strings"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"

	kueuealpha "sigs.k8s.io/kueue/apis/kueue/v1alpha1"
	"sigs.k8s.io/kueue/pkg/controller/constants"
)

// ErrPolicyConflict indicates that multiple WalltimePolicies match the same target object.
var ErrPolicyConflict = errors.New(constants.PolicyConflictCondition)

// PolicyConflict describes an overlapping policy match where two or more
// WalltimePolicies target the same Kueue object.
type PolicyConflict struct {
	TargetKind      kueuealpha.PolicyTargetKind
	TargetNamespace string
	TargetName      string
	PolicyNames     []string
	EnforcementMode kueuealpha.EnforcementMode
}

// TargetKey returns the canonical target identifier ("<namespace>/<name>" for
// namespaced targets such as LocalQueue, or "<name>" for cluster-scoped targets).
func (c PolicyConflict) TargetKey() string {
	if c.TargetNamespace != "" {
		return c.TargetNamespace + "/" + c.TargetName
	}
	return c.TargetName
}

// EffectiveEnforcementMode returns the normalized enforcement mode for the conflict.
// An unset mode defaults fail-closed to Enforce.
func (c PolicyConflict) EffectiveEnforcementMode() kueuealpha.EnforcementMode {
	if c.EnforcementMode == kueuealpha.EnforcementModeAudit {
		return kueuealpha.EnforcementModeAudit
	}
	return kueuealpha.EnforcementModeEnforce
}

// Message returns a deterministic human-readable summary of the conflict.
func (c PolicyConflict) Message() string {
	return fmt.Sprintf("%s on %s %s: multiple WalltimePolicies match target (%s)",
		constants.PolicyConflictCondition,
		c.TargetKind,
		c.TargetKey(),
		strings.Join(c.PolicyNames, ", "),
	)
}

// PolicyConflictError is returned by fail-closed operations that cannot produce a
// single resolved value due to one or more overlapping WalltimePolicies.
type PolicyConflictError struct {
	Conflicts []PolicyConflict
}

func (e *PolicyConflictError) Error() string {
	if len(e.Conflicts) == 0 {
		return ErrPolicyConflict.Error()
	}
	msgs := make([]string, len(e.Conflicts))
	for i, c := range e.Conflicts {
		msgs[i] = c.Message()
	}
	return strings.Join(msgs, "; ")
}

func (e *PolicyConflictError) Unwrap() error {
	return ErrPolicyConflict
}

// normalizeEnforcementMode returns EnforcementModeAudit when explicitly set to Audit,
// and EnforcementModeEnforce otherwise (matching +kubebuilder:default=Enforce).
func normalizeEnforcementMode(mode *kueuealpha.EnforcementMode) kueuealpha.EnforcementMode {
	if mode != nil && *mode == kueuealpha.EnforcementModeAudit {
		return kueuealpha.EnforcementModeAudit
	}
	return kueuealpha.EnforcementModeEnforce
}

// MatchesTarget reports whether policy targets the specified Kueue object via
// either spec.targetRef or spec.targetSelector.
//
// It is pure (zero I/O, zero clocks) and returns an error if policy is nil,
// sets both targetRef and targetSelector, or specifies an invalid labelSelector.
func MatchesTarget(
	policy *kueuealpha.WalltimePolicy,
	targetKind kueuealpha.PolicyTargetKind,
	targetNamespace, targetName string,
	targetLabels map[string]string,
) (bool, error) {
	if policy == nil {
		return false, errors.New("walltime policy must not be nil")
	}

	hasRef := policy.Spec.TargetRef != nil
	hasSel := policy.Spec.TargetSelector != nil
	if hasRef && hasSel {
		return false, fmt.Errorf("walltime policy %q has both targetRef and targetSelector set", policy.Name)
	}
	if !hasRef && !hasSel {
		return false, nil
	}

	if hasRef {
		return matchesTargetRef(policy.Spec.TargetRef, targetKind, targetNamespace, targetName), nil
	}

	return matchesTargetSelector(policy.Name, policy.Spec.TargetSelector, targetKind, targetLabels)
}

func matchesTargetRef(
	ref *kueuealpha.PolicyTargetReference,
	targetKind kueuealpha.PolicyTargetKind,
	targetNamespace, targetName string,
) bool {
	if ref.Kind != targetKind {
		return false
	}
	if ref.Name == "" || ref.Name != targetName {
		return false
	}
	if ref.Kind == kueuealpha.PolicyTargetKindLocalQueue {
		if ref.Namespace == nil || *ref.Namespace == "" {
			return false
		}
		return *ref.Namespace == targetNamespace
	}
	// Cluster-scoped target kinds must not set namespace.
	if ref.Namespace != nil && *ref.Namespace != "" {
		return false
	}
	return targetNamespace == ""
}

func matchesTargetSelector(
	policyName string,
	sel *kueuealpha.PolicyTargetSelector,
	targetKind kueuealpha.PolicyTargetKind,
	targetLabels map[string]string,
) (bool, error) {
	if sel.Kind != targetKind {
		return false, nil
	}
	selector, err := metav1.LabelSelectorAsSelector(&sel.LabelSelector)
	if err != nil {
		return false, fmt.Errorf("walltime policy %q has invalid targetSelector: %w", policyName, err)
	}
	return selector.Matches(labels.Set(targetLabels)), nil
}

// matchPolicies evaluates all policies against a target object, returning the
// matched policies (sorted by policy name) and a non-nil PolicyConflict when
// two or more policies match the same target.
func matchPolicies(
	policies []kueuealpha.WalltimePolicy,
	targetKind kueuealpha.PolicyTargetKind,
	targetNamespace, targetName string,
	targetLabels map[string]string,
) ([]kueuealpha.WalltimePolicy, *PolicyConflict, error) {
	var matched []kueuealpha.WalltimePolicy
	for i := range policies {
		ok, err := MatchesTarget(&policies[i], targetKind, targetNamespace, targetName, targetLabels)
		if err != nil {
			return nil, nil, err
		}
		if ok {
			matched = append(matched, policies[i])
		}
	}

	if len(matched) == 0 {
		return nil, nil, nil
	}

	slices.SortFunc(matched, func(a, b kueuealpha.WalltimePolicy) int {
		return strings.Compare(a.Name, b.Name)
	})

	if len(matched) == 1 {
		return matched, nil, nil
	}

	names := make([]string, len(matched))
	mode := kueuealpha.EnforcementModeAudit
	for i := range matched {
		names[i] = matched[i].Name
		if normalizeEnforcementMode(matched[i].Spec.EnforcementMode) == kueuealpha.EnforcementModeEnforce {
			mode = kueuealpha.EnforcementModeEnforce
		}
	}

	conflict := &PolicyConflict{
		TargetKind:      targetKind,
		TargetNamespace: targetNamespace,
		TargetName:      targetName,
		PolicyNames:     names,
		EnforcementMode: mode,
	}
	return matched, conflict, nil
}

// DetectTargetConflicts identifies whether two or more policies in policies
// match the same target object via targetRef or overlapping targetSelector.
// It returns nil when zero or one policy matches.
func DetectTargetConflicts(
	policies []kueuealpha.WalltimePolicy,
	targetKind kueuealpha.PolicyTargetKind,
	targetNamespace, targetName string,
	targetLabels map[string]string,
) (*PolicyConflict, error) {
	_, conflict, err := matchPolicies(policies, targetKind, targetNamespace, targetName, targetLabels)
	return conflict, err
}
