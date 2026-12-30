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
	"slices"
	"strings"

	corev1 "k8s.io/api/core/v1"

	kueuealpha "sigs.k8s.io/kueue/apis/kueue/v1alpha1"
)

// PolicyHierarchy holds the resolved single-match WalltimePolicies and any
// target-level PolicyConflicts along a workload's Kueue hierarchy.
//
// Cohorts must be ordered from nearest (the ClusterQueue's direct Cohort) to
// farthest (the root Cohort), i.e., child -> parent -> ... -> root.
type PolicyHierarchy struct {
	// Cohorts contains matched policies for Cohort ancestors ordered child -> root.
	// Nil entries are ignored.
	Cohorts []*kueuealpha.WalltimePolicy

	// ClusterQueue is the matched policy for the workload's ClusterQueue, if any.
	ClusterQueue *kueuealpha.WalltimePolicy

	// LocalQueue is the matched policy for the workload's LocalQueue, if any.
	LocalQueue *kueuealpha.WalltimePolicy

	// WorkloadPriorityClass is the matched policy for the workload's
	// WorkloadPriorityClass, if any.
	WorkloadPriorityClass *kueuealpha.WalltimePolicy

	// Conflicts records overlapping target matches detected across any tier.
	Conflicts []PolicyConflict
}

// PolicySource identifies the WalltimePolicy, target tier, and normalized
// enforcement mode that produced a resolved effective value.
type PolicySource struct {
	PolicyName      string
	TargetKind      kueuealpha.PolicyTargetKind
	EnforcementMode kueuealpha.EnforcementMode
}

// EffectiveDurationValue pairs a resolved duration value in seconds with its
// governing policy provenance.
type EffectiveDurationValue struct {
	Seconds int32
	Source  PolicySource
}

// EffectiveResourceTimeLimit pairs a resolved per-job resource-time ceiling
// (in resource-seconds) with its governing policy provenance.
type EffectiveResourceTimeLimit struct {
	Resource     corev1.ResourceName
	LimitSeconds int64
	Source       PolicySource
}

type resolvedPolicyLayer struct {
	defaultSeconds         *EffectiveDurationValue
	maxSeconds             *EffectiveDurationValue
	gracePeriodSeconds     *EffectiveDurationValue
	warningLeadTimeSeconds *EffectiveDurationValue
	overridePartitionMax   bool
	maxPerJob              []EffectiveResourceTimeLimit
	inFlightLimitPolicies  []PolicySource
}

// EffectivePolicy is the immutable result of composing a PolicyHierarchy across
// Cohort ancestors, ClusterQueue, LocalQueue, and WorkloadPriorityClass tiers.
type EffectivePolicy struct {
	// HasPolicies reports whether at least one policy matched or conflicted in
	// the hierarchy.
	HasPolicies bool

	// EnforcementMode is the overall effective mode across matched policies and
	// conflicts: empty if HasPolicies is false, Audit if all participating policies
	// are Audit, or Enforce if any participating policy is Enforce.
	EnforcementMode kueuealpha.EnforcementMode

	// DefaultSeconds is the most specific duration.defaultSeconds resolved in order:
	// WorkloadPriorityClass -> LocalQueue -> ClusterQueue -> Cohort (child -> root).
	DefaultSeconds *EffectiveDurationValue

	// MaxSeconds is the tightest effective duration.maxSeconds across all tiers.
	// When OverridePartitionMax is true, ClusterQueue.maxSeconds is excluded
	// (Slurm OverPartQOS semantics).
	MaxSeconds *EffectiveDurationValue

	// GracePeriodSeconds is the tightest validating ceiling on
	// PodSpec.terminationGracePeriodSeconds across all tiers.
	GracePeriodSeconds *EffectiveDurationValue

	// WarningLeadTimeSeconds is the most specific pre-expiry warning lead time
	// resolved in order: WorkloadPriorityClass -> LocalQueue -> ClusterQueue -> Cohort (child -> root).
	WarningLeadTimeSeconds *EffectiveDurationValue

	// OverridePartitionMax is true when the WorkloadPriorityClass policy sets
	// duration.overridePartitionMax=Allow.
	OverridePartitionMax bool

	// MaxPerJob holds the tightest per-job resource-time ceiling for each
	// configured resource across all tiers, sorted deterministically by Resource.
	MaxPerJob []EffectiveResourceTimeLimit

	// InFlightLimitPolicies lists governing policies that configure spec.inFlightLimit
	// across the hierarchy (ordered by specificity: WPC -> LQ -> CQ -> Cohort).
	InFlightLimitPolicies []PolicySource

	// Conflicts holds defensive copies of any target-level policy conflicts.
	Conflicts []PolicyConflict

	// composed marks whether this EffectivePolicy was created by ResolveEffectivePolicy.
	composed bool

	// enforceLayer holds the composed limits strictly from Enforce-mode policies so
	// Audit-mode policies can neither strengthen nor weaken Enforce decisions.
	enforceLayer resolvedPolicyLayer
}

// HasConflicts reports whether any target-level policy conflict was recorded.
func (e EffectivePolicy) HasConflicts() bool {
	return len(e.Conflicts) > 0
}

// MaxPerJobLimit looks up the resolved per-job resource-time ceiling for resourceName.
func (e EffectivePolicy) MaxPerJobLimit(resourceName corev1.ResourceName) (EffectiveResourceTimeLimit, bool) {
	for _, lim := range e.MaxPerJob {
		if lim.Resource == resourceName {
			return lim, true
		}
	}
	return EffectiveResourceTimeLimit{}, false
}

type tierEntry struct {
	kind   kueuealpha.PolicyTargetKind
	policy *kueuealpha.WalltimePolicy
	mode   kueuealpha.EnforcementMode
}

// ResolveEffectivePolicy purely composes Cohort ancestors, ClusterQueue,
// LocalQueue, and WorkloadPriorityClass policies into an immutable EffectivePolicy
// according to KEP 1A precedence rules.
func ResolveEffectivePolicy(h PolicyHierarchy) EffectivePolicy {
	entries := collectOrderedEntries(h)
	conflicts := cloneConflicts(h.Conflicts)

	if len(entries) == 0 && len(conflicts) == 0 {
		return EffectivePolicy{composed: true}
	}

	overallMode := kueuealpha.EnforcementModeAudit
	for _, entry := range entries {
		if entry.mode == kueuealpha.EnforcementModeEnforce {
			overallMode = kueuealpha.EnforcementModeEnforce
			break
		}
	}
	if overallMode != kueuealpha.EnforcementModeEnforce {
		for _, c := range conflicts {
			if c.EffectiveEnforcementMode() == kueuealpha.EnforcementModeEnforce {
				overallMode = kueuealpha.EnforcementModeEnforce
				break
			}
		}
	}

	allLayer := composeLayer(entries, false)
	enforceLayer := composeLayer(entries, true)

	return EffectivePolicy{
		HasPolicies:            true,
		EnforcementMode:        overallMode,
		DefaultSeconds:         allLayer.defaultSeconds,
		MaxSeconds:             allLayer.maxSeconds,
		GracePeriodSeconds:     allLayer.gracePeriodSeconds,
		WarningLeadTimeSeconds: allLayer.warningLeadTimeSeconds,
		OverridePartitionMax:   allLayer.overridePartitionMax,
		MaxPerJob:              allLayer.maxPerJob,
		InFlightLimitPolicies:  allLayer.inFlightLimitPolicies,
		Conflicts:              conflicts,
		composed:               true,
		enforceLayer:           enforceLayer,
	}
}

// collectOrderedEntries flattens the hierarchy in specificity order (most
// specific -> least specific):
// WorkloadPriorityClass -> LocalQueue -> ClusterQueue -> Cohort (child -> root).
func collectOrderedEntries(h PolicyHierarchy) []tierEntry {
	entries := make([]tierEntry, 0, 3+len(h.Cohorts))
	appendEntry := func(kind kueuealpha.PolicyTargetKind, p *kueuealpha.WalltimePolicy) {
		if p == nil {
			return
		}
		entries = append(entries, tierEntry{
			kind:   kind,
			policy: p,
			mode:   normalizeEnforcementMode(p.Spec.EnforcementMode),
		})
	}

	appendEntry(kueuealpha.PolicyTargetKindWorkloadPriorityClass, h.WorkloadPriorityClass)
	appendEntry(kueuealpha.PolicyTargetKindLocalQueue, h.LocalQueue)
	appendEntry(kueuealpha.PolicyTargetKindClusterQueue, h.ClusterQueue)
	for _, cohortPolicy := range h.Cohorts {
		appendEntry(kueuealpha.PolicyTargetKindCohort, cohortPolicy)
	}
	return entries
}

func composeLayer(entries []tierEntry, enforceOnly bool) resolvedPolicyLayer {
	var layer resolvedPolicyLayer

	// Determine OverPartQOS (overridePartitionMax=Allow) strictly from WorkloadPriorityClass.
	for _, entry := range entries {
		if enforceOnly && entry.mode != kueuealpha.EnforcementModeEnforce {
			continue
		}
		if entry.kind == kueuealpha.PolicyTargetKindWorkloadPriorityClass &&
			entry.policy.Spec.Duration != nil &&
			entry.policy.Spec.Duration.OverridePartitionMax != nil &&
			*entry.policy.Spec.Duration.OverridePartitionMax == kueuealpha.PartitionMaxOverrideAllow {
			layer.overridePartitionMax = true
			break
		}
	}

	maxPerJobMap := make(map[corev1.ResourceName]EffectiveResourceTimeLimit)

	for _, entry := range entries {
		if enforceOnly && entry.mode != kueuealpha.EnforcementModeEnforce {
			continue
		}
		src := PolicySource{
			PolicyName:      entry.policy.Name,
			TargetKind:      entry.kind,
			EnforcementMode: entry.mode,
		}

		if dur := entry.policy.Spec.Duration; dur != nil {
			if dur.DefaultSeconds != nil && layer.defaultSeconds == nil {
				layer.defaultSeconds = &EffectiveDurationValue{
					Seconds: *dur.DefaultSeconds,
					Source:  src,
				}
			}
			if dur.WarningLeadTimeSeconds != nil && layer.warningLeadTimeSeconds == nil {
				layer.warningLeadTimeSeconds = &EffectiveDurationValue{
					Seconds: *dur.WarningLeadTimeSeconds,
					Source:  src,
				}
			}
			if dur.MaxSeconds != nil {
				if !layer.overridePartitionMax || entry.kind != kueuealpha.PolicyTargetKindClusterQueue {
					if layer.maxSeconds == nil || *dur.MaxSeconds < layer.maxSeconds.Seconds {
						layer.maxSeconds = &EffectiveDurationValue{
							Seconds: *dur.MaxSeconds,
							Source:  src,
						}
					}
				}
			}
			if dur.GracePeriodSeconds != nil {
				if layer.gracePeriodSeconds == nil || *dur.GracePeriodSeconds < layer.gracePeriodSeconds.Seconds {
					layer.gracePeriodSeconds = &EffectiveDurationValue{
						Seconds: *dur.GracePeriodSeconds,
						Source:  src,
					}
				}
			}
		}

		for _, rtl := range entry.policy.Spec.MaxPerJob {
			existing, exists := maxPerJobMap[rtl.Name]
			if !exists || rtl.LimitSeconds < existing.LimitSeconds {
				maxPerJobMap[rtl.Name] = EffectiveResourceTimeLimit{
					Resource:     rtl.Name,
					LimitSeconds: rtl.LimitSeconds,
					Source:       src,
				}
			}
		}

		if len(entry.policy.Spec.InFlightLimit) > 0 {
			layer.inFlightLimitPolicies = append(layer.inFlightLimitPolicies, src)
		}
	}

	if len(maxPerJobMap) > 0 {
		layer.maxPerJob = make([]EffectiveResourceTimeLimit, 0, len(maxPerJobMap))
		for _, lim := range maxPerJobMap {
			layer.maxPerJob = append(layer.maxPerJob, lim)
		}
		slices.SortFunc(layer.maxPerJob, func(a, b EffectiveResourceTimeLimit) int {
			return strings.Compare(string(a.Resource), string(b.Resource))
		})
	}

	return layer
}

func cloneConflicts(conflicts []PolicyConflict) []PolicyConflict {
	if len(conflicts) == 0 {
		return nil
	}
	out := make([]PolicyConflict, len(conflicts))
	for i, c := range conflicts {
		names := append([]string(nil), c.PolicyNames...)
		slices.Sort(names)
		out[i] = PolicyConflict{
			TargetKind:      c.TargetKind,
			TargetNamespace: c.TargetNamespace,
			TargetName:      c.TargetName,
			PolicyNames:     names,
			EnforcementMode: c.EffectiveEnforcementMode(),
		}
	}
	return out
}
