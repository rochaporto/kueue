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
	"strings"
	"time"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/util/validation/field"
	"k8s.io/utils/ptr"

	kueue "sigs.k8s.io/kueue/apis/kueue/v1beta2"
	controllerconstants "sigs.k8s.io/kueue/pkg/controller/constants"
)

// TargetObject describes a single Kueue object that a WalltimePolicy may match.
type TargetObject struct {
	Kind      kueue.PolicyTargetKind
	Namespace string
	Name      string
	Labels    map[string]string
}

// Key returns the canonical identifier for the target object.
func (t TargetObject) Key() string {
	return TargetKey(t.Kind, t.Namespace, t.Name)
}

// TargetKey returns the canonical string key for a target scope.
func TargetKey(kind kueue.PolicyTargetKind, namespace, name string) string {
	if kind == kueue.PolicyTargetKindLocalQueue {
		return fmt.Sprintf("%s/%s/%s", kind, namespace, name)
	}
	return fmt.Sprintf("%s/%s", kind, name)
}

// TargetHierarchy represents the full policy lookup chain for a workload or job.
type TargetHierarchy struct {
	WorkloadPriorityClass *TargetObject
	LocalQueue            *TargetObject
	ClusterQueue          *TargetObject
	// Cohorts are ordered from most specific (direct parent Cohort of ClusterQueue)
	// to root Cohort.
	Cohorts []TargetObject
}

// PolicySource records which WalltimePolicy and target tier supplied a limit.
type PolicySource struct {
	PolicyName string
	Mode       kueue.EnforcementMode
	TargetKind kueue.PolicyTargetKind
	TargetKey  string
}

// BoundDuration pairs a resolved duration with the policy that governed it.
type BoundDuration struct {
	Duration time.Duration
	Source   PolicySource
}

// ConflictRecord records multiple policies matching the same target object.
type ConflictRecord struct {
	TargetKey   string
	PolicyNames []string
	// Enforced is true if at least one conflicting policy uses EnforcementModeEnforce.
	Enforced bool
}

// ScopedInFlightLimit binds an inFlightLimit map to a specific matched target scope.
type ScopedInFlightLimit struct {
	ScopeKind      kueue.PolicyTargetKind
	ScopeNamespace string
	ScopeName      string
	PolicyName     string
	Mode           kueue.EnforcementMode
	Limits         map[corev1.ResourceName]time.Duration
}

// ScopeKey returns the canonical key for the scope.
func (s ScopedInFlightLimit) ScopeKey() string {
	return TargetKey(s.ScopeKind, s.ScopeNamespace, s.ScopeName)
}

// EffectivePolicy holds the resolved, deterministic walltime policy constraints
// for a single workload across its entire TargetHierarchy.
type EffectivePolicy struct {
	Conflicts []ConflictRecord

	// Enforced limits (only populated from EnforcementModeEnforce policies).
	Default         *BoundDuration
	Max             *BoundDuration
	GracePeriod     *BoundDuration
	WarningLeadTime *BoundDuration
	MaxPerJob       map[corev1.ResourceName]BoundDuration

	// Audit-only limits (populated from EnforcementModeAudit policies for warnings/metrics).
	AuditDefault     *BoundDuration
	AuditMax         *BoundDuration
	AuditGracePeriod *BoundDuration
	AuditMaxPerJob   map[corev1.ResourceName]BoundDuration

	// InFlightLimits includes both Enforce and Audit policies; callers inspect Mode.
	InFlightLimits []ScopedInFlightLimit
}

// DecisionRecord captures a policy decision for Prometheus metrics reporting.
type DecisionRecord struct {
	Policy string
	Mode   kueue.EnforcementMode
	Action string
	Reason string
}

// ValidationResult is the outcome of static walltime policy validation.
type ValidationResult struct {
	Warnings  []string
	Decisions []DecisionRecord
	Errors    field.ErrorList
}

// EffectiveEnforcementMode returns the policy's enforcement mode, defaulting to Enforce.
func EffectiveEnforcementMode(p *kueue.WalltimePolicy) kueue.EnforcementMode {
	if p.Spec.EnforcementMode != nil && *p.Spec.EnforcementMode == kueue.EnforcementModeAudit {
		return kueue.EnforcementModeAudit
	}
	return kueue.EnforcementModeEnforce
}

// PolicyMatchesTarget reports whether policy p matches target t.
func PolicyMatchesTarget(p *kueue.WalltimePolicy, t TargetObject) bool {
	if p.Spec.TargetRef != nil {
		ref := p.Spec.TargetRef
		if ref.Kind != t.Kind || ref.Name != t.Name {
			return false
		}
		if ref.Kind == kueue.PolicyTargetKindLocalQueue {
			return ptr.Deref(ref.Namespace, "") == t.Namespace
		}
		return true
	}
	if p.Spec.TargetSelector != nil {
		sel := p.Spec.TargetSelector
		if sel.Kind != t.Kind || (len(sel.LabelSelector.MatchLabels) == 0 && len(sel.LabelSelector.MatchExpressions) == 0) {
			return false
		}
		parsed, err := metav1.LabelSelectorAsSelector(&sel.LabelSelector)
		if err != nil {
			return false
		}
		return parsed.Matches(labels.Set(t.Labels))
	}
	return false
}

// MatchPolicies returns all policies matching target t, sorted by policy name for determinism.
func MatchPolicies(policies []*kueue.WalltimePolicy, t TargetObject) []*kueue.WalltimePolicy {
	var matched []*kueue.WalltimePolicy
	for _, p := range policies {
		if PolicyMatchesTarget(p, t) {
			matched = append(matched, p)
		}
	}
	slices.SortFunc(matched, func(a, b *kueue.WalltimePolicy) int {
		return strings.Compare(a.Name, b.Name)
	})
	return matched
}

// DetectConflicts computes, for each policy name, the sorted list of canonical target keys
// where at least one other policy also matches the same target object, as well as the total
// matched target count per policy.
func DetectConflicts(policies []*kueue.WalltimePolicy, targets []TargetObject) (matchedCounts map[string]int32, conflictsByPolicy map[string][]string) {
	matchedCounts = make(map[string]int32, len(policies))
	conflictsByPolicy = make(map[string][]string, len(policies))

	for _, t := range targets {
		matched := MatchPolicies(policies, t)
		for _, p := range matched {
			matchedCounts[p.Name]++
		}
		if len(matched) > 1 {
			key := t.Key()
			for _, p := range matched {
				conflictsByPolicy[p.Name] = append(conflictsByPolicy[p.Name], key)
			}
		}
	}
	for name := range conflictsByPolicy {
		slices.Sort(conflictsByPolicy[name])
	}
	return matchedCounts, conflictsByPolicy
}

// ResolveEffectivePolicy evaluates all policies matching any object in hierarchy and
// computes the deterministic effective limits according to KEP 1 precedence rules.
func ResolveEffectivePolicy(policies []*kueue.WalltimePolicy, hierarchy TargetHierarchy) *EffectivePolicy {
	eff := &EffectivePolicy{
		MaxPerJob:      make(map[corev1.ResourceName]BoundDuration),
		AuditMaxPerJob: make(map[corev1.ResourceName]BoundDuration),
	}

	type tierEntry struct {
		target TargetObject
		policy *kueue.WalltimePolicy
	}

	// Build ordered list from most specific to least specific:
	// WorkloadPriorityClass -> LocalQueue -> ClusterQueue -> Cohort (child -> root).
	var orderedTargets []TargetObject
	if hierarchy.WorkloadPriorityClass != nil {
		orderedTargets = append(orderedTargets, *hierarchy.WorkloadPriorityClass)
	}
	if hierarchy.LocalQueue != nil {
		orderedTargets = append(orderedTargets, *hierarchy.LocalQueue)
	}
	if hierarchy.ClusterQueue != nil {
		orderedTargets = append(orderedTargets, *hierarchy.ClusterQueue)
	}
	orderedTargets = append(orderedTargets, hierarchy.Cohorts...)

	var resolved []tierEntry
	overridePartitionMax := false
	auditOverridePartitionMax := false

	for _, target := range orderedTargets {
		matched := MatchPolicies(policies, target)
		if len(matched) == 0 {
			continue
		}
		if len(matched) > 1 {
			names := make([]string, 0, len(matched))
			enforced := false
			for _, p := range matched {
				names = append(names, p.Name)
				if EffectiveEnforcementMode(p) == kueue.EnforcementModeEnforce {
					enforced = true
				}
			}
			eff.Conflicts = append(eff.Conflicts, ConflictRecord{
				TargetKey:   target.Key(),
				PolicyNames: names,
				Enforced:    enforced,
			})
			// Fail closed on conflict for this tier: do not silently merge.
			continue
		}
		p := matched[0]
		resolved = append(resolved, tierEntry{target: target, policy: p})
		if target.Kind == kueue.PolicyTargetKindWorkloadPriorityClass && p.Spec.Duration != nil &&
			ptr.Deref(p.Spec.Duration.OverridePartitionMax, kueue.PartitionMaxOverrideNever) == kueue.PartitionMaxOverrideAllow {
			if EffectiveEnforcementMode(p) == kueue.EnforcementModeEnforce {
				overridePartitionMax = true
			} else {
				auditOverridePartitionMax = true
			}
		}
	}

	for _, item := range resolved {
		p := item.policy
		mode := EffectiveEnforcementMode(p)
		src := PolicySource{
			PolicyName: p.Name,
			Mode:       mode,
			TargetKind: item.target.Kind,
			TargetKey:  item.target.Key(),
		}

		if p.Spec.Duration != nil {
			d := p.Spec.Duration
			// DefaultTime: most specific wins (already ordered most -> least specific).
			if d.DefaultSeconds != nil && *d.DefaultSeconds > 0 {
				dur := time.Duration(*d.DefaultSeconds) * time.Second
				if mode == kueue.EnforcementModeEnforce && eff.Default == nil {
					eff.Default = &BoundDuration{Duration: dur, Source: src}
				} else if mode == kueue.EnforcementModeAudit && eff.AuditDefault == nil {
					eff.AuditDefault = &BoundDuration{Duration: dur, Source: src}
				}
			}

			// MaxTime / MaxWall: min across tiers, excluding ClusterQueue if QoS sets OverridePartitionMax=Allow.
			if d.MaxSeconds != nil && *d.MaxSeconds > 0 {
				dur := time.Duration(*d.MaxSeconds) * time.Second
				if mode == kueue.EnforcementModeEnforce {
					if !(item.target.Kind == kueue.PolicyTargetKindClusterQueue && overridePartitionMax) {
						if eff.Max == nil || dur < eff.Max.Duration {
							eff.Max = &BoundDuration{Duration: dur, Source: src}
						}
					}
				} else {
					if !(item.target.Kind == kueue.PolicyTargetKindClusterQueue && (overridePartitionMax || auditOverridePartitionMax)) {
						if eff.AuditMax == nil || dur < eff.AuditMax.Duration {
							eff.AuditMax = &BoundDuration{Duration: dur, Source: src}
						}
					}
				}
			}

			// GracePeriod validating ceiling: tightest (min) wins.
			if d.GracePeriodSeconds != nil && *d.GracePeriodSeconds > 0 {
				dur := time.Duration(*d.GracePeriodSeconds) * time.Second
				if mode == kueue.EnforcementModeEnforce {
					if eff.GracePeriod == nil || dur < eff.GracePeriod.Duration {
						eff.GracePeriod = &BoundDuration{Duration: dur, Source: src}
					}
				} else {
					if eff.AuditGracePeriod == nil || dur < eff.AuditGracePeriod.Duration {
						eff.AuditGracePeriod = &BoundDuration{Duration: dur, Source: src}
					}
				}
			}

			// WarningLeadTime: most specific wins (applies in both Enforce and Audit).
			if d.WarningLeadTimeSeconds != nil && *d.WarningLeadTimeSeconds > 0 && eff.WarningLeadTime == nil {
				eff.WarningLeadTime = &BoundDuration{Duration: time.Duration(*d.WarningLeadTimeSeconds) * time.Second, Source: src}
			}
		}

		// MaxPerJob: min per resource across tiers.
		for _, limit := range p.Spec.MaxPerJob {
			if limit.LimitSeconds <= 0 {
				continue
			}
			dur := time.Duration(limit.LimitSeconds) * time.Second
			if mode == kueue.EnforcementModeEnforce {
				if existing, ok := eff.MaxPerJob[limit.Name]; !ok || dur < existing.Duration {
					eff.MaxPerJob[limit.Name] = BoundDuration{Duration: dur, Source: src}
				}
			} else {
				if existing, ok := eff.AuditMaxPerJob[limit.Name]; !ok || dur < existing.Duration {
					eff.AuditMaxPerJob[limit.Name] = BoundDuration{Duration: dur, Source: src}
				}
			}
		}

		// InFlightLimit: each matched target scope is enforced independently.
		if len(p.Spec.InFlightLimit) > 0 {
			limits := make(map[corev1.ResourceName]time.Duration, len(p.Spec.InFlightLimit))
			for _, limit := range p.Spec.InFlightLimit {
				if limit.LimitSeconds > 0 {
					limits[limit.Name] = time.Duration(limit.LimitSeconds) * time.Second
				}
			}
			if len(limits) > 0 {
				eff.InFlightLimits = append(eff.InFlightLimits, ScopedInFlightLimit{
					ScopeKind:      item.target.Kind,
					ScopeNamespace: item.target.Namespace,
					ScopeName:      item.target.Name,
					PolicyName:     p.Name,
					Mode:           mode,
					Limits:         limits,
				})
			}
		}
	}

	return eff
}

// CalculateWorkloadResources computes the total requested resources across all PodSets
// (summing PodSet.Count * per-pod effective requests, matching Kubernetes Pod scheduling
// semantics for containers, initContainers, pod-level resources, and pod overhead).
func CalculateWorkloadResources(podSets []kueue.PodSet) corev1.ResourceList {
	total := make(corev1.ResourceList)
	for i := range podSets {
		ps := &podSets[i]
		if ps.Count <= 0 {
			continue
		}
		podReq := effectivePodRequests(&ps.Template.Spec)
		for resName, q := range podReq {
			scaled := q.DeepCopy()
			scaled.Mul(int64(ps.Count))
			if cur, ok := total[resName]; ok {
				cur.Add(scaled)
				total[resName] = cur
			} else {
				total[resName] = scaled
			}
		}
	}
	return total
}

func effectivePodRequests(spec *corev1.PodSpec) corev1.ResourceList {
	reqs := make(corev1.ResourceList)
	if spec.Resources != nil && len(spec.Resources.Requests) > 0 {
		for k, v := range spec.Resources.Requests {
			reqs[k] = v.DeepCopy()
		}
	} else {
		for i := range spec.Containers {
			for k, v := range spec.Containers[i].Resources.Requests {
				if cur, ok := reqs[k]; ok {
					cur.Add(v)
					reqs[k] = cur
				} else {
					reqs[k] = v.DeepCopy()
				}
			}
		}
		for i := range spec.InitContainers {
			ic := &spec.InitContainers[i]
			// Sidecar initContainers (restartPolicy=Always) add to container requests;
			// standard initContainers take max.
			if ic.RestartPolicy != nil && *ic.RestartPolicy == corev1.ContainerRestartPolicyAlways {
				for k, v := range ic.Resources.Requests {
					if cur, ok := reqs[k]; ok {
						cur.Add(v)
						reqs[k] = cur
					} else {
						reqs[k] = v.DeepCopy()
					}
				}
			} else {
				for k, v := range ic.Resources.Requests {
					if cur, ok := reqs[k]; !ok || v.Cmp(cur) > 0 {
						reqs[k] = v.DeepCopy()
					}
				}
			}
		}
	}
	for k, v := range spec.Overhead {
		if cur, ok := reqs[k]; ok {
			cur.Add(v)
			reqs[k] = cur
		} else {
			reqs[k] = v.DeepCopy()
		}
	}
	return reqs
}

// ComputeResourceSeconds computes quantity * durationSeconds in milli-resource-seconds
// using arbitrary-precision math to avoid int64 overflow on large clusters/durations.
func ComputeResourceSeconds(q resource.Quantity, durationSeconds int64) *big.Int {
	if durationSeconds <= 0 || q.Sign() <= 0 {
		return big.NewInt(0)
	}
	// q.MilliValue() is resource * 1000.
	milli := big.NewInt(q.MilliValue())
	secs := big.NewInt(durationSeconds)
	return new(big.Int).Mul(milli, secs)
}

// LimitToMilliResourceSeconds converts a resource-time duration limit (e.g., 384h = 384 * 3600 resource-seconds)
// into milli-resource-seconds (limitSeconds * 1000) for exact comparison with ComputeResourceSeconds.
func LimitToMilliResourceSeconds(limit time.Duration) *big.Int {
	limitSecs := int64(limit / time.Second)
	if limitSecs <= 0 {
		return big.NewInt(0)
	}
	return new(big.Int).Mul(big.NewInt(limitSecs), big.NewInt(1000))
}

// FormatResourceDuration formats milli-resource-seconds as a concise resource-duration string
// (e.g., "384h", "96h", "1980h").
func FormatResourceDuration(milliResourceSeconds *big.Int) string {
	if milliResourceSeconds == nil || milliResourceSeconds.Sign() <= 0 {
		return "0s"
	}
	// Divide by 1000 to get whole resource-seconds (rounding up for clarity on overages).
	thousand := big.NewInt(1000)
	secs := new(big.Int).Quo(new(big.Int).Add(milliResourceSeconds, big.NewInt(999)), thousand)
	if !secs.IsInt64() {
		return secs.String() + "s"
	}
	return FormatDuration(time.Duration(secs.Int64()) * time.Second)
}

// ValidateStaticLimits evaluates all static WalltimePolicy constraints (PolicyConflict,
// Duration.Max, Duration.GracePeriod ceiling, and MaxPerJob) against a workload/job.
func ValidateStaticLimits(
	eff *EffectivePolicy,
	requestedSeconds *int32,
	podSets []kueue.PodSet,
	labelPath *field.Path,
) ValidationResult {
	var res ValidationResult
	if eff == nil {
		return res
	}
	if labelPath == nil {
		labelPath = field.NewPath("metadata", "labels").Key(controllerconstants.MaxExecTimeSecondsLabel)
	}

	// 1. PolicyConflict check (fail closed on Enforce, warn on Audit).
	for _, conflict := range eff.Conflicts {
		policyList := strings.Join(conflict.PolicyNames, ", ")
		if conflict.Enforced {
			res.Errors = append(res.Errors, field.Forbidden(
				labelPath,
				fmt.Sprintf("conflicting WalltimePolicies [%s] match target %s", policyList, conflict.TargetKey),
			))
			res.Decisions = append(res.Decisions, DecisionRecord{
				Policy: policyList,
				Mode:   kueue.EnforcementModeEnforce,
				Action: "reject",
				Reason: "PolicyConflict",
			})
		} else {
			res.Warnings = append(res.Warnings,
				fmt.Sprintf("[Audit] conflicting WalltimePolicies [%s] match target %s", policyList, conflict.TargetKey))
			res.Decisions = append(res.Decisions, DecisionRecord{
				Policy: policyList,
				Mode:   kueue.EnforcementModeAudit,
				Action: "warn",
				Reason: "PolicyConflict",
			})
		}
	}

	// Audit-only default warning when no walltime was specified and no Enforce default ran.
	if requestedSeconds == nil && eff.Default == nil && eff.AuditDefault != nil {
		res.Warnings = append(res.Warnings, fmt.Sprintf(
			"[Audit] no walltime specified; would apply default %s (%ds) from %s policy %s",
			FormatDuration(eff.AuditDefault.Duration),
			int64(eff.AuditDefault.Duration/time.Second),
			eff.AuditDefault.Source.TargetKind,
			eff.AuditDefault.Source.PolicyName,
		))
		res.Decisions = append(res.Decisions, DecisionRecord{
			Policy: eff.AuditDefault.Source.PolicyName,
			Mode:   kueue.EnforcementModeAudit,
			Action: "default",
			Reason: "DefaultApplied",
		})
	}

	// 2. Duration.Max check.
	if requestedSeconds != nil {
		reqDur := time.Duration(*requestedSeconds) * time.Second
		if eff.Max != nil && reqDur > eff.Max.Duration {
			res.Errors = append(res.Errors, field.Forbidden(
				labelPath,
				fmt.Sprintf(
					"requested %s exceeds effective max %s (%s policy %s; use a QoS with overridePartitionMax=true or shorten walltime)",
					FormatDuration(reqDur),
					FormatDuration(eff.Max.Duration),
					eff.Max.Source.TargetKind,
					eff.Max.Source.PolicyName,
				),
			))
			res.Decisions = append(res.Decisions, DecisionRecord{
				Policy: eff.Max.Source.PolicyName,
				Mode:   kueue.EnforcementModeEnforce,
				Action: "reject",
				Reason: "MaxDurationExceeded",
			})
		}
		if eff.AuditMax != nil && reqDur > eff.AuditMax.Duration {
			res.Warnings = append(res.Warnings, fmt.Sprintf(
				"[Audit] requested %s exceeds max %s (%s policy %s)",
				FormatDuration(reqDur),
				FormatDuration(eff.AuditMax.Duration),
				eff.AuditMax.Source.TargetKind,
				eff.AuditMax.Source.PolicyName,
			))
			res.Decisions = append(res.Decisions, DecisionRecord{
				Policy: eff.AuditMax.Source.PolicyName,
				Mode:   kueue.EnforcementModeAudit,
				Action: "reject",
				Reason: "MaxDurationExceeded",
			})
		}
	}

	// 3. GracePeriod validating ceiling (never mutates PodSpecs).
	for i := range podSets {
		ps := &podSets[i]
		if ps.Template.Spec.TerminationGracePeriodSeconds == nil {
			continue
		}
		graceDur := time.Duration(*ps.Template.Spec.TerminationGracePeriodSeconds) * time.Second
		if eff.GracePeriod != nil && graceDur > eff.GracePeriod.Duration {
			res.Errors = append(res.Errors, field.Forbidden(
				field.NewPath("spec", "podSets").Index(i).Child("template", "spec", "terminationGracePeriodSeconds"),
				fmt.Sprintf(
					"terminationGracePeriodSeconds %s exceeds gracePeriod ceiling %s (%s policy %s)",
					FormatDuration(graceDur),
					FormatDuration(eff.GracePeriod.Duration),
					eff.GracePeriod.Source.TargetKind,
					eff.GracePeriod.Source.PolicyName,
				),
			))
			res.Decisions = append(res.Decisions, DecisionRecord{
				Policy: eff.GracePeriod.Source.PolicyName,
				Mode:   kueue.EnforcementModeEnforce,
				Action: "reject",
				Reason: "GracePeriodExceeded",
			})
		}
		if eff.AuditGracePeriod != nil && graceDur > eff.AuditGracePeriod.Duration {
			res.Warnings = append(res.Warnings, fmt.Sprintf(
				"[Audit] podSet %q terminationGracePeriodSeconds %s exceeds gracePeriod ceiling %s (%s policy %s)",
				ps.Name,
				FormatDuration(graceDur),
				FormatDuration(eff.AuditGracePeriod.Duration),
				eff.AuditGracePeriod.Source.TargetKind,
				eff.AuditGracePeriod.Source.PolicyName,
			))
			res.Decisions = append(res.Decisions, DecisionRecord{
				Policy: eff.AuditGracePeriod.Source.PolicyName,
				Mode:   kueue.EnforcementModeAudit,
				Action: "reject",
				Reason: "GracePeriodExceeded",
			})
		}
	}

	// 4. MaxPerJob (Slurm MaxTRESMinsPerJob) check.
	if requestedSeconds != nil && (len(eff.MaxPerJob) > 0 || len(eff.AuditMaxPerJob) > 0) {
		totalResources := CalculateWorkloadResources(podSets)
		reqSecs := int64(*requestedSeconds)

		// Deterministic iteration order over resource names.
		resNames := make([]string, 0, len(eff.MaxPerJob))
		for k := range eff.MaxPerJob {
			resNames = append(resNames, string(k))
		}
		slices.Sort(resNames)

		for _, name := range resNames {
			resName := corev1.ResourceName(name)
			bound := eff.MaxPerJob[resName]
			q, ok := totalResources[resName]
			if !ok || q.Sign() <= 0 {
				continue
			}
			requestedRT := ComputeResourceSeconds(q, reqSecs)
			limitRT := LimitToMilliResourceSeconds(bound.Duration)
			if requestedRT.Cmp(limitRT) > 0 {
				res.Errors = append(res.Errors, field.Forbidden(
					labelPath,
					fmt.Sprintf(
						"requested %s resource-time %s (%s * %s) exceeds maxPerJob limit %s (%s policy %s)",
						resName,
						FormatResourceDuration(requestedRT),
						q.String(),
						FormatDuration(time.Duration(reqSecs)*time.Second),
						FormatDuration(bound.Duration),
						bound.Source.TargetKind,
						bound.Source.PolicyName,
					),
				))
				res.Decisions = append(res.Decisions, DecisionRecord{
					Policy: bound.Source.PolicyName,
					Mode:   kueue.EnforcementModeEnforce,
					Action: "reject",
					Reason: "MaxPerJobExceeded",
				})
			}
		}

		auditResNames := make([]string, 0, len(eff.AuditMaxPerJob))
		for k := range eff.AuditMaxPerJob {
			auditResNames = append(auditResNames, string(k))
		}
		slices.Sort(auditResNames)

		for _, name := range auditResNames {
			resName := corev1.ResourceName(name)
			bound := eff.AuditMaxPerJob[resName]
			q, ok := totalResources[resName]
			if !ok || q.Sign() <= 0 {
				continue
			}
			requestedRT := ComputeResourceSeconds(q, reqSecs)
			limitRT := LimitToMilliResourceSeconds(bound.Duration)
			if requestedRT.Cmp(limitRT) > 0 {
				res.Warnings = append(res.Warnings, fmt.Sprintf(
					"[Audit] requested %s resource-time %s exceeds maxPerJob limit %s (%s policy %s)",
					resName,
					FormatResourceDuration(requestedRT),
					FormatDuration(bound.Duration),
					bound.Source.TargetKind,
					bound.Source.PolicyName,
				))
				res.Decisions = append(res.Decisions, DecisionRecord{
					Policy: bound.Source.PolicyName,
					Mode:   kueue.EnforcementModeAudit,
					Action: "reject",
					Reason: "MaxPerJobExceeded",
				})
			}
		}
	}

	return res
}
