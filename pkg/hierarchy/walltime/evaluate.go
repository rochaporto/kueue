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
	"math/big"
	"strings"

	"k8s.io/apimachinery/pkg/api/resource"

	kueuealpha "sigs.k8s.io/kueue/apis/kueue/v1alpha1"
	"sigs.k8s.io/kueue/pkg/controller/constants"
	utilwalltime "sigs.k8s.io/kueue/pkg/util/walltime"
)

const (
	// ActionDefault identifies a walltime defaulting decision (DefaultTime).
	ActionDefault = "default"

	// ActionReject identifies a ceiling rejection decision (MaxWall, GracePeriod, MaxTRESMinsPerJob).
	ActionReject = "reject"

	// ActionConflict identifies a PolicyConflict decision.
	ActionConflict = "conflict"

	// ActionInFlightHold identifies an in-flight resource-time quota hold decision.
	ActionInFlightHold = "in_flight_hold"

	// ReasonDefaultTime is the reason emitted when a policy default walltime is applied or audited.
	ReasonDefaultTime = "DefaultTime"

	// ReasonMaxWall is the reason emitted when a workload exceeds effective duration.maxSeconds.
	ReasonMaxWall = "MaxWall"

	// ReasonGracePeriod is the reason emitted when PodSpec terminationGracePeriodSeconds
	// exceeds effective duration.gracePeriodSeconds.
	ReasonGracePeriod = "GracePeriod"

	// ReasonMaxTRESMinsPerJob is the reason emitted when TotalResources * effective walltime
	// exceeds effective maxPerJob.
	ReasonMaxTRESMinsPerJob = "MaxTRESMinsPerJob"

	// ReasonPolicyConflict is the reason emitted when overlapping WalltimePolicies match the same target.
	ReasonPolicyConflict = constants.PolicyConflictCondition

	// ReasonInFlightWalltimeLimitExceeded is the reason emitted when a workload violates or cannot satisfy
	// a WalltimePolicy spec.inFlightLimit requirement.
	ReasonInFlightWalltimeLimitExceeded = constants.InFlightWalltimeLimitExceeded

	fieldDuration       = "duration"
	fieldGracePeriod    = "duration.gracePeriodSeconds"
	fieldMaxPerJob      = "maxPerJob"
	fieldPolicyConflict = "policy"
)

// EvaluateWorkload purely evaluates input against an EffectivePolicy using KEP 1A
// semantics (zero I/O, zero clocks):
//   - Fails closed on Enforce-mode PolicyConflicts without mutating or merging.
//   - Injects DefaultTime and emits an AdmissionResponse warning ONLY under Enforce mode.
//   - Validates MaxWall (with OverPartQOS already applied in EffectivePolicy),
//     gracePeriodSeconds (validating only; never mutating grace period), and
//     MaxTRESMinsPerJob across TotalResources * effective walltime.
//   - Keeps Audit mode strictly non-destructive: DefaultedWalltimeSeconds is nil and
//     Violations is nil, while emitting AuditFindings, [Audit] Warnings, and Audit
//     DecisionOutcome.
func EvaluateWorkload(effective EffectivePolicy, input utilwalltime.WorkloadInput) utilwalltime.EvaluationResult {
	var res utilwalltime.EvaluationResult
	if input.RequestedWalltimeSeconds != nil {
		v := *input.RequestedWalltimeSeconds
		res.EffectiveWalltimeSeconds = &v
	}

	if !hasAnyRuleOrConflict(effective) {
		res.DecisionOutcome = utilwalltime.DecisionOutcomeAllow
		return res
	}

	res.EnforcementMode = string(resolveOverallEnforcementMode(effective))

	// 1. Handle target-level PolicyConflicts.
	var enforceConflicts []PolicyConflict
	for _, c := range effective.Conflicts {
		policyLabel := strings.Join(c.PolicyNames, ",")
		if c.EffectiveEnforcementMode() == kueuealpha.EnforcementModeAudit {
			msg := fmt.Sprintf("[Audit] %s; would fail closed under Enforce mode.", c.Message())
			res.Warnings = append(res.Warnings, msg)
			res.AuditFindings = append(res.AuditFindings, utilwalltime.AuditFinding{
				PolicyName: policyLabel,
				Action:     ActionConflict,
				Reason:     ReasonPolicyConflict,
				Message:    msg,
			})
			continue
		}
		enforceConflicts = append(enforceConflicts, c)
	}

	if len(enforceConflicts) > 0 {
		for _, c := range enforceConflicts {
			res.Violations = append(res.Violations, utilwalltime.Violation{
				PolicyName: strings.Join(c.PolicyNames, ","),
				Field:      fieldPolicyConflict,
				Reason:     ReasonPolicyConflict,
				Message:    c.Message(),
			})
		}
		res.EnforcementMode = utilwalltime.EnforcementModeEnforce
		res.DecisionOutcome = utilwalltime.DecisionOutcomeDeny
		return res
	}

	enforceLayer, allLayer := extractLayers(effective)
	if len(enforceLayer.inFlightLimitPolicies) > 0 {
		res.InFlightLimitEnforced = true
		res.InFlightLimitPolicyNames = make([]string, 0, len(enforceLayer.inFlightLimitPolicies))
		for _, src := range enforceLayer.inFlightLimitPolicies {
			res.InFlightLimitPolicyNames = append(res.InFlightLimitPolicyNames, src.PolicyName)
		}
	}

	// 2. DefaultTime injection (Enforce) and non-destructive projection (Audit).
	if input.RequestedWalltimeSeconds == nil {
		if enforceLayer.defaultSeconds != nil {
			def := enforceLayer.defaultSeconds.Seconds
			defaulted := def
			effectiveSec := def
			res.DefaultedWalltimeSeconds = &defaulted
			res.EffectiveWalltimeSeconds = &effectiveSec
			res.Warnings = append(res.Warnings, formatDefaultAppliedWarning(*enforceLayer.defaultSeconds, enforceLayer.maxSeconds))
		}
		if allLayer.defaultSeconds != nil && allLayer.defaultSeconds.Source.EnforcementMode == kueuealpha.EnforcementModeAudit {
			msg := fmt.Sprintf("[Audit] no walltime specified; policy %s would apply default %s (%ds) under Enforce mode.",
				allLayer.defaultSeconds.Source.PolicyName,
				formatDurationSeconds(allLayer.defaultSeconds.Seconds),
				allLayer.defaultSeconds.Seconds,
			)
			res.Warnings = append(res.Warnings, msg)
			res.AuditFindings = append(res.AuditFindings, utilwalltime.AuditFinding{
				PolicyName: allLayer.defaultSeconds.Source.PolicyName,
				Action:     ActionDefault,
				Reason:     ReasonDefaultTime,
				Message:    msg,
			})
		}
	}

	// Enforce checks operate on the actual effective walltime (requested or Enforce-defaulted).
	enforceWalltime := res.EffectiveWalltimeSeconds
	// Audit checks project against the Audit default if the workload omitted walltime
	// (without ever mutating DefaultedWalltimeSeconds or EffectiveWalltimeSeconds).
	auditWalltime := res.EffectiveWalltimeSeconds
	if auditWalltime == nil && allLayer.defaultSeconds != nil {
		projected := allLayer.defaultSeconds.Seconds
		auditWalltime = &projected
	}

	// 3. MaxWall ceiling check.
	if enforceLayer.maxSeconds != nil && enforceWalltime != nil && *enforceWalltime > enforceLayer.maxSeconds.Seconds {
		res.Violations = append(res.Violations, utilwalltime.Violation{
			PolicyName: enforceLayer.maxSeconds.Source.PolicyName,
			Field:      fieldDuration,
			Reason:     ReasonMaxWall,
			Message:    formatMaxWallViolation(*enforceWalltime, *enforceLayer.maxSeconds),
		})
	}
	if allLayer.maxSeconds != nil &&
		allLayer.maxSeconds.Source.EnforcementMode == kueuealpha.EnforcementModeAudit &&
		auditWalltime != nil && *auditWalltime > allLayer.maxSeconds.Seconds {
		msg := fmt.Sprintf("[Audit] requested %s exceeds effective max %s (%s policy %s); would be rejected under Enforce mode.",
			formatDurationSeconds(*auditWalltime),
			formatDurationSeconds(allLayer.maxSeconds.Seconds),
			allLayer.maxSeconds.Source.TargetKind,
			allLayer.maxSeconds.Source.PolicyName,
		)
		res.Warnings = append(res.Warnings, msg)
		res.AuditFindings = append(res.AuditFindings, utilwalltime.AuditFinding{
			PolicyName: allLayer.maxSeconds.Source.PolicyName,
			Action:     ActionReject,
			Reason:     ReasonMaxWall,
			Message:    msg,
		})
	}

	// 4. GracePeriod validating ceiling check (strictly validating; never mutates grace period).
	if enforceLayer.gracePeriodSeconds != nil &&
		input.MaxTerminationGraceSeconds != nil &&
		*input.MaxTerminationGraceSeconds > int64(enforceLayer.gracePeriodSeconds.Seconds) {
		res.Violations = append(res.Violations, utilwalltime.Violation{
			PolicyName: enforceLayer.gracePeriodSeconds.Source.PolicyName,
			Field:      fieldGracePeriod,
			Reason:     ReasonGracePeriod,
			Message: fmt.Sprintf("terminationGracePeriodSeconds %ds exceeds effective gracePeriod %s (%ds) (%s policy %s)",
				*input.MaxTerminationGraceSeconds,
				formatDurationSeconds(enforceLayer.gracePeriodSeconds.Seconds),
				enforceLayer.gracePeriodSeconds.Seconds,
				enforceLayer.gracePeriodSeconds.Source.TargetKind,
				enforceLayer.gracePeriodSeconds.Source.PolicyName,
			),
		})
	}
	if allLayer.gracePeriodSeconds != nil &&
		allLayer.gracePeriodSeconds.Source.EnforcementMode == kueuealpha.EnforcementModeAudit &&
		input.MaxTerminationGraceSeconds != nil &&
		*input.MaxTerminationGraceSeconds > int64(allLayer.gracePeriodSeconds.Seconds) {
		msg := fmt.Sprintf("[Audit] terminationGracePeriodSeconds %ds exceeds effective gracePeriod %s (%ds) (%s policy %s); would be rejected under Enforce mode.",
			*input.MaxTerminationGraceSeconds,
			formatDurationSeconds(allLayer.gracePeriodSeconds.Seconds),
			allLayer.gracePeriodSeconds.Seconds,
			allLayer.gracePeriodSeconds.Source.TargetKind,
			allLayer.gracePeriodSeconds.Source.PolicyName,
		)
		res.Warnings = append(res.Warnings, msg)
		res.AuditFindings = append(res.AuditFindings, utilwalltime.AuditFinding{
			PolicyName: allLayer.gracePeriodSeconds.Source.PolicyName,
			Action:     ActionReject,
			Reason:     ReasonGracePeriod,
			Message:    msg,
		})
	}

	// 5. MaxTRESMinsPerJob (maxPerJob) ceiling check across TotalResources * effective walltime.
	for _, lim := range enforceLayer.maxPerJob {
		qty, ok := input.TotalResources[lim.Resource]
		if !ok || qty.Sign() <= 0 {
			continue
		}
		if enforceWalltime == nil {
			res.Violations = append(res.Violations, utilwalltime.Violation{
				PolicyName: lim.Source.PolicyName,
				Field:      fieldMaxPerJob,
				Reason:     ReasonMaxTRESMinsPerJob,
				Message: fmt.Sprintf("unbounded walltime cannot satisfy maxPerJob limit %ds for resource %s (%s policy %s)",
					lim.LimitSeconds, lim.Resource, lim.Source.TargetKind, lim.Source.PolicyName),
			})
			continue
		}
		if *enforceWalltime <= 0 {
			continue
		}
		if exceeded, consumed := exceedsResourceTimeLimit(qty, int64(*enforceWalltime), lim.LimitSeconds); exceeded {
			res.Violations = append(res.Violations, utilwalltime.Violation{
				PolicyName: lim.Source.PolicyName,
				Field:      fieldMaxPerJob,
				Reason:     ReasonMaxTRESMinsPerJob,
				Message: fmt.Sprintf("requested %s resource-time %ss exceeds effective maxPerJob %ds (%s policy %s)",
					lim.Resource, consumed, lim.LimitSeconds, lim.Source.TargetKind, lim.Source.PolicyName),
			})
		}
	}

	for _, lim := range allLayer.maxPerJob {
		if lim.Source.EnforcementMode != kueuealpha.EnforcementModeAudit {
			continue
		}
		qty, ok := input.TotalResources[lim.Resource]
		if !ok || qty.Sign() <= 0 {
			continue
		}
		if auditWalltime == nil {
			msg := fmt.Sprintf("[Audit] unbounded walltime cannot satisfy maxPerJob limit %ds for resource %s (%s policy %s); would be rejected under Enforce mode.",
				lim.LimitSeconds, lim.Resource, lim.Source.TargetKind, lim.Source.PolicyName)
			res.Warnings = append(res.Warnings, msg)
			res.AuditFindings = append(res.AuditFindings, utilwalltime.AuditFinding{
				PolicyName: lim.Source.PolicyName,
				Action:     ActionReject,
				Reason:     ReasonMaxTRESMinsPerJob,
				Message:    msg,
			})
			continue
		}
		if *auditWalltime <= 0 {
			continue
		}
		if exceeded, consumed := exceedsResourceTimeLimit(qty, int64(*auditWalltime), lim.LimitSeconds); exceeded {
			msg := fmt.Sprintf("[Audit] requested %s resource-time %ss exceeds effective maxPerJob %ds (%s policy %s); would be rejected under Enforce mode.",
				lim.Resource, consumed, lim.LimitSeconds, lim.Source.TargetKind, lim.Source.PolicyName)
			res.Warnings = append(res.Warnings, msg)
			res.AuditFindings = append(res.AuditFindings, utilwalltime.AuditFinding{
				PolicyName: lim.Source.PolicyName,
				Action:     ActionReject,
				Reason:     ReasonMaxTRESMinsPerJob,
				Message:    msg,
			})
		}
	}

	// 6. Final decision outcome.
	switch {
	case len(res.Violations) > 0:
		res.DecisionOutcome = utilwalltime.DecisionOutcomeDeny
	case res.DefaultedWalltimeSeconds != nil:
		res.DecisionOutcome = utilwalltime.DecisionOutcomeDefaulted
	case len(res.AuditFindings) > 0:
		res.DecisionOutcome = utilwalltime.DecisionOutcomeAudit
	default:
		res.DecisionOutcome = utilwalltime.DecisionOutcomeAllow
	}

	return res
}

func hasAnyRuleOrConflict(e EffectivePolicy) bool {
	return e.HasPolicies ||
		len(e.Conflicts) > 0 ||
		e.DefaultSeconds != nil ||
		e.MaxSeconds != nil ||
		e.GracePeriodSeconds != nil ||
		e.WarningLeadTimeSeconds != nil ||
		len(e.MaxPerJob) > 0 ||
		len(e.InFlightLimitPolicies) > 0
}

func resolveOverallEnforcementMode(e EffectivePolicy) kueuealpha.EnforcementMode {
	if e.EnforcementMode != "" {
		return e.EnforcementMode
	}
	if ruleMode(e.DefaultSeconds, e.EnforcementMode) == kueuealpha.EnforcementModeEnforce ||
		ruleMode(e.MaxSeconds, e.EnforcementMode) == kueuealpha.EnforcementModeEnforce ||
		ruleMode(e.GracePeriodSeconds, e.EnforcementMode) == kueuealpha.EnforcementModeEnforce {
		return kueuealpha.EnforcementModeEnforce
	}
	for _, lim := range e.MaxPerJob {
		if sourceMode(lim.Source.EnforcementMode, e.EnforcementMode) == kueuealpha.EnforcementModeEnforce {
			return kueuealpha.EnforcementModeEnforce
		}
	}
	for _, src := range e.InFlightLimitPolicies {
		if sourceMode(src.EnforcementMode, e.EnforcementMode) == kueuealpha.EnforcementModeEnforce {
			return kueuealpha.EnforcementModeEnforce
		}
	}
	for _, c := range e.Conflicts {
		if c.EffectiveEnforcementMode() == kueuealpha.EnforcementModeEnforce {
			return kueuealpha.EnforcementModeEnforce
		}
	}
	return kueuealpha.EnforcementModeAudit
}

func ruleMode(v *EffectiveDurationValue, fallback kueuealpha.EnforcementMode) kueuealpha.EnforcementMode {
	if v == nil {
		return ""
	}
	return sourceMode(v.Source.EnforcementMode, fallback)
}

func sourceMode(mode, fallback kueuealpha.EnforcementMode) kueuealpha.EnforcementMode {
	if mode != "" {
		return mode
	}
	if fallback != "" {
		return fallback
	}
	return kueuealpha.EnforcementModeEnforce
}

func extractLayers(e EffectivePolicy) (enforceLayer, allLayer resolvedPolicyLayer) {
	allLayer = resolvedPolicyLayer{
		defaultSeconds:         normalizeDurationSource(e.DefaultSeconds, e.EnforcementMode),
		maxSeconds:             normalizeDurationSource(e.MaxSeconds, e.EnforcementMode),
		gracePeriodSeconds:     normalizeDurationSource(e.GracePeriodSeconds, e.EnforcementMode),
		warningLeadTimeSeconds: normalizeDurationSource(e.WarningLeadTimeSeconds, e.EnforcementMode),
		overridePartitionMax:   e.OverridePartitionMax,
		maxPerJob:              normalizeMaxPerJobSources(e.MaxPerJob, e.EnforcementMode),
		inFlightLimitPolicies:  normalizePolicySources(e.InFlightLimitPolicies, e.EnforcementMode),
	}

	if e.composed {
		return e.enforceLayer, allLayer
	}

	if allLayer.defaultSeconds != nil && allLayer.defaultSeconds.Source.EnforcementMode == kueuealpha.EnforcementModeEnforce {
		enforceLayer.defaultSeconds = allLayer.defaultSeconds
	}
	if allLayer.maxSeconds != nil && allLayer.maxSeconds.Source.EnforcementMode == kueuealpha.EnforcementModeEnforce {
		enforceLayer.maxSeconds = allLayer.maxSeconds
	}
	if allLayer.gracePeriodSeconds != nil && allLayer.gracePeriodSeconds.Source.EnforcementMode == kueuealpha.EnforcementModeEnforce {
		enforceLayer.gracePeriodSeconds = allLayer.gracePeriodSeconds
	}
	if allLayer.warningLeadTimeSeconds != nil && allLayer.warningLeadTimeSeconds.Source.EnforcementMode == kueuealpha.EnforcementModeEnforce {
		enforceLayer.warningLeadTimeSeconds = allLayer.warningLeadTimeSeconds
	}
	for _, lim := range allLayer.maxPerJob {
		if lim.Source.EnforcementMode == kueuealpha.EnforcementModeEnforce {
			enforceLayer.maxPerJob = append(enforceLayer.maxPerJob, lim)
		}
	}
	for _, src := range allLayer.inFlightLimitPolicies {
		if src.EnforcementMode == kueuealpha.EnforcementModeEnforce {
			enforceLayer.inFlightLimitPolicies = append(enforceLayer.inFlightLimitPolicies, src)
		}
	}
	return enforceLayer, allLayer
}

func normalizePolicySources(sources []PolicySource, fallback kueuealpha.EnforcementMode) []PolicySource {
	if len(sources) == 0 {
		return nil
	}
	out := make([]PolicySource, len(sources))
	for i, src := range sources {
		src.EnforcementMode = sourceMode(src.EnforcementMode, fallback)
		out[i] = src
	}
	return out
}

func normalizeDurationSource(v *EffectiveDurationValue, fallback kueuealpha.EnforcementMode) *EffectiveDurationValue {
	if v == nil {
		return nil
	}
	cp := *v
	cp.Source.EnforcementMode = sourceMode(cp.Source.EnforcementMode, fallback)
	return &cp
}

func normalizeMaxPerJobSources(limits []EffectiveResourceTimeLimit, fallback kueuealpha.EnforcementMode) []EffectiveResourceTimeLimit {
	if len(limits) == 0 {
		return nil
	}
	out := make([]EffectiveResourceTimeLimit, len(limits))
	for i, lim := range limits {
		lim.Source.EnforcementMode = sourceMode(lim.Source.EnforcementMode, fallback)
		out[i] = lim
	}
	return out
}

func formatDefaultAppliedWarning(def EffectiveDurationValue, max *EffectiveDurationValue) string {
	if max != nil {
		return fmt.Sprintf("no walltime specified; applied default %s (%ds) from %s policy %s (max: %s).",
			formatDurationSeconds(def.Seconds),
			def.Seconds,
			def.Source.TargetKind,
			def.Source.PolicyName,
			formatDurationSeconds(max.Seconds),
		)
	}
	return fmt.Sprintf("no walltime specified; applied default %s (%ds) from %s policy %s.",
		formatDurationSeconds(def.Seconds),
		def.Seconds,
		def.Source.TargetKind,
		def.Source.PolicyName,
	)
}

func formatMaxWallViolation(requested int32, max EffectiveDurationValue) string {
	base := fmt.Sprintf("requested %s exceeds effective max %s (%s policy %s",
		formatDurationSeconds(requested),
		formatDurationSeconds(max.Seconds),
		max.Source.TargetKind,
		max.Source.PolicyName,
	)
	if max.Source.TargetKind == kueuealpha.PolicyTargetKindClusterQueue {
		return base + "; use a QoS with overridePartitionMax=Allow or shorten walltime)"
	}
	return base + ")"
}

// formatDurationSeconds renders a positive duration in seconds into concise
// human-readable h/m/s notation matching EDD examples (e.g., 14400 -> "4h",
// 172800 -> "48h", 5400 -> "1h30m", 300 -> "5m", 45 -> "45s").
func formatDurationSeconds(seconds int32) string {
	if seconds <= 0 {
		return fmt.Sprintf("%ds", seconds)
	}
	total := int64(seconds)
	hours := total / 3600
	rem := total % 3600
	minutes := rem / 60
	secs := rem % 60

	var b strings.Builder
	if hours > 0 {
		fmt.Fprintf(&b, "%dh", hours)
	}
	if minutes > 0 {
		fmt.Fprintf(&b, "%dm", minutes)
	}
	if secs > 0 {
		fmt.Fprintf(&b, "%ds", secs)
	}
	return b.String()
}

// exceedsResourceTimeLimit checks whether qty * walltimeSeconds > limitSeconds
// using exact arbitrary-precision integer math (no float rounding or int64
// overflow) and returns the formatted consumed resource-seconds value.
func exceedsResourceTimeLimit(qty resource.Quantity, walltimeSeconds, limitSeconds int64) (bool, string) {
	dec := qty.AsDec()
	unscaled := dec.UnscaledBig()
	scale := int(dec.Scale())

	if scale >= 0 {
		tenPow := new(big.Int).Exp(big.NewInt(10), big.NewInt(int64(scale)), nil)
		lhs := new(big.Int).Mul(unscaled, big.NewInt(walltimeSeconds))
		rhs := new(big.Int).Mul(big.NewInt(limitSeconds), tenPow)
		return lhs.Cmp(rhs) > 0, formatScaledBigInt(lhs, scale, tenPow)
	}

	tenPow := new(big.Int).Exp(big.NewInt(10), big.NewInt(int64(-scale)), nil)
	lhs := new(big.Int).Mul(unscaled, tenPow)
	lhs.Mul(lhs, big.NewInt(walltimeSeconds))
	rhs := big.NewInt(limitSeconds)
	return lhs.Cmp(rhs) > 0, lhs.String()
}

func formatScaledBigInt(val *big.Int, scale int, tenPow *big.Int) string {
	if scale == 0 {
		return val.String()
	}
	quot, rem := new(big.Int).QuoRem(val, tenPow, new(big.Int))
	if rem.Sign() == 0 {
		return quot.String()
	}
	frac := rem.String()
	if len(frac) < scale {
		frac = strings.Repeat("0", scale-len(frac)) + frac
	}
	frac = strings.TrimRight(frac, "0")
	return quot.String() + "." + frac
}
