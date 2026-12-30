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

package scheduler

import (
	"fmt"
	"strings"
	"time"

	"github.com/go-logr/logr"
	"k8s.io/utils/clock"

	kueuealpha "sigs.k8s.io/kueue/apis/kueue/v1alpha1"
	kueue "sigs.k8s.io/kueue/apis/kueue/v1beta1"
	"sigs.k8s.io/kueue/pkg/constants"
	"sigs.k8s.io/kueue/pkg/features"
	"sigs.k8s.io/kueue/pkg/hierarchy/walltime"
	"sigs.k8s.io/kueue/pkg/metrics"
	"sigs.k8s.io/kueue/pkg/queue"
)

const unknownWalltimePolicyName = "unknown"

type inFlightBurnDownSchedule struct {
	scopeKey string
	deltaT   time.Duration
}

// WithInFlightEvaluator configures the walltime.InFlightEvaluator used by the
// scheduler to enforce WalltimePolicy.spec.inFlightLimit during admission.
// When unset (or nil), Scheduler automatically uses its Cache if it implements
// walltime.InFlightEvaluator.
func WithInFlightEvaluator(eval walltime.InFlightEvaluator) Option {
	return func(o *options) {
		if eval != nil {
			o.inFlightEval = eval
		}
	}
}

// WithClock overrides the clock used by the scheduler for cycle timestamps,
// condition transitions, and preemption timestamps. A nil clock is ignored.
func WithClock(c clock.Clock) Option {
	return func(o *options) {
		if c != nil {
			o.clock = c
		}
	}
}

func (s *Scheduler) inFlightEnabled() bool {
	return features.Enabled(features.WalltimePolicy) &&
		features.Enabled(features.InFlightResourceTimeQuotas) &&
		s.inFlightEval != nil
}

func (s *Scheduler) newInFlightCycleView(now time.Time) walltime.InFlightCycleView {
	if !s.inFlightEnabled() {
		return nil
	}
	return s.inFlightEval.NewCycleView(now)
}

func (s *Scheduler) handleInFlightHold(log logr.Logger, e *entry, res walltime.EvaluationResult) {
	if len(res.EnforceViolations) > 0 {
		recordInFlightViolations(log, res.EnforceViolations, kueuealpha.EnforcementModeEnforce)
	} else {
		metrics.ReportWalltimePolicyDecision(
			unknownWalltimePolicyName,
			string(kueuealpha.EnforcementModeEnforce),
			metrics.WalltimePolicyDecisionActionInFlightHold,
			constants.InFlightWalltimeLimitExceeded,
		)
	}
	if len(res.AuditViolations) > 0 {
		recordInFlightViolations(log, res.AuditViolations, kueuealpha.EnforcementModeAudit)
	}

	reason := res.Reason
	if reason == "" {
		reason = constants.InFlightWalltimeLimitExceeded
	}
	e.inadmissibleReason = reason
	e.inadmissibleMsg = formatInFlightHoldMessage(res)
	e.requeueReason = queue.RequeueReasonInFlightWalltimeLimit
	e.inFlightBurnDowns = collectInFlightBurnDowns(res.EnforceViolations)
	e.LastAssignment = nil
	e.preemptionTargets = nil
}

func (s *Scheduler) recordInFlightAuditViolations(log logr.Logger, violations []walltime.InFlightViolation) {
	if len(violations) == 0 {
		return
	}
	recordInFlightViolations(log, violations, kueuealpha.EnforcementModeAudit)
}

func recordInFlightViolations(log logr.Logger, violations []walltime.InFlightViolation, defaultMode kueuealpha.EnforcementMode) {
	for _, v := range violations {
		policyName := v.PolicyName
		if policyName == "" {
			policyName = unknownWalltimePolicyName
		}
		mode := v.EnforcementMode
		if mode == "" {
			mode = defaultMode
		}
		metrics.ReportWalltimePolicyDecision(
			policyName,
			string(mode),
			metrics.WalltimePolicyDecisionActionInFlightHold,
			constants.InFlightWalltimeLimitExceeded,
		)
		if mode == kueuealpha.EnforcementModeAudit {
			log.V(2).Info(
				"Workload exceeded inFlightLimit in Audit mode; proceeding with admission",
				"policy", policyName,
				"scope", v.Scope.String(),
				"resource", v.Resource,
				"committedSeconds", v.CommittedSeconds,
				"candidateSeconds", v.CandidateSeconds,
				"limitSeconds", v.LimitSeconds,
				"excessSeconds", v.ExcessSeconds,
				"message", v.Message,
			)
		} else {
			log.V(2).Info(
				"Workload held due to inFlightLimit",
				"policy", policyName,
				"scope", v.Scope.String(),
				"resource", v.Resource,
				"committedSeconds", v.CommittedSeconds,
				"candidateSeconds", v.CandidateSeconds,
				"limitSeconds", v.LimitSeconds,
				"excessSeconds", v.ExcessSeconds,
				"canBurnDown", v.CanBurnDown,
				"burnDownDelay", v.DeltaT,
				"legacyUnbounded", v.LegacyUnbounded,
				"message", v.Message,
			)
		}
	}
}

func collectInFlightBurnDowns(violations []walltime.InFlightViolation) []inFlightBurnDownSchedule {
	if len(violations) == 0 {
		return nil
	}
	var out []inFlightBurnDownSchedule
	indexByScope := make(map[string]int)
	for _, v := range violations {
		if !v.CanBurnDown || !v.Scope.Valid() {
			continue
		}
		scopeKey := v.Scope.String()
		if idx, exists := indexByScope[scopeKey]; exists {
			if v.DeltaT > out[idx].deltaT {
				out[idx].deltaT = v.DeltaT
			}
			continue
		}
		indexByScope[scopeKey] = len(out)
		out = append(out, inFlightBurnDownSchedule{
			scopeKey: scopeKey,
			deltaT:   v.DeltaT,
		})
	}
	return out
}

func (s *Scheduler) scheduleInFlightBurnDowns(e *entry) {
	if len(e.inFlightBurnDowns) == 0 || e.ClusterQueue == "" {
		return
	}
	cqName := kueue.ClusterQueueReference(e.ClusterQueue)
	for _, bd := range e.inFlightBurnDowns {
		s.queues.ScheduleInFlightBurnDown(bd.scopeKey, cqName, bd.deltaT)
	}
}

func formatInFlightHoldMessage(res walltime.EvaluationResult) string {
	if len(res.EnforceViolations) == 0 {
		if res.Message != "" {
			return res.Message
		}
		return "In-flight walltime limit exceeded"
	}

	parts := make([]string, 0, len(res.EnforceViolations))
	for _, v := range res.EnforceViolations {
		parts = append(parts, formatInFlightViolationDiagnostic(v))
	}
	return strings.Join(parts, "; ")
}

func formatInFlightViolationDiagnostic(v walltime.InFlightViolation) string {
	if v.Message != "" {
		if v.CanBurnDown && v.DeltaT > 0 {
			return fmt.Sprintf("%s (estimated burn-down %s)", v.Message, v.DeltaT)
		}
		return v.Message
	}

	policyName := v.PolicyName
	if policyName == "" {
		policyName = unknownWalltimePolicyName
	}
	scopeStr := v.Scope.String()
	switch {
	case v.LegacyUnbounded:
		return fmt.Sprintf(
			"In-flight %s blocked by legacy unbounded admitted workload without maximumExecutionTimeSeconds (scope %s, policy %s)",
			v.Resource, scopeStr, policyName,
		)
	case v.CandidateUnbounded:
		return fmt.Sprintf(
			"In-flight %s blocked because candidate workload has no maximumExecutionTimeSeconds (scope %s, policy %s)",
			v.Resource, scopeStr, policyName,
		)
	case v.CanBurnDown && v.DeltaT > 0:
		return fmt.Sprintf(
			"In-flight %s %.0fs + %.0fs exceeds %ds limit (scope %s, policy %s); estimated burn-down %s",
			v.Resource, v.CommittedSeconds, v.CandidateSeconds, v.LimitSeconds, scopeStr, policyName, v.DeltaT,
		)
	default:
		return fmt.Sprintf(
			"In-flight %s %.0fs + %.0fs exceeds %ds limit (scope %s, policy %s); cannot clear via burn-down",
			v.Resource, v.CommittedSeconds, v.CandidateSeconds, v.LimitSeconds, scopeStr, policyName,
		)
	}
}
