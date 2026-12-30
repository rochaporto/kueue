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
	"context"
	"time"

	corev1 "k8s.io/api/core/v1"
)

const (
	// EnforcementModeAudit records warnings and audit findings without mutating or denying.
	EnforcementModeAudit = "Audit"

	// EnforcementModeEnforce applies defaults and denies workloads that violate policy ceilings.
	EnforcementModeEnforce = "Enforce"

	// DecisionOutcomeAllow indicates evaluation passed without defaulting or denial.
	DecisionOutcomeAllow = "allow"

	// DecisionOutcomeDefaulted indicates a policy default walltime was injected.
	DecisionOutcomeDefaulted = "defaulted"

	// DecisionOutcomeAudit indicates an Audit-mode finding was recorded without mutating or denying.
	DecisionOutcomeAudit = "audit"

	// DecisionOutcomeDeny indicates evaluation rejected the workload due to one or more violations.
	DecisionOutcomeDeny = "deny"
)

// WorkloadInput captures the policy-relevant attributes of a workload or job
// submitted for walltime policy evaluation.
type WorkloadInput struct {
	Namespace                  string
	QueueName                  string
	PriorityClassName          string
	RequestedWalltimeSeconds   *int32
	MaxTerminationGraceSeconds *int64
	TotalResources             corev1.ResourceList
}

// Violation represents a walltime policy violation that blocks admission under Enforce mode.
type Violation struct {
	PolicyName string
	Field      string
	Reason     string
	Message    string
}

// AuditFinding represents a non-blocking finding recorded under Audit mode.
type AuditFinding struct {
	PolicyName string
	Action     string
	Reason     string
	Message    string
}

// EvaluationResult captures the deterministic outcome of evaluating a WorkloadInput
// against applicable walltime policies.
type EvaluationResult struct {
	DefaultedWalltimeSeconds *int32
	EffectiveWalltimeSeconds *int32
	Warnings                 []string
	Violations               []Violation
	AuditFindings            []AuditFinding
	EnforcementMode          string
	DecisionOutcome          string
	// InFlightLimitEnforced is true when at least one governing Enforce-mode
	// WalltimePolicy configures spec.inFlightLimit, requiring a non-nil
	// Workload.spec.maximumExecutionTimeSeconds.
	InFlightLimitEnforced bool
	// InFlightLimitPolicyNames lists the names of governing Enforce-mode policies
	// that configure spec.inFlightLimit.
	InFlightLimitPolicyNames []string
}

// HasViolations reports whether the evaluation produced any blocking policy violations.
func (r EvaluationResult) HasViolations() bool {
	return len(r.Violations) > 0
}

// Evaluator defines the downstream contract for walltime policy evaluation and
// pre-expiry warning lead-time resolution.
type Evaluator interface {
	Evaluate(ctx context.Context, input WorkloadInput) (EvaluationResult, error)
	ResolveWarningLeadTime(ctx context.Context, namespace, queueName, priorityClassName string) (time.Duration, error)
}

// NoopEvaluator is an inert Evaluator implementation used when walltime policy
// evaluation is unconfigured or disabled by feature gate.
type NoopEvaluator struct{}

var (
	_ Evaluator = NoopEvaluator{}
	_ Evaluator = (*NoopEvaluator)(nil)
)

// Evaluate performs no policy mutations or checks and preserves any requested
// walltime as the effective walltime without aliasing the caller's pointer.
func (NoopEvaluator) Evaluate(_ context.Context, input WorkloadInput) (EvaluationResult, error) {
	var res EvaluationResult
	if input.RequestedWalltimeSeconds != nil {
		effective := *input.RequestedWalltimeSeconds
		res.EffectiveWalltimeSeconds = &effective
	}
	return res, nil
}

// ResolveWarningLeadTime returns a zero duration, disabling pre-expiry warnings.
func (NoopEvaluator) ResolveWarningLeadTime(_ context.Context, _, _, _ string) (time.Duration, error) {
	return 0, nil
}
