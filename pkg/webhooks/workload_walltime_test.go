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

package webhooks

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/google/go-cmp/cmp"
	"github.com/prometheus/client_golang/prometheus/testutil"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/webhook/admission"

	kueue "sigs.k8s.io/kueue/apis/kueue/v1beta1"
	kueueconstants "sigs.k8s.io/kueue/pkg/constants"
	controllerconsts "sigs.k8s.io/kueue/pkg/controller/constants"
	"sigs.k8s.io/kueue/pkg/features"
	"sigs.k8s.io/kueue/pkg/metrics"
	testingutil "sigs.k8s.io/kueue/pkg/util/testing"
	walltimeutil "sigs.k8s.io/kueue/pkg/util/walltime"
)

type fakeWalltimeEvaluator struct {
	result     walltimeutil.EvaluationResult
	err        error
	evaluateFn func(ctx context.Context, input walltimeutil.WorkloadInput) (walltimeutil.EvaluationResult, error)

	calls  int
	inputs []walltimeutil.WorkloadInput
}

func (f *fakeWalltimeEvaluator) Evaluate(ctx context.Context, input walltimeutil.WorkloadInput) (walltimeutil.EvaluationResult, error) {
	f.calls++
	f.inputs = append(f.inputs, input)
	if f.evaluateFn != nil {
		return f.evaluateFn(ctx, input)
	}
	return f.result, f.err
}

func (f *fakeWalltimeEvaluator) ResolveWarningLeadTime(_ context.Context, _, _, _ string) (time.Duration, error) {
	return 0, nil
}

func resetWalltimeDecisionMetrics(t *testing.T) {
	t.Helper()
	metrics.WalltimePolicyDecisionsTotal.Reset()
	t.Cleanup(metrics.WalltimePolicyDecisionsTotal.Reset)
}

func makeQueueWorkload() *testingutil.WorkloadWrapper {
	return testingutil.MakeWorkload(testWorkloadName, testWorkloadNamespace).Queue("h100-queue")
}

func TestWorkloadWebhookWalltimeDisabledAndUnconfigured(t *testing.T) {
	t.Run("feature gate disabled preserves 100% baseline behavior", func(t *testing.T) {
		features.SetFeatureGateDuringTest(t, features.WalltimePolicy, false)
		resetWalltimeDecisionMetrics(t)

		eval := &fakeWalltimeEvaluator{
			result: walltimeutil.EvaluationResult{
				DefaultedWalltimeSeconds: ptr.To[int32](14400),
				EnforcementMode:          walltimeutil.EnforcementModeEnforce,
				DecisionOutcome:          walltimeutil.DecisionOutcomeDeny,
				Violations: []walltimeutil.Violation{{
					PolicyName: "strict-policy", Field: "duration", Reason: "MaxWall", Message: "exceeded",
				}},
			},
		}
		wh := NewWorkloadWebhook(WithWalltimeEvaluator(eval))

		wl := testingutil.MakeWorkload(testWorkloadName, testWorkloadNamespace).
			Label(controllerconsts.WalltimeLabel, "10h").
			Label(controllerconsts.MaxExecTimeSecondsLabel, "36000").
			Obj()
		orig := wl.DeepCopy()

		if err := wh.Default(context.Background(), wl); err != nil {
			t.Fatalf("Default() unexpected error: %v", err)
		}
		if diff := cmp.Diff(orig, wl); diff != "" {
			t.Errorf("Default() mutated Workload when WalltimePolicy disabled (-want +got):\n%s", diff)
		}

		warnings, err := wh.ValidateCreate(context.Background(), wl)
		if err != nil {
			t.Fatalf("ValidateCreate() unexpected error when WalltimePolicy disabled: %v", err)
		}
		if len(warnings) != 0 {
			t.Errorf("ValidateCreate() warnings = %v; want empty", warnings)
		}

		admittedOld := wl.DeepCopy()
		admittedOld.Status.Conditions = []metav1.Condition{{
			Type:               kueue.WorkloadAdmitted,
			Status:             metav1.ConditionTrue,
			LastTransitionTime: metav1.Now(),
			Reason:             "Admitted",
		}}
		admittedNew := admittedOld.DeepCopy()
		admittedNew.Spec.MaximumExecutionTimeSeconds = ptr.To[int32](7200)
		warnings, err = wh.ValidateUpdate(context.Background(), admittedOld, admittedNew)
		if err != nil {
			t.Fatalf("ValidateUpdate() unexpected error when WalltimePolicy disabled: %v", err)
		}
		if len(warnings) != 0 {
			t.Errorf("ValidateUpdate() warnings = %v; want empty", warnings)
		}

		if eval.calls != 0 {
			t.Errorf("evaluator calls = %d; want 0 when WalltimePolicy disabled", eval.calls)
		}
		if got := testutil.CollectAndCount(metrics.WalltimePolicyDecisionsTotal); got != 0 {
			t.Errorf("WalltimePolicyDecisionsTotal series count = %d; want 0", got)
		}
	})

	t.Run("feature gate enabled without evaluator preserves baseline behavior", func(t *testing.T) {
		features.SetFeatureGateDuringTest(t, features.WalltimePolicy, true)
		resetWalltimeDecisionMetrics(t)

		wh := NewWorkloadWebhook()
		wl := testingutil.MakeWorkload(testWorkloadName, testWorkloadNamespace).
			Label(controllerconsts.WalltimeLabel, "10h").
			Label(controllerconsts.MaxExecTimeSecondsLabel, "36000").
			Obj()
		orig := wl.DeepCopy()

		if err := wh.Default(context.Background(), wl); err != nil {
			t.Fatalf("Default() unexpected error: %v", err)
		}
		if diff := cmp.Diff(orig, wl); diff != "" {
			t.Errorf("Default() mutated Workload without evaluator (-want +got):\n%s", diff)
		}
		if warnings, err := wh.ValidateCreate(context.Background(), wl); err != nil || len(warnings) != 0 {
			t.Fatalf("ValidateCreate() = (%v, %v); want (nil, nil)", warnings, err)
		}
		if warnings, err := wh.ValidateUpdate(context.Background(), orig, wl); err != nil || len(warnings) != 0 {
			t.Fatalf("ValidateUpdate() = (%v, %v); want (nil, nil)", warnings, err)
		}
	})
}

func TestWorkloadWebhookDefaultWalltime(t *testing.T) {
	testCases := map[string]struct {
		workload            *kueue.Workload
		evaluator           walltimeutil.Evaluator
		wantMaxExecSeconds  *int32
		wantGraceSeconds    *int64
		wantErr             bool
		wantRequestedToEval *int32
		wantEvalCalled      bool
	}{
		"translates 10h label with NoopEvaluator": {
			workload:           makeQueueWorkload().Label(controllerconsts.WalltimeLabel, "10h").Obj(),
			evaluator:          walltimeutil.NoopEvaluator{},
			wantMaxExecSeconds: ptr.To[int32](36000),
		},
		"translates 3d label in Enforce mode": {
			workload: makeQueueWorkload().Label(controllerconsts.WalltimeLabel, "3d").Obj(),
			evaluator: &fakeWalltimeEvaluator{result: walltimeutil.EvaluationResult{
				EffectiveWalltimeSeconds: ptr.To[int32](259200),
				EnforcementMode:          walltimeutil.EnforcementModeEnforce,
				DecisionOutcome:          walltimeutil.DecisionOutcomeAllow,
			}},
			wantMaxExecSeconds:  ptr.To[int32](259200),
			wantRequestedToEval: ptr.To[int32](259200),
			wantEvalCalled:      true,
		},
		"translates 1h30m label in Enforce mode": {
			workload: makeQueueWorkload().Label(controllerconsts.WalltimeLabel, "1h30m").Obj(),
			evaluator: &fakeWalltimeEvaluator{result: walltimeutil.EvaluationResult{
				EffectiveWalltimeSeconds: ptr.To[int32](5400),
				EnforcementMode:          walltimeutil.EnforcementModeEnforce,
				DecisionOutcome:          walltimeutil.DecisionOutcomeAllow,
			}},
			wantMaxExecSeconds:  ptr.To[int32](5400),
			wantRequestedToEval: ptr.To[int32](5400),
			wantEvalCalled:      true,
		},
		"translates max-exec-time-seconds label when spec is unset": {
			workload: makeQueueWorkload().Label(controllerconsts.MaxExecTimeSecondsLabel, "7200").Obj(),
			evaluator: &fakeWalltimeEvaluator{result: walltimeutil.EvaluationResult{
				EffectiveWalltimeSeconds: ptr.To[int32](7200),
				EnforcementMode:          walltimeutil.EnforcementModeEnforce,
				DecisionOutcome:          walltimeutil.DecisionOutcomeAllow,
			}},
			wantMaxExecSeconds:  ptr.To[int32](7200),
			wantRequestedToEval: ptr.To[int32](7200),
			wantEvalCalled:      true,
		},
		"injects DefaultTime in Enforce mode when omitted and preserves terminationGracePeriodSeconds": {
			workload: makeWorkloadWithGrace(testWorkloadName, testWorkloadNamespace, ptr.To[int64](600)),
			evaluator: &fakeWalltimeEvaluator{result: walltimeutil.EvaluationResult{
				DefaultedWalltimeSeconds: ptr.To[int32](14400),
				EffectiveWalltimeSeconds: ptr.To[int32](14400),
				EnforcementMode:          walltimeutil.EnforcementModeEnforce,
				DecisionOutcome:          walltimeutil.DecisionOutcomeDefaulted,
				Warnings:                 []string{"applied default 4h"},
			}},
			wantMaxExecSeconds: ptr.To[int32](14400),
			wantGraceSeconds:   ptr.To[int64](600),
			wantEvalCalled:     true,
		},
		"Audit mode never injects DefaultTime and never mutates terminationGracePeriodSeconds": {
			workload: makeWorkloadWithGrace(testWorkloadName, testWorkloadNamespace, ptr.To[int64](600)),
			evaluator: &fakeWalltimeEvaluator{result: walltimeutil.EvaluationResult{
				DefaultedWalltimeSeconds: ptr.To[int32](14400),
				EnforcementMode:          walltimeutil.EnforcementModeAudit,
				DecisionOutcome:          walltimeutil.DecisionOutcomeAudit,
				Warnings:                 []string{"[Audit] would apply default 4h"},
				AuditFindings: []walltimeutil.AuditFinding{{
					PolicyName: "standard-tenant-queues", Action: "default", Reason: "DefaultTime", Message: "would apply default 4h",
				}},
			}},
			wantMaxExecSeconds: nil,
			wantGraceSeconds:   ptr.To[int64](600),
			wantEvalCalled:     true,
		},
		"Audit mode never translates walltime label": {
			workload: makeQueueWorkload().Label(controllerconsts.WalltimeLabel, "10h").Obj(),
			evaluator: &fakeWalltimeEvaluator{result: walltimeutil.EvaluationResult{
				EnforcementMode: walltimeutil.EnforcementModeAudit,
				DecisionOutcome: walltimeutil.DecisionOutcomeAudit,
				AuditFindings: []walltimeutil.AuditFinding{{
					PolicyName: "audit-policy", Action: "reject", Reason: "MaxWall", Message: "would exceed max walltime",
				}},
			}},
			wantMaxExecSeconds:  nil,
			wantRequestedToEval: ptr.To[int32](36000),
			wantEvalCalled:      true,
		},
		"preserves already-set spec.maximumExecutionTimeSeconds without overwriting": {
			workload: makeQueueWorkload().MaximumExecutionTimeSeconds(1800).Obj(),
			evaluator: &fakeWalltimeEvaluator{result: walltimeutil.EvaluationResult{
				DefaultedWalltimeSeconds: ptr.To[int32](14400),
				EnforcementMode:          walltimeutil.EnforcementModeEnforce,
				DecisionOutcome:          walltimeutil.DecisionOutcomeDefaulted,
			}},
			wantMaxExecSeconds: ptr.To[int32](1800),
			wantEvalCalled:     false,
		},
		"dual-label conflict does not mutate in Default": {
			workload: makeQueueWorkload().
				Label(controllerconsts.WalltimeLabel, "10h").
				Label(controllerconsts.MaxExecTimeSecondsLabel, "36000").Obj(),
			evaluator:          &fakeWalltimeEvaluator{},
			wantMaxExecSeconds: nil,
			wantEvalCalled:     false,
		},
		"malformed walltime label does not mutate in Default": {
			workload:           makeQueueWorkload().Label(controllerconsts.WalltimeLabel, "not-a-duration").Obj(),
			evaluator:          &fakeWalltimeEvaluator{},
			wantMaxExecSeconds: nil,
			wantEvalCalled:     false,
		},
		"evaluator error fails closed without mutating Workload": {
			workload:            makeQueueWorkload().Label(controllerconsts.WalltimeLabel, "10h").Obj(),
			evaluator:           &fakeWalltimeEvaluator{err: errors.New("policy cache unavailable")},
			wantMaxExecSeconds:  nil,
			wantErr:             true,
			wantRequestedToEval: ptr.To[int32](36000),
			wantEvalCalled:      true,
		},
	}

	for name, tc := range testCases {
		t.Run(name, func(t *testing.T) {
			features.SetFeatureGateDuringTest(t, features.WalltimePolicy, true)
			resetWalltimeDecisionMetrics(t)

			wl := tc.workload.DeepCopy()
			wh := NewWorkloadWebhook(WithWalltimeEvaluator(tc.evaluator))

			err := wh.Default(context.Background(), wl)
			if tc.wantErr && err == nil {
				t.Fatalf("Default() = nil; want error")
			}
			if !tc.wantErr && err != nil {
				t.Fatalf("Default() unexpected error: %v", err)
			}

			if !ptr.Equal(wl.Spec.MaximumExecutionTimeSeconds, tc.wantMaxExecSeconds) {
				t.Errorf("spec.maximumExecutionTimeSeconds = %v; want %v",
					ptrVal(wl.Spec.MaximumExecutionTimeSeconds), ptrVal(tc.wantMaxExecSeconds))
			}

			if tc.wantGraceSeconds != nil {
				gotGrace := wl.Spec.PodSets[0].Template.Spec.TerminationGracePeriodSeconds
				if !ptr.Equal(gotGrace, tc.wantGraceSeconds) {
					t.Errorf("terminationGracePeriodSeconds = %v; want %v (must never mutate)",
						ptrVal64(gotGrace), *tc.wantGraceSeconds)
				}
			}

			if fake, ok := tc.evaluator.(*fakeWalltimeEvaluator); ok {
				if tc.wantEvalCalled && fake.calls != 1 {
					t.Errorf("evaluator calls = %d; want 1", fake.calls)
				}
				if !tc.wantEvalCalled && fake.calls != 0 {
					t.Errorf("evaluator calls = %d; want 0", fake.calls)
				}
				if tc.wantEvalCalled && len(fake.inputs) == 1 {
					if !ptr.Equal(fake.inputs[0].RequestedWalltimeSeconds, tc.wantRequestedToEval) {
						t.Errorf("evaluator input RequestedWalltimeSeconds = %v; want %v",
							ptrVal(fake.inputs[0].RequestedWalltimeSeconds), ptrVal(tc.wantRequestedToEval))
					}
				}
			}
		})
	}
}

func TestWorkloadWebhookValidateCreateWalltime(t *testing.T) {
	type metricExpectation struct {
		policy, mode, action, reason string
		value                        float64
	}

	testCases := map[string]struct {
		workload             *kueue.Workload
		evalResult           walltimeutil.EvaluationResult
		evalErr              error
		wantErrSubstrings    []string
		wantWarnings         admission.Warnings
		wantNonEmptyWarnings bool
		wantEvalCalled       bool
		wantMetrics          []metricExpectation
		wantTotalSeries      int
		wantGraceUnchanged   *int64
	}{
		"rejects conflicting walltime and max-exec-time-seconds labels": {
			workload: makeQueueWorkload().
				Label(controllerconsts.WalltimeLabel, "10h").
				Label(controllerconsts.MaxExecTimeSecondsLabel, "36000").Obj(),
			wantErrSubstrings: []string{"metadata.labels[kueue.x-k8s.io/walltime]", walltimeutil.ErrDualLabelConflict.Error()},
			wantEvalCalled:    false,
		},
		"rejects malformed walltime duration label": {
			workload:          makeQueueWorkload().Label(controllerconsts.WalltimeLabel, "1.5h").Obj(),
			wantErrSubstrings: []string{"metadata.labels[kueue.x-k8s.io/walltime]", "invalid walltime duration"},
			wantEvalCalled:    false,
		},
		"rejects zero walltime duration label": {
			workload:          makeQueueWorkload().Label(controllerconsts.WalltimeLabel, "0h").Obj(),
			wantErrSubstrings: []string{"metadata.labels[kueue.x-k8s.io/walltime]", "greater than 0"},
			wantEvalCalled:    false,
		},
		"rejects malformed max-exec-time-seconds label": {
			workload:          makeQueueWorkload().Label(controllerconsts.MaxExecTimeSecondsLabel, "-10").Obj(),
			wantErrSubstrings: []string{"metadata.labels[kueue.x-k8s.io/max-exec-time-seconds]", "greater than 0"},
			wantEvalCalled:    false,
		},
		"DefaultTime injection returns warnings and increments decision metric": {
			workload: makeQueueWorkload().Obj(),
			evalResult: walltimeutil.EvaluationResult{
				DefaultedWalltimeSeconds: ptr.To[int32](14400),
				EffectiveWalltimeSeconds: ptr.To[int32](14400),
				EnforcementMode:          walltimeutil.EnforcementModeEnforce,
				DecisionOutcome:          walltimeutil.DecisionOutcomeDefaulted,
				Warnings:                 []string{"no walltime specified; applied default 4h (14400s) from LocalQueue policy standard-tenant-queues (max: 48h)."},
			},
			wantWarnings:    admission.Warnings{"no walltime specified; applied default 4h (14400s) from LocalQueue policy standard-tenant-queues (max: 48h)."},
			wantEvalCalled:  true,
			wantMetrics:     []metricExpectation{{"unknown", "Enforce", "default", "DefaultTime", 1}},
			wantTotalSeries: 1,
		},
		"DefaultTime injection without evaluator Warnings still synthesizes non-empty warning": {
			workload: makeQueueWorkload().Obj(),
			evalResult: walltimeutil.EvaluationResult{
				DefaultedWalltimeSeconds: ptr.To[int32](14400),
				EffectiveWalltimeSeconds: ptr.To[int32](14400),
				EnforcementMode:          walltimeutil.EnforcementModeEnforce,
				DecisionOutcome:          walltimeutil.DecisionOutcomeDefaulted,
			},
			wantNonEmptyWarnings: true,
			wantEvalCalled:       true,
			wantMetrics:          []metricExpectation{{"unknown", "Enforce", "default", "DefaultTime", 1}},
			wantTotalSeries:      1,
		},
		"Audit mode never rejects, returns Audit warnings, and increments Audit metric": {
			workload: makeWorkloadWithGrace(testWorkloadName, testWorkloadNamespace, ptr.To[int64](900)),
			evalResult: walltimeutil.EvaluationResult{
				DefaultedWalltimeSeconds: ptr.To[int32](14400),
				EnforcementMode:          walltimeutil.EnforcementModeAudit,
				DecisionOutcome:          walltimeutil.DecisionOutcomeAudit,
				Warnings:                 []string{"[Audit] no walltime specified; policy standard-tenant-queues would apply default 4h under Enforce mode."},
				AuditFindings: []walltimeutil.AuditFinding{{
					PolicyName: "standard-tenant-queues",
					Action:     "default",
					Reason:     "DefaultTime",
					Message:    "no walltime specified; policy standard-tenant-queues would apply default 4h under Enforce mode.",
				}},
			},
			wantWarnings:       admission.Warnings{"[Audit] no walltime specified; policy standard-tenant-queues would apply default 4h under Enforce mode."},
			wantEvalCalled:     true,
			wantMetrics:        []metricExpectation{{"standard-tenant-queues", "Audit", "default", "DefaultTime", 1}},
			wantTotalSeries:    1,
			wantGraceUnchanged: ptr.To[int64](900),
		},
		"Audit mode synthesizes warning when evaluator only populates AuditFindings": {
			workload: makeQueueWorkload().MaximumExecutionTimeSeconds(259200).Obj(),
			evalResult: walltimeutil.EvaluationResult{
				EnforcementMode: walltimeutil.EnforcementModeAudit,
				DecisionOutcome: walltimeutil.DecisionOutcomeAudit,
				AuditFindings: []walltimeutil.AuditFinding{{
					PolicyName: "tenant-max", Action: "reject", Reason: "MaxWall", Message: "requested 72h exceeds effective max 48h",
				}},
			},
			wantWarnings:    admission.Warnings{"[Audit] requested 72h exceeds effective max 48h"},
			wantEvalCalled:  true,
			wantMetrics:     []metricExpectation{{"tenant-max", "Audit", "reject", "MaxWall", 1}},
			wantTotalSeries: 1,
		},
		"Audit mode defensively refuses to reject even if Violations slice is populated": {
			workload: makeQueueWorkload().MaximumExecutionTimeSeconds(259200).Obj(),
			evalResult: walltimeutil.EvaluationResult{
				EnforcementMode: walltimeutil.EnforcementModeAudit,
				DecisionOutcome: walltimeutil.DecisionOutcomeAudit,
				Violations: []walltimeutil.Violation{{
					PolicyName: "audit-policy", Field: "duration", Reason: "MaxWall", Message: "requested 72h exceeds max 48h",
				}},
			},
			wantWarnings:    admission.Warnings{"[Audit] requested 72h exceeds max 48h"},
			wantEvalCalled:  true,
			wantMetrics:     []metricExpectation{{"audit-policy", "Audit", "reject", "MaxWall", 1}},
			wantTotalSeries: 1,
		},
		"Enforce rejects MaxWall violation and records metric": {
			workload: makeQueueWorkload().MaximumExecutionTimeSeconds(259200).Obj(),
			evalResult: walltimeutil.EvaluationResult{
				EnforcementMode: walltimeutil.EnforcementModeEnforce,
				DecisionOutcome: walltimeutil.DecisionOutcomeDeny,
				Violations: []walltimeutil.Violation{{
					PolicyName: "standard-tenant-queues",
					Field:      "duration",
					Reason:     "MaxWall",
					Message:    "requested 72h exceeds effective max 48h (LocalQueue policy standard-tenant-queues)",
				}},
			},
			wantErrSubstrings: []string{"spec.maximumExecutionTimeSeconds", "requested 72h exceeds effective max 48h"},
			wantEvalCalled:    true,
			wantMetrics:       []metricExpectation{{"standard-tenant-queues", "Enforce", "reject", "MaxWall", 1}},
			wantTotalSeries:   1,
		},
		"Enforce rejects gracePeriod ceiling violation without modifying terminationGracePeriodSeconds": {
			workload: makeWorkloadWithGrace(testWorkloadName, testWorkloadNamespace, ptr.To[int64](600)),
			evalResult: walltimeutil.EvaluationResult{
				EnforcementMode: walltimeutil.EnforcementModeEnforce,
				DecisionOutcome: walltimeutil.DecisionOutcomeDeny,
				Violations: []walltimeutil.Violation{{
					PolicyName: "gpu-partition-policy",
					Field:      "gracePeriod",
					Reason:     "GracePeriodExceeded",
					Message:    "terminationGracePeriodSeconds 600s exceeds policy gracePeriodSeconds ceiling 300s",
				}},
			},
			wantErrSubstrings:  []string{"spec.podSets", "terminationGracePeriodSeconds 600s exceeds policy gracePeriodSeconds ceiling 300s", "gpu-partition-policy"},
			wantEvalCalled:     true,
			wantMetrics:        []metricExpectation{{"gpu-partition-policy", "Enforce", "reject", "GracePeriodExceeded", 1}},
			wantTotalSeries:    1,
			wantGraceUnchanged: ptr.To[int64](600),
		},
		"Enforce rejects MaxTRESMinsPerJob violation and records metric": {
			workload: makeQueueWorkload().MaximumExecutionTimeSeconds(172800).Obj(),
			evalResult: walltimeutil.EvaluationResult{
				EnforcementMode: walltimeutil.EnforcementModeEnforce,
				DecisionOutcome: walltimeutil.DecisionOutcomeDeny,
				Violations: []walltimeutil.Violation{{
					PolicyName: "gpu-budget-policy",
					Field:      "maxPerJob",
					Reason:     "MaxTRESMinsPerJob",
					Message:    "requested nvidia.com/gpu resource-time 5529600s exceeds limit 1382400s",
				}},
			},
			wantErrSubstrings: []string{"spec.podSets", "nvidia.com/gpu"},
			wantEvalCalled:    true,
			wantMetrics:       []metricExpectation{{"gpu-budget-policy", "Enforce", "reject", "MaxTRESMinsPerJob", 1}},
			wantTotalSeries:   1,
		},
		"Enforce rejects PolicyConflict fail-closed with conflict metric action": {
			workload: makeQueueWorkload().MaximumExecutionTimeSeconds(3600).Obj(),
			evalResult: walltimeutil.EvaluationResult{
				EnforcementMode: walltimeutil.EnforcementModeEnforce,
				DecisionOutcome: walltimeutil.DecisionOutcomeDeny,
				Violations: []walltimeutil.Violation{{
					PolicyName: "policy-a",
					Field:      "policyConflict",
					Reason:     controllerconsts.PolicyConflictCondition,
					Message:    "conflicting WalltimePolicies policy-a and policy-b target LocalQueue h100-queue",
				}},
			},
			wantErrSubstrings: []string{"spec", "conflicting WalltimePolicies"},
			wantEvalCalled:    true,
			wantMetrics:       []metricExpectation{{"policy-a", "Enforce", "conflict", "PolicyConflict", 1}},
			wantTotalSeries:   1,
		},
		"Enforce fail-closed when DecisionOutcomeDeny has empty Violations": {
			workload: makeQueueWorkload().Obj(),
			evalResult: walltimeutil.EvaluationResult{
				EnforcementMode: walltimeutil.EnforcementModeEnforce,
				DecisionOutcome: walltimeutil.DecisionOutcomeDeny,
			},
			wantErrSubstrings: []string{"denied by walltime policy"},
			wantEvalCalled:    true,
			wantMetrics:       []metricExpectation{{"unknown", "Enforce", "reject", "PolicyViolation", 1}},
			wantTotalSeries:   1,
		},
		"evaluator internal error fails closed": {
			workload:          makeQueueWorkload().Obj(),
			evalErr:           errors.New("clusterqueue lookup failed"),
			wantErrSubstrings: []string{"evaluating walltime policy", "clusterqueue lookup failed"},
			wantEvalCalled:    true,
		},
		"Enforce compliant workload passes with no warnings and no decision metrics": {
			workload: makeQueueWorkload().MaximumExecutionTimeSeconds(3600).Obj(),
			evalResult: walltimeutil.EvaluationResult{
				EffectiveWalltimeSeconds: ptr.To[int32](3600),
				EnforcementMode:          walltimeutil.EnforcementModeEnforce,
				DecisionOutcome:          walltimeutil.DecisionOutcomeAllow,
			},
			wantEvalCalled: true,
		},
		"mixed Enforce DefaultTime plus Audit finding emits both warnings and metrics without duplicates": {
			workload: makeQueueWorkload().Obj(),
			evalResult: walltimeutil.EvaluationResult{
				DefaultedWalltimeSeconds: ptr.To[int32](14400),
				EffectiveWalltimeSeconds: ptr.To[int32](14400),
				EnforcementMode:          walltimeutil.EnforcementModeEnforce,
				DecisionOutcome:          walltimeutil.DecisionOutcomeDefaulted,
				Warnings:                 []string{"applied default 4h from clusterqueue policy"},
				AuditFindings: []walltimeutil.AuditFinding{{
					PolicyName: "audit-lq-policy", Action: "reject", Reason: "MaxTRESMinsPerJob", Message: "would exceed GPU-hours limit",
				}},
			},
			wantWarnings:   admission.Warnings{"applied default 4h from clusterqueue policy", "[Audit] would exceed GPU-hours limit"},
			wantEvalCalled: true,
			wantMetrics: []metricExpectation{
				{"unknown", "Enforce", "default", "DefaultTime", 1},
				{"audit-lq-policy", "Audit", "reject", "MaxTRESMinsPerJob", 1},
			},
			wantTotalSeries: 2,
		},
	}

	for name, tc := range testCases {
		t.Run(name, func(t *testing.T) {
			features.SetFeatureGateDuringTest(t, features.WalltimePolicy, true)
			resetWalltimeDecisionMetrics(t)

			eval := &fakeWalltimeEvaluator{result: tc.evalResult, err: tc.evalErr}
			wh := NewWorkloadWebhook(WithWalltimeEvaluator(eval))
			wl := tc.workload.DeepCopy()
			origCopy := wl.DeepCopy()

			warnings, err := wh.ValidateCreate(context.Background(), wl)

			if len(tc.wantErrSubstrings) == 0 && err != nil {
				t.Fatalf("ValidateCreate() unexpected error: %v", err)
			}
			if len(tc.wantErrSubstrings) > 0 {
				if err == nil {
					t.Fatalf("ValidateCreate() = nil; want error containing %v", tc.wantErrSubstrings)
				}
				for _, sub := range tc.wantErrSubstrings {
					if !strings.Contains(err.Error(), sub) {
						t.Errorf("ValidateCreate() error = %q; want substring %q", err.Error(), sub)
					}
				}
			}

			if tc.wantNonEmptyWarnings && len(warnings) == 0 {
				t.Errorf("ValidateCreate() warnings = empty; want non-empty")
			}
			if tc.wantWarnings != nil {
				if diff := cmp.Diff(tc.wantWarnings, warnings); diff != "" {
					t.Errorf("ValidateCreate() warnings mismatch (-want +got):\n%s", diff)
				}
			}

			if tc.wantEvalCalled && eval.calls != 1 {
				t.Errorf("evaluator calls = %d; want 1", eval.calls)
			}
			if !tc.wantEvalCalled && eval.calls != 0 {
				t.Errorf("evaluator calls = %d; want 0", eval.calls)
			}

			// ValidateCreate must NEVER mutate the Workload (including PodSpec.terminationGracePeriodSeconds).
			if diff := cmp.Diff(origCopy, wl); diff != "" {
				t.Errorf("ValidateCreate() mutated Workload (-want +got):\n%s", diff)
			}
			if tc.wantGraceUnchanged != nil {
				gotGrace := wl.Spec.PodSets[0].Template.Spec.TerminationGracePeriodSeconds
				if !ptr.Equal(gotGrace, tc.wantGraceUnchanged) {
					t.Errorf("terminationGracePeriodSeconds = %v; want %v", ptrVal64(gotGrace), *tc.wantGraceUnchanged)
				}
			}

			for _, m := range tc.wantMetrics {
				got := testutil.ToFloat64(metrics.WalltimePolicyDecisionsTotal.WithLabelValues(m.policy, m.mode, m.action, m.reason))
				if got != m.value {
					t.Errorf("metric(%q,%q,%q,%q) = %v; want %v", m.policy, m.mode, m.action, m.reason, got, m.value)
				}
			}
			if got := testutil.CollectAndCount(metrics.WalltimePolicyDecisionsTotal); got != tc.wantTotalSeries {
				t.Errorf("WalltimePolicyDecisionsTotal series count = %d; want %d", got, tc.wantTotalSeries)
			}
		})
	}
}

func TestBuildWalltimeInputMultiPodSetAggregation(t *testing.T) {
	features.SetFeatureGateDuringTest(t, features.WalltimePolicy, true)
	resetWalltimeDecisionMetrics(t)

	sidecarPolicy := corev1.ContainerRestartPolicyAlways
	wl := testingutil.MakeWorkload(testWorkloadName, "team-ml").
		Queue("h100-training").
		PriorityClass("qos-high-priority").
		PriorityClassSource(kueueconstants.WorkloadPriorityClassSource).
		MaximumExecutionTimeSeconds(43200).
		PodSets(
			kueue.PodSet{
				Name:  "driver",
				Count: 1,
				Template: corev1.PodTemplateSpec{
					Spec: corev1.PodSpec{
						TerminationGracePeriodSeconds: ptr.To[int64](60),
						Containers: []corev1.Container{{
							Name: "driver",
							Resources: corev1.ResourceRequirements{
								Requests: corev1.ResourceList{
									corev1.ResourceCPU:    resource.MustParse("2"),
									corev1.ResourceMemory: resource.MustParse("4Gi"),
								},
							},
						}},
					},
				},
			},
			kueue.PodSet{
				Name:  "workers",
				Count: 4,
				Template: corev1.PodTemplateSpec{
					Spec: corev1.PodSpec{
						TerminationGracePeriodSeconds: ptr.To[int64](300),
						Overhead:                      corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("500m")},
						InitContainers: []corev1.Container{
							{
								Name:          "sidecar-logger",
								RestartPolicy: &sidecarPolicy,
								Resources:     corev1.ResourceRequirements{Requests: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("500m")}},
							},
							{
								Name:      "init-weights",
								Resources: corev1.ResourceRequirements{Requests: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("10")}},
							},
						},
						Containers: []corev1.Container{{
							Name: "trainer",
							Resources: corev1.ResourceRequirements{
								Requests: corev1.ResourceList{
									corev1.ResourceCPU:    resource.MustParse("8"),
									corev1.ResourceMemory: resource.MustParse("32Gi"),
								},
								// Extended resource set only via Limits must be counted without mutating Requests.
								Limits: corev1.ResourceList{
									corev1.ResourceName("nvidia.com/gpu"): resource.MustParse("8"),
								},
							},
						}},
					},
				},
			},
			kueue.PodSet{
				Name:  "scaled-to-zero",
				Count: 0,
				Template: corev1.PodTemplateSpec{
					Spec: corev1.PodSpec{
						TerminationGracePeriodSeconds: ptr.To[int64](450),
						Containers: []corev1.Container{{
							Name:      "unused",
							Resources: corev1.ResourceRequirements{Requests: corev1.ResourceList{corev1.ResourceName("nvidia.com/gpu"): resource.MustParse("16")}},
						}},
					},
				},
			},
		).Obj()

	origWL := wl.DeepCopy()
	eval := &fakeWalltimeEvaluator{result: walltimeutil.EvaluationResult{
		EffectiveWalltimeSeconds: ptr.To[int32](43200),
		EnforcementMode:          walltimeutil.EnforcementModeEnforce,
		DecisionOutcome:          walltimeutil.DecisionOutcomeAllow,
	}}
	wh := NewWorkloadWebhook(WithWalltimeEvaluator(eval))

	if _, err := wh.ValidateCreate(context.Background(), wl); err != nil {
		t.Fatalf("ValidateCreate() unexpected error: %v", err)
	}
	if diff := cmp.Diff(origWL, wl); diff != "" {
		t.Errorf("ValidateCreate() mutated Workload PodSets (-want +got):\n%s", diff)
	}
	if eval.calls != 1 {
		t.Fatalf("evaluator calls = %d; want 1", eval.calls)
	}

	got := eval.inputs[0]
	if got.Namespace != "team-ml" || got.QueueName != "h100-training" || got.PriorityClassName != "qos-high-priority" {
		t.Errorf("input identity = (%q, %q, %q); want (team-ml, h100-training, qos-high-priority)", got.Namespace, got.QueueName, got.PriorityClassName)
	}
	if !ptr.Equal(got.RequestedWalltimeSeconds, ptr.To[int32](43200)) {
		t.Errorf("RequestedWalltimeSeconds = %v; want 43200", ptrVal(got.RequestedWalltimeSeconds))
	}
	if !ptr.Equal(got.MaxTerminationGraceSeconds, ptr.To[int64](450)) {
		t.Errorf("MaxTerminationGraceSeconds = %v; want 450", ptrVal64(got.MaxTerminationGraceSeconds))
	}

	// CPU: driver 2*1 + workers (max(0.5+10, 0.5+8)+0.5)*4 = 2 + 44 = 46
	// Memory: driver 4Gi*1 + workers 32Gi*4 = 132Gi
	// GPU: workers 8*4 = 32 (scaled-to-zero count=0 excluded)
	wantResources := corev1.ResourceList{
		corev1.ResourceCPU:                    resource.MustParse("46"),
		corev1.ResourceMemory:                 resource.MustParse("132Gi"),
		corev1.ResourceName("nvidia.com/gpu"): resource.MustParse("32"),
	}
	for name, wantQty := range wantResources {
		gotQty, ok := got.TotalResources[name]
		if !ok || gotQty.Cmp(wantQty) != 0 {
			t.Errorf("TotalResources[%q] = %v (present=%v); want %s", name, gotQty.String(), ok, wantQty.String())
		}
	}
	if len(got.TotalResources) != len(wantResources) {
		t.Errorf("TotalResources len = %d (%v); want %d", len(got.TotalResources), got.TotalResources, len(wantResources))
	}

	// Mutating MaxTerminationGraceSeconds pointer on input must not alias PodSpec.
	*got.MaxTerminationGraceSeconds = 99999
	if *wl.Spec.PodSets[2].Template.Spec.TerminationGracePeriodSeconds != 450 {
		t.Errorf("mutating WorkloadInput.MaxTerminationGraceSeconds mutated Workload PodSpec")
	}
}

func TestBuildWalltimeInputPriorityClassAndGraceBoundaries(t *testing.T) {
	t.Run("ignores Pod PriorityClassSource for WorkloadPriorityClassName", func(t *testing.T) {
		wl := testingutil.MakeWorkload(testWorkloadName, testWorkloadNamespace).
			PriorityClass("system-cluster-critical").
			PriorityClassSource(kueueconstants.PodPriorityClassSource).
			Obj()
		input := buildWalltimeInput(wl, nil)
		if input.PriorityClassName != "" {
			t.Errorf("PriorityClassName = %q; want empty for PodPriorityClassSource", input.PriorityClassName)
		}
		if input.MaxTerminationGraceSeconds != nil {
			t.Errorf("MaxTerminationGraceSeconds = %v; want nil when omitted", *input.MaxTerminationGraceSeconds)
		}
	})

	t.Run("falls back to labels for queue and priority class when spec fields empty", func(t *testing.T) {
		wl := testingutil.MakeWorkload(testWorkloadName, testWorkloadNamespace).
			Label(controllerconsts.QueueLabel, "label-queue").
			Label(controllerconsts.WorkloadPriorityClassLabel, "label-qos").
			PodSets(kueue.PodSet{
				Name:     "main",
				Count:    1,
				Template: corev1.PodTemplateSpec{Spec: corev1.PodSpec{TerminationGracePeriodSeconds: ptr.To[int64](0)}},
			}).Obj()
		input := buildWalltimeInput(wl, nil)
		if input.QueueName != "label-queue" || input.PriorityClassName != "label-qos" {
			t.Errorf("got (queue=%q, pc=%q); want (label-queue, label-qos)", input.QueueName, input.PriorityClassName)
		}
		if !ptr.Equal(input.MaxTerminationGraceSeconds, ptr.To[int64](0)) {
			t.Errorf("MaxTerminationGraceSeconds = %v; want 0", ptrVal64(input.MaxTerminationGraceSeconds))
		}
	})
}

func TestWorkloadWebhookValidateUpdateWalltime(t *testing.T) {
	admittedWorkload := func(maxExec *int32, labels map[string]string) *kueue.Workload {
		wl := makeQueueWorkload().Obj()
		wl.Spec.MaximumExecutionTimeSeconds = maxExec
		if labels != nil {
			wl.Labels = labels
		}
		wl.Status.Conditions = []metav1.Condition{{
			Type:               kueue.WorkloadAdmitted,
			Status:             metav1.ConditionTrue,
			LastTransitionTime: metav1.Now(),
			Reason:             "Admitted",
		}}
		return wl
	}

	testCases := map[string]struct {
		oldWL             *kueue.Workload
		newWL             *kueue.Workload
		evalResult        walltimeutil.EvaluationResult
		evalErr           error
		wantErrSubstrings []string
		wantWarnings      admission.Warnings
		wantEvalCalled    bool
		wantMetricCount   int
	}{
		"admitted workload rejects increasing maximumExecutionTimeSeconds": {
			oldWL:             admittedWorkload(ptr.To[int32](3600), nil),
			newWL:             admittedWorkload(ptr.To[int32](7200), nil),
			wantErrSubstrings: []string{"spec.maximumExecutionTimeSeconds", "immutable"},
		},
		"admitted workload rejects decreasing maximumExecutionTimeSeconds": {
			oldWL:             admittedWorkload(ptr.To[int32](3600), nil),
			newWL:             admittedWorkload(ptr.To[int32](1800), nil),
			wantErrSubstrings: []string{"spec.maximumExecutionTimeSeconds", "immutable"},
		},
		"admitted workload rejects adding maximumExecutionTimeSeconds": {
			oldWL:             admittedWorkload(nil, nil),
			newWL:             admittedWorkload(ptr.To[int32](3600), nil),
			wantErrSubstrings: []string{"spec.maximumExecutionTimeSeconds", "immutable"},
		},
		"admitted workload rejects removing maximumExecutionTimeSeconds": {
			oldWL:             admittedWorkload(ptr.To[int32](3600), nil),
			newWL:             admittedWorkload(nil, nil),
			wantErrSubstrings: []string{"spec.maximumExecutionTimeSeconds", "immutable"},
		},
		"admitted workload rejects removing walltime label": {
			oldWL:             admittedWorkload(ptr.To[int32](3600), map[string]string{controllerconsts.WalltimeLabel: "1h"}),
			newWL:             admittedWorkload(ptr.To[int32](3600), nil),
			wantErrSubstrings: []string{"metadata.labels[kueue.x-k8s.io/walltime]", "immutable"},
		},
		"admitted workload rejects changing walltime label": {
			oldWL:             admittedWorkload(ptr.To[int32](3600), map[string]string{controllerconsts.WalltimeLabel: "1h"}),
			newWL:             admittedWorkload(ptr.To[int32](3600), map[string]string{controllerconsts.WalltimeLabel: "2h"}),
			wantErrSubstrings: []string{"metadata.labels[kueue.x-k8s.io/walltime]", "immutable"},
		},
		"admitted workload rejects removing empty walltime label": {
			oldWL:             admittedWorkload(ptr.To[int32](3600), map[string]string{controllerconsts.WalltimeLabel: ""}),
			newWL:             admittedWorkload(ptr.To[int32](3600), nil),
			wantErrSubstrings: []string{"metadata.labels[kueue.x-k8s.io/walltime]", "immutable"},
		},
		"admitted workload rejects removing max-exec-time-seconds label": {
			oldWL:             admittedWorkload(ptr.To[int32](3600), map[string]string{controllerconsts.MaxExecTimeSecondsLabel: "3600"}),
			newWL:             admittedWorkload(ptr.To[int32](3600), nil),
			wantErrSubstrings: []string{"metadata.labels[kueue.x-k8s.io/max-exec-time-seconds]", "immutable"},
		},
		"admitted workload allows status-only update (expiresAt / eviction) without calling evaluator": {
			oldWL: admittedWorkload(ptr.To[int32](3600), map[string]string{controllerconsts.WalltimeLabel: "1h"}),
			newWL: func() *kueue.Workload {
				wl := admittedWorkload(ptr.To[int32](3600), map[string]string{controllerconsts.WalltimeLabel: "1h"})
				now := metav1.Now()
				wl.Status.ExpiresAt = &now
				return wl
			}(),
			evalResult: walltimeutil.EvaluationResult{
				EnforcementMode: walltimeutil.EnforcementModeEnforce,
				DecisionOutcome: walltimeutil.DecisionOutcomeDeny,
				Violations: []walltimeutil.Violation{{
					PolicyName: "tightened-policy", Field: "duration", Reason: "MaxWall", Message: "would fail if re-evaluated",
				}},
			},
		},
		"admitted workload allows deactivation (spec.active=false) without calling evaluator": {
			oldWL: admittedWorkload(ptr.To[int32](3600), nil),
			newWL: func() *kueue.Workload {
				wl := admittedWorkload(ptr.To[int32](3600), nil)
				wl.Spec.Active = ptr.To(false)
				return wl
			}(),
			evalErr: errors.New("should not be called"),
		},
		"pre-admission update within policy succeeds": {
			oldWL: makeQueueWorkload().MaximumExecutionTimeSeconds(3600).Obj(),
			newWL: makeQueueWorkload().MaximumExecutionTimeSeconds(7200).Obj(),
			evalResult: walltimeutil.EvaluationResult{
				EffectiveWalltimeSeconds: ptr.To[int32](7200),
				EnforcementMode:          walltimeutil.EnforcementModeEnforce,
				DecisionOutcome:          walltimeutil.DecisionOutcomeAllow,
			},
			wantEvalCalled: true,
		},
		"pre-admission update exceeding MaxWall is rejected": {
			oldWL: makeQueueWorkload().MaximumExecutionTimeSeconds(3600).Obj(),
			newWL: makeQueueWorkload().MaximumExecutionTimeSeconds(259200).Obj(),
			evalResult: walltimeutil.EvaluationResult{
				EnforcementMode: walltimeutil.EnforcementModeEnforce,
				DecisionOutcome: walltimeutil.DecisionOutcomeDeny,
				Violations: []walltimeutil.Violation{{
					PolicyName: "standard-tenant-queues", Field: "duration", Reason: "MaxWall", Message: "requested 72h exceeds effective max 48h",
				}},
			},
			wantErrSubstrings: []string{"spec.maximumExecutionTimeSeconds", "requested 72h exceeds effective max 48h"},
			wantEvalCalled:    true,
			wantMetricCount:   1,
		},
		"pre-admission update raising terminationGracePeriodSeconds above ceiling is rejected without mutating": {
			oldWL: makeWorkloadWithGrace(testWorkloadName, testWorkloadNamespace, ptr.To[int64](60)),
			newWL: makeWorkloadWithGrace(testWorkloadName, testWorkloadNamespace, ptr.To[int64](600)),
			evalResult: walltimeutil.EvaluationResult{
				EnforcementMode: walltimeutil.EnforcementModeEnforce,
				DecisionOutcome: walltimeutil.DecisionOutcomeDeny,
				Violations: []walltimeutil.Violation{{
					PolicyName: "gpu-partition", Field: "gracePeriod", Reason: "GracePeriodExceeded", Message: "terminationGracePeriodSeconds 600s exceeds ceiling 300s",
				}},
			},
			wantErrSubstrings: []string{"spec.podSets", "terminationGracePeriodSeconds 600s exceeds ceiling 300s"},
			wantEvalCalled:    true,
			wantMetricCount:   1,
		},
		"pre-admission update adding dual-label conflict is rejected": {
			oldWL: makeQueueWorkload().Label(controllerconsts.WalltimeLabel, "10h").Obj(),
			newWL: makeQueueWorkload().
				Label(controllerconsts.WalltimeLabel, "10h").
				Label(controllerconsts.MaxExecTimeSecondsLabel, "36000").Obj(),
			wantErrSubstrings: []string{"metadata.labels[kueue.x-k8s.io/walltime]", walltimeutil.ErrDualLabelConflict.Error()},
		},
		"pre-admission update in Audit mode returns warning and does not reject": {
			oldWL: makeQueueWorkload().MaximumExecutionTimeSeconds(3600).Obj(),
			newWL: makeQueueWorkload().MaximumExecutionTimeSeconds(259200).Obj(),
			evalResult: walltimeutil.EvaluationResult{
				EnforcementMode: walltimeutil.EnforcementModeAudit,
				DecisionOutcome: walltimeutil.DecisionOutcomeAudit,
				AuditFindings: []walltimeutil.AuditFinding{{
					PolicyName: "audit-tenant", Action: "reject", Reason: "MaxWall", Message: "requested 72h exceeds effective max 48h",
				}},
			},
			wantWarnings:    admission.Warnings{"[Audit] requested 72h exceeds effective max 48h"},
			wantEvalCalled:  true,
			wantMetricCount: 1,
		},
	}

	for name, tc := range testCases {
		t.Run(name, func(t *testing.T) {
			features.SetFeatureGateDuringTest(t, features.WalltimePolicy, true)
			resetWalltimeDecisionMetrics(t)

			eval := &fakeWalltimeEvaluator{result: tc.evalResult, err: tc.evalErr}
			wh := NewWorkloadWebhook(WithWalltimeEvaluator(eval))
			oldWL := tc.oldWL.DeepCopy()
			newWL := tc.newWL.DeepCopy()
			newOrig := newWL.DeepCopy()

			warnings, err := wh.ValidateUpdate(context.Background(), oldWL, newWL)

			if len(tc.wantErrSubstrings) == 0 && err != nil {
				t.Fatalf("ValidateUpdate() unexpected error: %v", err)
			}
			if len(tc.wantErrSubstrings) > 0 {
				if err == nil {
					t.Fatalf("ValidateUpdate() = nil; want error containing %v", tc.wantErrSubstrings)
				}
				for _, sub := range tc.wantErrSubstrings {
					if !strings.Contains(err.Error(), sub) {
						t.Errorf("ValidateUpdate() error = %q; want substring %q", err.Error(), sub)
					}
				}
			}

			if tc.wantWarnings != nil {
				if diff := cmp.Diff(tc.wantWarnings, warnings); diff != "" {
					t.Errorf("ValidateUpdate() warnings mismatch (-want +got):\n%s", diff)
				}
			}
			if diff := cmp.Diff(newOrig, newWL); diff != "" {
				t.Errorf("ValidateUpdate() mutated newWL (-want +got):\n%s", diff)
			}

			if tc.wantEvalCalled && eval.calls != 1 {
				t.Errorf("evaluator calls = %d; want 1", eval.calls)
			}
			if !tc.wantEvalCalled && eval.calls != 0 {
				t.Errorf("evaluator calls = %d; want 0", eval.calls)
			}
			if got := testutil.CollectAndCount(metrics.WalltimePolicyDecisionsTotal); got != tc.wantMetricCount {
				t.Errorf("WalltimePolicyDecisionsTotal series count = %d; want %d", got, tc.wantMetricCount)
			}
		})
	}
}

func makeWorkloadWithGrace(name, ns string, grace *int64) *kueue.Workload {
	return testingutil.MakeWorkload(name, ns).
		Queue("h100-queue").
		PodSets(kueue.PodSet{
			Name:  "main",
			Count: 2,
			Template: corev1.PodTemplateSpec{
				Spec: corev1.PodSpec{
					TerminationGracePeriodSeconds: grace,
					Containers: []corev1.Container{{
						Name:      "worker",
						Resources: corev1.ResourceRequirements{Requests: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("4")}},
					}},
				},
			},
		}).Obj()
}

func TestWorkloadWebhookChainedDefaultThenValidateCreate(t *testing.T) {
	realisticEnforceEvaluator := func() *fakeWalltimeEvaluator {
		const defaultSec, maxSec int32 = 14400, 172800
		return &fakeWalltimeEvaluator{
			evaluateFn: func(_ context.Context, input walltimeutil.WorkloadInput) (walltimeutil.EvaluationResult, error) {
				if input.RequestedWalltimeSeconds == nil {
					return walltimeutil.EvaluationResult{
						DefaultedWalltimeSeconds: ptr.To(defaultSec),
						EffectiveWalltimeSeconds: ptr.To(defaultSec),
						EnforcementMode:          walltimeutil.EnforcementModeEnforce,
						DecisionOutcome:          walltimeutil.DecisionOutcomeDefaulted,
						Warnings:                 []string{"no walltime specified; applied default 4h (14400s) from LocalQueue policy standard-tenant-queues (max: 48h)."},
					}, nil
				}
				req := *input.RequestedWalltimeSeconds
				if req > maxSec {
					return walltimeutil.EvaluationResult{
						EffectiveWalltimeSeconds: ptr.To(req),
						EnforcementMode:          walltimeutil.EnforcementModeEnforce,
						DecisionOutcome:          walltimeutil.DecisionOutcomeDeny,
						Violations: []walltimeutil.Violation{{
							PolicyName: "standard-tenant-queues", Field: "duration", Reason: "MaxWall", Message: "requested walltime exceeds effective max 48h",
						}},
					}, nil
				}
				return walltimeutil.EvaluationResult{
					EffectiveWalltimeSeconds: ptr.To(req),
					EnforcementMode:          walltimeutil.EnforcementModeEnforce,
					DecisionOutcome:          walltimeutil.DecisionOutcomeAllow,
				}, nil
			},
		}
	}

	t.Run("Enforce DefaultTime chained Default then ValidateCreate emits warning and records metric", func(t *testing.T) {
		features.SetFeatureGateDuringTest(t, features.WalltimePolicy, true)
		resetWalltimeDecisionMetrics(t)

		wh := NewWorkloadWebhook(WithWalltimeEvaluator(realisticEnforceEvaluator()))
		wl := makeQueueWorkload().Obj()
		if err := wh.Default(context.Background(), wl); err != nil {
			t.Fatalf("Default() unexpected error: %v", err)
		}
		if !ptr.Equal(wl.Spec.MaximumExecutionTimeSeconds, ptr.To[int32](14400)) {
			t.Fatalf("after Default(), spec.maximumExecutionTimeSeconds = %v; want 14400", ptrVal(wl.Spec.MaximumExecutionTimeSeconds))
		}
		warnings, err := wh.ValidateCreate(context.Background(), wl)
		if err != nil {
			t.Fatalf("ValidateCreate() unexpected error: %v", err)
		}
		wantWarnings := admission.Warnings{"no walltime specified; applied default 4h (14400s) from LocalQueue policy standard-tenant-queues (max: 48h)."}
		if diff := cmp.Diff(wantWarnings, warnings); diff != "" {
			t.Errorf("ValidateCreate() warnings mismatch (-want +got):\n%s", diff)
		}
		if got := testutil.ToFloat64(metrics.WalltimePolicyDecisionsTotal.WithLabelValues("unknown", "Enforce", "default", "DefaultTime")); got != 1 {
			t.Errorf("DefaultTime metric = %v; want 1", got)
		}
		// Subsequent pre-admission ValidateUpdate must not re-emit DefaultTime warning or double-count metric.
		updated := wl.DeepCopy()
		updated.Spec.PodSets = []kueue.PodSet{{
			Name: "main", Count: 3,
			Template: corev1.PodTemplateSpec{Spec: corev1.PodSpec{Containers: []corev1.Container{{Name: "c", Resources: corev1.ResourceRequirements{Requests: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("2")}}}}}},
		}}
		if updateWarnings, err := wh.ValidateUpdate(context.Background(), wl, updated); err != nil || len(updateWarnings) != 0 {
			t.Fatalf("ValidateUpdate() = (%v, %v); want (nil, nil)", updateWarnings, err)
		}
		if got := testutil.ToFloat64(metrics.WalltimePolicyDecisionsTotal.WithLabelValues("unknown", "Enforce", "default", "DefaultTime")); got != 1 {
			t.Errorf("DefaultTime metric after update = %v; want 1", got)
		}
	})

	t.Run("explicit spec equal to DefaultTime does not emit false DefaultTime warning or metric", func(t *testing.T) {
		features.SetFeatureGateDuringTest(t, features.WalltimePolicy, true)
		resetWalltimeDecisionMetrics(t)

		wh := NewWorkloadWebhook(WithWalltimeEvaluator(realisticEnforceEvaluator()))
		wl := makeQueueWorkload().MaximumExecutionTimeSeconds(14400).Obj()
		if err := wh.Default(context.Background(), wl); err != nil {
			t.Fatalf("Default() unexpected error: %v", err)
		}
		if warnings, err := wh.ValidateCreate(context.Background(), wl); err != nil || len(warnings) != 0 {
			t.Fatalf("ValidateCreate() = (%v, %v); want (nil, nil)", warnings, err)
		}
		if got := testutil.CollectAndCount(metrics.WalltimePolicyDecisionsTotal); got != 0 {
			t.Errorf("WalltimePolicyDecisionsTotal series count = %d; want 0", got)
		}
	})

	t.Run("user walltime label equal to DefaultTime does not emit false DefaultTime warning or metric", func(t *testing.T) {
		features.SetFeatureGateDuringTest(t, features.WalltimePolicy, true)
		resetWalltimeDecisionMetrics(t)

		wh := NewWorkloadWebhook(WithWalltimeEvaluator(realisticEnforceEvaluator()))
		wl := makeQueueWorkload().Label(controllerconsts.WalltimeLabel, "4h").Obj()
		if err := wh.Default(context.Background(), wl); err != nil {
			t.Fatalf("Default() unexpected error: %v", err)
		}
		if !ptr.Equal(wl.Spec.MaximumExecutionTimeSeconds, ptr.To[int32](14400)) {
			t.Fatalf("spec.maximumExecutionTimeSeconds = %v; want 14400", ptrVal(wl.Spec.MaximumExecutionTimeSeconds))
		}
		if warnings, err := wh.ValidateCreate(context.Background(), wl); err != nil || len(warnings) != 0 {
			t.Fatalf("ValidateCreate() = (%v, %v); want (nil, nil)", warnings, err)
		}
		if got := testutil.CollectAndCount(metrics.WalltimePolicyDecisionsTotal); got != 0 {
			t.Errorf("WalltimePolicyDecisionsTotal series count = %d; want 0", got)
		}
	})

	t.Run("forged walltime-defaulted annotation cannot bypass MaxWall validation", func(t *testing.T) {
		features.SetFeatureGateDuringTest(t, features.WalltimePolicy, true)
		resetWalltimeDecisionMetrics(t)

		wh := NewWorkloadWebhook(WithWalltimeEvaluator(realisticEnforceEvaluator()))
		wl := makeQueueWorkload().MaximumExecutionTimeSeconds(259200).Obj()
		wl.Annotations = map[string]string{walltimeDefaultedAnnotation: "259200"}
		if err := wh.Default(context.Background(), wl); err != nil {
			t.Fatalf("Default() unexpected error: %v", err)
		}
		if _, err := wh.ValidateCreate(context.Background(), wl); err == nil || !strings.Contains(err.Error(), "exceeds effective max 48h") {
			t.Fatalf("ValidateCreate() err = %v; want MaxWall rejection", err)
		}
		if got := testutil.ToFloat64(metrics.WalltimePolicyDecisionsTotal.WithLabelValues("standard-tenant-queues", "Enforce", "reject", "MaxWall")); got != 1 {
			t.Errorf("MaxWall reject metric = %v; want 1", got)
		}
	})

	t.Run("Audit mode chained Default then ValidateCreate never mutates and emits Audit warning", func(t *testing.T) {
		features.SetFeatureGateDuringTest(t, features.WalltimePolicy, true)
		resetWalltimeDecisionMetrics(t)

		eval := &fakeWalltimeEvaluator{result: walltimeutil.EvaluationResult{
			DefaultedWalltimeSeconds: ptr.To[int32](14400),
			EnforcementMode:          walltimeutil.EnforcementModeAudit,
			DecisionOutcome:          walltimeutil.DecisionOutcomeAudit,
			Warnings:                 []string{"[Audit] no walltime specified; policy standard-tenant-queues would apply default 4h under Enforce mode."},
			AuditFindings: []walltimeutil.AuditFinding{{
				PolicyName: "standard-tenant-queues", Action: "default", Reason: "DefaultTime",
				Message: "no walltime specified; policy standard-tenant-queues would apply default 4h under Enforce mode.",
			}},
		}}
		wh := NewWorkloadWebhook(WithWalltimeEvaluator(eval))
		wl := makeQueueWorkload().Obj()
		orig := wl.DeepCopy()
		if err := wh.Default(context.Background(), wl); err != nil {
			t.Fatalf("Default() unexpected error: %v", err)
		}
		if diff := cmp.Diff(orig, wl); diff != "" {
			t.Fatalf("Default() in Audit mode mutated Workload (-want +got):\n%s", diff)
		}
		warnings, err := wh.ValidateCreate(context.Background(), wl)
		if err != nil {
			t.Fatalf("ValidateCreate() unexpected error in Audit mode: %v", err)
		}
		if len(warnings) != 1 || !strings.Contains(warnings[0], "[Audit]") {
			t.Errorf("ValidateCreate() warnings = %v; want [Audit] warning", warnings)
		}
		if got := testutil.ToFloat64(metrics.WalltimePolicyDecisionsTotal.WithLabelValues("standard-tenant-queues", "Audit", "default", "DefaultTime")); got != 1 {
			t.Errorf("Audit metric = %v; want 1", got)
		}
	})
}

func ptrVal(p *int32) any {
	if p == nil {
		return nil
	}
	return *p
}

func ptrVal64(p *int64) any {
	if p == nil {
		return nil
	}
	return *p
}
