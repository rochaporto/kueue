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

package statefulset

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/google/go-cmp/cmp"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/webhook/admission"

	"sigs.k8s.io/kueue/pkg/controller/constants"
	"sigs.k8s.io/kueue/pkg/controller/jobframework"
	"sigs.k8s.io/kueue/pkg/features"
	utiltesting "sigs.k8s.io/kueue/pkg/util/testing"
	testingstatefulset "sigs.k8s.io/kueue/pkg/util/testingjobs/statefulset"
	walltimeutil "sigs.k8s.io/kueue/pkg/util/walltime"
)

type fakeWalltimeEvaluator struct {
	fn     func(ctx context.Context, input walltimeutil.WorkloadInput) (walltimeutil.EvaluationResult, error)
	inputs []walltimeutil.WorkloadInput
}

func (f *fakeWalltimeEvaluator) Evaluate(ctx context.Context, input walltimeutil.WorkloadInput) (walltimeutil.EvaluationResult, error) {
	f.inputs = append(f.inputs, input)
	if f.fn != nil {
		return f.fn(ctx, input)
	}
	return walltimeutil.EvaluationResult{}, nil
}

func (f *fakeWalltimeEvaluator) ResolveWarningLeadTime(_ context.Context, _, _, _ string) (time.Duration, error) {
	return 0, nil
}

func TestStatefulSetWebhookWalltime(t *testing.T) {
	ctx := context.Background()
	cli := utiltesting.NewClientBuilder().Build()

	t.Run("walltime 10h translation propagates to pod template and ValidateCreate succeeds", func(t *testing.T) {
		features.SetFeatureGateDuringTest(t, features.WalltimePolicy, true)
		eval := &fakeWalltimeEvaluator{
			fn: func(_ context.Context, input walltimeutil.WorkloadInput) (walltimeutil.EvaluationResult, error) {
				return walltimeutil.EvaluationResult{
					EffectiveWalltimeSeconds: input.RequestedWalltimeSeconds,
					EnforcementMode:          walltimeutil.EnforcementModeEnforce,
					DecisionOutcome:          walltimeutil.DecisionOutcomeAllow,
				}, nil
			},
		}
		wh := newWebhook(cli, jobframework.WithWalltimeEvaluator(eval))

		ss := testingstatefulset.MakeStatefulSet("wt-ss", "default").
			Replicas(3).
			Queue("h100-training").
			Label(constants.WalltimeLabel, "10h").
			Obj()

		if err := wh.Default(ctx, ss); err != nil {
			t.Fatalf("Default() unexpected error: %v", err)
		}
		if got := ss.Labels[constants.MaxExecTimeSecondsLabel]; got != "36000" {
			t.Fatalf("Default() metadata max-exec-time-seconds = %q; want 36000", got)
		}
		if got := ss.Spec.Template.Labels[constants.MaxExecTimeSecondsLabel]; got != "36000" {
			t.Fatalf("Default() pod template max-exec-time-seconds = %q; want 36000", got)
		}

		warns, err := wh.ValidateCreate(ctx, ss)
		if err != nil {
			t.Fatalf("ValidateCreate() unexpected error: %v", err)
		}
		if len(warns) != 0 {
			t.Fatalf("ValidateCreate() warnings = %v; want none", warns)
		}
		if len(eval.inputs) == 0 || eval.inputs[len(eval.inputs)-1].RequestedWalltimeSeconds == nil || *eval.inputs[len(eval.inputs)-1].RequestedWalltimeSeconds != 36000 {
			t.Fatalf("Evaluator saw RequestedWalltimeSeconds = %v; want 36000", eval.inputs)
		}
	})

	t.Run("dual-label conflict rejected without propagating conflicting label", func(t *testing.T) {
		features.SetFeatureGateDuringTest(t, features.WalltimePolicy, true)
		wh := newWebhook(cli, jobframework.WithWalltimeEvaluator(&fakeWalltimeEvaluator{}))

		ss := testingstatefulset.MakeStatefulSet("dual-ss", "default").
			Queue("h100-training").
			Label(constants.WalltimeLabel, "10h").
			Label(constants.MaxExecTimeSecondsLabel, "36000").
			Obj()

		if err := wh.Default(ctx, ss); err != nil {
			t.Fatalf("Default() unexpected error: %v", err)
		}
		if _, exists := ss.Spec.Template.Labels[constants.MaxExecTimeSecondsLabel]; exists {
			t.Fatalf("Default() should not propagate conflicting max-exec-time-seconds to pod template")
		}
		_, err := wh.ValidateCreate(ctx, ss)
		if err == nil || !strings.Contains(err.Error(), walltimeutil.ErrDualLabelConflict.Error()) {
			t.Fatalf("ValidateCreate() error = %v; want dual-label conflict", err)
		}
	})

	t.Run("DefaultTime injects default, propagates to pod template, and forwards warnings", func(t *testing.T) {
		features.SetFeatureGateDuringTest(t, features.WalltimePolicy, true)
		wantWarn := "no walltime specified; applied default 4h (14400s) from LocalQueue policy statefulset-policy."
		eval := &fakeWalltimeEvaluator{
			fn: func(_ context.Context, input walltimeutil.WorkloadInput) (walltimeutil.EvaluationResult, error) {
				if input.RequestedWalltimeSeconds == nil {
					return walltimeutil.EvaluationResult{
						DefaultedWalltimeSeconds: ptr.To[int32](14400),
						EffectiveWalltimeSeconds: ptr.To[int32](14400),
						Warnings:                 []string{wantWarn},
						EnforcementMode:          walltimeutil.EnforcementModeEnforce,
						DecisionOutcome:          walltimeutil.DecisionOutcomeDefaulted,
					}, nil
				}
				return walltimeutil.EvaluationResult{
					EffectiveWalltimeSeconds: input.RequestedWalltimeSeconds,
					EnforcementMode:          walltimeutil.EnforcementModeEnforce,
					DecisionOutcome:          walltimeutil.DecisionOutcomeAllow,
				}, nil
			},
		}
		wh := newWebhook(cli, jobframework.WithWalltimeEvaluator(eval))

		ss := testingstatefulset.MakeStatefulSet("default-ss", "default").
			Queue("h100-training").
			Obj()

		if err := wh.Default(ctx, ss); err != nil {
			t.Fatalf("Default() unexpected error: %v", err)
		}
		if got := ss.Labels[constants.MaxExecTimeSecondsLabel]; got != "14400" {
			t.Fatalf("Default() metadata max-exec-time-seconds = %q; want 14400", got)
		}
		if got := ss.Spec.Template.Labels[constants.MaxExecTimeSecondsLabel]; got != "14400" {
			t.Fatalf("Default() pod template max-exec-time-seconds = %q; want 14400", got)
		}

		warns, err := wh.ValidateCreate(ctx, ss)
		if err != nil {
			t.Fatalf("ValidateCreate() unexpected error: %v", err)
		}
		if diff := cmp.Diff(admission.Warnings{wantWarn}, warns); diff != "" {
			t.Errorf("ValidateCreate() warnings mismatch (-want +got):\n%s", diff)
		}
	})

	t.Run("MaxWall violation rejected in Enforce mode", func(t *testing.T) {
		features.SetFeatureGateDuringTest(t, features.WalltimePolicy, true)
		eval := &fakeWalltimeEvaluator{
			fn: func(_ context.Context, input walltimeutil.WorkloadInput) (walltimeutil.EvaluationResult, error) {
				if input.RequestedWalltimeSeconds != nil && *input.RequestedWalltimeSeconds > 7200 {
					return walltimeutil.EvaluationResult{
						EnforcementMode: walltimeutil.EnforcementModeEnforce,
						DecisionOutcome: walltimeutil.DecisionOutcomeDeny,
						Violations: []walltimeutil.Violation{{
							PolicyName: "max-2h",
							Field:      "duration",
							Reason:     "MaxWall",
							Message:    "requested 10h exceeds effective max 2h",
						}},
					}, nil
				}
				return walltimeutil.EvaluationResult{EnforcementMode: walltimeutil.EnforcementModeEnforce}, nil
			},
		}
		wh := newWebhook(cli, jobframework.WithWalltimeEvaluator(eval))

		ss := testingstatefulset.MakeStatefulSet("maxwall-ss", "default").
			Queue("h100-training").
			Label(constants.WalltimeLabel, "10h").
			Obj()

		if err := wh.Default(ctx, ss); err != nil {
			t.Fatalf("Default() unexpected error: %v", err)
		}
		_, err := wh.ValidateCreate(ctx, ss)
		if err == nil || !strings.Contains(err.Error(), "exceeds effective max 2h") {
			t.Fatalf("ValidateCreate() error = %v; want MaxWall rejection", err)
		}
	})

	t.Run("gracePeriod ceiling rejects in Enforce mode and never mutates terminationGracePeriodSeconds", func(t *testing.T) {
		features.SetFeatureGateDuringTest(t, features.WalltimePolicy, true)
		eval := &fakeWalltimeEvaluator{
			fn: func(_ context.Context, input walltimeutil.WorkloadInput) (walltimeutil.EvaluationResult, error) {
				if input.MaxTerminationGraceSeconds != nil && *input.MaxTerminationGraceSeconds > 300 {
					return walltimeutil.EvaluationResult{
						EnforcementMode: walltimeutil.EnforcementModeEnforce,
						DecisionOutcome: walltimeutil.DecisionOutcomeDeny,
						Violations: []walltimeutil.Violation{{
							PolicyName: "grace-policy",
							Field:      "gracePeriodSeconds",
							Reason:     "GracePeriod",
							Message:    "terminationGracePeriodSeconds 600 exceeds gracePeriodSeconds 300",
						}},
					}, nil
				}
				return walltimeutil.EvaluationResult{EnforcementMode: walltimeutil.EnforcementModeEnforce}, nil
			},
		}
		wh := newWebhook(cli, jobframework.WithWalltimeEvaluator(eval))

		ss := testingstatefulset.MakeStatefulSet("grace-ss", "default").
			Queue("h100-training").
			Label(constants.WalltimeLabel, "1h").
			Obj()
		ss.Spec.Template.Spec.TerminationGracePeriodSeconds = ptr.To[int64](600)

		if err := wh.Default(ctx, ss); err != nil {
			t.Fatalf("Default() unexpected error: %v", err)
		}
		if got := ptr.Deref(ss.Spec.Template.Spec.TerminationGracePeriodSeconds, -1); got != 600 {
			t.Fatalf("Default() mutated terminationGracePeriodSeconds to %d; want 600", got)
		}
		_, err := wh.ValidateCreate(ctx, ss)
		if err == nil || !strings.Contains(err.Error(), "exceeds gracePeriodSeconds 300") {
			t.Fatalf("ValidateCreate() error = %v; want gracePeriod rejection", err)
		}
		if got := ptr.Deref(ss.Spec.Template.Spec.TerminationGracePeriodSeconds, -1); got != 600 {
			t.Fatalf("ValidateCreate() mutated terminationGracePeriodSeconds to %d; want 600", got)
		}
	})

	t.Run("MaxTRESMinsPerJob aggregates resources scaled by replicas", func(t *testing.T) {
		features.SetFeatureGateDuringTest(t, features.WalltimePolicy, true)
		gpuRes := corev1.ResourceName("nvidia.com/gpu")
		eval := &fakeWalltimeEvaluator{
			fn: func(_ context.Context, input walltimeutil.WorkloadInput) (walltimeutil.EvaluationResult, error) {
				gpuQty := input.TotalResources[gpuRes]
				if input.RequestedWalltimeSeconds != nil && gpuQty.Value()*int64(*input.RequestedWalltimeSeconds) > 72000 {
					return walltimeutil.EvaluationResult{
						EnforcementMode: walltimeutil.EnforcementModeEnforce,
						DecisionOutcome: walltimeutil.DecisionOutcomeDeny,
						Violations: []walltimeutil.Violation{{
							PolicyName: "gpu-budget",
							Field:      "maxPerJob",
							Reason:     "MaxTRESMinsPerJob",
							Message:    "nvidia.com/gpu resource-time exceeds maxPerJob limit",
						}},
					}, nil
				}
				return walltimeutil.EvaluationResult{EnforcementMode: walltimeutil.EnforcementModeEnforce}, nil
			},
		}
		wh := newWebhook(cli, jobframework.WithWalltimeEvaluator(eval))

		ss := testingstatefulset.MakeStatefulSet("tres-ss", "default").
			Replicas(4).
			Queue("h100-training").
			Request(gpuRes, "2").
			Label(constants.WalltimeLabel, "10h").
			Obj()

		if err := wh.Default(ctx, ss); err != nil {
			t.Fatalf("Default() unexpected error: %v", err)
		}
		_, err := wh.ValidateCreate(ctx, ss)
		if err == nil || !strings.Contains(err.Error(), "exceeds maxPerJob limit") {
			t.Fatalf("ValidateCreate() error = %v; want MaxTRESMinsPerJob rejection", err)
		}
		lastInput := eval.inputs[len(eval.inputs)-1]
		if got := lastInput.TotalResources[gpuRes]; got.Cmp(resource.MustParse("8")) != 0 {
			t.Fatalf("Evaluator TotalResources[%s] = %s; want 8", gpuRes, got.String())
		}
	})

	t.Run("Audit mode is strictly non-destructive and surfaces Audit warnings", func(t *testing.T) {
		features.SetFeatureGateDuringTest(t, features.WalltimePolicy, true)
		auditMsg := "[Audit] requested 10h exceeds max 2h under policy ss-audit"
		eval := &fakeWalltimeEvaluator{
			fn: func(_ context.Context, _ walltimeutil.WorkloadInput) (walltimeutil.EvaluationResult, error) {
				return walltimeutil.EvaluationResult{
					DefaultedWalltimeSeconds: ptr.To[int32](14400),
					EnforcementMode:          walltimeutil.EnforcementModeAudit,
					DecisionOutcome:          walltimeutil.DecisionOutcomeAudit,
					AuditFindings: []walltimeutil.AuditFinding{{
						PolicyName: "ss-audit",
						Action:     walltimeutil.DecisionOutcomeAudit,
						Reason:     "MaxWall",
						Message:    auditMsg,
					}},
				}, nil
			},
		}
		wh := newWebhook(cli, jobframework.WithWalltimeEvaluator(eval))

		ss := testingstatefulset.MakeStatefulSet("audit-ss", "default").
			Queue("h100-training").
			Label(constants.WalltimeLabel, "10h").
			Obj()
		ss.Spec.Template.Spec.TerminationGracePeriodSeconds = ptr.To[int64](600)

		if err := wh.Default(ctx, ss); err != nil {
			t.Fatalf("Default() unexpected error: %v", err)
		}
		if _, exists := ss.Labels[constants.MaxExecTimeSecondsLabel]; exists {
			t.Fatalf("Audit mode Default() mutated metadata max-exec-time-seconds: %v", ss.Labels)
		}
		if _, exists := ss.Spec.Template.Labels[constants.MaxExecTimeSecondsLabel]; exists {
			t.Fatalf("Audit mode Default() mutated pod template max-exec-time-seconds: %v", ss.Spec.Template.Labels)
		}
		if got := ptr.Deref(ss.Spec.Template.Spec.TerminationGracePeriodSeconds, -1); got != 600 {
			t.Fatalf("Audit mode Default() mutated terminationGracePeriodSeconds to %d; want 600", got)
		}

		warns, err := wh.ValidateCreate(ctx, ss)
		if err != nil {
			t.Fatalf("Audit mode ValidateCreate() unexpected error: %v", err)
		}
		if diff := cmp.Diff(admission.Warnings{auditMsg}, warns); diff != "" {
			t.Errorf("Audit mode ValidateCreate() warnings mismatch (-want +got):\n%s", diff)
		}
	})

	t.Run("unmanaged StatefulSet without queue or walltime labels skips evaluation", func(t *testing.T) {
		features.SetFeatureGateDuringTest(t, features.WalltimePolicy, true)
		eval := &fakeWalltimeEvaluator{
			fn: func(_ context.Context, _ walltimeutil.WorkloadInput) (walltimeutil.EvaluationResult, error) {
				t.Errorf("Evaluator should not be called for unmanaged StatefulSet")
				return walltimeutil.EvaluationResult{}, nil
			},
		}
		wh := newWebhook(cli, jobframework.WithWalltimeEvaluator(eval))

		ss := testingstatefulset.MakeStatefulSet("unmanaged-ss", "default").Obj()
		if err := wh.Default(ctx, ss); err != nil {
			t.Fatalf("Default() unexpected error: %v", err)
		}
		if warns, err := wh.ValidateCreate(ctx, ss); err != nil || len(warns) != 0 {
			t.Fatalf("ValidateCreate() = (%v, %v); want (nil, nil)", warns, err)
		}
		if len(eval.inputs) != 0 {
			t.Fatalf("Evaluator called %d times for unmanaged StatefulSet; want 0", len(eval.inputs))
		}
	})

	t.Run("ValidateUpdate enforces walltime immutability and re-evaluates gracePeriod changes", func(t *testing.T) {
		features.SetFeatureGateDuringTest(t, features.WalltimePolicy, true)
		eval := &fakeWalltimeEvaluator{
			fn: func(_ context.Context, input walltimeutil.WorkloadInput) (walltimeutil.EvaluationResult, error) {
				if input.MaxTerminationGraceSeconds != nil && *input.MaxTerminationGraceSeconds > 300 {
					return walltimeutil.EvaluationResult{
						EnforcementMode: walltimeutil.EnforcementModeEnforce,
						DecisionOutcome: walltimeutil.DecisionOutcomeDeny,
						Violations: []walltimeutil.Violation{{
							PolicyName: "grace-policy",
							Field:      "gracePeriodSeconds",
							Reason:     "GracePeriod",
							Message:    "exceeds gracePeriodSeconds 300",
						}},
					}, nil
				}
				return walltimeutil.EvaluationResult{EnforcementMode: walltimeutil.EnforcementModeEnforce}, nil
			},
		}
		wh := newWebhook(cli, jobframework.WithWalltimeEvaluator(eval))

		oldSS := testingstatefulset.MakeStatefulSet("upd-ss", "default").
			Replicas(2).
			Queue("h100-training").
			Label(constants.WalltimeLabel, "1h").
			Obj()
		if err := wh.Default(ctx, oldSS); err != nil {
			t.Fatalf("Default() unexpected error: %v", err)
		}

		// Mutating walltime label on StatefulSet update must be rejected as immutable.
		changedWalltime := oldSS.DeepCopy()
		changedWalltime.Labels[constants.WalltimeLabel] = "2h"
		if _, err := wh.ValidateUpdate(ctx, oldSS, changedWalltime); err == nil || !strings.Contains(err.Error(), "immutable") {
			t.Fatalf("ValidateUpdate() walltime change = %v; want immutable error", err)
		}

		// Updating terminationGracePeriodSeconds past ceiling must be rejected without mutation.
		changedGrace := oldSS.DeepCopy()
		changedGrace.Spec.Template.Spec.TerminationGracePeriodSeconds = ptr.To[int64](600)
		if _, err := wh.ValidateUpdate(ctx, oldSS, changedGrace); err == nil || !strings.Contains(err.Error(), "exceeds gracePeriodSeconds 300") {
			t.Fatalf("ValidateUpdate() gracePeriod violation = %v; want rejection", err)
		}
		if got := ptr.Deref(changedGrace.Spec.Template.Spec.TerminationGracePeriodSeconds, -1); got != 600 {
			t.Fatalf("ValidateUpdate() mutated terminationGracePeriodSeconds to %d; want 600", got)
		}
	})

	t.Run("WalltimePolicy feature gate false preserves existing behavior", func(t *testing.T) {
		features.SetFeatureGateDuringTest(t, features.WalltimePolicy, false)
		eval := &fakeWalltimeEvaluator{
			fn: func(_ context.Context, _ walltimeutil.WorkloadInput) (walltimeutil.EvaluationResult, error) {
				t.Errorf("Evaluator should not be called when WalltimePolicy feature gate is disabled")
				return walltimeutil.EvaluationResult{}, nil
			},
		}
		wh := newWebhook(cli, jobframework.WithWalltimeEvaluator(eval))

		ss := testingstatefulset.MakeStatefulSet("disabled-ss", "default").
			Queue("h100-training").
			Label(constants.WalltimeLabel, "10h").
			Obj()
		if err := wh.Default(ctx, ss); err != nil {
			t.Fatalf("Default() unexpected error: %v", err)
		}
		if _, exists := ss.Labels[constants.MaxExecTimeSecondsLabel]; exists {
			t.Fatalf("Default() unexpectedly translated walltime when gate is disabled")
		}
		if _, exists := ss.Spec.Template.Labels[constants.MaxExecTimeSecondsLabel]; exists {
			t.Fatalf("Default() unexpectedly mutated pod template when gate is disabled")
		}
		warns, err := wh.ValidateCreate(ctx, ss)
		if err != nil || len(warns) != 0 {
			t.Fatalf("ValidateCreate() = (%v, %v); want (nil, nil)", warns, err)
		}
		if len(eval.inputs) != 0 {
			t.Fatalf("Evaluator called %d times when gate disabled; want 0", len(eval.inputs))
		}
	})
}
