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

package deployment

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
	testingdeployment "sigs.k8s.io/kueue/pkg/util/testingjobs/deployment"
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

func TestDeploymentWebhookWalltime(t *testing.T) {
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

		d := testingdeployment.MakeDeployment("wt-deploy", "default").
			Queue("h100-training").
			Label(constants.WalltimeLabel, "10h").
			Obj()
		d.Spec.Replicas = ptr.To[int32](3)

		if err := wh.Default(ctx, d); err != nil {
			t.Fatalf("Default() unexpected error: %v", err)
		}
		if got := d.Labels[constants.MaxExecTimeSecondsLabel]; got != "36000" {
			t.Fatalf("Default() metadata max-exec-time-seconds = %q; want 36000", got)
		}
		if got := d.Spec.Template.Labels[constants.MaxExecTimeSecondsLabel]; got != "36000" {
			t.Fatalf("Default() pod template max-exec-time-seconds = %q; want 36000", got)
		}
		if warns, err := wh.ValidateCreate(ctx, d); err != nil || len(warns) != 0 {
			t.Fatalf("ValidateCreate() = (%v, %v); want (nil, nil)", warns, err)
		}
	})

	t.Run("DefaultTime injects default and forwards warnings", func(t *testing.T) {
		features.SetFeatureGateDuringTest(t, features.WalltimePolicy, true)
		wantWarn := "no walltime specified; applied default 4h (14400s) from policy deploy-default."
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
				return walltimeutil.EvaluationResult{EnforcementMode: walltimeutil.EnforcementModeEnforce}, nil
			},
		}
		wh := newWebhook(cli, jobframework.WithWalltimeEvaluator(eval))

		d := testingdeployment.MakeDeployment("default-deploy", "default").
			Queue("h100-training").
			Obj()
		if err := wh.Default(ctx, d); err != nil {
			t.Fatalf("Default() unexpected error: %v", err)
		}
		warns, err := wh.ValidateCreate(ctx, d)
		if err != nil {
			t.Fatalf("ValidateCreate() unexpected error: %v", err)
		}
		if diff := cmp.Diff(admission.Warnings{wantWarn}, warns); diff != "" {
			t.Errorf("ValidateCreate() warnings mismatch (-want +got):\n%s", diff)
		}
	})

	t.Run("gracePeriod ceiling rejects without mutating terminationGracePeriodSeconds and MaxTRESMinsPerJob scales by replicas", func(t *testing.T) {
		features.SetFeatureGateDuringTest(t, features.WalltimePolicy, true)
		gpuRes := corev1.ResourceName("nvidia.com/gpu")
		eval := &fakeWalltimeEvaluator{
			fn: func(_ context.Context, input walltimeutil.WorkloadInput) (walltimeutil.EvaluationResult, error) {
				var violations []walltimeutil.Violation
				if input.MaxTerminationGraceSeconds != nil && *input.MaxTerminationGraceSeconds > 300 {
					violations = append(violations, walltimeutil.Violation{
						PolicyName: "grace-policy",
						Field:      "gracePeriodSeconds",
						Reason:     "GracePeriod",
						Message:    "exceeds gracePeriodSeconds 300",
					})
				}
				return walltimeutil.EvaluationResult{
					EnforcementMode: walltimeutil.EnforcementModeEnforce,
					DecisionOutcome: walltimeutil.DecisionOutcomeDeny,
					Violations:      violations,
				}, nil
			},
		}
		wh := newWebhook(cli, jobframework.WithWalltimeEvaluator(eval))

		d := testingdeployment.MakeDeployment("grace-deploy", "default").
			Queue("h100-training").
			Label(constants.WalltimeLabel, "1h").
			Obj()
		d.Spec.Replicas = ptr.To[int32](3)
		d.Spec.Template.Spec.Containers[0].Resources.Requests = corev1.ResourceList{
			gpuRes: resource.MustParse("2"),
		}
		d.Spec.Template.Spec.TerminationGracePeriodSeconds = ptr.To[int64](600)

		if err := wh.Default(ctx, d); err != nil {
			t.Fatalf("Default() unexpected error: %v", err)
		}
		_, err := wh.ValidateCreate(ctx, d)
		if err == nil || !strings.Contains(err.Error(), "exceeds gracePeriodSeconds 300") {
			t.Fatalf("ValidateCreate() error = %v; want gracePeriod rejection", err)
		}
		if got := ptr.Deref(d.Spec.Template.Spec.TerminationGracePeriodSeconds, -1); got != 600 {
			t.Fatalf("terminationGracePeriodSeconds mutated to %d; want 600", got)
		}
		lastInput := eval.inputs[len(eval.inputs)-1]
		if got := lastInput.TotalResources[gpuRes]; got.Cmp(resource.MustParse("6")) != 0 {
			t.Fatalf("Evaluator TotalResources[%s] = %s; want 6", gpuRes, got.String())
		}
	})

	t.Run("Audit mode is non-destructive and ValidateUpdate enforces immutability", func(t *testing.T) {
		features.SetFeatureGateDuringTest(t, features.WalltimePolicy, true)
		auditMsg := "[Audit] would deny under policy deploy-audit"
		eval := &fakeWalltimeEvaluator{
			fn: func(_ context.Context, _ walltimeutil.WorkloadInput) (walltimeutil.EvaluationResult, error) {
				return walltimeutil.EvaluationResult{
					EnforcementMode: walltimeutil.EnforcementModeAudit,
					DecisionOutcome: walltimeutil.DecisionOutcomeAudit,
					AuditFindings: []walltimeutil.AuditFinding{{
						PolicyName: "deploy-audit",
						Action:     walltimeutil.DecisionOutcomeAudit,
						Reason:     "MaxWall",
						Message:    auditMsg,
					}},
				}, nil
			},
		}
		wh := newWebhook(cli, jobframework.WithWalltimeEvaluator(eval))

		d := testingdeployment.MakeDeployment("audit-deploy", "default").
			Queue("h100-training").
			Label(constants.WalltimeLabel, "10h").
			Obj()
		if err := wh.Default(ctx, d); err != nil {
			t.Fatalf("Default() unexpected error: %v", err)
		}
		if _, exists := d.Labels[constants.MaxExecTimeSecondsLabel]; exists {
			t.Fatalf("Audit mode mutated metadata max-exec-time-seconds")
		}
		if _, exists := d.Spec.Template.Labels[constants.MaxExecTimeSecondsLabel]; exists {
			t.Fatalf("Audit mode mutated pod template max-exec-time-seconds")
		}
		warns, err := wh.ValidateCreate(ctx, d)
		if err != nil {
			t.Fatalf("Audit mode ValidateCreate() unexpected error: %v", err)
		}
		if diff := cmp.Diff(admission.Warnings{auditMsg}, warns); diff != "" {
			t.Errorf("Audit mode ValidateCreate() warnings mismatch (-want +got):\n%s", diff)
		}

		updated := d.DeepCopy()
		updated.Labels[constants.WalltimeLabel] = "12h"
		if _, err := wh.ValidateUpdate(ctx, d, updated); err == nil || !strings.Contains(err.Error(), "immutable") {
			t.Fatalf("ValidateUpdate() walltime change = %v; want immutable error", err)
		}
	})
}
