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

package pod

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/google/go-cmp/cmp"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/webhook/admission"

	configapi "sigs.k8s.io/kueue/apis/config/v1beta1"
	"sigs.k8s.io/kueue/pkg/constants"
	controllerconsts "sigs.k8s.io/kueue/pkg/controller/constants"
	"sigs.k8s.io/kueue/pkg/controller/jobframework"
	"sigs.k8s.io/kueue/pkg/features"
	utiltesting "sigs.k8s.io/kueue/pkg/util/testing"
	testingpod "sigs.k8s.io/kueue/pkg/util/testingjobs/pod"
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

func newTestPodWebhook(t *testing.T, eval walltimeutil.Evaluator) *PodWebhook {
	t.Helper()
	ns := &corev1.Namespace{
		ObjectMeta: metav1.ObjectMeta{
			Name:   "test-ns",
			Labels: map[string]string{"kubernetes.io/metadata.name": "test-ns"},
		},
	}
	cli := utiltesting.NewClientBuilder().WithObjects(ns).Build()
	wh, err := newPodWebhook(
		cli,
		jobframework.WithIntegrationOptions(corev1.SchemeGroupVersion.WithKind("Pod").String(), &configapi.PodIntegrationOptions{
			NamespaceSelector: &metav1.LabelSelector{
				MatchExpressions: []metav1.LabelSelectorRequirement{{
					Key:      "kubernetes.io/metadata.name",
					Operator: metav1.LabelSelectorOpNotIn,
					Values:   []string{"kube-system"},
				}},
			},
			PodSelector: &metav1.LabelSelector{},
		}),
		jobframework.WithWalltimeEvaluator(eval),
	)
	if err != nil {
		t.Fatalf("newPodWebhook() unexpected error: %v", err)
	}
	return wh
}

func TestPodWebhookWalltime(t *testing.T) {
	ctx := context.Background()

	t.Run("plain Pod walltime 10h translation and ValidateCreate succeeds", func(t *testing.T) {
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
		wh := newTestPodWebhook(t, eval)

		p := testingpod.MakePod("interactive-pod", "test-ns").
			Queue("interactive-gpu").
			Label(controllerconsts.WalltimeLabel, "10h").
			Obj()

		if err := wh.Default(ctx, p); err != nil {
			t.Fatalf("Default() unexpected error: %v", err)
		}
		if got := p.Labels[controllerconsts.MaxExecTimeSecondsLabel]; got != "36000" {
			t.Fatalf("Default() max-exec-time-seconds = %q; want 36000", got)
		}
		warns, err := wh.ValidateCreate(ctx, p)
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

	t.Run("dual-label conflict rejected", func(t *testing.T) {
		features.SetFeatureGateDuringTest(t, features.WalltimePolicy, true)
		wh := newTestPodWebhook(t, &fakeWalltimeEvaluator{})

		p := testingpod.MakePod("dual-pod", "test-ns").
			Queue("interactive-gpu").
			Label(controllerconsts.WalltimeLabel, "10h").
			Label(controllerconsts.MaxExecTimeSecondsLabel, "36000").
			Obj()

		if err := wh.Default(ctx, p); err != nil {
			t.Fatalf("Default() unexpected error: %v", err)
		}
		_, err := wh.ValidateCreate(ctx, p)
		if err == nil || !strings.Contains(err.Error(), walltimeutil.ErrDualLabelConflict.Error()) {
			t.Fatalf("ValidateCreate() error = %v; want dual-label conflict", err)
		}
	})

	t.Run("DefaultTime injects default and forwards AdmissionResponse warnings", func(t *testing.T) {
		features.SetFeatureGateDuringTest(t, features.WalltimePolicy, true)
		wantWarn := "no walltime specified; applied default 4h (14400s) from LocalQueue policy interactive-default."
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
		wh := newTestPodWebhook(t, eval)

		p := testingpod.MakePod("default-pod", "test-ns").
			Queue("interactive-gpu").
			Obj()

		if err := wh.Default(ctx, p); err != nil {
			t.Fatalf("Default() unexpected error: %v", err)
		}
		if got := p.Labels[controllerconsts.MaxExecTimeSecondsLabel]; got != "14400" {
			t.Fatalf("Default() max-exec-time-seconds = %q; want 14400", got)
		}
		warns, err := wh.ValidateCreate(ctx, p)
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
				if input.RequestedWalltimeSeconds != nil && *input.RequestedWalltimeSeconds > 14400 {
					return walltimeutil.EvaluationResult{
						EnforcementMode: walltimeutil.EnforcementModeEnforce,
						DecisionOutcome: walltimeutil.DecisionOutcomeDeny,
						Violations: []walltimeutil.Violation{{
							PolicyName: "interactive-max",
							Field:      "duration",
							Reason:     "MaxWall",
							Message:    "requested 10h exceeds effective max 4h",
						}},
					}, nil
				}
				return walltimeutil.EvaluationResult{EnforcementMode: walltimeutil.EnforcementModeEnforce}, nil
			},
		}
		wh := newTestPodWebhook(t, eval)

		p := testingpod.MakePod("maxwall-pod", "test-ns").
			Queue("interactive-gpu").
			Label(controllerconsts.WalltimeLabel, "10h").
			Obj()

		if err := wh.Default(ctx, p); err != nil {
			t.Fatalf("Default() unexpected error: %v", err)
		}
		_, err := wh.ValidateCreate(ctx, p)
		if err == nil || !strings.Contains(err.Error(), "exceeds effective max 4h") {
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
		wh := newTestPodWebhook(t, eval)

		p := testingpod.MakePod("grace-pod", "test-ns").
			Queue("interactive-gpu").
			Label(controllerconsts.WalltimeLabel, "1h").
			Obj()
		p.Spec.TerminationGracePeriodSeconds = ptr.To[int64](600)

		if err := wh.Default(ctx, p); err != nil {
			t.Fatalf("Default() unexpected error: %v", err)
		}
		if got := ptr.Deref(p.Spec.TerminationGracePeriodSeconds, -1); got != 600 {
			t.Fatalf("Default() mutated terminationGracePeriodSeconds to %d; want 600", got)
		}
		_, err := wh.ValidateCreate(ctx, p)
		if err == nil || !strings.Contains(err.Error(), "exceeds gracePeriodSeconds 300") {
			t.Fatalf("ValidateCreate() error = %v; want gracePeriod rejection", err)
		}
		if got := ptr.Deref(p.Spec.TerminationGracePeriodSeconds, -1); got != 600 {
			t.Fatalf("ValidateCreate() mutated terminationGracePeriodSeconds to %d; want 600", got)
		}
	})

	t.Run("MaxTRESMinsPerJob enforces per-pod resource-time limit", func(t *testing.T) {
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
		wh := newTestPodWebhook(t, eval)

		p := testingpod.MakePod("tres-pod", "test-ns").
			Queue("interactive-gpu").
			Request(gpuRes, "4").
			Label(controllerconsts.WalltimeLabel, "10h").
			Obj()

		if err := wh.Default(ctx, p); err != nil {
			t.Fatalf("Default() unexpected error: %v", err)
		}
		_, err := wh.ValidateCreate(ctx, p)
		if err == nil || !strings.Contains(err.Error(), "exceeds maxPerJob limit") {
			t.Fatalf("ValidateCreate() error = %v; want MaxTRESMinsPerJob rejection", err)
		}
		lastInput := eval.inputs[len(eval.inputs)-1]
		if got := lastInput.TotalResources[gpuRes]; got.Cmp(resource.MustParse("4")) != 0 {
			t.Fatalf("Evaluator TotalResources[%s] = %s; want 4", gpuRes, got.String())
		}
	})

	t.Run("Audit mode is non-destructive and returns Audit warnings", func(t *testing.T) {
		features.SetFeatureGateDuringTest(t, features.WalltimePolicy, true)
		auditMsg := "[Audit] no walltime specified; policy interactive-audit would apply default 4h"
		eval := &fakeWalltimeEvaluator{
			fn: func(_ context.Context, _ walltimeutil.WorkloadInput) (walltimeutil.EvaluationResult, error) {
				return walltimeutil.EvaluationResult{
					DefaultedWalltimeSeconds: ptr.To[int32](14400),
					EnforcementMode:          walltimeutil.EnforcementModeAudit,
					DecisionOutcome:          walltimeutil.DecisionOutcomeAudit,
					AuditFindings: []walltimeutil.AuditFinding{{
						PolicyName: "interactive-audit",
						Action:     walltimeutil.DecisionOutcomeAudit,
						Reason:     "DefaultTime",
						Message:    auditMsg,
					}},
				}, nil
			},
		}
		wh := newTestPodWebhook(t, eval)

		p := testingpod.MakePod("audit-pod", "test-ns").
			Queue("interactive-gpu").
			Label(controllerconsts.WalltimeLabel, "10h").
			Obj()
		p.Spec.TerminationGracePeriodSeconds = ptr.To[int64](600)

		if err := wh.Default(ctx, p); err != nil {
			t.Fatalf("Default() unexpected error: %v", err)
		}
		if _, exists := p.Labels[controllerconsts.MaxExecTimeSecondsLabel]; exists {
			t.Fatalf("Audit mode Default() mutated max-exec-time-seconds: %v", p.Labels)
		}
		if got := ptr.Deref(p.Spec.TerminationGracePeriodSeconds, -1); got != 600 {
			t.Fatalf("Audit mode Default() mutated terminationGracePeriodSeconds to %d; want 600", got)
		}

		warns, err := wh.ValidateCreate(ctx, p)
		if err != nil {
			t.Fatalf("Audit mode ValidateCreate() unexpected error: %v", err)
		}
		if diff := cmp.Diff(admission.Warnings{auditMsg}, warns); diff != "" {
			t.Errorf("Audit mode ValidateCreate() warnings mismatch (-want +got):\n%s", diff)
		}
	})

	t.Run("Pod owned by Kueue-managed Job skips walltime policy evaluation", func(t *testing.T) {
		features.SetFeatureGateDuringTest(t, features.WalltimePolicy, true)
		t.Cleanup(jobframework.EnableIntegrationsForTest(t, "batch/job"))
		eval := &fakeWalltimeEvaluator{
			fn: func(_ context.Context, _ walltimeutil.WorkloadInput) (walltimeutil.EvaluationResult, error) {
				t.Errorf("Evaluator should not be called for pod owned by Kueue-managed Job")
				return walltimeutil.EvaluationResult{}, nil
			},
		}
		wh := newTestPodWebhook(t, eval)

		p := testingpod.MakePod("child-pod", "test-ns").
			Queue("interactive-gpu").
			Label(constants.ManagedByKueueLabel, "true").
			Label(controllerconsts.WalltimeLabel, "10h").
			OwnerReference("parent-job", batchv1.SchemeGroupVersion.WithKind("Job")).
			Obj()

		if err := wh.Default(ctx, p); err != nil {
			t.Fatalf("Default() unexpected error: %v", err)
		}
		if _, exists := p.Labels[controllerconsts.MaxExecTimeSecondsLabel]; exists {
			t.Fatalf("Default() unexpectedly translated child pod walltime")
		}
		warns, err := wh.ValidateCreate(ctx, p)
		if err != nil {
			t.Fatalf("ValidateCreate() unexpected error: %v", err)
		}
		if len(warns) != 1 || !strings.Contains(warns[0], "pod owner is managed by kueue") {
			t.Fatalf("ValidateCreate() warnings = %v; want managed-label warning only", warns)
		}
		if len(eval.inputs) != 0 {
			t.Fatalf("Evaluator called %d times for Kueue-owned child pod; want 0", len(eval.inputs))
		}
	})

	t.Run("ValidateUpdate allows gated walltime change within limit and rejects running walltime change", func(t *testing.T) {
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
							Message:    "exceeds 2h",
						}},
					}, nil
				}
				return walltimeutil.EvaluationResult{EnforcementMode: walltimeutil.EnforcementModeEnforce}, nil
			},
		}
		wh := newTestPodWebhook(t, eval)

		oldGated := testingpod.MakePod("upd-pod", "test-ns").
			Queue("interactive-gpu").
			Label(controllerconsts.WalltimeLabel, "1h").
			Obj()
		if err := wh.Default(ctx, oldGated); err != nil {
			t.Fatalf("Default() unexpected error: %v", err)
		}

		newGatedAllowed := oldGated.DeepCopy()
		newGatedAllowed.Labels[controllerconsts.WalltimeLabel] = "2h"
		if _, err := wh.ValidateUpdate(ctx, oldGated, newGatedAllowed); err != nil {
			t.Fatalf("ValidateUpdate() gated within limit unexpected error: %v", err)
		}

		newGatedDenied := oldGated.DeepCopy()
		newGatedDenied.Labels[controllerconsts.WalltimeLabel] = "3h"
		if _, err := wh.ValidateUpdate(ctx, oldGated, newGatedDenied); err == nil || !strings.Contains(err.Error(), "exceeds 2h") {
			t.Fatalf("ValidateUpdate() gated exceeding limit = %v; want MaxWall denial", err)
		}

		oldRunning := oldGated.DeepCopy()
		oldRunning.Spec.SchedulingGates = nil
		newRunning := oldRunning.DeepCopy()
		newRunning.Labels[controllerconsts.WalltimeLabel] = "2h"
		if _, err := wh.ValidateUpdate(ctx, oldRunning, newRunning); err == nil || !strings.Contains(err.Error(), "immutable") {
			t.Fatalf("ValidateUpdate() running pod walltime change = %v; want immutable error", err)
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
		wh := newTestPodWebhook(t, eval)

		p := testingpod.MakePod("disabled-pod", "test-ns").
			Queue("interactive-gpu").
			Label(controllerconsts.WalltimeLabel, "10h").
			Obj()
		if err := wh.Default(ctx, p); err != nil {
			t.Fatalf("Default() unexpected error: %v", err)
		}
		if _, exists := p.Labels[controllerconsts.MaxExecTimeSecondsLabel]; exists {
			t.Fatalf("Default() unexpectedly translated walltime when gate is disabled")
		}
		warns, err := wh.ValidateCreate(ctx, p)
		if err != nil || len(warns) != 0 {
			t.Fatalf("ValidateCreate() = (%v, %v); want (nil, nil)", warns, err)
		}
		if len(eval.inputs) != 0 {
			t.Fatalf("Evaluator called %d times when gate disabled; want 0", len(eval.inputs))
		}
	})
}
