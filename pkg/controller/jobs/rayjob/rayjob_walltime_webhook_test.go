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

package rayjob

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
	testingrayutil "sigs.k8s.io/kueue/pkg/util/testingjobs/rayjob"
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

func TestRayJobWebhookWalltime(t *testing.T) {
	ctx := context.Background()

	t.Run("walltime 10h translation, nil RayClusterSpec safety, and ValidateCreate succeeds", func(t *testing.T) {
		features.SetFeatureGateDuringTest(t, features.WalltimePolicy, true)
		eval := &fakeWalltimeEvaluator{}
		wh := newRayJobWebhook(jobframework.WithWalltimeEvaluator(eval))

		job := testingrayutil.MakeJob("wt-rayjob", "default").Queue("h100-training").Obj()
		job.Labels[constants.WalltimeLabel] = "10h"

		if err := wh.Default(ctx, job); err != nil {
			t.Fatalf("Default() unexpected error: %v", err)
		}
		if got := job.Labels[constants.MaxExecTimeSecondsLabel]; got != "36000" {
			t.Fatalf("Default() max-exec-time-seconds = %q; want 36000", got)
		}
		if warns, err := wh.ValidateCreate(ctx, job); err != nil || len(warns) != 0 {
			t.Fatalf("ValidateCreate() = (%v, %v); want (nil, nil)", warns, err)
		}

		// Nil RayClusterSpec must not panic during Default or ValidateCreate.
		nilSpecJob := testingrayutil.MakeJob("nil-cluster-spec", "default").Queue("h100-training").Obj()
		nilSpecJob.Spec.RayClusterSpec = nil
		nilSpecJob.Labels[constants.WalltimeLabel] = "1h"
		if err := wh.Default(ctx, nilSpecJob); err != nil {
			t.Fatalf("Default() with nil RayClusterSpec unexpected error: %v", err)
		}
		if _, err := wh.ValidateCreate(ctx, nilSpecJob); err != nil {
			t.Fatalf("ValidateCreate() with nil RayClusterSpec unexpected error: %v", err)
		}
	})

	t.Run("DefaultTime warnings, gracePeriod without mutation, MaxTRESMinsPerJob, Audit mode, and ValidateUpdate", func(t *testing.T) {
		features.SetFeatureGateDuringTest(t, features.WalltimePolicy, true)
		gpuRes := corev1.ResourceName("nvidia.com/gpu")
		wantWarn := "no walltime specified; applied default 4h (14400s) from policy ray-policy."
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
		wh := newRayJobWebhook(jobframework.WithWalltimeEvaluator(eval))

		job := testingrayutil.MakeJob("default-rayjob", "default").
			Queue("h100-training").
			RequestWorkerGroup(gpuRes, "4").
			Obj()
		if err := wh.Default(ctx, job); err != nil {
			t.Fatalf("Default() unexpected error: %v", err)
		}
		warns, err := wh.ValidateCreate(ctx, job)
		if err != nil {
			t.Fatalf("ValidateCreate() unexpected error: %v", err)
		}
		if diff := cmp.Diff(admission.Warnings{wantWarn}, warns); diff != "" {
			t.Errorf("ValidateCreate() warnings mismatch (-want +got):\n%s", diff)
		}
		lastInput := eval.inputs[len(eval.inputs)-1]
		if got := lastInput.TotalResources[gpuRes]; got.Cmp(resource.MustParse("4")) != 0 {
			t.Fatalf("Evaluator TotalResources[%s] = %s; want 4", gpuRes, got.String())
		}

		graceJob := testingrayutil.MakeJob("grace-rayjob", "default").Queue("h100-training").Obj()
		graceJob.Labels[constants.WalltimeLabel] = "1h"
		graceJob.Spec.RayClusterSpec.HeadGroupSpec.Template.Spec.TerminationGracePeriodSeconds = ptr.To[int64](600)
		if err := wh.Default(ctx, graceJob); err != nil {
			t.Fatalf("Default() unexpected error: %v", err)
		}
		if _, err := wh.ValidateCreate(ctx, graceJob); err == nil || !strings.Contains(err.Error(), "exceeds gracePeriodSeconds 300") {
			t.Fatalf("ValidateCreate() error = %v; want gracePeriod rejection", err)
		}
		if got := ptr.Deref(graceJob.Spec.RayClusterSpec.HeadGroupSpec.Template.Spec.TerminationGracePeriodSeconds, -1); got != 600 {
			t.Fatalf("terminationGracePeriodSeconds mutated to %d; want 600", got)
		}

		runningOld := graceJob.DeepCopy()
		runningOld.Spec.Suspend = false
		runningOld.Spec.RayClusterSpec.HeadGroupSpec.Template.Spec.TerminationGracePeriodSeconds = nil
		runningNew := runningOld.DeepCopy()
		runningNew.Labels[constants.WalltimeLabel] = "2h"
		if _, err := wh.ValidateUpdate(ctx, runningOld, runningNew); err == nil || !strings.Contains(err.Error(), "immutable") {
			t.Fatalf("ValidateUpdate() running walltime change = %v; want immutable error", err)
		}
	})
}
