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

package job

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

	kueue "sigs.k8s.io/kueue/apis/kueue/v1beta1"
	"sigs.k8s.io/kueue/pkg/cache"
	"sigs.k8s.io/kueue/pkg/controller/constants"
	"sigs.k8s.io/kueue/pkg/controller/jobframework"
	"sigs.k8s.io/kueue/pkg/features"
	"sigs.k8s.io/kueue/pkg/queue"
	utiltesting "sigs.k8s.io/kueue/pkg/util/testing"
	testingutil "sigs.k8s.io/kueue/pkg/util/testingjobs/job"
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

func TestJobWebhookWalltime(t *testing.T) {
	ctx := context.Background()

	t.Run("walltime 10h translation and ValidateCreate succeeds", func(t *testing.T) {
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
		wh := newJobWebhook(jobframework.WithWalltimeEvaluator(eval))

		job := testingutil.MakeJob("wt-job", "default").
			Queue("h100-training").
			Label(constants.WalltimeLabel, "10h").
			Obj()

		if err := wh.Default(ctx, job); err != nil {
			t.Fatalf("Default() unexpected error: %v", err)
		}
		if got := job.Labels[constants.MaxExecTimeSecondsLabel]; got != "36000" {
			t.Fatalf("Default() max-exec-time-seconds = %q; want 36000", got)
		}

		warns, err := wh.ValidateCreate(ctx, job)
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

	t.Run("walltime translation runs even when MultiKueue defaults ManagedBy", func(t *testing.T) {
		features.SetFeatureGateDuringTest(t, features.WalltimePolicy, true)
		features.SetFeatureGateDuringTest(t, features.MultiKueue, true)
		features.SetFeatureGateDuringTest(t, features.MultiKueueBatchJobWithManagedBy, true)

		cli := utiltesting.NewClientBuilder().Build()
		c := cache.New(cli)
		q := queue.NewManager(cli, c)
		cq := utiltesting.MakeClusterQueue("cq").AdmissionChecks("mk-ac").Obj()
		ac := utiltesting.MakeAdmissionCheck("mk-ac").ControllerName(kueue.MultiKueueControllerName).Obj()
		c.AddOrUpdateAdmissionCheck(ac)
		if err := c.AddClusterQueue(ctx, cq); err != nil {
			t.Fatalf("AddClusterQueue: %v", err)
		}
		lq := utiltesting.MakeLocalQueue("lq", "default").ClusterQueue("cq").Obj()
		if err := q.AddLocalQueue(ctx, lq); err != nil {
			t.Fatalf("AddLocalQueue: %v", err)
		}

		wh := newJobWebhook(
			jobframework.WithCache(c),
			jobframework.WithQueues(q),
			jobframework.WithWalltimeEvaluator(&fakeWalltimeEvaluator{}),
		)

		job := testingutil.MakeJob("mk-wt-job", "default").
			Queue("lq").
			Label(constants.WalltimeLabel, "10h").
			Obj()

		if err := wh.Default(ctx, job); err != nil {
			t.Fatalf("Default() unexpected error: %v", err)
		}
		if ptr.Deref(job.Spec.ManagedBy, "") != kueue.MultiKueueControllerName {
			t.Fatalf("Default() ManagedBy = %v; want %q", job.Spec.ManagedBy, kueue.MultiKueueControllerName)
		}
		if got := job.Labels[constants.MaxExecTimeSecondsLabel]; got != "36000" {
			t.Fatalf("Default() max-exec-time-seconds = %q; want 36000", got)
		}
	})

	t.Run("dual-label conflict rejected", func(t *testing.T) {
		features.SetFeatureGateDuringTest(t, features.WalltimePolicy, true)
		wh := newJobWebhook(jobframework.WithWalltimeEvaluator(&fakeWalltimeEvaluator{}))

		job := testingutil.MakeJob("dual-job", "default").
			Queue("h100-training").
			Label(constants.WalltimeLabel, "10h").
			Label(constants.MaxExecTimeSecondsLabel, "36000").
			Obj()

		if err := wh.Default(ctx, job); err != nil {
			t.Fatalf("Default() unexpected error: %v", err)
		}
		_, err := wh.ValidateCreate(ctx, job)
		if err == nil || !strings.Contains(err.Error(), walltimeutil.ErrDualLabelConflict.Error()) {
			t.Fatalf("ValidateCreate() error = %v; want dual-label conflict", err)
		}
	})

	t.Run("DefaultTime injects default and forwards AdmissionResponse warnings", func(t *testing.T) {
		features.SetFeatureGateDuringTest(t, features.WalltimePolicy, true)
		wantWarn := "no walltime specified; applied default 4h (14400s) from LocalQueue policy standard-tenant-queues."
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
		wh := newJobWebhook(jobframework.WithWalltimeEvaluator(eval))

		job := testingutil.MakeJob("default-job", "default").
			Queue("h100-training").
			Obj()

		if err := wh.Default(ctx, job); err != nil {
			t.Fatalf("Default() unexpected error: %v", err)
		}
		if got := job.Labels[constants.MaxExecTimeSecondsLabel]; got != "14400" {
			t.Fatalf("Default() max-exec-time-seconds = %q; want 14400", got)
		}
		warns, err := wh.ValidateCreate(ctx, job)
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
		wh := newJobWebhook(jobframework.WithWalltimeEvaluator(eval))

		job := testingutil.MakeJob("maxwall-job", "default").
			Queue("h100-training").
			Label(constants.WalltimeLabel, "10h").
			Obj()

		if err := wh.Default(ctx, job); err != nil {
			t.Fatalf("Default() unexpected error: %v", err)
		}
		_, err := wh.ValidateCreate(ctx, job)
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
		wh := newJobWebhook(jobframework.WithWalltimeEvaluator(eval))

		job := testingutil.MakeJob("grace-job", "default").
			Queue("h100-training").
			Label(constants.WalltimeLabel, "1h").
			Obj()
		job.Spec.Template.Spec.TerminationGracePeriodSeconds = ptr.To[int64](600)

		if err := wh.Default(ctx, job); err != nil {
			t.Fatalf("Default() unexpected error: %v", err)
		}
		if got := ptr.Deref(job.Spec.Template.Spec.TerminationGracePeriodSeconds, -1); got != 600 {
			t.Fatalf("Default() mutated terminationGracePeriodSeconds to %d; want 600", got)
		}

		_, err := wh.ValidateCreate(ctx, job)
		if err == nil || !strings.Contains(err.Error(), "exceeds gracePeriodSeconds 300") {
			t.Fatalf("ValidateCreate() error = %v; want gracePeriod rejection", err)
		}
		if got := ptr.Deref(job.Spec.Template.Spec.TerminationGracePeriodSeconds, -1); got != 600 {
			t.Fatalf("ValidateCreate() mutated terminationGracePeriodSeconds to %d; want 600", got)
		}
	})

	t.Run("MaxTRESMinsPerJob aggregates resources across parallelism", func(t *testing.T) {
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
		wh := newJobWebhook(jobframework.WithWalltimeEvaluator(eval))

		job := testingutil.MakeJob("tres-job", "default").
			Queue("h100-training").
			Parallelism(4).
			Request(gpuRes, "2").
			Label(constants.WalltimeLabel, "10h").
			Obj()

		if err := wh.Default(ctx, job); err != nil {
			t.Fatalf("Default() unexpected error: %v", err)
		}
		_, err := wh.ValidateCreate(ctx, job)
		if err == nil || !strings.Contains(err.Error(), "exceeds maxPerJob limit") {
			t.Fatalf("ValidateCreate() error = %v; want MaxTRESMinsPerJob rejection", err)
		}
		lastInput := eval.inputs[len(eval.inputs)-1]
		if got := lastInput.TotalResources[gpuRes]; got.Cmp(resource.MustParse("8")) != 0 {
			t.Fatalf("Evaluator TotalResources[%s] = %s; want 8", gpuRes, got.String())
		}
	})

	t.Run("Audit mode is non-destructive and surfaces Audit warnings", func(t *testing.T) {
		features.SetFeatureGateDuringTest(t, features.WalltimePolicy, true)
		auditMsg := "[Audit] requested 10h exceeds max 2h under policy audit-policy"
		eval := &fakeWalltimeEvaluator{
			fn: func(_ context.Context, _ walltimeutil.WorkloadInput) (walltimeutil.EvaluationResult, error) {
				return walltimeutil.EvaluationResult{
					DefaultedWalltimeSeconds: ptr.To[int32](14400),
					EnforcementMode:          walltimeutil.EnforcementModeAudit,
					DecisionOutcome:          walltimeutil.DecisionOutcomeAudit,
					AuditFindings: []walltimeutil.AuditFinding{{
						PolicyName: "audit-policy",
						Action:     walltimeutil.DecisionOutcomeAudit,
						Reason:     "MaxWall",
						Message:    auditMsg,
					}},
				}, nil
			},
		}
		wh := newJobWebhook(jobframework.WithWalltimeEvaluator(eval))

		job := testingutil.MakeJob("audit-job", "default").
			Queue("h100-training").
			Label(constants.WalltimeLabel, "10h").
			Obj()
		job.Spec.Template.Spec.TerminationGracePeriodSeconds = ptr.To[int64](600)

		if err := wh.Default(ctx, job); err != nil {
			t.Fatalf("Default() unexpected error: %v", err)
		}
		if _, exists := job.Labels[constants.MaxExecTimeSecondsLabel]; exists {
			t.Fatalf("Audit mode Default() mutated max-exec-time-seconds label: %v", job.Labels)
		}
		if got := ptr.Deref(job.Spec.Template.Spec.TerminationGracePeriodSeconds, -1); got != 600 {
			t.Fatalf("Audit mode Default() mutated terminationGracePeriodSeconds to %d; want 600", got)
		}

		warns, err := wh.ValidateCreate(ctx, job)
		if err != nil {
			t.Fatalf("Audit mode ValidateCreate() unexpected error: %v", err)
		}
		if diff := cmp.Diff(admission.Warnings{auditMsg}, warns); diff != "" {
			t.Errorf("Audit mode ValidateCreate() warnings mismatch (-want +got):\n%s", diff)
		}
	})

	t.Run("ValidateUpdate enforces walltime immutability when unsuspended and re-evaluates when suspended", func(t *testing.T) {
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
		wh := newJobWebhook(jobframework.WithWalltimeEvaluator(eval))

		oldSuspended := testingutil.MakeJob("upd-job", "default").
			Queue("h100-training").
			Suspend(true).
			Label(constants.WalltimeLabel, "1h").
			Obj()
		if err := wh.Default(ctx, oldSuspended); err != nil {
			t.Fatalf("Default() unexpected error: %v", err)
		}

		newSuspendedAllowed := oldSuspended.DeepCopy()
		newSuspendedAllowed.Labels[constants.WalltimeLabel] = "2h"
		if _, err := wh.ValidateUpdate(ctx, oldSuspended, newSuspendedAllowed); err != nil {
			t.Fatalf("ValidateUpdate() suspended within limit unexpected error: %v", err)
		}

		newSuspendedDenied := oldSuspended.DeepCopy()
		newSuspendedDenied.Labels[constants.WalltimeLabel] = "3h"
		if _, err := wh.ValidateUpdate(ctx, oldSuspended, newSuspendedDenied); err == nil || !strings.Contains(err.Error(), "exceeds 2h") {
			t.Fatalf("ValidateUpdate() suspended exceeding MaxWall = %v; want denial", err)
		}

		oldRunning := oldSuspended.DeepCopy()
		oldRunning.Spec.Suspend = ptr.To(false)
		newRunning := oldRunning.DeepCopy()
		newRunning.Labels[constants.WalltimeLabel] = "2h"
		if _, err := wh.ValidateUpdate(ctx, oldRunning, newRunning); err == nil || !strings.Contains(err.Error(), "immutable") {
			t.Fatalf("ValidateUpdate() running walltime change = %v; want immutable error", err)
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
		wh := newJobWebhook(jobframework.WithWalltimeEvaluator(eval))

		job := testingutil.MakeJob("disabled-job", "default").
			Queue("h100-training").
			Label(constants.WalltimeLabel, "10h").
			Obj()
		if err := wh.Default(ctx, job); err != nil {
			t.Fatalf("Default() unexpected error: %v", err)
		}
		if _, exists := job.Labels[constants.MaxExecTimeSecondsLabel]; exists {
			t.Fatalf("Default() unexpectedly translated walltime when gate is disabled")
		}
		warns, err := wh.ValidateCreate(ctx, job)
		if err != nil || len(warns) != 0 {
			t.Fatalf("ValidateCreate() = (%v, %v); want (nil, nil)", warns, err)
		}
		newJob := job.DeepCopy()
		newJob.Spec.Suspend = ptr.To(false)
		newJob.Labels[constants.WalltimeLabel] = "20h"
		warns, err = wh.ValidateUpdate(ctx, job, newJob)
		if err != nil || len(warns) != 0 {
			t.Fatalf("ValidateUpdate() = (%v, %v); want (nil, nil)", warns, err)
		}
		if len(eval.inputs) != 0 {
			t.Fatalf("Evaluator called %d times when gate disabled; want 0", len(eval.inputs))
		}
	})
}
