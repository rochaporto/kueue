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

package jobset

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
	testingutil "sigs.k8s.io/kueue/pkg/util/testingjobs/jobset"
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

func TestJobSetWebhookWalltime(t *testing.T) {
	ctx := context.Background()

	t.Run("walltime 10h translation runs even with MultiKueue ManagedBy defaulting", func(t *testing.T) {
		features.SetFeatureGateDuringTest(t, features.WalltimePolicy, true)
		features.SetFeatureGateDuringTest(t, features.MultiKueue, true)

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

		wh := newJobSetWebhook(
			jobframework.WithCache(c),
			jobframework.WithQueues(q),
			jobframework.WithWalltimeEvaluator(&fakeWalltimeEvaluator{}),
		)

		js := testingutil.MakeJobSet("wt-jobset", "default").
			Queue("lq").
			Label(constants.WalltimeLabel, "10h").
			Obj()

		if err := wh.Default(ctx, js); err != nil {
			t.Fatalf("Default() unexpected error: %v", err)
		}
		if got := js.Labels[constants.MaxExecTimeSecondsLabel]; got != "36000" {
			t.Fatalf("Default() max-exec-time-seconds = %q; want 36000", got)
		}
		if warns, err := wh.ValidateCreate(ctx, js); err != nil || len(warns) != 0 {
			t.Fatalf("ValidateCreate() = (%v, %v); want (nil, nil)", warns, err)
		}
	})

	t.Run("DefaultTime forwards warnings, gracePeriod rejects without mutation, and MaxTRESMinsPerJob aggregates ReplicatedJobs", func(t *testing.T) {
		features.SetFeatureGateDuringTest(t, features.WalltimePolicy, true)
		gpuRes := corev1.ResourceName("nvidia.com/gpu")
		wantWarn := "no walltime specified; applied default 4h (14400s) from policy js-policy."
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
				if input.RequestedWalltimeSeconds == nil {
					return walltimeutil.EvaluationResult{
						DefaultedWalltimeSeconds: ptr.To[int32](14400),
						EffectiveWalltimeSeconds: ptr.To[int32](14400),
						Warnings:                 []string{wantWarn},
						Violations:               violations,
						EnforcementMode:          walltimeutil.EnforcementModeEnforce,
						DecisionOutcome:          walltimeutil.DecisionOutcomeDefaulted,
					}, nil
				}
				return walltimeutil.EvaluationResult{
					EffectiveWalltimeSeconds: input.RequestedWalltimeSeconds,
					Violations:               violations,
					EnforcementMode:          walltimeutil.EnforcementModeEnforce,
					DecisionOutcome:          walltimeutil.DecisionOutcomeAllow,
				}, nil
			},
		}
		cli := utiltesting.NewClientBuilder().Build()
		c := cache.New(cli)
		q := queue.NewManager(cli, c)
		wh := newJobSetWebhook(
			jobframework.WithCache(c),
			jobframework.WithQueues(q),
			jobframework.WithWalltimeEvaluator(eval),
		)

		js := testingutil.MakeJobSet("default-js", "default").
			Queue("h100-training").
			ReplicatedJobs(
				testingutil.ReplicatedJobRequirements{Name: "workers", Replicas: 2, Parallelism: 2, Completions: 2},
			).
			Request("workers", gpuRes, "2").
			Obj()
		if err := wh.Default(ctx, js); err != nil {
			t.Fatalf("Default() unexpected error: %v", err)
		}
		warns, err := wh.ValidateCreate(ctx, js)
		if err != nil {
			t.Fatalf("ValidateCreate() unexpected error: %v", err)
		}
		if diff := cmp.Diff(admission.Warnings{wantWarn}, warns); diff != "" {
			t.Errorf("ValidateCreate() warnings mismatch (-want +got):\n%s", diff)
		}
		lastInput := eval.inputs[len(eval.inputs)-1]
		if got := lastInput.TotalResources[gpuRes]; got.Cmp(resource.MustParse("8")) != 0 {
			t.Fatalf("Evaluator TotalResources[%s] = %s; want 8", gpuRes, got.String())
		}

		// Grace period rejection without mutating PodSpec.terminationGracePeriodSeconds.
		jsGrace := js.DeepCopy()
		jsGrace.Spec.ReplicatedJobs[0].Template.Spec.Template.Spec.TerminationGracePeriodSeconds = ptr.To[int64](600)
		_, err = wh.ValidateCreate(ctx, jsGrace)
		if err == nil || !strings.Contains(err.Error(), "exceeds gracePeriodSeconds 300") {
			t.Fatalf("ValidateCreate() error = %v; want gracePeriod rejection", err)
		}
		if got := ptr.Deref(jsGrace.Spec.ReplicatedJobs[0].Template.Spec.Template.Spec.TerminationGracePeriodSeconds, -1); got != 600 {
			t.Fatalf("terminationGracePeriodSeconds mutated to %d; want 600", got)
		}
	})

	t.Run("Audit mode is non-destructive and ValidateUpdate enforces immutability when running", func(t *testing.T) {
		features.SetFeatureGateDuringTest(t, features.WalltimePolicy, true)
		auditMsg := "[Audit] audit finding for jobset"
		eval := &fakeWalltimeEvaluator{
			fn: func(_ context.Context, _ walltimeutil.WorkloadInput) (walltimeutil.EvaluationResult, error) {
				return walltimeutil.EvaluationResult{
					EnforcementMode: walltimeutil.EnforcementModeAudit,
					DecisionOutcome: walltimeutil.DecisionOutcomeAudit,
					AuditFindings: []walltimeutil.AuditFinding{{
						PolicyName: "js-audit",
						Action:     walltimeutil.DecisionOutcomeAudit,
						Reason:     "MaxWall",
						Message:    auditMsg,
					}},
				}, nil
			},
		}
		cli := utiltesting.NewClientBuilder().Build()
		c := cache.New(cli)
		q := queue.NewManager(cli, c)
		wh := newJobSetWebhook(
			jobframework.WithCache(c),
			jobframework.WithQueues(q),
			jobframework.WithWalltimeEvaluator(eval),
		)

		js := testingutil.MakeJobSet("audit-js", "default").
			Queue("h100-training").
			Suspend(false).
			Label(constants.WalltimeLabel, "10h").
			Obj()
		if err := wh.Default(ctx, js); err != nil {
			t.Fatalf("Default() unexpected error: %v", err)
		}
		if _, exists := js.Labels[constants.MaxExecTimeSecondsLabel]; exists {
			t.Fatalf("Audit mode unexpectedly mutated max-exec-time-seconds")
		}
		warns, err := wh.ValidateCreate(ctx, js)
		if err != nil {
			t.Fatalf("Audit mode ValidateCreate() unexpected error: %v", err)
		}
		if diff := cmp.Diff(admission.Warnings{auditMsg}, warns); diff != "" {
			t.Errorf("Audit mode ValidateCreate() warnings mismatch (-want +got):\n%s", diff)
		}

		js.Spec.Suspend = ptr.To(false)
		updated := js.DeepCopy()
		updated.Labels[constants.WalltimeLabel] = "12h"
		if _, err := wh.ValidateUpdate(ctx, js, updated); err == nil || !strings.Contains(err.Error(), "immutable") {
			t.Fatalf("ValidateUpdate() running walltime change = %v; want immutable error", err)
		}
	})
}
