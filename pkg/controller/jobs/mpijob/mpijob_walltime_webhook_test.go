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

package mpijob

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/google/go-cmp/cmp"
	"github.com/kubeflow/mpi-operator/pkg/apis/kubeflow/v2beta1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/webhook/admission"

	kueue "sigs.k8s.io/kueue/apis/kueue/v1beta1"
	"sigs.k8s.io/kueue/pkg/cache"
	"sigs.k8s.io/kueue/pkg/controller/constants"
	"sigs.k8s.io/kueue/pkg/controller/jobframework"
	"sigs.k8s.io/kueue/pkg/features"
	"sigs.k8s.io/kueue/pkg/queue"
	utiltesting "sigs.k8s.io/kueue/pkg/util/testing"
	testingutil "sigs.k8s.io/kueue/pkg/util/testingjobs/mpijob"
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

func TestMPIJobWebhookWalltime(t *testing.T) {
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

		wh := newMPIJobWebhook(
			jobframework.WithCache(c),
			jobframework.WithQueues(q),
			jobframework.WithWalltimeEvaluator(&fakeWalltimeEvaluator{}),
		)

		job := testingutil.MakeMPIJob("wt-mpi", "default").
			Queue("lq").
			Label(constants.WalltimeLabel, "10h").
			Obj()

		if err := wh.Default(ctx, job); err != nil {
			t.Fatalf("Default() unexpected error: %v", err)
		}
		if got := job.Labels[constants.MaxExecTimeSecondsLabel]; got != "36000" {
			t.Fatalf("Default() max-exec-time-seconds = %q; want 36000", got)
		}
		if warns, err := wh.ValidateCreate(ctx, job); err != nil || len(warns) != 0 {
			t.Fatalf("ValidateCreate() = (%v, %v); want (nil, nil)", warns, err)
		}
	})

	t.Run("DefaultTime warnings, gracePeriod without mutation, Audit mode, and ValidateUpdate immutability", func(t *testing.T) {
		features.SetFeatureGateDuringTest(t, features.WalltimePolicy, true)
		wantWarn := "no walltime specified; applied default 4h (14400s) from policy mpi-policy."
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
		cli := utiltesting.NewClientBuilder().Build()
		c := cache.New(cli)
		q := queue.NewManager(cli, c)
		wh := newMPIJobWebhook(
			jobframework.WithCache(c),
			jobframework.WithQueues(q),
			jobframework.WithWalltimeEvaluator(eval),
		)

		job := testingutil.MakeMPIJob("default-mpi", "default").Queue("h100-training").Obj()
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

		graceJob := testingutil.MakeMPIJob("grace-mpi", "default").
			Queue("h100-training").
			Label(constants.WalltimeLabel, "1h").
			Obj()
		graceJob.Spec.MPIReplicaSpecs = map[v2beta1.MPIReplicaType]*v2beta1.ReplicaSpec{
			v2beta1.MPIReplicaTypeWorker: {
				Replicas: ptr.To[int32](2),
				Template: corev1.PodTemplateSpec{
					Spec: corev1.PodSpec{
						TerminationGracePeriodSeconds: ptr.To[int64](600),
					},
				},
			},
		}
		if err := wh.Default(ctx, graceJob); err != nil {
			t.Fatalf("Default() unexpected error: %v", err)
		}
		if _, err := wh.ValidateCreate(ctx, graceJob); err == nil || !strings.Contains(err.Error(), "exceeds gracePeriodSeconds 300") {
			t.Fatalf("ValidateCreate() error = %v; want gracePeriod rejection", err)
		}
		if got := ptr.Deref(graceJob.Spec.MPIReplicaSpecs[v2beta1.MPIReplicaTypeWorker].Template.Spec.TerminationGracePeriodSeconds, -1); got != 600 {
			t.Fatalf("terminationGracePeriodSeconds mutated to %d; want 600", got)
		}

		runningOld := graceJob.DeepCopy()
		runningOld.Spec.RunPolicy.Suspend = ptr.To(false)
		runningOld.Spec.MPIReplicaSpecs[v2beta1.MPIReplicaTypeWorker].Template.Spec.TerminationGracePeriodSeconds = nil
		runningNew := runningOld.DeepCopy()
		runningNew.Labels[constants.WalltimeLabel] = "2h"
		if _, err := wh.ValidateUpdate(ctx, runningOld, runningNew); err == nil || !strings.Contains(err.Error(), "immutable") {
			t.Fatalf("ValidateUpdate() running walltime change = %v; want immutable error", err)
		}
	})
}
