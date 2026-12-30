/*
Copyright 2024 The Kubernetes Authors.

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

package jobframework_test

import (
	"context"
	"strings"
	"testing"

	"github.com/google/go-cmp/cmp"
	batchv1 "k8s.io/api/batch/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/util/validation/field"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/webhook/admission"

	kueue "sigs.k8s.io/kueue/apis/kueue/v1beta1"
	"sigs.k8s.io/kueue/pkg/controller/constants"
	"sigs.k8s.io/kueue/pkg/controller/jobframework"
	"sigs.k8s.io/kueue/pkg/features"
	"sigs.k8s.io/kueue/pkg/podset"
	walltimeutil "sigs.k8s.io/kueue/pkg/util/walltime"
)

type testGenericJob struct {
	*batchv1.Job

	validateOnCreate func() field.ErrorList
	validateOnUpdate func(jobframework.GenericJob) field.ErrorList
}

var _ jobframework.GenericJob = (*testGenericJob)(nil)
var _ jobframework.JobWithValidation = (*testGenericJob)(nil)

func (t *testGenericJob) Object() client.Object {
	return t.Job
}

func (t *testGenericJob) IsSuspended() bool {
	return ptr.Deref(t.Spec.Suspend, false)
}

func (t *testGenericJob) Suspend() {
	t.Spec.Suspend = ptr.To(true)
}

func (t *testGenericJob) RunWithPodSetsInfo([]podset.PodSetInfo) error {
	panic("not implemented")
}

func (t *testGenericJob) RestorePodSetsInfo([]podset.PodSetInfo) bool {
	panic("not implemented")
}

func (t *testGenericJob) Finished() (string, bool, bool) {
	panic("not implemented")
}

func (t *testGenericJob) PodSets() []kueue.PodSet {
	panic("not implemented")
}

func (t *testGenericJob) IsActive() bool {
	panic("not implemented")
}

func (t *testGenericJob) PodsReady() bool {
	panic("not implemented")
}

func (t *testGenericJob) GVK() schema.GroupVersionKind {
	panic("not implemented")
}

func (t *testGenericJob) ValidateOnCreate() field.ErrorList {
	if t.validateOnCreate != nil {
		return t.validateOnCreate()
	}
	return nil
}

func (t *testGenericJob) ValidateOnUpdate(oldJob jobframework.GenericJob) field.ErrorList {
	if t.validateOnUpdate != nil {
		return t.validateOnUpdate(oldJob)
	}
	return nil
}

func (t *testGenericJob) withValidateOnCreate(validateOnCreate func() field.ErrorList) *testGenericJob {
	t.validateOnCreate = validateOnCreate
	return t
}

func (t *testGenericJob) withValidateOnUpdate(validateOnUpdate func(jobframework.GenericJob) field.ErrorList) *testGenericJob {
	t.validateOnUpdate = validateOnUpdate
	return t
}

func (t *testGenericJob) fromObject(o runtime.Object) jobframework.GenericJob {
	if o == nil {
		return nil
	}
	t.Job = o.(*batchv1.Job)
	return t
}

func makeTestGenericJob() *testGenericJob {
	return &testGenericJob{}
}

func TestBaseWebhookDefault(t *testing.T) {
	testcases := map[string]struct {
		manageJobsWithoutQueueName bool

		job  *batchv1.Job
		want *batchv1.Job
	}{
		"update the suspend field with 'manageJobsWithoutQueueName=false'": {
			job: &batchv1.Job{
				ObjectMeta: metav1.ObjectMeta{
					Name:      "job",
					Namespace: "default",
					Labels:    map[string]string{constants.QueueLabel: "queue"},
				},
			},
			want: &batchv1.Job{
				ObjectMeta: metav1.ObjectMeta{
					Name:      "job",
					Namespace: "default",
					Labels:    map[string]string{constants.QueueLabel: "queue"},
				},
				Spec: batchv1.JobSpec{Suspend: ptr.To(true)},
			},
		},
		"update the suspend field 'manageJobsWithoutQueueName=true'": {
			manageJobsWithoutQueueName: true,
			job: &batchv1.Job{
				ObjectMeta: metav1.ObjectMeta{
					Name:      "job",
					Namespace: "default",
					Labels:    map[string]string{constants.QueueLabel: "queue"},
				},
			},
			want: &batchv1.Job{
				ObjectMeta: metav1.ObjectMeta{
					Name:      "job",
					Namespace: "default",
					Labels:    map[string]string{constants.QueueLabel: "queue"},
				},
				Spec: batchv1.JobSpec{Suspend: ptr.To(true)},
			},
		},
	}
	for name, tc := range testcases {
		t.Run(name, func(t *testing.T) {
			w := &jobframework.BaseWebhook{
				ManageJobsWithoutQueueName: tc.manageJobsWithoutQueueName,
				FromObject:                 makeTestGenericJob().fromObject,
			}
			if err := w.Default(context.Background(), tc.job); err != nil {
				t.Errorf("set defaults to a kubeflow/mpijob by a Defaulter")
			}
			if diff := cmp.Diff(tc.want, tc.job); len(diff) != 0 {
				t.Errorf("Default() mismatch (-want,+got):\n%s", diff)
			}
		})
	}
}

func TestValidateOnCreate(t *testing.T) {
	testcases := []struct {
		name             string
		job              *batchv1.Job
		validateOnCreate func() field.ErrorList
		wantErr          error
		wantWarn         admission.Warnings
	}{
		{
			name: "valid request",
			job: &batchv1.Job{
				ObjectMeta: metav1.ObjectMeta{
					Name:      "job",
					Namespace: "default",
					Labels:    map[string]string{constants.QueueLabel: "queue"},
				},
			},
		},
		{
			name: "invalid request with validate on create",
			job: &batchv1.Job{
				ObjectMeta: metav1.ObjectMeta{
					Name:      "job",
					Namespace: "default",
					Labels:    map[string]string{constants.QueueLabel: "queue"},
				},
			},
			validateOnCreate: func() field.ErrorList {
				return field.ErrorList{
					field.Invalid(
						field.NewPath("metadata.annotations"),
						field.OmitValueType{},
						`invalid annotation`,
					),
				}
			},
			wantErr: field.ErrorList{
				field.Invalid(
					field.NewPath("metadata.annotations"),
					field.OmitValueType{},
					`invalid annotation`,
				),
			}.ToAggregate(),
		},
	}

	for _, tc := range testcases {
		t.Run(tc.name, func(t *testing.T) {
			w := &jobframework.BaseWebhook{
				FromObject: makeTestGenericJob().withValidateOnCreate(tc.validateOnCreate).fromObject,
			}
			gotWarn, gotErr := w.ValidateCreate(context.Background(), tc.job)
			if diff := cmp.Diff(tc.wantErr, gotErr); diff != "" {
				t.Errorf("validate create err mismatch (-want +got):\n%s", diff)
			}
			if diff := cmp.Diff(tc.wantWarn, gotWarn); diff != "" {
				t.Errorf("validate create warn mismatch (-want +got):\n%s", diff)
			}
		})
	}
}

func TestValidateOnUpdate(t *testing.T) {
	testcases := []struct {
		name             string
		oldJob           *batchv1.Job
		job              *batchv1.Job
		validateOnUpdate func(jobframework.GenericJob) field.ErrorList
		wantErr          error
		wantWarn         admission.Warnings
	}{
		{
			name: "valid request",
			oldJob: &batchv1.Job{
				ObjectMeta: metav1.ObjectMeta{
					Name:      "job",
					Namespace: "default",
					Labels:    map[string]string{constants.QueueLabel: "queue"},
				},
			},
			job: &batchv1.Job{
				ObjectMeta: metav1.ObjectMeta{
					Name:      "job",
					Namespace: "default",
					Labels:    map[string]string{constants.QueueLabel: "queue"},
				},
			},
		},
		{
			name: "invalid request with validate on update",
			oldJob: &batchv1.Job{
				ObjectMeta: metav1.ObjectMeta{
					Name:      "job",
					Namespace: "default",
					Labels:    map[string]string{constants.QueueLabel: "queue"},
				},
			},
			job: &batchv1.Job{
				ObjectMeta: metav1.ObjectMeta{
					Name:      "job",
					Namespace: "default",
					Labels:    map[string]string{constants.QueueLabel: "queue"},
				},
			},
			validateOnUpdate: func(jobframework.GenericJob) field.ErrorList {
				return field.ErrorList{
					field.Invalid(
						field.NewPath("metadata.annotations"),
						field.OmitValueType{},
						`invalid annotation`,
					),
				}
			},
			wantErr: field.ErrorList{
				field.Invalid(
					field.NewPath("metadata.annotations"),
					field.OmitValueType{},
					`invalid annotation`,
				),
			}.ToAggregate(),
		},
	}

	for _, tc := range testcases {
		t.Run(tc.name, func(t *testing.T) {
			w := &jobframework.BaseWebhook{
				FromObject: makeTestGenericJob().withValidateOnUpdate(tc.validateOnUpdate).fromObject,
			}
			gotWarn, gotErr := w.ValidateUpdate(context.Background(), tc.oldJob, tc.job)
			if diff := cmp.Diff(tc.wantErr, gotErr); diff != "" {
				t.Errorf("validate create err mismatch (-want +got):\n%s", diff)
			}
			if diff := cmp.Diff(tc.wantWarn, gotWarn); diff != "" {
				t.Errorf("validate create warn mismatch (-want +got):\n%s", diff)
			}
		})
	}
}

func TestBaseWebhookWalltimeIntegration(t *testing.T) {
	features.SetFeatureGateDuringTest(t, features.WalltimePolicy, true)

	wantWarn := "no walltime specified; applied default 4h (14400s) from policy p1."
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

	w := &jobframework.BaseWebhook{
		FromObject: func(o runtime.Object) jobframework.GenericJob {
			return newWalltimeFakeJob(o.(*batchv1.Job))
		},
		WalltimeEvaluator: eval,
	}

	job := &batchv1.Job{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "job",
			Namespace: "default",
			Labels:    map[string]string{constants.QueueLabel: "queue"},
		},
	}

	if err := w.Default(context.Background(), job); err != nil {
		t.Fatalf("Default() unexpected error: %v", err)
	}
	if !ptr.Deref(job.Spec.Suspend, false) {
		t.Errorf("expected job.Spec.Suspend=true after Default()")
	}
	if got := job.Labels[constants.MaxExecTimeSecondsLabel]; got != "14400" {
		t.Errorf("max-exec-time-seconds = %q; want 14400", got)
	}

	gotWarn, gotErr := w.ValidateCreate(context.Background(), job)
	if gotErr != nil {
		t.Fatalf("ValidateCreate() unexpected error: %v", gotErr)
	}
	if diff := cmp.Diff(admission.Warnings{wantWarn}, gotWarn); diff != "" {
		t.Errorf("ValidateCreate() warnings mismatch (-want +got):\n%s", diff)
	}
}

func TestBaseWebhookWalltimeReinvocationAndSuspendedUpdate(t *testing.T) {
	features.SetFeatureGateDuringTest(t, features.WalltimePolicy, true)

	eval := &fakeWalltimeEvaluator{
		fn: func(_ context.Context, input walltimeutil.WorkloadInput) (walltimeutil.EvaluationResult, error) {
			if input.RequestedWalltimeSeconds != nil && *input.RequestedWalltimeSeconds > 7200 {
				return walltimeutil.EvaluationResult{
					EnforcementMode: walltimeutil.EnforcementModeEnforce,
					DecisionOutcome: walltimeutil.DecisionOutcomeDeny,
					Violations: []walltimeutil.Violation{
						{PolicyName: "max-2h", Field: "duration", Reason: "MaxWall", Message: "requested exceeds 2h"},
					},
				}, nil
			}
			return walltimeutil.EvaluationResult{
				EffectiveWalltimeSeconds: input.RequestedWalltimeSeconds,
				EnforcementMode:          walltimeutil.EnforcementModeEnforce,
				DecisionOutcome:          walltimeutil.DecisionOutcomeAllow,
			}, nil
		},
	}

	w := &jobframework.BaseWebhook{
		FromObject: func(o runtime.Object) jobframework.GenericJob {
			return newWalltimeFakeJob(o.(*batchv1.Job))
		},
		WalltimeEvaluator: eval,
	}

	// 1. Initial CREATE: Default translates walltime=1h -> max-exec=3600 + marker.
	createdJob := makeBasicJob(map[string]string{
		constants.QueueLabel:    "queue",
		constants.WalltimeLabel: "1h",
	})
	if err := w.Default(context.Background(), createdJob); err != nil {
		t.Fatalf("initial Default() unexpected error: %v", err)
	}
	if got := createdJob.Labels[constants.MaxExecTimeSecondsLabel]; got != "3600" {
		t.Fatalf("max-exec-time-seconds = %q; want 3600", got)
	}
	if _, err := w.ValidateCreate(context.Background(), createdJob); err != nil {
		t.Fatalf("ValidateCreate() unexpected error: %v", err)
	}

	// 2. Reinvoking Default (e.g. mutating webhook reinvocation or UPDATE mutator)
	// on an already-translated job must be a no-op and keep the marker intact.
	beforeReinvoke := createdJob.DeepCopy()
	if err := w.Default(context.Background(), createdJob); err != nil {
		t.Fatalf("reinvoked Default() unexpected error: %v", err)
	}
	if diff := cmp.Diff(beforeReinvoke, createdJob); diff != "" {
		t.Errorf("reinvoked Default() unexpectedly mutated job (-want +got):\n%s", diff)
	}
	if _, err := w.ValidateCreate(context.Background(), createdJob); err != nil {
		t.Fatalf("ValidateCreate() after reinvocation unexpected error: %v", err)
	}

	// 3. Suspended job update changing ONLY walltime (no mutator on UPDATE):
	// allowed value (2h <= 2h) succeeds without dual-label conflict.
	allowedPatch := createdJob.DeepCopy()
	allowedPatch.Labels[constants.WalltimeLabel] = "2h"
	if _, err := w.ValidateUpdate(context.Background(), createdJob, allowedPatch); err != nil {
		t.Fatalf("ValidateUpdate() for allowed walltime-only patch unexpected error: %v", err)
	}

	// 4. Suspended job update changing ONLY walltime to exceeding value (3h > 2h):
	// rejects on MaxWall rather than dual-label conflict.
	deniedPatch := createdJob.DeepCopy()
	deniedPatch.Labels[constants.WalltimeLabel] = "3h"
	if _, err := w.ValidateUpdate(context.Background(), createdJob, deniedPatch); err == nil || !strings.Contains(err.Error(), "requested exceeds 2h") {
		t.Fatalf("ValidateUpdate() for 3h patch = %v; want MaxWall denial", err)
	}

	// 5. Suspended job update changing ONLY walltime to invalid syntax:
	// reports invalid duration syntax rather than dual-label conflict.
	invalidPatch := createdJob.DeepCopy()
	invalidPatch.Labels[constants.WalltimeLabel] = "bad"
	if _, err := w.ValidateUpdate(context.Background(), createdJob, invalidPatch); err == nil || !strings.Contains(err.Error(), "invalid") {
		t.Fatalf("ValidateUpdate() for invalid walltime patch = %v; want syntax error", err)
	}

	// 6. Suspended job update where user manually tampers with max-exec-time-seconds
	// while keeping walltime still rejects as dual-label conflict.
	tamperedPatch := createdJob.DeepCopy()
	tamperedPatch.Labels[constants.MaxExecTimeSecondsLabel] = "7200"
	if _, err := w.ValidateUpdate(context.Background(), createdJob, tamperedPatch); err == nil || !strings.Contains(err.Error(), walltimeutil.ErrDualLabelConflict.Error()) {
		t.Fatalf("ValidateUpdate() for tampered max-exec = %v; want dual-label conflict", err)
	}

	// 7. When ApplyDefaultWalltime IS called on UPDATE after a walltime-only change,
	// it re-translates max-exec-time-seconds and the marker to the new value (Enforce),
	// while performing zero mutations in Audit mode.
	retranslateJob := createdJob.DeepCopy()
	retranslateJob.Labels[constants.WalltimeLabel] = "2h"
	if err := w.Default(context.Background(), retranslateJob); err != nil {
		t.Fatalf("Default() on updated walltime unexpected error: %v", err)
	}
	if got := retranslateJob.Labels[constants.MaxExecTimeSecondsLabel]; got != "7200" {
		t.Errorf("re-translated max-exec-time-seconds = %q; want 7200", got)
	}
	if got := retranslateJob.Annotations["kueue.x-k8s.io/walltime-translated"]; got != "7200" {
		t.Errorf("re-translated annotation = %q; want 7200", got)
	}
	if _, err := w.ValidateUpdate(context.Background(), createdJob, retranslateJob); err != nil {
		t.Fatalf("ValidateUpdate() after re-translation unexpected error: %v", err)
	}

	// Audit mode must not mutate even when re-translating a stale webhook-owned pair.
	auditEval := &fakeWalltimeEvaluator{
		fn: func(_ context.Context, _ walltimeutil.WorkloadInput) (walltimeutil.EvaluationResult, error) {
			return walltimeutil.EvaluationResult{
				EnforcementMode: walltimeutil.EnforcementModeAudit,
				DecisionOutcome: walltimeutil.DecisionOutcomeAudit,
			}, nil
		},
	}
	auditUpdateJob := createdJob.DeepCopy()
	auditUpdateJob.Labels[constants.WalltimeLabel] = "2h"
	beforeAudit := auditUpdateJob.DeepCopy()
	if err := jobframework.ApplyDefaultWalltime(context.Background(), newWalltimeFakeJob(auditUpdateJob), auditEval); err != nil {
		t.Fatalf("Audit ApplyDefaultWalltime() unexpected error: %v", err)
	}
	if diff := cmp.Diff(beforeAudit, auditUpdateJob); diff != "" {
		t.Errorf("Audit ApplyDefaultWalltime() mutated job on update (-want +got):\n%s", diff)
	}
}
