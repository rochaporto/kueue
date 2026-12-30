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

package jobframework_test

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/google/go-cmp/cmp"
	"github.com/prometheus/client_golang/prometheus/testutil"
	admissionv1 "k8s.io/api/admission/v1"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/tools/record"
	"k8s.io/utils/ptr"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/webhook/admission"

	kueue "sigs.k8s.io/kueue/apis/kueue/v1beta1"
	"sigs.k8s.io/kueue/pkg/controller/constants"
	"sigs.k8s.io/kueue/pkg/controller/jobframework"
	"sigs.k8s.io/kueue/pkg/controller/jobframework/webhook"
	"sigs.k8s.io/kueue/pkg/features"
	"sigs.k8s.io/kueue/pkg/metrics"
	"sigs.k8s.io/kueue/pkg/podset"
	utiltesting "sigs.k8s.io/kueue/pkg/util/testing"
	walltimeutil "sigs.k8s.io/kueue/pkg/util/walltime"
)

type walltimeFakeJob struct {
	*batchv1.Job
	podSets []kueue.PodSet
	gvk     schema.GroupVersionKind
}

var _ jobframework.GenericJob = (*walltimeFakeJob)(nil)

func newWalltimeFakeJob(job *batchv1.Job, podSets ...kueue.PodSet) *walltimeFakeJob {
	return &walltimeFakeJob{
		Job:     job,
		podSets: podSets,
		gvk:     batchv1.SchemeGroupVersion.WithKind("Job"),
	}
}

func (f *walltimeFakeJob) Object() client.Object {
	return f.Job
}

func (f *walltimeFakeJob) IsSuspended() bool {
	return ptr.Deref(f.Spec.Suspend, false)
}

func (f *walltimeFakeJob) Suspend() {
	f.Spec.Suspend = ptr.To(true)
}

func (f *walltimeFakeJob) RunWithPodSetsInfo([]podset.PodSetInfo) error { return nil }
func (f *walltimeFakeJob) RestorePodSetsInfo([]podset.PodSetInfo) bool  { return false }
func (f *walltimeFakeJob) Finished() (string, bool, bool)               { return "", false, false }
func (f *walltimeFakeJob) IsActive() bool                               { return false }
func (f *walltimeFakeJob) PodsReady() bool                              { return false }
func (f *walltimeFakeJob) GVK() schema.GroupVersionKind                 { return f.gvk }

func (f *walltimeFakeJob) PodSets() []kueue.PodSet {
	if len(f.podSets) > 0 {
		return f.podSets
	}
	return []kueue.PodSet{
		{
			Name:     kueue.DefaultPodSetName,
			Template: *f.Spec.Template.DeepCopy(),
			Count:    ptr.Deref(f.Spec.Parallelism, 1),
		},
	}
}

type fakeWalltimeEvaluator struct {
	fn     func(ctx context.Context, input walltimeutil.WorkloadInput) (walltimeutil.EvaluationResult, error)
	inputs []walltimeutil.WorkloadInput
}

func (e *fakeWalltimeEvaluator) Evaluate(ctx context.Context, input walltimeutil.WorkloadInput) (walltimeutil.EvaluationResult, error) {
	e.inputs = append(e.inputs, input)
	if e.fn != nil {
		return e.fn(ctx, input)
	}
	return walltimeutil.NoopEvaluator{}.Evaluate(ctx, input)
}

func (e *fakeWalltimeEvaluator) ResolveWarningLeadTime(_ context.Context, _, _, _ string) (time.Duration, error) {
	return 0, nil
}

func makeBasicJob(labels map[string]string) *batchv1.Job {
	return &batchv1.Job{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "train-job",
			Namespace: "team-ml",
			Labels:    labels,
		},
		Spec: batchv1.JobSpec{
			Suspend:     ptr.To(true),
			Parallelism: ptr.To[int32](1),
			Template: corev1.PodTemplateSpec{
				Spec: corev1.PodSpec{
					TerminationGracePeriodSeconds: ptr.To[int64](60),
					Containers: []corev1.Container{
						{
							Name: "worker",
							Resources: corev1.ResourceRequirements{
								Requests: corev1.ResourceList{
									corev1.ResourceCPU:                    resource.MustParse("2"),
									corev1.ResourceName("nvidia.com/gpu"): resource.MustParse("1"),
								},
							},
						},
					},
				},
			},
		},
	}
}

func TestWalltimeHooksFeatureGateDisabled(t *testing.T) {
	features.SetFeatureGateDuringTest(t, features.WalltimePolicy, false)
	t.Cleanup(metrics.WalltimePolicyDecisionsTotal.Reset)
	metrics.WalltimePolicyDecisionsTotal.Reset()

	eval := &fakeWalltimeEvaluator{
		fn: func(_ context.Context, _ walltimeutil.WorkloadInput) (walltimeutil.EvaluationResult, error) {
			t.Fatal("evaluator must not be invoked when WalltimePolicy feature gate is disabled")
			return walltimeutil.EvaluationResult{}, nil
		},
	}

	// testGenericJob.PodSets() panics if called; this also proves PodSets is untouched when gate is off.
	rawJob := makeBasicJob(map[string]string{
		constants.QueueLabel:    "h100-training",
		constants.WalltimeLabel: "3d",
	})
	before := rawJob.DeepCopy()
	gj := makeTestGenericJob().fromObject(rawJob)

	if err := jobframework.ApplyDefaultWalltime(context.Background(), gj, eval); err != nil {
		t.Fatalf("ApplyDefaultWalltime() unexpected error: %v", err)
	}
	if diff := cmp.Diff(before, rawJob); diff != "" {
		t.Errorf("ApplyDefaultWalltime() mutated job when feature gate disabled (-want +got):\n%s", diff)
	}

	warns, errs := jobframework.ValidateWalltimeOnCreate(context.Background(), gj, eval)
	if len(warns) != 0 || len(errs) != 0 {
		t.Errorf("ValidateWalltimeOnCreate() = (%v, %v); want (nil, nil)", warns, errs)
	}

	warns, errs = jobframework.ValidateWalltimeOnUpdate(context.Background(), gj, gj, eval)
	if len(warns) != 0 || len(errs) != 0 {
		t.Errorf("ValidateWalltimeOnUpdate() = (%v, %v); want (nil, nil)", warns, errs)
	}

	if got := testutil.CollectAndCount(metrics.WalltimePolicyDecisionsTotal); got != 0 {
		t.Errorf("WalltimePolicyDecisionsTotal series count = %d; want 0", got)
	}
	if got := jobframework.MaximumExecutionTimeSeconds(gj); got != nil {
		t.Errorf("MaximumExecutionTimeSeconds() = %v; want nil when gate disabled", *got)
	}
}

func TestApplyDefaultWalltimeTranslation(t *testing.T) {
	features.SetFeatureGateDuringTest(t, features.WalltimePolicy, true)

	cases := map[string]struct {
		walltimeVal string
		eval        walltimeutil.Evaluator
		wantMaxExec string
		wantPresent bool
	}{
		"3d translates to 259200 with nil evaluator": {
			walltimeVal: "3d",
			eval:        nil,
			wantMaxExec: "259200",
			wantPresent: true,
		},
		"10h translates to 36000 with NoopEvaluator": {
			walltimeVal: "10h",
			eval:        walltimeutil.NoopEvaluator{},
			wantMaxExec: "36000",
			wantPresent: true,
		},
		"1h30m translates to 5400 under Enforce evaluator": {
			walltimeVal: "1h30m",
			eval: &fakeWalltimeEvaluator{
				fn: func(_ context.Context, input walltimeutil.WorkloadInput) (walltimeutil.EvaluationResult, error) {
					return walltimeutil.EvaluationResult{
						EffectiveWalltimeSeconds: input.RequestedWalltimeSeconds,
						EnforcementMode:          walltimeutil.EnforcementModeEnforce,
						DecisionOutcome:          walltimeutil.DecisionOutcomeAllow,
					}, nil
				},
			},
			wantMaxExec: "5400",
			wantPresent: true,
		},
		"invalid walltime syntax does not mutate": {
			walltimeVal: "not-a-duration",
			eval:        walltimeutil.NoopEvaluator{},
			wantPresent: false,
		},
		"zero walltime does not mutate": {
			walltimeVal: "0h",
			eval:        walltimeutil.NoopEvaluator{},
			wantPresent: false,
		},
	}

	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			rawJob := makeBasicJob(map[string]string{
				constants.QueueLabel:    "h100-training",
				constants.WalltimeLabel: tc.walltimeVal,
			})
			origGrace := *rawJob.Spec.Template.Spec.TerminationGracePeriodSeconds
			gj := newWalltimeFakeJob(rawJob)

			if err := jobframework.ApplyDefaultWalltime(context.Background(), gj, tc.eval); err != nil {
				t.Fatalf("ApplyDefaultWalltime() unexpected error: %v", err)
			}

			gotVal, ok := rawJob.Labels[constants.MaxExecTimeSecondsLabel]
			if ok != tc.wantPresent || gotVal != tc.wantMaxExec {
				t.Errorf("max-exec-time-seconds = (%q, %v); want (%q, %v)", gotVal, ok, tc.wantMaxExec, tc.wantPresent)
			}
			if rawJob.Labels[constants.WalltimeLabel] != tc.walltimeVal {
				t.Errorf("walltime label mutated: got %q, want %q", rawJob.Labels[constants.WalltimeLabel], tc.walltimeVal)
			}
			if *rawJob.Spec.Template.Spec.TerminationGracePeriodSeconds != origGrace {
				t.Errorf("terminationGracePeriodSeconds mutated: got %d, want %d", *rawJob.Spec.Template.Spec.TerminationGracePeriodSeconds, origGrace)
			}
		})
	}
}

func TestDefaultThenValidateLifecycleTranslationAndLosslessDefaulter(t *testing.T) {
	features.SetFeatureGateDuringTest(t, features.WalltimePolicy, true)
	t.Cleanup(metrics.WalltimePolicyDecisionsTotal.Reset)
	metrics.WalltimePolicyDecisionsTotal.Reset()

	eval := &fakeWalltimeEvaluator{
		fn: func(_ context.Context, input walltimeutil.WorkloadInput) (walltimeutil.EvaluationResult, error) {
			if input.RequestedWalltimeSeconds == nil || *input.RequestedWalltimeSeconds != 259200 {
				return walltimeutil.EvaluationResult{}, errors.New("unexpected requested walltime seconds")
			}
			return walltimeutil.EvaluationResult{
				EffectiveWalltimeSeconds: ptr.To[int32](259200),
				EnforcementMode:          walltimeutil.EnforcementModeEnforce,
				DecisionOutcome:          walltimeutil.DecisionOutcomeAllow,
			}, nil
		},
	}

	rawJob := makeBasicJob(map[string]string{
		constants.QueueLabel:    "h100-training",
		constants.WalltimeLabel: "3d",
	})
	gj := newWalltimeFakeJob(rawJob)

	// 1. Defaulting translates 3d -> 259200.
	if err := jobframework.ApplyDefaultWalltime(context.Background(), gj, eval); err != nil {
		t.Fatalf("ApplyDefaultWalltime() unexpected error: %v", err)
	}
	if got := rawJob.Labels[constants.MaxExecTimeSecondsLabel]; got != "259200" {
		t.Fatalf("max-exec-time-seconds = %q; want 259200", got)
	}

	// 2. ValidateCreate right after Default must NOT treat the translated pair as a dual-label conflict.
	warns, errs := jobframework.ValidateWalltimeOnCreate(context.Background(), gj, eval)
	if len(errs) != 0 {
		t.Fatalf("ValidateWalltimeOnCreate() unexpected errors: %v", errs)
	}
	if len(warns) != 0 {
		t.Errorf("ValidateWalltimeOnCreate() unexpected warnings: %v", warns)
	}
	// Metric recorded exactly once (in ValidateCreate, not double-counted in Default).
	if got := testutil.ToFloat64(metrics.WalltimePolicyDecisionsTotal.WithLabelValues("", "Enforce", "allow", "")); got != 1 {
		t.Errorf("WalltimePolicyDecisionsTotal allow count = %v; want 1", got)
	}

	// 3. Verify lossless defaulter emits zero "remove" JSON patches on BaseWebhook.
	scheme := runtime.NewScheme()
	if err := batchv1.AddToScheme(scheme); err != nil {
		t.Fatalf("batchv1.AddToScheme: %v", err)
	}
	baseWh := &jobframework.BaseWebhook{
		FromObject: func(o runtime.Object) jobframework.GenericJob {
			return newWalltimeFakeJob(o.(*batchv1.Job))
		},
		WalltimeEvaluator: eval,
	}
	handler := webhook.WithLosslessDefaulter(scheme, &batchv1.Job{}, baseWh)
	reqJob := makeBasicJob(map[string]string{
		constants.QueueLabel:    "h100-training",
		constants.WalltimeLabel: "3d",
	})
	rawBytes, err := json.Marshal(reqJob)
	if err != nil {
		t.Fatalf("json.Marshal: %v", err)
	}
	resp := handler.Handle(context.Background(), admission.Request{
		AdmissionRequest: admissionv1.AdmissionRequest{
			Object: runtime.RawExtension{Raw: rawBytes},
		},
	})
	if !resp.Allowed {
		t.Fatalf("lossless defaulter denied request: %+v", resp.Result)
	}
	foundMaxExecPatch := false
	for _, p := range resp.Patches {
		if p.Operation == "remove" {
			t.Errorf("unexpected remove patch produced by defaulter: %+v", p)
		}
		if strings.Contains(p.Path, "max-exec-time-seconds") && p.Value == "259200" {
			foundMaxExecPatch = true
		}
	}
	if !foundMaxExecPatch {
		t.Errorf("expected patch setting max-exec-time-seconds=259200, got patches: %+v", resp.Patches)
	}
}

func TestDefaultTimeEnforceInjectsAndEmitsWarning(t *testing.T) {
	features.SetFeatureGateDuringTest(t, features.WalltimePolicy, true)
	t.Cleanup(metrics.WalltimePolicyDecisionsTotal.Reset)
	metrics.WalltimePolicyDecisionsTotal.Reset()

	wantWarning := "no walltime specified; applied default 4h (14400s) from LocalQueue policy standard-tenant-queues (max: 48h)."
	eval := &fakeWalltimeEvaluator{
		fn: func(_ context.Context, input walltimeutil.WorkloadInput) (walltimeutil.EvaluationResult, error) {
			if input.RequestedWalltimeSeconds == nil {
				return walltimeutil.EvaluationResult{
					DefaultedWalltimeSeconds: ptr.To[int32](14400),
					EffectiveWalltimeSeconds: ptr.To[int32](14400),
					Warnings:                 []string{wantWarning},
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

	rawJob := makeBasicJob(map[string]string{
		constants.QueueLabel: "default",
	})
	gj := newWalltimeFakeJob(rawJob)

	// Defaulting injects max-exec-time-seconds.
	if err := jobframework.ApplyDefaultWalltime(context.Background(), gj, eval); err != nil {
		t.Fatalf("ApplyDefaultWalltime() unexpected error: %v", err)
	}
	if got := rawJob.Labels[constants.MaxExecTimeSecondsLabel]; got != "14400" {
		t.Fatalf("max-exec-time-seconds = %q; want 14400", got)
	}
	if got := testutil.CollectAndCount(metrics.WalltimePolicyDecisionsTotal); got != 0 {
		t.Errorf("metrics recorded during defaulting = %d; want 0 (recorded once in validation)", got)
	}

	// Validation emits the AdmissionResponse warning and records the metric once.
	warns, errs := jobframework.ValidateWalltimeOnCreate(context.Background(), gj, eval)
	if len(errs) != 0 {
		t.Fatalf("ValidateWalltimeOnCreate() unexpected errors: %v", errs)
	}
	if diff := cmp.Diff(admission.Warnings{wantWarning}, warns); diff != "" {
		t.Errorf("ValidateWalltimeOnCreate() warnings mismatch (-want +got):\n%s", diff)
	}
	if got := testutil.ToFloat64(metrics.WalltimePolicyDecisionsTotal.WithLabelValues("", "Enforce", "defaulted", "DefaultTime")); got != 1 {
		t.Errorf("WalltimePolicyDecisionsTotal defaulted count = %v; want 1", got)
	}
}

func TestDefaultTimeFallbackWarningAndDirectValidateCreate(t *testing.T) {
	features.SetFeatureGateDuringTest(t, features.WalltimePolicy, true)
	t.Cleanup(metrics.WalltimePolicyDecisionsTotal.Reset)
	metrics.WalltimePolicyDecisionsTotal.Reset()

	// Evaluator returns DefaultedWalltimeSeconds without explicit Warnings string.
	eval := &fakeWalltimeEvaluator{
		fn: func(_ context.Context, input walltimeutil.WorkloadInput) (walltimeutil.EvaluationResult, error) {
			if input.RequestedWalltimeSeconds == nil {
				return walltimeutil.EvaluationResult{
					DefaultedWalltimeSeconds: ptr.To[int32](7200),
					EffectiveWalltimeSeconds: ptr.To[int32](7200),
					EnforcementMode:          walltimeutil.EnforcementModeEnforce,
					DecisionOutcome:          walltimeutil.DecisionOutcomeDefaulted,
				}, nil
			}
			return walltimeutil.EvaluationResult{}, nil
		},
	}

	rawJob := makeBasicJob(map[string]string{constants.QueueLabel: "lq-a"})
	gj := newWalltimeFakeJob(rawJob)

	warns, errs := jobframework.ValidateWalltimeOnCreate(context.Background(), gj, eval)
	if len(errs) != 0 {
		t.Fatalf("ValidateWalltimeOnCreate() unexpected errors: %v", errs)
	}
	if len(warns) != 1 || !strings.Contains(warns[0], "7200s") {
		t.Errorf("expected fallback warning mentioning 7200s, got: %v", warns)
	}
}

func TestAuditModeZeroMutationsZeroRejectionsAndMetrics(t *testing.T) {
	features.SetFeatureGateDuringTest(t, features.WalltimePolicy, true)

	cases := map[string]struct {
		labels       map[string]string
		evalResult   walltimeutil.EvaluationResult
		wantWarns    admission.Warnings
		wantMetricFn func(t *testing.T)
	}{
		"omitted walltime under Audit DefaultTime policy": {
			labels: map[string]string{constants.QueueLabel: "team-a"},
			evalResult: walltimeutil.EvaluationResult{
				DefaultedWalltimeSeconds: ptr.To[int32](14400),
				Warnings:                 []string{"[Audit] no walltime specified; policy standard-tenant-queues would apply default 4h under Enforce mode."},
				AuditFindings: []walltimeutil.AuditFinding{
					{
						PolicyName: "standard-tenant-queues",
						Action:     "default",
						Reason:     "DefaultTime",
						Message:    "[Audit] no walltime specified; policy standard-tenant-queues would apply default 4h under Enforce mode.",
					},
				},
				EnforcementMode: walltimeutil.EnforcementModeAudit,
				DecisionOutcome: walltimeutil.DecisionOutcomeAudit,
			},
			wantWarns: admission.Warnings{
				"[Audit] no walltime specified; policy standard-tenant-queues would apply default 4h under Enforce mode.",
			},
			wantMetricFn: func(t *testing.T) {
				if got := testutil.ToFloat64(metrics.WalltimePolicyDecisionsTotal.WithLabelValues("standard-tenant-queues", "Audit", "default", "DefaultTime")); got != 1 {
					t.Errorf("audit metric count = %v; want 1", got)
				}
			},
		},
		"walltime label exceeding MaxWall under Audit mode does not mutate or reject": {
			labels: map[string]string{
				constants.QueueLabel:    "team-a",
				constants.WalltimeLabel: "3d",
			},
			evalResult: walltimeutil.EvaluationResult{
				AuditFindings: []walltimeutil.AuditFinding{
					{
						PolicyName: "gpu-partition-max",
						Action:     "reject",
						Reason:     "MaxWall",
						Message:    "requested 72h exceeds effective max 48h",
					},
				},
				EnforcementMode: walltimeutil.EnforcementModeAudit,
				DecisionOutcome: walltimeutil.DecisionOutcomeAudit,
			},
			wantWarns: admission.Warnings{
				"[Audit] requested 72h exceeds effective max 48h",
			},
			wantMetricFn: func(t *testing.T) {
				if got := testutil.ToFloat64(metrics.WalltimePolicyDecisionsTotal.WithLabelValues("gpu-partition-max", "Audit", "reject", "MaxWall")); got != 1 {
					t.Errorf("audit MaxWall metric count = %v; want 1", got)
				}
			},
		},
		"defensive guard converts unexpected Violations in Audit mode to warnings": {
			labels: map[string]string{
				constants.QueueLabel:              "team-a",
				constants.MaxExecTimeSecondsLabel: "259200",
			},
			evalResult: walltimeutil.EvaluationResult{
				Violations: []walltimeutil.Violation{
					{
						PolicyName: "conflict-policy",
						Field:      "policy",
						Reason:     "PolicyConflict",
						Message:    "overlapping policies on LocalQueue team-a",
					},
				},
				EnforcementMode: walltimeutil.EnforcementModeAudit,
				DecisionOutcome: walltimeutil.DecisionOutcomeAudit,
			},
			wantWarns: admission.Warnings{
				"[Audit] overlapping policies on LocalQueue team-a",
			},
			wantMetricFn: func(t *testing.T) {
				if got := testutil.ToFloat64(metrics.WalltimePolicyDecisionsTotal.WithLabelValues("conflict-policy", "Audit", "audit", "PolicyConflict")); got != 1 {
					t.Errorf("audit violation fallback metric count = %v; want 1", got)
				}
			},
		},
	}

	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			metrics.WalltimePolicyDecisionsTotal.Reset()
			t.Cleanup(metrics.WalltimePolicyDecisionsTotal.Reset)

			eval := &fakeWalltimeEvaluator{
				fn: func(_ context.Context, _ walltimeutil.WorkloadInput) (walltimeutil.EvaluationResult, error) {
					return tc.evalResult, nil
				},
			}

			rawJob := makeBasicJob(tc.labels)
			before := rawJob.DeepCopy()
			gj := newWalltimeFakeJob(rawJob)

			// Audit mode must perform ZERO mutations.
			if err := jobframework.ApplyDefaultWalltime(context.Background(), gj, eval); err != nil {
				t.Fatalf("ApplyDefaultWalltime() unexpected error: %v", err)
			}
			if diff := cmp.Diff(before, rawJob); diff != "" {
				t.Errorf("Audit mode mutated job manifest (-want +got):\n%s", diff)
			}

			// Audit mode must perform ZERO rejections and surface warnings + metrics.
			warns, errs := jobframework.ValidateWalltimeOnCreate(context.Background(), gj, eval)
			if len(errs) != 0 {
				t.Fatalf("Audit mode rejected job with errors: %v", errs)
			}
			if diff := cmp.Diff(tc.wantWarns, warns); diff != "" {
				t.Errorf("Audit mode warnings mismatch (-want +got):\n%s", diff)
			}
			tc.wantMetricFn(t)
		})
	}
}

func TestValidateWalltimeOnCreateSyntaxAndDualLabelConflicts(t *testing.T) {
	features.SetFeatureGateDuringTest(t, features.WalltimePolicy, true)

	cases := map[string]struct {
		labels      map[string]string
		annotations map[string]string
		runDefault  bool
		wantField   string
		wantSubstr  string
	}{
		"invalid walltime syntax": {
			labels:     map[string]string{constants.WalltimeLabel: "10w"},
			wantField:  "metadata.labels[kueue.x-k8s.io/walltime]",
			wantSubstr: "unsupported unit",
		},
		"zero walltime": {
			labels:     map[string]string{constants.WalltimeLabel: "0m"},
			wantField:  "metadata.labels[kueue.x-k8s.io/walltime]",
			wantSubstr: "must be greater than 0",
		},
		"negative walltime": {
			labels:     map[string]string{constants.WalltimeLabel: "-2h"},
			wantField:  "metadata.labels[kueue.x-k8s.io/walltime]",
			wantSubstr: "must be positive",
		},
		"walltime overflow": {
			labels:     map[string]string{constants.WalltimeLabel: "99999d"},
			wantField:  "metadata.labels[kueue.x-k8s.io/walltime]",
			wantSubstr: "overflow",
		},
		"dual-label conflict different values": {
			labels: map[string]string{
				constants.WalltimeLabel:           "3d",
				constants.MaxExecTimeSecondsLabel: "3600",
			},
			wantField:  "metadata.labels[kueue.x-k8s.io/walltime]",
			wantSubstr: walltimeutil.ErrDualLabelConflict.Error(),
		},
		"dual-label conflict identical values without translation annotation": {
			labels: map[string]string{
				constants.WalltimeLabel:           "1h",
				constants.MaxExecTimeSecondsLabel: "3600",
			},
			wantField:  "metadata.labels[kueue.x-k8s.io/walltime]",
			wantSubstr: walltimeutil.ErrDualLabelConflict.Error(),
		},
		"spoofed translation annotation rejected after ApplyDefaultWalltime": {
			labels: map[string]string{
				constants.WalltimeLabel:           "1h",
				constants.MaxExecTimeSecondsLabel: "3600",
			},
			annotations: map[string]string{
				"kueue.x-k8s.io/walltime-translated": "3600",
			},
			runDefault: true,
			wantField:  "metadata.labels[kueue.x-k8s.io/walltime]",
			wantSubstr: walltimeutil.ErrDualLabelConflict.Error(),
		},
		"invalid max-exec-time-seconds int32 overflow": {
			labels:     map[string]string{constants.MaxExecTimeSecondsLabel: "2147483648"},
			wantField:  "metadata.labels[kueue.x-k8s.io/max-exec-time-seconds]",
			wantSubstr: "overflow",
		},
	}

	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			rawJob := makeBasicJob(tc.labels)
			rawJob.Annotations = tc.annotations
			gj := newWalltimeFakeJob(rawJob)

			eval := &fakeWalltimeEvaluator{
				fn: func(_ context.Context, _ walltimeutil.WorkloadInput) (walltimeutil.EvaluationResult, error) {
					t.Fatal("evaluator must not be invoked when walltime label syntax/conflict check fails")
					return walltimeutil.EvaluationResult{}, nil
				},
			}

			if tc.runDefault {
				if err := jobframework.ApplyDefaultWalltime(context.Background(), gj, eval); err != nil {
					t.Fatalf("ApplyDefaultWalltime() unexpected error: %v", err)
				}
			}

			_, errs := jobframework.ValidateWalltimeOnCreate(context.Background(), gj, eval)
			if len(errs) == 0 {
				t.Fatalf("ValidateWalltimeOnCreate() returned no errors; want error containing %q", tc.wantSubstr)
			}
			if errs[0].Field != tc.wantField {
				t.Errorf("error field = %q; want %q", errs[0].Field, tc.wantField)
			}
			if !strings.Contains(errs[0].Detail, tc.wantSubstr) {
				t.Errorf("error detail = %q; want substring %q", errs[0].Detail, tc.wantSubstr)
			}
		})
	}
}

func TestValidateWalltimeOnCreateEnforceViolationsAndAntiSpoof(t *testing.T) {
	features.SetFeatureGateDuringTest(t, features.WalltimePolicy, true)

	violations := []struct {
		name      string
		violation walltimeutil.Violation
		wantField string
	}{
		{
			name: "MaxWall violation",
			violation: walltimeutil.Violation{
				PolicyName: "standard-tenant-queues",
				Field:      "duration.maxSeconds",
				Reason:     "MaxWall",
				Message:    "requested 72h exceeds effective max 48h",
			},
			wantField: "metadata.labels[kueue.x-k8s.io/walltime]",
		},
		{
			name: "OverPartQOS violation",
			violation: walltimeutil.Violation{
				PolicyName: "partition-gpu-h100",
				Field:      "duration",
				Reason:     "OverPartQOS",
				Message:    "QoS does not allow overriding partition max 24h",
			},
			wantField: "metadata.labels[kueue.x-k8s.io/walltime]",
		},
		{
			name: "gracePeriod ceiling violation",
			violation: walltimeutil.Violation{
				PolicyName: "standard-tenant-queues",
				Field:      "duration.gracePeriodSeconds",
				Reason:     "GracePeriodExceeded",
				Message:    "terminationGracePeriodSeconds 600s exceeds policy ceiling 300s",
			},
			wantField: "spec.template.spec.terminationGracePeriodSeconds",
		},
		{
			name: "MaxTRESMinsPerJob violation",
			violation: walltimeutil.Violation{
				PolicyName: "gpu-budget-policy",
				Field:      "maxPerJob",
				Reason:     "MaxTRESMinsPerJob",
				Message:    "requested nvidia.com/gpu-seconds 2073600 exceeds limit 1382400",
			},
			wantField: "metadata.labels[kueue.x-k8s.io/walltime]",
		},
		{
			name: "PolicyConflict violation",
			violation: walltimeutil.Violation{
				PolicyName: "overlapping-policy",
				Field:      "policyConflict",
				Reason:     "PolicyConflict",
				Message:    "multiple WalltimePolicy objects match LocalQueue h100-training",
			},
			wantField: "metadata.labels[kueue.x-k8s.io/queue-name]",
		},
	}

	for _, tc := range violations {
		t.Run(tc.name, func(t *testing.T) {
			metrics.WalltimePolicyDecisionsTotal.Reset()
			t.Cleanup(metrics.WalltimePolicyDecisionsTotal.Reset)

			eval := &fakeWalltimeEvaluator{
				fn: func(_ context.Context, _ walltimeutil.WorkloadInput) (walltimeutil.EvaluationResult, error) {
					return walltimeutil.EvaluationResult{
						EnforcementMode: walltimeutil.EnforcementModeEnforce,
						DecisionOutcome: walltimeutil.DecisionOutcomeDeny,
						Violations:      []walltimeutil.Violation{tc.violation},
					}, nil
				},
			}

			rawJob := makeBasicJob(map[string]string{
				constants.QueueLabel:    "h100-training",
				constants.WalltimeLabel: "3d",
			})
			gj := newWalltimeFakeJob(rawJob)

			_, errs := jobframework.ValidateWalltimeOnCreate(context.Background(), gj, eval)
			if len(errs) != 1 {
				t.Fatalf("ValidateWalltimeOnCreate() got %d errors (%v); want 1", len(errs), errs)
			}
			if errs[0].Field != tc.wantField {
				t.Errorf("error field = %q; want %q", errs[0].Field, tc.wantField)
			}
			if errs[0].Detail != tc.violation.Message {
				t.Errorf("error detail = %q; want %q", errs[0].Detail, tc.violation.Message)
			}
			if got := testutil.ToFloat64(metrics.WalltimePolicyDecisionsTotal.WithLabelValues(tc.violation.PolicyName, "Enforce", "deny", tc.violation.Reason)); got != 1 {
				t.Errorf("deny metric count = %v; want 1", got)
			}
		})
	}

	t.Run("spoofed walltime-defaulted annotation cannot bypass MaxWall", func(t *testing.T) {
		metrics.WalltimePolicyDecisionsTotal.Reset()
		t.Cleanup(metrics.WalltimePolicyDecisionsTotal.Reset)

		eval := &fakeWalltimeEvaluator{
			fn: func(_ context.Context, input walltimeutil.WorkloadInput) (walltimeutil.EvaluationResult, error) {
				if input.RequestedWalltimeSeconds == nil {
					return walltimeutil.EvaluationResult{
						DefaultedWalltimeSeconds: ptr.To[int32](14400),
						EffectiveWalltimeSeconds: ptr.To[int32](14400),
						EnforcementMode:          walltimeutil.EnforcementModeEnforce,
						DecisionOutcome:          walltimeutil.DecisionOutcomeDefaulted,
					}, nil
				}
				if *input.RequestedWalltimeSeconds > 172800 {
					return walltimeutil.EvaluationResult{
						EnforcementMode: walltimeutil.EnforcementModeEnforce,
						DecisionOutcome: walltimeutil.DecisionOutcomeDeny,
						Violations: []walltimeutil.Violation{
							{
								PolicyName: "max-48h",
								Field:      "duration",
								Reason:     "MaxWall",
								Message:    "exceeds 48h",
							},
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

		rawJob := makeBasicJob(map[string]string{
			constants.QueueLabel:              "h100-training",
			constants.MaxExecTimeSecondsLabel: "999999",
		})
		rawJob.Annotations = map[string]string{
			"kueue.x-k8s.io/walltime-defaulted": "999999",
		}
		gj := newWalltimeFakeJob(rawJob)

		_, errs := jobframework.ValidateWalltimeOnCreate(context.Background(), gj, eval)
		if len(errs) != 1 || !strings.Contains(errs[0].Detail, "exceeds 48h") {
			t.Fatalf("expected MaxWall denial on spoofed annotation, got: %v", errs)
		}
	})

	t.Run("evaluator error fails closed", func(t *testing.T) {
		eval := &fakeWalltimeEvaluator{
			fn: func(_ context.Context, _ walltimeutil.WorkloadInput) (walltimeutil.EvaluationResult, error) {
				return walltimeutil.EvaluationResult{}, errors.New("backend unavailable")
			},
		}
		rawJob := makeBasicJob(map[string]string{constants.QueueLabel: "q1"})
		gj := newWalltimeFakeJob(rawJob)

		if err := jobframework.ApplyDefaultWalltime(context.Background(), gj, eval); err == nil {
			t.Errorf("ApplyDefaultWalltime() expected error, got nil")
		}
		_, errs := jobframework.ValidateWalltimeOnCreate(context.Background(), gj, eval)
		if len(errs) == 0 || !strings.Contains(errs[0].Detail, "backend unavailable") {
			t.Errorf("ValidateWalltimeOnCreate() expected internal error, got: %v", errs)
		}
	})
}

func TestWorkloadInputExtractionMultiPodSetGracePeriodAndResources(t *testing.T) {
	features.SetFeatureGateDuringTest(t, features.WalltimePolicy, true)

	var captured walltimeutil.WorkloadInput
	eval := &fakeWalltimeEvaluator{
		fn: func(_ context.Context, input walltimeutil.WorkloadInput) (walltimeutil.EvaluationResult, error) {
			captured = input
			// Mutate input pointers to confirm job's PodSpecs are never aliased or mutated.
			if input.MaxTerminationGraceSeconds != nil {
				*input.MaxTerminationGraceSeconds = 9999
			}
			return walltimeutil.EvaluationResult{
				EffectiveWalltimeSeconds: input.RequestedWalltimeSeconds,
				EnforcementMode:          walltimeutil.EnforcementModeEnforce,
				DecisionOutcome:          walltimeutil.DecisionOutcomeAllow,
			}, nil
		},
	}

	ps1Grace := int64(120)
	ps2Grace := int64(450)
	sidecarPolicy := corev1.ContainerRestartPolicyAlways
	podSets := []kueue.PodSet{
		{
			Name:  "workers",
			Count: 4,
			Template: corev1.PodTemplateSpec{
				Spec: corev1.PodSpec{
					TerminationGracePeriodSeconds: &ps1Grace,
					InitContainers: []corev1.Container{
						{
							// Regular init container with smaller CPU than main+sidecar.
							Name: "init-download",
							Resources: corev1.ResourceRequirements{
								Requests: corev1.ResourceList{
									corev1.ResourceCPU: resource.MustParse("500m"),
								},
							},
						},
						{
							// Native sidecar container adds to main containers.
							Name:          "metrics-sidecar",
							RestartPolicy: &sidecarPolicy,
							Resources: corev1.ResourceRequirements{
								Requests: corev1.ResourceList{
									corev1.ResourceCPU: resource.MustParse("500m"),
								},
							},
						},
					},
					Containers: []corev1.Container{
						{
							Name: "trainer",
							Resources: corev1.ResourceRequirements{
								Requests: corev1.ResourceList{
									corev1.ResourceCPU:    resource.MustParse("1500m"),
									corev1.ResourceMemory: resource.MustParse("2Gi"),
								},
								Limits: corev1.ResourceList{
									// Limits-only GPU request (common K8s pattern); must be counted without mutating PodSpec.
									corev1.ResourceName("nvidia.com/gpu"): resource.MustParse("8"),
								},
							},
						},
					},
					Overhead: corev1.ResourceList{
						corev1.ResourceCPU: resource.MustParse("500m"),
					},
				},
			},
		},
		{
			Name:  "launcher",
			Count: 1,
			Template: corev1.PodTemplateSpec{
				Spec: corev1.PodSpec{
					TerminationGracePeriodSeconds: &ps2Grace,
					Containers: []corev1.Container{
						{
							Name: "launcher",
							Resources: corev1.ResourceRequirements{
								Requests: corev1.ResourceList{
									corev1.ResourceCPU:    resource.MustParse("1"),
									corev1.ResourceMemory: resource.MustParse("1Gi"),
								},
							},
						},
					},
				},
			},
		},
		{
			Name:  "scaled-to-zero",
			Count: 0,
			Template: corev1.PodTemplateSpec{
				Spec: corev1.PodSpec{
					Containers: []corev1.Container{
						{
							Name: "zero",
							Resources: corev1.ResourceRequirements{
								Requests: corev1.ResourceList{
									corev1.ResourceName("nvidia.com/gpu"): resource.MustParse("100"),
								},
							},
						},
					},
				},
			},
		},
	}

	rawJob := makeBasicJob(map[string]string{
		constants.QueueLabel:                 "default",
		constants.WorkloadPriorityClassLabel: "qos-high-priority",
		constants.WalltimeLabel:              "12h",
	})
	gj := newWalltimeFakeJob(rawJob, podSets...)

	_, errs := jobframework.ValidateWalltimeOnCreate(context.Background(), gj, eval)
	if len(errs) != 0 {
		t.Fatalf("ValidateWalltimeOnCreate() unexpected errors: %v", errs)
	}

	if captured.Namespace != "team-ml" {
		t.Errorf("Namespace = %q; want team-ml", captured.Namespace)
	}
	if captured.QueueName != "default" {
		t.Errorf("QueueName = %q; want default", captured.QueueName)
	}
	if captured.PriorityClassName != "qos-high-priority" {
		t.Errorf("PriorityClassName = %q; want qos-high-priority", captured.PriorityClassName)
	}
	if captured.RequestedWalltimeSeconds == nil || *captured.RequestedWalltimeSeconds != 43200 {
		t.Errorf("RequestedWalltimeSeconds = %v; want 43200", captured.RequestedWalltimeSeconds)
	}
	// PodSpecs' original grace period pointers must NOT have been mutated by evaluator.
	if ps1Grace != 120 || ps2Grace != 450 {
		t.Errorf("PodSpec TerminationGracePeriodSeconds mutated: got (%d, %d); want (120, 450)", ps1Grace, ps2Grace)
	}
	// Original container Requests must NOT have been mutated with Limits.
	if _, mutated := podSets[0].Template.Spec.Containers[0].Resources.Requests[corev1.ResourceName("nvidia.com/gpu")]; mutated {
		t.Errorf("PodSpec container Requests was unexpectedly mutated with Limits")
	}

	// Verify exact multi-PodSet resource totals:
	// workers (count=4): per-pod CPU = (500m sidecar + 1500m main) + 500m overhead = 2500m -> 4 * 2500m = 10000m (10)
	// launcher (count=1): CPU = 1000m (1)
	// Total CPU = 11000m (11)
	// Total Memory = 4 * 2Gi + 1 * 1Gi = 9Gi
	// Total nvidia.com/gpu = 4 * 8 = 32 (scaled-to-zero podset contributes 0)
	wantResources := corev1.ResourceList{
		corev1.ResourceCPU:                    resource.MustParse("11"),
		corev1.ResourceMemory:                 resource.MustParse("9Gi"),
		corev1.ResourceName("nvidia.com/gpu"): resource.MustParse("32"),
	}
	for resName, wantQty := range wantResources {
		gotQty, ok := captured.TotalResources[resName]
		if !ok {
			t.Errorf("TotalResources missing %q", resName)
			continue
		}
		if gotQty.Cmp(wantQty) != 0 {
			t.Errorf("TotalResources[%s] = %s; want %s", resName, gotQty.String(), wantQty.String())
		}
	}
}

func TestMaxTerminationGracePeriodSelection(t *testing.T) {
	features.SetFeatureGateDuringTest(t, features.WalltimePolicy, true)

	cases := map[string]struct {
		graces    []*int64
		wantGrace *int64
	}{
		"all nil": {
			graces:    []*int64{nil, nil},
			wantGrace: nil,
		},
		"explicit zero preserved": {
			graces:    []*int64{nil, ptr.To[int64](0)},
			wantGrace: ptr.To[int64](0),
		},
		"max across multiple podsets": {
			graces:    []*int64{ptr.To[int64](30), ptr.To[int64](600), ptr.To[int64](120)},
			wantGrace: ptr.To[int64](600),
		},
	}

	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			var gotGrace *int64
			eval := &fakeWalltimeEvaluator{
				fn: func(_ context.Context, input walltimeutil.WorkloadInput) (walltimeutil.EvaluationResult, error) {
					gotGrace = input.MaxTerminationGraceSeconds
					return walltimeutil.EvaluationResult{}, nil
				},
			}
			podSets := make([]kueue.PodSet, len(tc.graces))
			for i, g := range tc.graces {
				podSets[i] = kueue.PodSet{
					Name:  "ps",
					Count: 1,
					Template: corev1.PodTemplateSpec{
						Spec: corev1.PodSpec{TerminationGracePeriodSeconds: g},
					},
				}
			}
			rawJob := makeBasicJob(map[string]string{constants.QueueLabel: "q1"})
			gj := newWalltimeFakeJob(rawJob, podSets...)

			_, errs := jobframework.ValidateWalltimeOnCreate(context.Background(), gj, eval)
			if len(errs) != 0 {
				t.Fatalf("unexpected errors: %v", errs)
			}
			if diff := cmp.Diff(tc.wantGrace, gotGrace); diff != "" {
				t.Errorf("MaxTerminationGraceSeconds mismatch (-want +got):\n%s", diff)
			}
		})
	}
}

func TestValidateWalltimeOnUpdate(t *testing.T) {
	features.SetFeatureGateDuringTest(t, features.WalltimePolicy, true)

	t.Run("walltime label is immutable once unsuspended", func(t *testing.T) {
		oldJob := makeBasicJob(map[string]string{
			constants.QueueLabel:    "q1",
			constants.WalltimeLabel: "1h",
		})
		oldJob.Spec.Suspend = ptr.To(false)
		newJob := oldJob.DeepCopy()
		newJob.Labels[constants.WalltimeLabel] = "2h"

		_, errs := jobframework.ValidateWalltimeOnUpdate(context.Background(), newWalltimeFakeJob(oldJob), newWalltimeFakeJob(newJob), walltimeutil.NoopEvaluator{})
		if len(errs) == 0 || errs[0].Field != "metadata.labels[kueue.x-k8s.io/walltime]" {
			t.Fatalf("expected immutability error on walltime label, got: %v", errs)
		}
	})

	t.Run("unsuspending a translated job without changing walltime inputs succeeds without re-evaluating", func(t *testing.T) {
		metrics.WalltimePolicyDecisionsTotal.Reset()
		t.Cleanup(metrics.WalltimePolicyDecisionsTotal.Reset)

		evalCalls := 0
		eval := &fakeWalltimeEvaluator{
			fn: func(_ context.Context, input walltimeutil.WorkloadInput) (walltimeutil.EvaluationResult, error) {
				evalCalls++
				return walltimeutil.EvaluationResult{
					EffectiveWalltimeSeconds: input.RequestedWalltimeSeconds,
					EnforcementMode:          walltimeutil.EnforcementModeEnforce,
					DecisionOutcome:          walltimeutil.DecisionOutcomeAllow,
				}, nil
			},
		}

		oldJob := makeBasicJob(map[string]string{
			constants.QueueLabel:    "q1",
			constants.WalltimeLabel: "3d",
		})
		oldGJ := newWalltimeFakeJob(oldJob)
		if err := jobframework.ApplyDefaultWalltime(context.Background(), oldGJ, eval); err != nil {
			t.Fatalf("ApplyDefaultWalltime: %v", err)
		}
		evalCalls = 0 // Reset after Default.

		newJob := oldJob.DeepCopy()
		newJob.Spec.Suspend = ptr.To(false)
		newGJ := newWalltimeFakeJob(newJob)

		warns, errs := jobframework.ValidateWalltimeOnUpdate(context.Background(), oldGJ, newGJ, eval)
		if len(errs) != 0 || len(warns) != 0 {
			t.Fatalf("ValidateWalltimeOnUpdate() = (%v, %v); want (nil, nil)", warns, errs)
		}
		if evalCalls != 0 {
			t.Errorf("expected 0 evaluator calls when walltime inputs did not change, got %d", evalCalls)
		}
	})

	t.Run("updating walltime on suspended job re-evaluates policy and rejects violation", func(t *testing.T) {
		metrics.WalltimePolicyDecisionsTotal.Reset()
		t.Cleanup(metrics.WalltimePolicyDecisionsTotal.Reset)

		eval := &fakeWalltimeEvaluator{
			fn: func(_ context.Context, input walltimeutil.WorkloadInput) (walltimeutil.EvaluationResult, error) {
				if input.RequestedWalltimeSeconds != nil && *input.RequestedWalltimeSeconds > 3600 {
					return walltimeutil.EvaluationResult{
						EnforcementMode: walltimeutil.EnforcementModeEnforce,
						DecisionOutcome: walltimeutil.DecisionOutcomeDeny,
						Violations: []walltimeutil.Violation{
							{
								PolicyName: "max-1h",
								Field:      "duration",
								Reason:     "MaxWall",
								Message:    "exceeds 1h",
							},
						},
					}, nil
				}
				return walltimeutil.EvaluationResult{}, nil
			},
		}

		oldJob := makeBasicJob(map[string]string{
			constants.QueueLabel:    "q1",
			constants.WalltimeLabel: "30m",
		})
		newJob := makeBasicJob(map[string]string{
			constants.QueueLabel:    "q1",
			constants.WalltimeLabel: "2h",
		})

		_, errs := jobframework.ValidateWalltimeOnUpdate(context.Background(), newWalltimeFakeJob(oldJob), newWalltimeFakeJob(newJob), eval)
		if len(errs) != 1 || !strings.Contains(errs[0].Detail, "exceeds 1h") {
			t.Fatalf("expected MaxWall rejection on suspended job update, got: %v", errs)
		}
		if got := testutil.ToFloat64(metrics.WalltimePolicyDecisionsTotal.WithLabelValues("max-1h", "Enforce", "deny", "MaxWall")); got != 1 {
			t.Errorf("deny metric count = %v; want 1", got)
		}
	})

	t.Run("changing queue on suspended job re-evaluates against new queue", func(t *testing.T) {
		eval := &fakeWalltimeEvaluator{
			fn: func(_ context.Context, input walltimeutil.WorkloadInput) (walltimeutil.EvaluationResult, error) {
				if input.QueueName == "strict-q" {
					return walltimeutil.EvaluationResult{
						EnforcementMode: walltimeutil.EnforcementModeEnforce,
						DecisionOutcome: walltimeutil.DecisionOutcomeDeny,
						Violations: []walltimeutil.Violation{
							{PolicyName: "strict-policy", Field: "duration", Reason: "MaxWall", Message: "denied in strict-q"},
						},
					}, nil
				}
				return walltimeutil.EvaluationResult{}, nil
			},
		}

		oldJob := makeBasicJob(map[string]string{
			constants.QueueLabel:              "loose-q",
			constants.MaxExecTimeSecondsLabel: "7200",
		})
		newJob := oldJob.DeepCopy()
		newJob.Labels[constants.QueueLabel] = "strict-q"

		_, errs := jobframework.ValidateWalltimeOnUpdate(context.Background(), newWalltimeFakeJob(oldJob), newWalltimeFakeJob(newJob), eval)
		if len(errs) != 1 || !strings.Contains(errs[0].Detail, "denied in strict-q") {
			t.Fatalf("expected denial when switching to strict-q, got: %v", errs)
		}
	})
}

func TestChildJobOwnedByKueueManagedControllerIsSkipped(t *testing.T) {
	features.SetFeatureGateDuringTest(t, features.WalltimePolicy, true)
	t.Cleanup(jobframework.EnableIntegrationsForTest(t, "batch/job"))

	eval := &fakeWalltimeEvaluator{
		fn: func(_ context.Context, _ walltimeutil.WorkloadInput) (walltimeutil.EvaluationResult, error) {
			t.Fatal("evaluator must not be called for child job owned by Kueue-managed controller")
			return walltimeutil.EvaluationResult{}, nil
		},
	}

	rawJob := makeBasicJob(map[string]string{
		constants.QueueLabel:    "q1",
		constants.WalltimeLabel: "3d",
	})
	rawJob.OwnerReferences = []metav1.OwnerReference{
		{
			APIVersion: batchv1.SchemeGroupVersion.String(),
			Kind:       "Job",
			Name:       "parent-job",
			UID:        "parent-uid",
			Controller: ptr.To(true),
		},
	}
	before := rawJob.DeepCopy()
	gj := newWalltimeFakeJob(rawJob)

	if err := jobframework.ApplyDefaultWalltime(context.Background(), gj, eval); err != nil {
		t.Fatalf("ApplyDefaultWalltime() unexpected error: %v", err)
	}
	if diff := cmp.Diff(before, rawJob); diff != "" {
		t.Errorf("child job should not be mutated (-want +got):\n%s", diff)
	}
	warns, errs := jobframework.ValidateWalltimeOnCreate(context.Background(), gj, eval)
	if len(warns) != 0 || len(errs) != 0 {
		t.Errorf("ValidateWalltimeOnCreate() = (%v, %v); want (nil, nil)", warns, errs)
	}
}

func TestMaximumExecutionTimeSecondsAndReconcilerPropagation(t *testing.T) {
	features.SetFeatureGateDuringTest(t, features.WalltimePolicy, true)

	// Job with only kueue.x-k8s.io/walltime (e.g. created under Audit mode without mutating max-exec-time-seconds).
	rawJob := makeBasicJob(map[string]string{
		constants.QueueLabel:    "h100-training",
		constants.WalltimeLabel: "3d",
	})
	rawJob.UID = types.UID("job-uid-1")
	gj := newWalltimeFakeJob(rawJob)

	gotSec := jobframework.MaximumExecutionTimeSeconds(gj)
	if gotSec == nil || *gotSec != 259200 {
		t.Fatalf("MaximumExecutionTimeSeconds() = %v; want 259200", gotSec)
	}

	// Verify JobReconciler propagates MaximumExecutionTimeSeconds onto the created Workload.
	ownerKey := jobframework.GetOwnerKey(gj.GVK())
	cl := utiltesting.NewClientBuilder().
		WithObjects(rawJob).
		WithIndex(&kueue.Workload{}, ownerKey, func(o client.Object) []string {
			owner := metav1.GetControllerOf(o)
			if owner == nil {
				return nil
			}
			return []string{owner.Name}
		}).
		Build()

	reconciler := jobframework.NewReconciler(cl, record.NewFakeRecorder(10))
	_, err := reconciler.ReconcileGenericJob(context.Background(), ctrl.Request{
		NamespacedName: types.NamespacedName{Name: rawJob.Name, Namespace: rawJob.Namespace},
	}, newWalltimeFakeJob(&batchv1.Job{}))
	if err != nil {
		t.Fatalf("ReconcileGenericJob() unexpected error: %v", err)
	}

	var wlList kueue.WorkloadList
	if err := cl.List(context.Background(), &wlList, client.InNamespace(rawJob.Namespace)); err != nil {
		t.Fatalf("List workloads: %v", err)
	}
	if len(wlList.Items) != 1 {
		t.Fatalf("created workloads count = %d; want 1", len(wlList.Items))
	}
	gotWlMaxExec := wlList.Items[0].Spec.MaximumExecutionTimeSeconds
	if gotWlMaxExec == nil || *gotWlMaxExec != 259200 {
		t.Errorf("Workload.Spec.MaximumExecutionTimeSeconds = %v; want 259200", gotWlMaxExec)
	}
}
