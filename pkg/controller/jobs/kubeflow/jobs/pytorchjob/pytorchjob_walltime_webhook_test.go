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

package pytorchjob

import (
	"context"
	"testing"
	"time"

	"github.com/google/go-cmp/cmp"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/webhook/admission"

	"sigs.k8s.io/kueue/pkg/controller/constants"
	"sigs.k8s.io/kueue/pkg/controller/jobframework"
	"sigs.k8s.io/kueue/pkg/features"
	testingpytorchjob "sigs.k8s.io/kueue/pkg/util/testingjobs/pytorchjob"
	walltimeutil "sigs.k8s.io/kueue/pkg/util/walltime"
)

type fakeWalltimeEvaluator struct {
	fn func(ctx context.Context, input walltimeutil.WorkloadInput) (walltimeutil.EvaluationResult, error)
}

func (f *fakeWalltimeEvaluator) Evaluate(ctx context.Context, input walltimeutil.WorkloadInput) (walltimeutil.EvaluationResult, error) {
	if f.fn != nil {
		return f.fn(ctx, input)
	}
	return walltimeutil.EvaluationResult{}, nil
}

func (f *fakeWalltimeEvaluator) ResolveWarningLeadTime(_ context.Context, _, _, _ string) (time.Duration, error) {
	return 0, nil
}

func TestPyTorchJobBaseWebhookWalltime(t *testing.T) {
	features.SetFeatureGateDuringTest(t, features.WalltimePolicy, true)
	ctx := context.Background()

	wantWarn := "no walltime specified; applied default 4h (14400s) from policy pytorch-policy."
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

	wh := &jobframework.BaseWebhook{
		FromObject: func(o runtime.Object) jobframework.GenericJob {
			return fromObject(o)
		},
		WalltimeEvaluator: eval,
	}

	ptJob := testingpytorchjob.MakePyTorchJob("wt-pt", "default").Queue("h100-training").Obj()
	if err := wh.Default(ctx, ptJob); err != nil {
		t.Fatalf("Default() unexpected error: %v", err)
	}
	if got := ptJob.Labels[constants.MaxExecTimeSecondsLabel]; got != "14400" {
		t.Fatalf("Default() max-exec-time-seconds = %q; want 14400", got)
	}
	warns, err := wh.ValidateCreate(ctx, ptJob)
	if err != nil {
		t.Fatalf("ValidateCreate() unexpected error: %v", err)
	}
	if diff := cmp.Diff(admission.Warnings{wantWarn}, warns); diff != "" {
		t.Errorf("ValidateCreate() warnings mismatch (-want +got):\n%s", diff)
	}
}
