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

package walltime

import (
	"context"
	"testing"
	"time"

	"github.com/google/go-cmp/cmp"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
)

func TestNoopEvaluator(t *testing.T) {
	evaluators := map[string]Evaluator{
		"value":   NoopEvaluator{},
		"pointer": &NoopEvaluator{},
	}

	for mode, eval := range evaluators {
		t.Run(mode+"/empty input", func(t *testing.T) {
			res, err := eval.Evaluate(context.Background(), WorkloadInput{})
			if err != nil {
				t.Fatalf("Evaluate() unexpected error: %v", err)
			}
			if diff := cmp.Diff(EvaluationResult{}, res); diff != "" {
				t.Errorf("Evaluate() mismatch (-want +got):\n%s", diff)
			}
			if res.HasViolations() {
				t.Errorf("HasViolations() = true; want false")
			}
		})

		t.Run(mode+"/populated input preserves requested walltime without aliasing", func(t *testing.T) {
			req := int32(3600)
			grace := int64(300)
			input := WorkloadInput{
				Namespace:                  "team-ml",
				QueueName:                  "h100-training",
				PriorityClassName:          "qos-high-priority",
				RequestedWalltimeSeconds:   &req,
				MaxTerminationGraceSeconds: &grace,
				TotalResources: corev1.ResourceList{
					corev1.ResourceName("nvidia.com/gpu"): resource.MustParse("8"),
				},
			}

			res, err := eval.Evaluate(context.Background(), input)
			if err != nil {
				t.Fatalf("Evaluate() unexpected error: %v", err)
			}

			want := EvaluationResult{
				EffectiveWalltimeSeconds: int32Ptr(3600),
			}
			if diff := cmp.Diff(want, res); diff != "" {
				t.Errorf("Evaluate() mismatch (-want +got):\n%s", diff)
			}
			if res.EffectiveWalltimeSeconds == nil {
				t.Fatalf("EffectiveWalltimeSeconds = nil; want non-nil")
			}
			if res.EffectiveWalltimeSeconds == input.RequestedWalltimeSeconds {
				t.Errorf("EffectiveWalltimeSeconds aliases input.RequestedWalltimeSeconds pointer; want independent copy")
			}
			*res.EffectiveWalltimeSeconds = 7200
			if req != 3600 {
				t.Errorf("mutating result EffectiveWalltimeSeconds mutated input RequestedWalltimeSeconds to %d", req)
			}
		})

		t.Run(mode+"/ResolveWarningLeadTime returns zero", func(t *testing.T) {
			leadTime, err := eval.ResolveWarningLeadTime(context.Background(), "team-ml", "h100-training", "qos-high-priority")
			if err != nil {
				t.Fatalf("ResolveWarningLeadTime() unexpected error: %v", err)
			}
			if leadTime != time.Duration(0) {
				t.Errorf("ResolveWarningLeadTime() = %v; want 0", leadTime)
			}
		})
	}
}

func TestEvaluationResultHasViolations(t *testing.T) {
	if (EvaluationResult{}).HasViolations() {
		t.Errorf("empty EvaluationResult.HasViolations() = true; want false")
	}

	res := EvaluationResult{
		EnforcementMode: EnforcementModeEnforce,
		DecisionOutcome: DecisionOutcomeDeny,
		Violations: []Violation{
			{
				PolicyName: "standard-tenant-queues",
				Field:      "duration",
				Reason:     "MaxDurationExceeded",
				Message:    "requested 72h exceeds effective max 48h",
			},
		},
	}
	if !res.HasViolations() {
		t.Errorf("EvaluationResult with Violations.HasViolations() = false; want true")
	}
}
