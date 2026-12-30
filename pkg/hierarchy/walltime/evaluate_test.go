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
	"math"
	"strings"
	"testing"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/utils/ptr"

	kueuealpha "sigs.k8s.io/kueue/apis/kueue/v1alpha1"
	utilwalltime "sigs.k8s.io/kueue/pkg/util/walltime"
)

func TestEvaluateWorkloadEnforceDefaultingAndWarnings(t *testing.T) {
	eff := ResolveEffectivePolicy(PolicyHierarchy{
		LocalQueue: &kueuealpha.WalltimePolicy{
			ObjectMeta: metav1.ObjectMeta{Name: "standard-tenant-queues"},
			Spec: kueuealpha.WalltimePolicySpec{
				Duration: &kueuealpha.DurationLimits{
					DefaultSeconds: ptr.To[int32](14400),  // 4h
					MaxSeconds:     ptr.To[int32](172800), // 48h
				},
			},
		},
	})

	res := EvaluateWorkload(eff, utilwalltime.WorkloadInput{
		Namespace: "team-ml",
		QueueName: "h100-training",
	})

	if res.HasViolations() {
		t.Fatalf("HasViolations() = true (%+v); want false", res.Violations)
	}
	if res.DefaultedWalltimeSeconds == nil || *res.DefaultedWalltimeSeconds != 14400 {
		t.Fatalf("DefaultedWalltimeSeconds = %v; want 14400", res.DefaultedWalltimeSeconds)
	}
	if res.EffectiveWalltimeSeconds == nil || *res.EffectiveWalltimeSeconds != 14400 {
		t.Fatalf("EffectiveWalltimeSeconds = %v; want 14400", res.EffectiveWalltimeSeconds)
	}
	if res.DefaultedWalltimeSeconds == res.EffectiveWalltimeSeconds {
		t.Errorf("DefaultedWalltimeSeconds aliases EffectiveWalltimeSeconds")
	}
	if res.EnforcementMode != utilwalltime.EnforcementModeEnforce {
		t.Errorf("EnforcementMode = %q; want %q", res.EnforcementMode, utilwalltime.EnforcementModeEnforce)
	}
	if res.DecisionOutcome != utilwalltime.DecisionOutcomeDefaulted {
		t.Errorf("DecisionOutcome = %q; want %q", res.DecisionOutcome, utilwalltime.DecisionOutcomeDefaulted)
	}
	if len(res.Warnings) != 1 {
		t.Fatalf("len(Warnings) = %d; want 1 (%v)", len(res.Warnings), res.Warnings)
	}
	wantWarning := "no walltime specified; applied default 4h (14400s) from LocalQueue policy standard-tenant-queues (max: 48h)."
	if res.Warnings[0] != wantWarning {
		t.Errorf("Warnings[0] = %q; want %q", res.Warnings[0], wantWarning)
	}
	if len(res.AuditFindings) != 0 {
		t.Errorf("AuditFindings = %+v; want empty", res.AuditFindings)
	}
}

func TestEvaluateWorkloadMaxWallBoundariesAndOverPartQOS(t *testing.T) {
	overrideAllow := kueuealpha.PartitionMaxOverrideAllow

	cqPolicy := &kueuealpha.WalltimePolicy{
		ObjectMeta: metav1.ObjectMeta{Name: "cq-h100"},
		Spec: kueuealpha.WalltimePolicySpec{
			Duration: &kueuealpha.DurationLimits{
				MaxSeconds: ptr.To[int32](86400), // 24h
			},
		},
	}
	qosOverridePolicy := &kueuealpha.WalltimePolicy{
		ObjectMeta: metav1.ObjectMeta{Name: "qos-high"},
		Spec: kueuealpha.WalltimePolicySpec{
			Duration: &kueuealpha.DurationLimits{
				MaxSeconds:           ptr.To[int32](259200), // 72h
				OverridePartitionMax: &overrideAllow,
			},
		},
	}

	effWithoutOverride := ResolveEffectivePolicy(PolicyHierarchy{ClusterQueue: cqPolicy})
	effWithOverride := ResolveEffectivePolicy(PolicyHierarchy{
		ClusterQueue:          cqPolicy,
		WorkloadPriorityClass: qosOverridePolicy,
	})

	tests := map[string]struct {
		eff         EffectivePolicy
		requested   int32
		wantDeny    bool
		wantPolicy  string
		wantHintSub string
	}{
		"max-1 allowed": {
			eff:       effWithoutOverride,
			requested: 86399,
			wantDeny:  false,
		},
		"exact max allowed": {
			eff:       effWithoutOverride,
			requested: 86400,
			wantDeny:  false,
		},
		"max+1 denied with ClusterQueue hint": {
			eff:         effWithoutOverride,
			requested:   86401,
			wantDeny:    true,
			wantPolicy:  "cq-h100",
			wantHintSub: "overridePartitionMax=Allow",
		},
		"OverPartQOS allows 72h over 24h ClusterQueue max": {
			eff:       effWithOverride,
			requested: 259200,
			wantDeny:  false,
		},
		"OverPartQOS denies 72h+1s against QoS max": {
			eff:        effWithOverride,
			requested:  259201,
			wantDeny:   true,
			wantPolicy: "qos-high",
		},
	}

	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			req := tc.requested
			res := EvaluateWorkload(tc.eff, utilwalltime.WorkloadInput{
				RequestedWalltimeSeconds: &req,
			})
			if res.EffectiveWalltimeSeconds == nil || *res.EffectiveWalltimeSeconds != tc.requested {
				t.Fatalf("EffectiveWalltimeSeconds = %v; want %d", res.EffectiveWalltimeSeconds, tc.requested)
			}
			if res.EffectiveWalltimeSeconds == &req {
				t.Errorf("EffectiveWalltimeSeconds aliases input pointer")
			}
			if res.HasViolations() != tc.wantDeny {
				t.Fatalf("HasViolations() = %v (violations=%+v); want %v", res.HasViolations(), res.Violations, tc.wantDeny)
			}
			if tc.wantDeny {
				if res.DecisionOutcome != utilwalltime.DecisionOutcomeDeny {
					t.Errorf("DecisionOutcome = %q; want %q", res.DecisionOutcome, utilwalltime.DecisionOutcomeDeny)
				}
				v := res.Violations[0]
				if v.PolicyName != tc.wantPolicy || v.Reason != ReasonMaxWall || v.Field != fieldDuration {
					t.Errorf("Violation = %+v; want policy=%q reason=%q field=%q", v, tc.wantPolicy, ReasonMaxWall, fieldDuration)
				}
				if tc.wantHintSub != "" && !strings.Contains(v.Message, tc.wantHintSub) {
					t.Errorf("Violation.Message = %q; want substring %q", v.Message, tc.wantHintSub)
				}
			} else if res.DecisionOutcome != utilwalltime.DecisionOutcomeAllow {
				t.Errorf("DecisionOutcome = %q; want %q", res.DecisionOutcome, utilwalltime.DecisionOutcomeAllow)
			}
		})
	}
}

func TestEvaluateWorkloadGracePeriodValidatingOnly(t *testing.T) {
	eff := ResolveEffectivePolicy(PolicyHierarchy{
		LocalQueue: &kueuealpha.WalltimePolicy{
			ObjectMeta: metav1.ObjectMeta{Name: "grace-policy"},
			Spec: kueuealpha.WalltimePolicySpec{
				Duration: &kueuealpha.DurationLimits{
					GracePeriodSeconds: ptr.To[int32](300),
				},
			},
		},
	})

	tests := map[string]struct {
		grace    *int64
		wantDeny bool
	}{
		"nil grace period allowed": {
			grace:    nil,
			wantDeny: false,
		},
		"grace-1 allowed": {
			grace:    ptr.To[int64](299),
			wantDeny: false,
		},
		"exact grace allowed": {
			grace:    ptr.To[int64](300),
			wantDeny: false,
		},
		"grace+1 denied": {
			grace:    ptr.To[int64](301),
			wantDeny: true,
		},
		"int64 value exceeding math.MaxInt32 denied without overflow": {
			grace:    ptr.To[int64](int64(math.MaxInt32) + 100),
			wantDeny: true,
		},
	}

	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			var originalGrace int64
			if tc.grace != nil {
				originalGrace = *tc.grace
			}
			res := EvaluateWorkload(eff, utilwalltime.WorkloadInput{
				MaxTerminationGraceSeconds: tc.grace,
			})
			// Confirm input grace period is never mutated.
			if tc.grace != nil && *tc.grace != originalGrace {
				t.Errorf("input MaxTerminationGraceSeconds mutated from %d to %d", originalGrace, *tc.grace)
			}
			if res.DefaultedWalltimeSeconds != nil {
				t.Errorf("DefaultedWalltimeSeconds = %v; want nil", res.DefaultedWalltimeSeconds)
			}
			if res.HasViolations() != tc.wantDeny {
				t.Fatalf("HasViolations() = %v; want %v (violations=%+v)", res.HasViolations(), tc.wantDeny, res.Violations)
			}
			if tc.wantDeny {
				v := res.Violations[0]
				if v.Reason != ReasonGracePeriod || v.Field != fieldGracePeriod || v.PolicyName != "grace-policy" {
					t.Errorf("Violation = %+v; want gracePeriod violation from grace-policy", v)
				}
			}
		})
	}
}

func TestEvaluateWorkloadMaxPerJob(t *testing.T) {
	gpuRes := corev1.ResourceName("nvidia.com/gpu")
	eff := ResolveEffectivePolicy(PolicyHierarchy{
		LocalQueue: &kueuealpha.WalltimePolicy{
			ObjectMeta: metav1.ObjectMeta{Name: "gpu-budget"},
			Spec: kueuealpha.WalltimePolicySpec{
				Duration: &kueuealpha.DurationLimits{
					DefaultSeconds: ptr.To[int32](14400), // 4h
				},
				MaxPerJob: []kueuealpha.ResourceTimeLimit{
					{Name: gpuRes, LimitSeconds: 1382400},               // 384 GPU-hours
					{Name: corev1.ResourceCPU, LimitSeconds: 1800},      // 1800 CPU-seconds
					{Name: corev1.ResourceMemory, LimitSeconds: 100000}, // small cap for overflow test
				},
			},
		},
	})

	tests := map[string]struct {
		requested      *int32
		resources      corev1.ResourceList
		wantDeny       bool
		wantViolations int
	}{
		"exact 384 GPU-hours boundary passes (8 GPUs * 48h)": {
			requested: ptr.To[int32](172800),
			resources: corev1.ResourceList{
				gpuRes: resource.MustParse("8"),
			},
			wantDeny: false,
		},
		"384 GPU-hours + 8 GPU-seconds fails (8 GPUs * (48h+1s))": {
			requested: ptr.To[int32](172801),
			resources: corev1.ResourceList{
				gpuRes: resource.MustParse("8"),
			},
			wantDeny:       true,
			wantViolations: 1,
		},
		"fractional CPU 500m * 3600s == 1800s passes": {
			requested: ptr.To[int32](3600),
			resources: corev1.ResourceList{
				corev1.ResourceCPU: resource.MustParse("500m"),
			},
			wantDeny: false,
		},
		"fractional CPU 500m * 3601s == 1800.5s fails": {
			requested: ptr.To[int32](3601),
			resources: corev1.ResourceList{
				corev1.ResourceCPU: resource.MustParse("500m"),
			},
			wantDeny:       true,
			wantViolations: 1,
		},
		"huge memory 10Ti * 30d fails cleanly without int64 overflow": {
			requested: ptr.To[int32](2592000),
			resources: corev1.ResourceList{
				corev1.ResourceMemory: resource.MustParse("10Ti"),
			},
			wantDeny:       true,
			wantViolations: 1,
		},
		"omitted walltime uses Enforce DefaultTime (4h) and rejects 128 GPUs (512 GPU-h > 384 GPU-h)": {
			requested: nil,
			resources: corev1.ResourceList{
				gpuRes: resource.MustParse("128"),
			},
			wantDeny:       true,
			wantViolations: 1,
		},
		"absent capped resource passes": {
			requested: ptr.To[int32](86400),
			resources: corev1.ResourceList{
				corev1.ResourceName("example.com/fpga"): resource.MustParse("16"),
			},
			wantDeny: false,
		},
		"multiple exceeded resources reported in deterministic sorted order": {
			requested: ptr.To[int32](172801),
			resources: corev1.ResourceList{
				gpuRes:             resource.MustParse("8"),
				corev1.ResourceCPU: resource.MustParse("1"),
			},
			wantDeny:       true,
			wantViolations: 2,
		},
	}

	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			res := EvaluateWorkload(eff, utilwalltime.WorkloadInput{
				RequestedWalltimeSeconds: tc.requested,
				TotalResources:           tc.resources,
			})
			if res.HasViolations() != tc.wantDeny {
				t.Fatalf("HasViolations() = %v (violations=%+v); want %v", res.HasViolations(), res.Violations, tc.wantDeny)
			}
			if tc.wantDeny {
				if len(res.Violations) != tc.wantViolations {
					t.Fatalf("len(Violations) = %d (%+v); want %d", len(res.Violations), res.Violations, tc.wantViolations)
				}
				for _, v := range res.Violations {
					if v.Reason != ReasonMaxTRESMinsPerJob || v.Field != fieldMaxPerJob {
						t.Errorf("Violation = %+v; want Reason=%q Field=%q", v, ReasonMaxTRESMinsPerJob, fieldMaxPerJob)
					}
				}
				if tc.wantViolations == 2 {
					if !strings.Contains(res.Violations[0].Message, "cpu") || !strings.Contains(res.Violations[1].Message, "nvidia.com/gpu") {
						t.Errorf("Violations not sorted by resource name: %+v", res.Violations)
					}
				}
			}
		})
	}
}

func TestEvaluateWorkloadUnboundedWalltimeWithMaxPerJobNoDefault(t *testing.T) {
	gpuRes := corev1.ResourceName("nvidia.com/gpu")
	eff := ResolveEffectivePolicy(PolicyHierarchy{
		LocalQueue: &kueuealpha.WalltimePolicy{
			ObjectMeta: metav1.ObjectMeta{Name: "maxperjob-only"},
			Spec: kueuealpha.WalltimePolicySpec{
				MaxPerJob: []kueuealpha.ResourceTimeLimit{
					{Name: gpuRes, LimitSeconds: 1382400},
				},
			},
		},
	})

	res := EvaluateWorkload(eff, utilwalltime.WorkloadInput{
		TotalResources: corev1.ResourceList{
			gpuRes: resource.MustParse("4"),
		},
	})
	if !res.HasViolations() {
		t.Fatalf("HasViolations() = false; want true for unbounded walltime with maxPerJob")
	}
	if res.Violations[0].Reason != ReasonMaxTRESMinsPerJob {
		t.Errorf("Reason = %q; want %q", res.Violations[0].Reason, ReasonMaxTRESMinsPerJob)
	}

	t.Run("Audit mode unbounded walltime with maxPerJob emits AuditFinding", func(t *testing.T) {
		audit := kueuealpha.EnforcementModeAudit
		effAudit := ResolveEffectivePolicy(PolicyHierarchy{
			LocalQueue: &kueuealpha.WalltimePolicy{
				ObjectMeta: metav1.ObjectMeta{Name: "audit-maxperjob-only"},
				Spec: kueuealpha.WalltimePolicySpec{
					EnforcementMode: &audit,
					MaxPerJob: []kueuealpha.ResourceTimeLimit{
						{Name: gpuRes, LimitSeconds: 1382400},
					},
				},
			},
		})
		res := EvaluateWorkload(effAudit, utilwalltime.WorkloadInput{
			TotalResources: corev1.ResourceList{
				gpuRes: resource.MustParse("4"),
			},
		})
		if res.HasViolations() {
			t.Fatalf("Audit mode returned violations: %+v", res.Violations)
		}
		if res.DecisionOutcome != utilwalltime.DecisionOutcomeAudit || len(res.AuditFindings) != 1 || res.AuditFindings[0].Reason != ReasonMaxTRESMinsPerJob {
			t.Errorf("Audit result = %+v; want single MaxTRESMinsPerJob AuditFinding", res)
		}
	})
}

func TestExceedsResourceTimeLimitPrecision(t *testing.T) {
	tests := map[string]struct {
		qty          string
		walltime     int64
		limit        int64
		wantExceeded bool
		wantConsumed string
	}{
		"decimal SI negative scale 100k * 10s == 1000000s passes": {
			qty:          "100k",
			walltime:     10,
			limit:        1000000,
			wantExceeded: false,
			wantConsumed: "1000000",
		},
		"decimal SI negative scale 100k * 11s == 1100000s exceeds": {
			qty:          "100k",
			walltime:     11,
			limit:        1000000,
			wantExceeded: true,
			wantConsumed: "1100000",
		},
		"small milli fractional with leading zeros 10m * 1s == 0.01s": {
			qty:          "10m",
			walltime:     1,
			limit:        1,
			wantExceeded: false,
			wantConsumed: "0.01",
		},
		"fractional 1500m * 3s == 4.5s exceeds 4": {
			qty:          "1500m",
			walltime:     3,
			limit:        4,
			wantExceeded: true,
			wantConsumed: "4.5",
		},
	}

	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			exceeded, consumed := exceedsResourceTimeLimit(resource.MustParse(tc.qty), tc.walltime, tc.limit)
			if exceeded != tc.wantExceeded || consumed != tc.wantConsumed {
				t.Errorf("exceedsResourceTimeLimit(%s, %d, %d) = (%v, %q); want (%v, %q)",
					tc.qty, tc.walltime, tc.limit, exceeded, consumed, tc.wantExceeded, tc.wantConsumed)
			}
		})
	}
}

func TestEvaluateWorkloadDirectEffectivePolicyLiteral(t *testing.T) {
	eff := EffectivePolicy{
		HasPolicies: true,
		DefaultSeconds: &EffectiveDurationValue{
			Seconds: 3600,
			Source: PolicySource{
				PolicyName: "direct-policy",
				TargetKind: kueuealpha.PolicyTargetKindClusterQueue,
			},
		},
		MaxSeconds: &EffectiveDurationValue{
			Seconds: 7200,
			Source: PolicySource{
				PolicyName: "direct-policy",
				TargetKind: kueuealpha.PolicyTargetKindClusterQueue,
			},
		},
		GracePeriodSeconds: &EffectiveDurationValue{
			Seconds: 60,
			Source: PolicySource{
				PolicyName: "direct-policy",
				TargetKind: kueuealpha.PolicyTargetKindClusterQueue,
			},
		},
		MaxPerJob: []EffectiveResourceTimeLimit{
			{
				Resource:     corev1.ResourceCPU,
				LimitSeconds: 1000,
				Source: PolicySource{
					PolicyName: "direct-policy",
					TargetKind: kueuealpha.PolicyTargetKindClusterQueue,
				},
			},
		},
	}

	res := EvaluateWorkload(eff, utilwalltime.WorkloadInput{
		MaxTerminationGraceSeconds: ptr.To[int64](120),
		TotalResources: corev1.ResourceList{
			corev1.ResourceCPU: resource.MustParse("1"),
		},
	})
	if !res.HasViolations() || len(res.Violations) != 2 {
		t.Fatalf("Violations = %+v; want 2 (GracePeriod + MaxTRESMinsPerJob)", res.Violations)
	}
	if res.DefaultedWalltimeSeconds == nil || *res.DefaultedWalltimeSeconds != 3600 {
		t.Errorf("DefaultedWalltimeSeconds = %v; want 3600", res.DefaultedWalltimeSeconds)
	}
}

func TestEvaluateWorkloadAuditModeStrictlyNonDestructive(t *testing.T) {
	audit := kueuealpha.EnforcementModeAudit
	gpuRes := corev1.ResourceName("nvidia.com/gpu")

	eff := ResolveEffectivePolicy(PolicyHierarchy{
		LocalQueue: &kueuealpha.WalltimePolicy{
			ObjectMeta: metav1.ObjectMeta{Name: "audit-policy"},
			Spec: kueuealpha.WalltimePolicySpec{
				EnforcementMode: &audit,
				Duration: &kueuealpha.DurationLimits{
					DefaultSeconds:     ptr.To[int32](14400),  // 4h
					MaxSeconds:         ptr.To[int32](172800), // 48h
					GracePeriodSeconds: ptr.To[int32](300),    // 5m
				},
				MaxPerJob: []kueuealpha.ResourceTimeLimit{
					{Name: gpuRes, LimitSeconds: 1382400}, // 384 GPU-hours
				},
			},
		},
	})

	t.Run("omitted walltime + exceeded gracePeriod + exceeded projected maxPerJob", func(t *testing.T) {
		res := EvaluateWorkload(eff, utilwalltime.WorkloadInput{
			MaxTerminationGraceSeconds: ptr.To[int64](600),
			TotalResources: corev1.ResourceList{
				gpuRes: resource.MustParse("128"), // 128 * 4h = 512 GPU-h > 384 GPU-h
			},
		})
		if res.DefaultedWalltimeSeconds != nil {
			t.Errorf("Audit mode mutated DefaultedWalltimeSeconds = %d; want nil", *res.DefaultedWalltimeSeconds)
		}
		if res.EffectiveWalltimeSeconds != nil {
			t.Errorf("Audit mode mutated EffectiveWalltimeSeconds = %d; want nil", *res.EffectiveWalltimeSeconds)
		}
		if res.HasViolations() || res.Violations != nil {
			t.Errorf("Audit mode returned Violations = %+v; want nil", res.Violations)
		}
		if res.EnforcementMode != utilwalltime.EnforcementModeAudit {
			t.Errorf("EnforcementMode = %q; want %q", res.EnforcementMode, utilwalltime.EnforcementModeAudit)
		}
		if res.DecisionOutcome != utilwalltime.DecisionOutcomeAudit {
			t.Errorf("DecisionOutcome = %q; want %q", res.DecisionOutcome, utilwalltime.DecisionOutcomeAudit)
		}
		if len(res.AuditFindings) != 3 {
			t.Fatalf("len(AuditFindings) = %d (%+v); want 3 (DefaultTime, GracePeriod, MaxTRESMinsPerJob)", len(res.AuditFindings), res.AuditFindings)
		}
		if len(res.Warnings) != 3 {
			t.Fatalf("len(Warnings) = %d (%v); want 3", len(res.Warnings), res.Warnings)
		}
		for _, w := range res.Warnings {
			if !strings.HasPrefix(w, "[Audit]") {
				t.Errorf("Warning %q missing [Audit] prefix", w)
			}
		}
	})

	t.Run("explicit walltime exceeding max + gracePeriod + maxPerJob", func(t *testing.T) {
		res := EvaluateWorkload(eff, utilwalltime.WorkloadInput{
			RequestedWalltimeSeconds:   ptr.To[int32](259200), // 72h > 48h
			MaxTerminationGraceSeconds: ptr.To[int64](600),    // > 300s
			TotalResources: corev1.ResourceList{
				gpuRes: resource.MustParse("8"), // 8 * 72h = 576 GPU-h > 384 GPU-h
			},
		})
		if res.DefaultedWalltimeSeconds != nil {
			t.Errorf("DefaultedWalltimeSeconds = %v; want nil", res.DefaultedWalltimeSeconds)
		}
		if res.EffectiveWalltimeSeconds == nil || *res.EffectiveWalltimeSeconds != 259200 {
			t.Errorf("EffectiveWalltimeSeconds = %v; want 259200", res.EffectiveWalltimeSeconds)
		}
		if res.HasViolations() || res.Violations != nil {
			t.Errorf("Audit mode returned Violations = %+v; want nil", res.Violations)
		}
		if res.DecisionOutcome != utilwalltime.DecisionOutcomeAudit {
			t.Errorf("DecisionOutcome = %q; want %q", res.DecisionOutcome, utilwalltime.DecisionOutcomeAudit)
		}
		if len(res.AuditFindings) != 3 {
			t.Fatalf("len(AuditFindings) = %d (%+v); want 3 (MaxWall, GracePeriod, MaxTRESMinsPerJob)", len(res.AuditFindings), res.AuditFindings)
		}
	})

	t.Run("compliant workload under Audit returns allow with no findings", func(t *testing.T) {
		res := EvaluateWorkload(eff, utilwalltime.WorkloadInput{
			RequestedWalltimeSeconds:   ptr.To[int32](43200), // 12h
			MaxTerminationGraceSeconds: ptr.To[int64](300),
			TotalResources: corev1.ResourceList{
				gpuRes: resource.MustParse("8"), // 96 GPU-h <= 384 GPU-h
			},
		})
		if res.HasViolations() || len(res.AuditFindings) != 0 || len(res.Warnings) != 0 {
			t.Errorf("unexpected findings/warnings/violations: %+v", res)
		}
		if res.DecisionOutcome != utilwalltime.DecisionOutcomeAllow {
			t.Errorf("DecisionOutcome = %q; want %q", res.DecisionOutcome, utilwalltime.DecisionOutcomeAllow)
		}
	})
}

func TestEvaluateWorkloadPolicyConflictFailClosed(t *testing.T) {
	t.Run("Enforce conflict fails closed without mutating default", func(t *testing.T) {
		eff := ResolveEffectivePolicy(PolicyHierarchy{
			LocalQueue: &kueuealpha.WalltimePolicy{
				ObjectMeta: metav1.ObjectMeta{Name: "lq-pol"},
				Spec: kueuealpha.WalltimePolicySpec{
					Duration: &kueuealpha.DurationLimits{DefaultSeconds: ptr.To[int32](3600)},
				},
			},
			Conflicts: []PolicyConflict{
				{
					TargetKind:      kueuealpha.PolicyTargetKindClusterQueue,
					TargetName:      "h100-cq",
					PolicyNames:     []string{"cq-b", "cq-a"},
					EnforcementMode: kueuealpha.EnforcementModeEnforce,
				},
			},
		})

		res := EvaluateWorkload(eff, utilwalltime.WorkloadInput{})
		if !res.HasViolations() {
			t.Fatalf("HasViolations() = false; want true on Enforce PolicyConflict")
		}
		if res.DefaultedWalltimeSeconds != nil {
			t.Errorf("DefaultedWalltimeSeconds = %v; want nil on fail-closed conflict", res.DefaultedWalltimeSeconds)
		}
		if res.DecisionOutcome != utilwalltime.DecisionOutcomeDeny {
			t.Errorf("DecisionOutcome = %q; want %q", res.DecisionOutcome, utilwalltime.DecisionOutcomeDeny)
		}
		if res.Violations[0].Reason != ReasonPolicyConflict {
			t.Errorf("Violation.Reason = %q; want %q", res.Violations[0].Reason, ReasonPolicyConflict)
		}
		if res.Violations[0].PolicyName != "cq-a,cq-b" {
			t.Errorf("Violation.PolicyName = %q; want %q", res.Violations[0].PolicyName, "cq-a,cq-b")
		}
	})

	t.Run("Audit-only conflict emits AuditFinding without blocking", func(t *testing.T) {
		eff := ResolveEffectivePolicy(PolicyHierarchy{
			Conflicts: []PolicyConflict{
				{
					TargetKind:      kueuealpha.PolicyTargetKindLocalQueue,
					TargetNamespace: "team-ml",
					TargetName:      "q1",
					PolicyNames:     []string{"audit-1", "audit-2"},
					EnforcementMode: kueuealpha.EnforcementModeAudit,
				},
			},
		})

		res := EvaluateWorkload(eff, utilwalltime.WorkloadInput{})
		if res.HasViolations() {
			t.Fatalf("HasViolations() = true (%+v); want false for Audit-only conflict", res.Violations)
		}
		if res.DecisionOutcome != utilwalltime.DecisionOutcomeAudit {
			t.Errorf("DecisionOutcome = %q; want %q", res.DecisionOutcome, utilwalltime.DecisionOutcomeAudit)
		}
		if len(res.AuditFindings) != 1 || res.AuditFindings[0].Reason != ReasonPolicyConflict || res.AuditFindings[0].Action != ActionConflict {
			t.Errorf("AuditFindings = %+v; want single PolicyConflict conflict finding", res.AuditFindings)
		}
		if len(res.Warnings) != 1 || !strings.HasPrefix(res.Warnings[0], "[Audit]") {
			t.Errorf("Warnings = %v; want single [Audit] warning", res.Warnings)
		}
	})
}

func TestEvaluateWorkloadMixedAuditAndEnforceIsolation(t *testing.T) {
	audit := kueuealpha.EnforcementModeAudit
	overrideAllow := kueuealpha.PartitionMaxOverrideAllow

	// Audit QoS with overridePartitionMax=Allow MUST NOT weaken Enforce ClusterQueue max,
	// and Audit LocalQueue tighter max MUST NOT reject workloads allowed by Enforce ClusterQueue.
	eff := ResolveEffectivePolicy(PolicyHierarchy{
		ClusterQueue: &kueuealpha.WalltimePolicy{
			ObjectMeta: metav1.ObjectMeta{Name: "cq-enforce"},
			Spec: kueuealpha.WalltimePolicySpec{
				Duration: &kueuealpha.DurationLimits{
					MaxSeconds: ptr.To[int32](172800), // 48h (Enforce)
				},
			},
		},
		LocalQueue: &kueuealpha.WalltimePolicy{
			ObjectMeta: metav1.ObjectMeta{Name: "lq-audit"},
			Spec: kueuealpha.WalltimePolicySpec{
				EnforcementMode: &audit,
				Duration: &kueuealpha.DurationLimits{
					MaxSeconds: ptr.To[int32](86400), // 24h (Audit)
				},
			},
		},
		WorkloadPriorityClass: &kueuealpha.WalltimePolicy{
			ObjectMeta: metav1.ObjectMeta{Name: "qos-audit-override"},
			Spec: kueuealpha.WalltimePolicySpec{
				EnforcementMode: &audit,
				Duration: &kueuealpha.DurationLimits{
					MaxSeconds:           ptr.To[int32](259200), // 72h (Audit)
					OverridePartitionMax: &overrideAllow,
				},
			},
		},
	})

	t.Run("36h allowed by Enforce 48h, audited by Audit 24h", func(t *testing.T) {
		res := EvaluateWorkload(eff, utilwalltime.WorkloadInput{
			RequestedWalltimeSeconds: ptr.To[int32](129600), // 36h
		})
		if res.HasViolations() {
			t.Fatalf("HasViolations() = true (%+v); want false", res.Violations)
		}
		if res.DecisionOutcome != utilwalltime.DecisionOutcomeAudit {
			t.Errorf("DecisionOutcome = %q; want %q", res.DecisionOutcome, utilwalltime.DecisionOutcomeAudit)
		}
		if len(res.AuditFindings) != 1 || res.AuditFindings[0].PolicyName != "lq-audit" {
			t.Errorf("AuditFindings = %+v; want single finding from lq-audit", res.AuditFindings)
		}
	})

	t.Run("60h rejected by Enforce 48h despite Audit OverPartQOS", func(t *testing.T) {
		res := EvaluateWorkload(eff, utilwalltime.WorkloadInput{
			RequestedWalltimeSeconds: ptr.To[int32](216000), // 60h
		})
		if !res.HasViolations() {
			t.Fatalf("HasViolations() = false; Audit OverPartQOS must not weaken Enforce ClusterQueue max")
		}
		if res.Violations[0].PolicyName != "cq-enforce" {
			t.Errorf("Violations[0].PolicyName = %q; want cq-enforce", res.Violations[0].PolicyName)
		}
		if res.DecisionOutcome != utilwalltime.DecisionOutcomeDeny {
			t.Errorf("DecisionOutcome = %q; want %q", res.DecisionOutcome, utilwalltime.DecisionOutcomeDeny)
		}
	})
}

func TestFormatDurationSeconds(t *testing.T) {
	tests := []struct {
		sec  int32
		want string
	}{
		{0, "0s"},
		{45, "45s"},
		{60, "1m"},
		{90, "1m30s"},
		{300, "5m"},
		{3600, "1h"},
		{3661, "1h1m1s"},
		{5400, "1h30m"},
		{14400, "4h"},
		{172800, "48h"},
		{259200, "72h"},
	}
	for _, tc := range tests {
		if got := formatDurationSeconds(tc.sec); got != tc.want {
			t.Errorf("formatDurationSeconds(%d) = %q; want %q", tc.sec, got, tc.want)
		}
	}
}
