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
	"testing"

	"github.com/google/go-cmp/cmp"
	"github.com/google/go-cmp/cmp/cmpopts"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/utils/ptr"

	kueuealpha "sigs.k8s.io/kueue/apis/kueue/v1alpha1"
)

func TestResolveEffectivePolicy(t *testing.T) {
	audit := kueuealpha.EnforcementModeAudit
	enforce := kueuealpha.EnforcementModeEnforce
	overrideAllow := kueuealpha.PartitionMaxOverrideAllow
	overrideNever := kueuealpha.PartitionMaxOverrideNever
	gpuRes := corev1.ResourceName("nvidia.com/gpu")

	tests := map[string]struct {
		hierarchy PolicyHierarchy
		want      EffectivePolicy
	}{
		"empty hierarchy returns no policies": {
			hierarchy: PolicyHierarchy{},
			want:      EffectivePolicy{},
		},
		"full 4-tier precedence without OverPartQOS": {
			hierarchy: PolicyHierarchy{
				Cohorts: []*kueuealpha.WalltimePolicy{
					{
						ObjectMeta: metav1.ObjectMeta{Name: "cohort-child"},
						Spec: kueuealpha.WalltimePolicySpec{
							Duration: &kueuealpha.DurationLimits{
								DefaultSeconds:         ptr.To[int32](7200),
								MaxSeconds:             ptr.To[int32](259200), // 72h
								GracePeriodSeconds:     ptr.To[int32](600),
								WarningLeadTimeSeconds: ptr.To[int32](1200),
							},
							MaxPerJob: []kueuealpha.ResourceTimeLimit{
								{Name: corev1.ResourceCPU, LimitSeconds: 500000},
							},
						},
					},
					{
						ObjectMeta: metav1.ObjectMeta{Name: "cohort-root"},
						Spec: kueuealpha.WalltimePolicySpec{
							Duration: &kueuealpha.DurationLimits{
								DefaultSeconds:         ptr.To[int32](3600),
								MaxSeconds:             ptr.To[int32](345600), // 96h
								GracePeriodSeconds:     ptr.To[int32](900),
								WarningLeadTimeSeconds: ptr.To[int32](3600),
							},
							MaxPerJob: []kueuealpha.ResourceTimeLimit{
								{Name: corev1.ResourceCPU, LimitSeconds: 400000}, // tighter than child cohort
							},
						},
					},
				},
				ClusterQueue: &kueuealpha.WalltimePolicy{
					ObjectMeta: metav1.ObjectMeta{Name: "cq-h100"},
					Spec: kueuealpha.WalltimePolicySpec{
						Duration: &kueuealpha.DurationLimits{
							DefaultSeconds:         ptr.To[int32](10800), // 3h
							MaxSeconds:             ptr.To[int32](86400), // 24h (tightest)
							GracePeriodSeconds:     ptr.To[int32](300),   // 5m (tightest)
							WarningLeadTimeSeconds: ptr.To[int32](900),
						},
						MaxPerJob: []kueuealpha.ResourceTimeLimit{
							{Name: gpuRes, LimitSeconds: 2764800},
						},
					},
				},
				LocalQueue: &kueuealpha.WalltimePolicy{
					ObjectMeta: metav1.ObjectMeta{Name: "lq-team"},
					Spec: kueuealpha.WalltimePolicySpec{
						Duration: &kueuealpha.DurationLimits{
							DefaultSeconds:         ptr.To[int32](14400),  // 4h
							MaxSeconds:             ptr.To[int32](172800), // 48h
							GracePeriodSeconds:     ptr.To[int32](450),
							WarningLeadTimeSeconds: ptr.To[int32](1800),
						},
						MaxPerJob: []kueuealpha.ResourceTimeLimit{
							{Name: gpuRes, LimitSeconds: 1382400}, // 384 GPU-h (tighter than CQ)
						},
					},
				},
				WorkloadPriorityClass: &kueuealpha.WalltimePolicy{
					ObjectMeta: metav1.ObjectMeta{Name: "qos-std"},
					Spec: kueuealpha.WalltimePolicySpec{
						Duration: &kueuealpha.DurationLimits{
							DefaultSeconds:         ptr.To[int32](21600),  // 6h (most specific)
							MaxSeconds:             ptr.To[int32](259200), // 72h
							OverridePartitionMax:   &overrideNever,
							WarningLeadTimeSeconds: ptr.To[int32](600), // 10m (most specific)
						},
					},
				},
			},
			want: EffectivePolicy{
				HasPolicies:     true,
				EnforcementMode: kueuealpha.EnforcementModeEnforce,
				DefaultSeconds: &EffectiveDurationValue{
					Seconds: 21600,
					Source: PolicySource{
						PolicyName:      "qos-std",
						TargetKind:      kueuealpha.PolicyTargetKindWorkloadPriorityClass,
						EnforcementMode: enforce,
					},
				},
				MaxSeconds: &EffectiveDurationValue{
					Seconds: 86400,
					Source: PolicySource{
						PolicyName:      "cq-h100",
						TargetKind:      kueuealpha.PolicyTargetKindClusterQueue,
						EnforcementMode: enforce,
					},
				},
				GracePeriodSeconds: &EffectiveDurationValue{
					Seconds: 300,
					Source: PolicySource{
						PolicyName:      "cq-h100",
						TargetKind:      kueuealpha.PolicyTargetKindClusterQueue,
						EnforcementMode: enforce,
					},
				},
				WarningLeadTimeSeconds: &EffectiveDurationValue{
					Seconds: 600,
					Source: PolicySource{
						PolicyName:      "qos-std",
						TargetKind:      kueuealpha.PolicyTargetKindWorkloadPriorityClass,
						EnforcementMode: enforce,
					},
				},
				OverridePartitionMax: false,
				MaxPerJob: []EffectiveResourceTimeLimit{
					{
						Resource:     corev1.ResourceCPU,
						LimitSeconds: 400000,
						Source: PolicySource{
							PolicyName:      "cohort-root",
							TargetKind:      kueuealpha.PolicyTargetKindCohort,
							EnforcementMode: enforce,
						},
					},
					{
						Resource:     gpuRes,
						LimitSeconds: 1382400,
						Source: PolicySource{
							PolicyName:      "lq-team",
							TargetKind:      kueuealpha.PolicyTargetKindLocalQueue,
							EnforcementMode: enforce,
						},
					},
				},
			},
		},
		"OverPartQOS excludes ClusterQueue max but honors tighter LocalQueue max": {
			hierarchy: PolicyHierarchy{
				Cohorts: []*kueuealpha.WalltimePolicy{
					{
						ObjectMeta: metav1.ObjectMeta{Name: "cohort-root"},
						Spec: kueuealpha.WalltimePolicySpec{
							Duration: &kueuealpha.DurationLimits{
								MaxSeconds: ptr.To[int32](345600), // 96h
							},
						},
					},
				},
				ClusterQueue: &kueuealpha.WalltimePolicy{
					ObjectMeta: metav1.ObjectMeta{Name: "cq-h100"},
					Spec: kueuealpha.WalltimePolicySpec{
						Duration: &kueuealpha.DurationLimits{
							MaxSeconds:         ptr.To[int32](86400), // 24h (excluded by OverPartQOS)
							GracePeriodSeconds: ptr.To[int32](300),   // NOT excluded by OverPartQOS
						},
					},
				},
				LocalQueue: &kueuealpha.WalltimePolicy{
					ObjectMeta: metav1.ObjectMeta{Name: "lq-team"},
					Spec: kueuealpha.WalltimePolicySpec{
						Duration: &kueuealpha.DurationLimits{
							MaxSeconds: ptr.To[int32](172800), // 48h (still applies!)
						},
					},
				},
				WorkloadPriorityClass: &kueuealpha.WalltimePolicy{
					ObjectMeta: metav1.ObjectMeta{Name: "qos-high"},
					Spec: kueuealpha.WalltimePolicySpec{
						Duration: &kueuealpha.DurationLimits{
							MaxSeconds:           ptr.To[int32](259200), // 72h
							OverridePartitionMax: &overrideAllow,
						},
					},
				},
			},
			want: EffectivePolicy{
				HasPolicies:     true,
				EnforcementMode: kueuealpha.EnforcementModeEnforce,
				MaxSeconds: &EffectiveDurationValue{
					Seconds: 172800,
					Source: PolicySource{
						PolicyName:      "lq-team",
						TargetKind:      kueuealpha.PolicyTargetKindLocalQueue,
						EnforcementMode: enforce,
					},
				},
				GracePeriodSeconds: &EffectiveDurationValue{
					Seconds: 300,
					Source: PolicySource{
						PolicyName:      "cq-h100",
						TargetKind:      kueuealpha.PolicyTargetKindClusterQueue,
						EnforcementMode: enforce,
					},
				},
				OverridePartitionMax: true,
			},
		},
		"OverPartQOS allows QoS max to exceed ClusterQueue max when LocalQueue has no max": {
			hierarchy: PolicyHierarchy{
				ClusterQueue: &kueuealpha.WalltimePolicy{
					ObjectMeta: metav1.ObjectMeta{Name: "cq-h100"},
					Spec: kueuealpha.WalltimePolicySpec{
						Duration: &kueuealpha.DurationLimits{
							MaxSeconds: ptr.To[int32](86400), // 24h
						},
					},
				},
				WorkloadPriorityClass: &kueuealpha.WalltimePolicy{
					ObjectMeta: metav1.ObjectMeta{Name: "qos-high"},
					Spec: kueuealpha.WalltimePolicySpec{
						Duration: &kueuealpha.DurationLimits{
							MaxSeconds:           ptr.To[int32](259200), // 72h
							OverridePartitionMax: &overrideAllow,
						},
					},
				},
			},
			want: EffectivePolicy{
				HasPolicies:     true,
				EnforcementMode: kueuealpha.EnforcementModeEnforce,
				MaxSeconds: &EffectiveDurationValue{
					Seconds: 259200,
					Source: PolicySource{
						PolicyName:      "qos-high",
						TargetKind:      kueuealpha.PolicyTargetKindWorkloadPriorityClass,
						EnforcementMode: enforce,
					},
				},
				OverridePartitionMax: true,
			},
		},
		"overridePartitionMax on non-QoS tier is ignored": {
			hierarchy: PolicyHierarchy{
				ClusterQueue: &kueuealpha.WalltimePolicy{
					ObjectMeta: metav1.ObjectMeta{Name: "cq-h100"},
					Spec: kueuealpha.WalltimePolicySpec{
						Duration: &kueuealpha.DurationLimits{
							MaxSeconds: ptr.To[int32](86400), // 24h
						},
					},
				},
				LocalQueue: &kueuealpha.WalltimePolicy{
					ObjectMeta: metav1.ObjectMeta{Name: "lq-forged"},
					Spec: kueuealpha.WalltimePolicySpec{
						Duration: &kueuealpha.DurationLimits{
							MaxSeconds:           ptr.To[int32](259200),
							OverridePartitionMax: &overrideAllow, // must be ignored on LocalQueue
						},
					},
				},
			},
			want: EffectivePolicy{
				HasPolicies:     true,
				EnforcementMode: kueuealpha.EnforcementModeEnforce,
				MaxSeconds: &EffectiveDurationValue{
					Seconds: 86400,
					Source: PolicySource{
						PolicyName:      "cq-h100",
						TargetKind:      kueuealpha.PolicyTargetKindClusterQueue,
						EnforcementMode: enforce,
					},
				},
				OverridePartitionMax: false,
			},
		},
		"child cohort defaultSeconds overrides root cohort; root tighter maxSeconds wins": {
			hierarchy: PolicyHierarchy{
				Cohorts: []*kueuealpha.WalltimePolicy{
					nil, // nil entries safely skipped
					{
						ObjectMeta: metav1.ObjectMeta{Name: "cohort-child"},
						Spec: kueuealpha.WalltimePolicySpec{
							EnforcementMode: &audit,
							Duration: &kueuealpha.DurationLimits{
								DefaultSeconds:         ptr.To[int32](7200),
								MaxSeconds:             ptr.To[int32](172800),
								WarningLeadTimeSeconds: ptr.To[int32](900),
							},
						},
					},
					{
						ObjectMeta: metav1.ObjectMeta{Name: "cohort-root"},
						Spec: kueuealpha.WalltimePolicySpec{
							EnforcementMode: &audit,
							Duration: &kueuealpha.DurationLimits{
								DefaultSeconds:         ptr.To[int32](3600),
								MaxSeconds:             ptr.To[int32](86400), // tighter
								WarningLeadTimeSeconds: ptr.To[int32](1800),
							},
						},
					},
				},
			},
			want: EffectivePolicy{
				HasPolicies:     true,
				EnforcementMode: kueuealpha.EnforcementModeAudit,
				DefaultSeconds: &EffectiveDurationValue{
					Seconds: 7200,
					Source: PolicySource{
						PolicyName:      "cohort-child",
						TargetKind:      kueuealpha.PolicyTargetKindCohort,
						EnforcementMode: audit,
					},
				},
				MaxSeconds: &EffectiveDurationValue{
					Seconds: 86400,
					Source: PolicySource{
						PolicyName:      "cohort-root",
						TargetKind:      kueuealpha.PolicyTargetKindCohort,
						EnforcementMode: audit,
					},
				},
				WarningLeadTimeSeconds: &EffectiveDurationValue{
					Seconds: 900,
					Source: PolicySource{
						PolicyName:      "cohort-child",
						TargetKind:      kueuealpha.PolicyTargetKindCohort,
						EnforcementMode: audit,
					},
				},
			},
		},
		"equal maxSeconds tie-breaks to more specific tier": {
			hierarchy: PolicyHierarchy{
				ClusterQueue: &kueuealpha.WalltimePolicy{
					ObjectMeta: metav1.ObjectMeta{Name: "cq-pol"},
					Spec: kueuealpha.WalltimePolicySpec{
						Duration: &kueuealpha.DurationLimits{MaxSeconds: ptr.To[int32](86400)},
					},
				},
				LocalQueue: &kueuealpha.WalltimePolicy{
					ObjectMeta: metav1.ObjectMeta{Name: "lq-pol"},
					Spec: kueuealpha.WalltimePolicySpec{
						Duration: &kueuealpha.DurationLimits{MaxSeconds: ptr.To[int32](86400)},
					},
				},
			},
			want: EffectivePolicy{
				HasPolicies:     true,
				EnforcementMode: enforce,
				MaxSeconds: &EffectiveDurationValue{
					Seconds: 86400,
					Source: PolicySource{
						PolicyName:      "lq-pol",
						TargetKind:      kueuealpha.PolicyTargetKindLocalQueue,
						EnforcementMode: enforce,
					},
				},
			},
		},
	}

	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			got := ResolveEffectivePolicy(tc.hierarchy)
			if diff := cmp.Diff(tc.want, got, cmpopts.IgnoreUnexported(EffectivePolicy{})); diff != "" {
				t.Errorf("ResolveEffectivePolicy() mismatch (-want +got):\n%s", diff)
			}
		})
	}
}

func TestResolveEffectivePolicyImmutability(t *testing.T) {
	def := int32(14400)
	max := int32(172800)
	lqPolicy := &kueuealpha.WalltimePolicy{
		ObjectMeta: metav1.ObjectMeta{Name: "lq-pol"},
		Spec: kueuealpha.WalltimePolicySpec{
			Duration: &kueuealpha.DurationLimits{
				DefaultSeconds: &def,
				MaxSeconds:     &max,
			},
			MaxPerJob: []kueuealpha.ResourceTimeLimit{
				{Name: corev1.ResourceName("nvidia.com/gpu"), LimitSeconds: 1382400},
			},
		},
	}
	conflicts := []PolicyConflict{
		{
			TargetKind:  kueuealpha.PolicyTargetKindClusterQueue,
			TargetName:  "cq-1",
			PolicyNames: []string{"z", "a"},
		},
	}

	eff := ResolveEffectivePolicy(PolicyHierarchy{
		LocalQueue: lqPolicy,
		Conflicts:  conflicts,
	})

	// Mutate all input objects after resolution.
	def = 999
	max = 111
	lqPolicy.Spec.MaxPerJob[0].LimitSeconds = 1
	conflicts[0].PolicyNames[0] = "mutated"

	if eff.DefaultSeconds.Seconds != 14400 {
		t.Errorf("DefaultSeconds mutated to %d; want 14400", eff.DefaultSeconds.Seconds)
	}
	if eff.MaxSeconds.Seconds != 172800 {
		t.Errorf("MaxSeconds mutated to %d; want 172800", eff.MaxSeconds.Seconds)
	}
	lim, ok := eff.MaxPerJobLimit(corev1.ResourceName("nvidia.com/gpu"))
	if !ok || lim.LimitSeconds != 1382400 {
		t.Errorf("MaxPerJobLimit = (%+v, %v); want limitSeconds=1382400", lim, ok)
	}
	if _, ok := eff.MaxPerJobLimit(corev1.ResourceCPU); ok {
		t.Errorf("MaxPerJobLimit(cpu) = true; want false")
	}
	if !eff.HasConflicts() {
		t.Errorf("HasConflicts() = false; want true")
	}
	if diff := cmp.Diff([]string{"a", "z"}, eff.Conflicts[0].PolicyNames); diff != "" {
		t.Errorf("Conflicts[0].PolicyNames mismatch (-want +got):\n%s", diff)
	}
}
