/*
Copyright The Kubernetes Authors.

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
	"strings"
	"testing"
	"time"

	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/utils/ptr"

	kueue "sigs.k8s.io/kueue/apis/kueue/v1beta2"
	controllerconstants "sigs.k8s.io/kueue/pkg/controller/constants"
)

func TestParseWalltimeDuration(t *testing.T) {
	tests := []struct {
		name    string
		raw     string
		want    int32
		wantErr bool
	}{
		{name: "hours", raw: "10h", want: 36000},
		{name: "days", raw: "3d", want: 259200},
		{name: "compound hours and minutes", raw: "1h30m", want: 5400},
		{name: "compound days and hours", raw: "2d12h", want: 216000},
		{name: "seconds", raw: "90s", want: 90},
		{name: "zero rejected", raw: "0h", wantErr: true},
		{name: "negative rejected", raw: "-4h", wantErr: true},
		{name: "empty rejected", raw: "", wantErr: true},
		{name: "missing unit rejected", raw: "120", wantErr: true},
		{name: "unsupported unit rejected", raw: "2w", wantErr: true},
		{name: "int32 overflow rejected", raw: "30000d", wantErr: true},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got, err := ParseWalltimeDuration(tc.raw)
			if tc.wantErr {
				if err == nil {
					t.Fatalf("ParseWalltimeDuration(%q) expected error, got %d", tc.raw, got)
				}
				return
			}
			if err != nil {
				t.Fatalf("ParseWalltimeDuration(%q) unexpected error: %v", tc.raw, err)
			}
			if got != tc.want {
				t.Fatalf("ParseWalltimeDuration(%q) = %d, want %d", tc.raw, got, tc.want)
			}
		})
	}
}

func TestParseObjectWalltimeLabels(t *testing.T) {
	t.Run("dual label conflict rejected", func(t *testing.T) {
		job := &batchv1.Job{
			ObjectMeta: metav1.ObjectMeta{
				Labels: map[string]string{
					controllerconstants.WalltimeLabel:           "12h",
					controllerconstants.MaxExecTimeSecondsLabel: "43200",
				},
			},
		}
		_, _, err := ParseObjectWalltimeLabels(job)
		if err == nil {
			t.Fatal("expected dual-label conflict error, got nil")
		}
	})

	t.Run("human readable walltime parsed", func(t *testing.T) {
		job := &batchv1.Job{
			ObjectMeta: metav1.ObjectMeta{
				Labels: map[string]string{
					controllerconstants.WalltimeLabel: "12h",
				},
			},
		}
		secs, src, err := ParseObjectWalltimeLabels(job)
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if src != controllerconstants.WalltimeLabel || secs == nil || *secs != 43200 {
			t.Fatalf("got (%v, %q), want (43200, %q)", secs, src, controllerconstants.WalltimeLabel)
		}
	})
}

func TestResolveEffectivePolicy_PrecedenceAndOverPartQOS(t *testing.T) {
	cohortPolicy := &kueue.WalltimePolicy{
		ObjectMeta: metav1.ObjectMeta{Name: "root-cohort-policy"},
		Spec: kueue.WalltimePolicySpec{
			EnforcementMode: kueue.EnforcementModeEnforce,
			TargetRef:       &kueue.PolicyTargetReference{Kind: kueue.PolicyTargetKindCohort, Name: "root"},
			Duration: &kueue.DurationLimits{
				Default: &metav1.Duration{Duration: 2 * time.Hour},
				Max:     &metav1.Duration{Duration: 96 * time.Hour},
			},
		},
	}
	cqPolicy := &kueue.WalltimePolicy{
		ObjectMeta: metav1.ObjectMeta{Name: "cq-h100-policy"},
		Spec: kueue.WalltimePolicySpec{
			EnforcementMode: kueue.EnforcementModeEnforce,
			TargetRef:       &kueue.PolicyTargetReference{Kind: kueue.PolicyTargetKindClusterQueue, Name: "h100-training"},
			Duration: &kueue.DurationLimits{
				Default: &metav1.Duration{Duration: 4 * time.Hour},
				Max:     &metav1.Duration{Duration: 48 * time.Hour},
			},
		},
	}
	lqPolicy := &kueue.WalltimePolicy{
		ObjectMeta: metav1.ObjectMeta{Name: "lq-team-a-policy"},
		Spec: kueue.WalltimePolicySpec{
			EnforcementMode: kueue.EnforcementModeEnforce,
			TargetRef: &kueue.PolicyTargetReference{
				Kind:      kueue.PolicyTargetKindLocalQueue,
				Namespace: "team-a",
				Name:      "h100-training",
			},
			Duration: &kueue.DurationLimits{
				Default:         &metav1.Duration{Duration: 6 * time.Hour},
				Max:             &metav1.Duration{Duration: 72 * time.Hour},
				GracePeriod:     &metav1.Duration{Duration: 5 * time.Minute},
				WarningLeadTime: &metav1.Duration{Duration: 30 * time.Minute},
			},
		},
	}
	qosNormal := &kueue.WalltimePolicy{
		ObjectMeta: metav1.ObjectMeta{Name: "qos-standard-policy"},
		Spec: kueue.WalltimePolicySpec{
			EnforcementMode: kueue.EnforcementModeEnforce,
			TargetRef:       &kueue.PolicyTargetReference{Kind: kueue.PolicyTargetKindWorkloadPriorityClass, Name: "standard"},
			Duration: &kueue.DurationLimits{
				Max: &metav1.Duration{Duration: 72 * time.Hour},
			},
		},
	}
	qosOverPart := &kueue.WalltimePolicy{
		ObjectMeta: metav1.ObjectMeta{Name: "qos-high-policy"},
		Spec: kueue.WalltimePolicySpec{
			EnforcementMode: kueue.EnforcementModeEnforce,
			TargetRef:       &kueue.PolicyTargetReference{Kind: kueue.PolicyTargetKindWorkloadPriorityClass, Name: "high"},
			Duration: &kueue.DurationLimits{
				Max:                  &metav1.Duration{Duration: 72 * time.Hour},
				OverridePartitionMax: true,
			},
		},
	}

	policies := []*kueue.WalltimePolicy{cohortPolicy, cqPolicy, lqPolicy, qosNormal, qosOverPart}

	baseHierarchy := TargetHierarchy{
		LocalQueue:   &TargetObject{Kind: kueue.PolicyTargetKindLocalQueue, Namespace: "team-a", Name: "h100-training"},
		ClusterQueue: &TargetObject{Kind: kueue.PolicyTargetKindClusterQueue, Name: "h100-training"},
		Cohorts:      []TargetObject{{Kind: kueue.PolicyTargetKindCohort, Name: "root"}},
	}

	t.Run("standard QoS uses min across tiers (ClusterQueue 48h wins)", func(t *testing.T) {
		h := baseHierarchy
		h.WorkloadPriorityClass = &TargetObject{Kind: kueue.PolicyTargetKindWorkloadPriorityClass, Name: "standard"}
		eff := ResolveEffectivePolicy(policies, h)

		if eff.Default == nil || eff.Default.Duration != 6*time.Hour {
			t.Fatalf("Default = %v, want 6h (LocalQueue most specific)", eff.Default)
		}
		if eff.Max == nil || eff.Max.Duration != 48*time.Hour || eff.Max.Source.PolicyName != "cq-h100-policy" {
			t.Fatalf("Max = %v, want 48h from cq-h100-policy", eff.Max)
		}
		if eff.WarningLeadTime == nil || eff.WarningLeadTime.Duration != 30*time.Minute {
			t.Fatalf("WarningLeadTime = %v, want 30m", eff.WarningLeadTime)
		}
	})

	t.Run("OverPartQOS excludes ClusterQueue max so 72h applies", func(t *testing.T) {
		h := baseHierarchy
		h.WorkloadPriorityClass = &TargetObject{Kind: kueue.PolicyTargetKindWorkloadPriorityClass, Name: "high"}
		eff := ResolveEffectivePolicy(policies, h)

		if eff.Max == nil || eff.Max.Duration != 72*time.Hour {
			t.Fatalf("Max = %v, want 72h with overridePartitionMax=true", eff.Max)
		}
	})
}

func TestValidateStaticLimits_AuditVsEnforce_Conflict_MaxPerJob(t *testing.T) {
	multiPodSet := []kueue.PodSet{
		{
			Name:  "leader",
			Count: 1,
			Template: corev1.PodTemplateSpec{
				Spec: corev1.PodSpec{
					TerminationGracePeriodSeconds: ptr.To[int64](300),
					Containers: []corev1.Container{{
						Name: "leader",
						Resources: corev1.ResourceRequirements{
							Requests: corev1.ResourceList{
								"nvidia.com/gpu": resource.MustParse("2"),
							},
						},
					}},
				},
			},
		},
		{
			Name:  "workers",
			Count: 3,
			Template: corev1.PodTemplateSpec{
				Spec: corev1.PodSpec{
					TerminationGracePeriodSeconds: ptr.To[int64](600),
					Containers: []corev1.Container{{
						Name: "worker",
						Resources: corev1.ResourceRequirements{
							Requests: corev1.ResourceList{
								"nvidia.com/gpu": resource.MustParse("2"),
							},
						},
					}},
				},
			},
		},
	}
	// Total GPUs = 1*2 + 3*2 = 8 GPUs.

	t.Run("Enforce rejects MaxPerJob and GracePeriod violations", func(t *testing.T) {
		policy := &kueue.WalltimePolicy{
			ObjectMeta: metav1.ObjectMeta{Name: "lq-enforce"},
			Spec: kueue.WalltimePolicySpec{
				EnforcementMode: kueue.EnforcementModeEnforce,
				TargetSelector: &kueue.PolicyTargetSelector{
					Kind:        kueue.PolicyTargetKindLocalQueue,
					MatchLabels: map[string]string{"tier": "standard"},
				},
				Duration: &kueue.DurationLimits{
					Default:     &metav1.Duration{Duration: 4 * time.Hour},
					Max:         &metav1.Duration{Duration: 72 * time.Hour},
					GracePeriod: &metav1.Duration{Duration: 5 * time.Minute}, // 300s; workers have 600s
				},
				MaxPerJob: map[corev1.ResourceName]metav1.Duration{
					"nvidia.com/gpu": {Duration: 384 * time.Hour},
				},
			},
		}
		h := TargetHierarchy{
			LocalQueue: &TargetObject{
				Kind:      kueue.PolicyTargetKindLocalQueue,
				Namespace: "team-a",
				Name:      "lq-1",
				Labels:    map[string]string{"tier": "standard"},
			},
		}
		eff := ResolveEffectivePolicy([]*kueue.WalltimePolicy{policy}, h)
		// 8 GPUs * 60h = 480 GPU-hours > 384 GPU-hours
		req := int32(60 * 3600)
		res := ValidateStaticLimits(eff, &req, multiPodSet, nil)
		if len(res.Errors) != 2 {
			t.Fatalf("expected 2 errors (gracePeriod + maxPerJob), got %d: %v", len(res.Errors), res.Errors)
		}
	})

	t.Run("Audit never rejects and emits [Audit] warnings", func(t *testing.T) {
		policy := &kueue.WalltimePolicy{
			ObjectMeta: metav1.ObjectMeta{Name: "lq-audit"},
			Spec: kueue.WalltimePolicySpec{
				EnforcementMode: kueue.EnforcementModeAudit,
				TargetRef: &kueue.PolicyTargetReference{
					Kind:      kueue.PolicyTargetKindLocalQueue,
					Namespace: "team-a",
					Name:      "lq-1",
				},
				Duration: &kueue.DurationLimits{
					Default: &metav1.Duration{Duration: 4 * time.Hour},
					Max:     &metav1.Duration{Duration: 24 * time.Hour},
				},
				MaxPerJob: map[corev1.ResourceName]metav1.Duration{
					"nvidia.com/gpu": {Duration: 100 * time.Hour},
				},
			},
		}
		h := TargetHierarchy{
			LocalQueue: &TargetObject{Kind: kueue.PolicyTargetKindLocalQueue, Namespace: "team-a", Name: "lq-1"},
		}
		eff := ResolveEffectivePolicy([]*kueue.WalltimePolicy{policy}, h)
		if eff.Default != nil {
			t.Fatalf("Audit policy must never set Enforce Default, got %v", eff.Default)
		}
		req := int32(48 * 3600)
		res := ValidateStaticLimits(eff, &req, multiPodSet, nil)
		if len(res.Errors) != 0 {
			t.Fatalf("Audit policy must never return errors, got: %v", res.Errors)
		}
		if len(res.Warnings) != 2 {
			t.Fatalf("expected 2 [Audit] warnings (max + maxPerJob), got %d: %v", len(res.Warnings), res.Warnings)
		}
		for _, w := range res.Warnings {
			if !strings.HasPrefix(w, "[Audit]") {
				t.Fatalf("expected [Audit] prefix in warning %q", w)
			}
		}
	})

	t.Run("Overlapping policies trigger PolicyConflict fail-closed", func(t *testing.T) {
		p1 := &kueue.WalltimePolicy{
			ObjectMeta: metav1.ObjectMeta{Name: "p1"},
			Spec: kueue.WalltimePolicySpec{
				TargetRef: &kueue.PolicyTargetReference{Kind: kueue.PolicyTargetKindLocalQueue, Namespace: "team-a", Name: "lq-1"},
			},
		}
		p2 := &kueue.WalltimePolicy{
			ObjectMeta: metav1.ObjectMeta{Name: "p2"},
			Spec: kueue.WalltimePolicySpec{
				TargetSelector: &kueue.PolicyTargetSelector{Kind: kueue.PolicyTargetKindLocalQueue, MatchLabels: map[string]string{"tier": "standard"}},
			},
		}
		h := TargetHierarchy{
			LocalQueue: &TargetObject{
				Kind:      kueue.PolicyTargetKindLocalQueue,
				Namespace: "team-a",
				Name:      "lq-1",
				Labels:    map[string]string{"tier": "standard"},
			},
		}
		eff := ResolveEffectivePolicy([]*kueue.WalltimePolicy{p1, p2}, h)
		res := ValidateStaticLimits(eff, nil, nil, nil)
		if len(res.Errors) != 1 || !strings.Contains(res.Errors[0].Detail, "conflicting WalltimePolicies") {
			t.Fatalf("expected PolicyConflict error, got %v", res.Errors)
		}
	})
}

func TestEvaluateInFlightLimits_AndBurnDown(t *testing.T) {
	now := time.Date(2026, 12, 22, 12, 0, 0, 0, time.UTC)

	makeWorkload := func(name string, gpus string, maxExecSecs int32, pastSecs int32, admittedAgo time.Duration) *kueue.Workload {
		wl := &kueue.Workload{
			ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: "team-a"},
			Spec: kueue.WorkloadSpec{
				QueueName:                   "h100-training",
				MaximumExecutionTimeSeconds: ptr.To(maxExecSecs),
				PodSets: []kueue.PodSet{{
					Name:  "main",
					Count: 1,
					Template: corev1.PodTemplateSpec{
						Spec: corev1.PodSpec{
							Containers: []corev1.Container{{
								Name: "trainer",
								Resources: corev1.ResourceRequirements{
									Requests: corev1.ResourceList{
										"nvidia.com/gpu": resource.MustParse(gpus),
									},
								},
							}},
						},
					},
				}},
			},
		}
		if pastSecs > 0 {
			wl.Status.AccumulatedPastExecutionTimeSeconds = ptr.To(pastSecs)
		}
		if admittedAgo >= 0 {
			wl.Status.Conditions = []metav1.Condition{{
				Type:               kueue.WorkloadAdmitted,
				Status:             metav1.ConditionTrue,
				LastTransitionTime: metav1.NewTime(now.Add(-admittedAgo)),
			}}
		}
		return wl
	}

	// Admitted workload 1: 8 GPUs, 24h max, 4h accumulated past execution, admitted 2h ago => 18h remaining => 144 GPU-hours committed.
	admitted1 := makeWorkload("wl-1", "8", 24*3600, 4*3600, 2*time.Hour)

	// Verify static ComputeExpiresAt accounts for AccumulatedPastExecutionTimeSeconds:
	// admitted at 10:00, remaining budget at admission = 24h - 4h = 20h => expiresAt = 06:00 next day.
	expiresAt := ComputeExpiresAt(admitted1)
	wantExpiry := now.Add(-2 * time.Hour).Add(20 * time.Hour)
	if expiresAt == nil || !expiresAt.Time.Equal(wantExpiry) {
		t.Fatalf("ComputeExpiresAt = %v, want %v", expiresAt, wantExpiry)
	}

	// Candidate: 8 GPUs, 12h max => 96 GPU-hours.
	// Total projected = 144 + 96 = 240 GPU-hours.
	candidate := makeWorkload("wl-candidate", "8", 12*3600, 0, -1)

	scope := ScopedInFlightLimit{
		ScopeKind:      kueue.PolicyTargetKindLocalQueue,
		ScopeNamespace: "team-a",
		ScopeName:      "h100-training",
		PolicyName:     "team-a-policy",
		Mode:           kueue.EnforcementModeEnforce,
		Limits: map[corev1.ResourceName]time.Duration{
			"nvidia.com/gpu": 200 * time.Hour,
		},
	}

	hierarchyOf := func(wl *kueue.Workload) TargetHierarchy {
		return TargetHierarchy{
			LocalQueue: &TargetObject{
				Kind:      kueue.PolicyTargetKindLocalQueue,
				Namespace: wl.Namespace,
				Name:      string(wl.Spec.QueueName),
			},
		}
	}

	// 240h > 200h => blocked with 40 GPU-hours overage; burn rate is 8 GPUs/s => clears in 5h!
	res := EvaluateInFlightLimits(now, candidate, []ScopedInFlightLimit{scope}, []*kueue.Workload{admitted1}, hierarchyOf)
	if res.Allowed {
		t.Fatal("expected candidate to be blocked by inFlightLimit, but was allowed")
	}
	if res.EarliestClearAfter != 5*time.Hour {
		t.Fatalf("EarliestClearAfter = %v, want 5h", res.EarliestClearAfter)
	}

	// Fast-forward 5 hours: admitted1 now has 13h remaining => 8 * 13 = 104 GPU-hours.
	// Projected = 104 + 96 = 200 GPU-hours <= 200h => allowed!
	laterRes := EvaluateInFlightLimits(now.Add(5*time.Hour), candidate, []ScopedInFlightLimit{scope}, []*kueue.Workload{admitted1}, hierarchyOf)
	if !laterRes.Allowed {
		t.Fatalf("expected candidate to be admitted after burn-down, got blocked: %s", laterRes.Message)
	}

	// Audit mode never blocks even when over limit.
	auditScope := scope
	auditScope.Mode = kueue.EnforcementModeAudit
	auditRes := EvaluateInFlightLimits(now, candidate, []ScopedInFlightLimit{auditScope}, []*kueue.Workload{admitted1}, hierarchyOf)
	if !auditRes.Allowed {
		t.Fatalf("Audit inFlightLimit must never block admission, got: %s", auditRes.Message)
	}
}
