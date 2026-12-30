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
	"errors"
	"sync"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	kueuealpha "sigs.k8s.io/kueue/apis/kueue/v1alpha1"
	kueuebeta "sigs.k8s.io/kueue/apis/kueue/v1beta1"
	utilwalltime "sigs.k8s.io/kueue/pkg/util/walltime"
)

func newTestScheme(t *testing.T) *runtime.Scheme {
	t.Helper()
	scheme := runtime.NewScheme()
	if err := kueuealpha.AddToScheme(scheme); err != nil {
		t.Fatalf("AddToScheme(v1alpha1): %v", err)
	}
	if err := kueuebeta.AddToScheme(scheme); err != nil {
		t.Fatalf("AddToScheme(v1beta1): %v", err)
	}
	return scheme
}

func newFakeResolver(t *testing.T, objs ...client.Object) *Resolver {
	t.Helper()
	cl := fake.NewClientBuilder().WithScheme(newTestScheme(t)).WithObjects(objs...).Build()
	return NewResolver(cl)
}

func TestResolverFullHierarchyWalkAndOverPartQOS(t *testing.T) {
	overrideAllow := kueuealpha.PartitionMaxOverrideAllow
	gpuRes := corev1.ResourceName("nvidia.com/gpu")

	objs := []client.Object{
		&kueuealpha.Cohort{
			ObjectMeta: metav1.ObjectMeta{Name: "root-cohort", Labels: map[string]string{"level": "root"}},
		},
		&kueuealpha.Cohort{
			ObjectMeta: metav1.ObjectMeta{Name: "child-cohort", Labels: map[string]string{"level": "child"}},
			Spec:       kueuealpha.CohortSpec{Parent: "root-cohort"},
		},
		&kueuebeta.ClusterQueue{
			ObjectMeta: metav1.ObjectMeta{Name: "h100-cq", Labels: map[string]string{"gpu": "h100"}},
			Spec:       kueuebeta.ClusterQueueSpec{Cohort: "child-cohort"},
		},
		&kueuebeta.LocalQueue{
			ObjectMeta: metav1.ObjectMeta{Name: "h100-training", Namespace: "team-ml", Labels: map[string]string{"tier": "standard"}},
			Spec:       kueuebeta.LocalQueueSpec{ClusterQueue: "h100-cq"},
		},
		&kueuebeta.WorkloadPriorityClass{
			ObjectMeta: metav1.ObjectMeta{Name: "qos-high", Labels: map[string]string{"qos": "high"}},
			Value:      1000,
		},
		&kueuealpha.WalltimePolicy{
			ObjectMeta: metav1.ObjectMeta{Name: "root-cohort-policy"},
			Spec: kueuealpha.WalltimePolicySpec{
				TargetRef: &kueuealpha.PolicyTargetReference{
					Kind: kueuealpha.PolicyTargetKindCohort,
					Name: "root-cohort",
				},
				Duration: &kueuealpha.DurationLimits{
					DefaultSeconds:         ptr.To[int32](3600),
					MaxSeconds:             ptr.To[int32](345600), // 96h
					WarningLeadTimeSeconds: ptr.To[int32](3600),
				},
			},
		},
		&kueuealpha.WalltimePolicy{
			ObjectMeta: metav1.ObjectMeta{Name: "child-cohort-policy"},
			Spec: kueuealpha.WalltimePolicySpec{
				TargetSelector: &kueuealpha.PolicyTargetSelector{
					Kind:          kueuealpha.PolicyTargetKindCohort,
					LabelSelector: metav1.LabelSelector{MatchLabels: map[string]string{"level": "child"}},
				},
				Duration: &kueuealpha.DurationLimits{
					DefaultSeconds:         ptr.To[int32](7200),
					MaxSeconds:             ptr.To[int32](259200), // 72h
					WarningLeadTimeSeconds: ptr.To[int32](2400),
				},
			},
		},
		&kueuealpha.WalltimePolicy{
			ObjectMeta: metav1.ObjectMeta{Name: "cq-h100-policy"},
			Spec: kueuealpha.WalltimePolicySpec{
				TargetRef: &kueuealpha.PolicyTargetReference{
					Kind: kueuealpha.PolicyTargetKindClusterQueue,
					Name: "h100-cq",
				},
				Duration: &kueuealpha.DurationLimits{
					DefaultSeconds:         ptr.To[int32](10800),
					MaxSeconds:             ptr.To[int32](86400), // 24h (partition ceiling)
					GracePeriodSeconds:     ptr.To[int32](300),
					WarningLeadTimeSeconds: ptr.To[int32](1800),
				},
			},
		},
		&kueuealpha.WalltimePolicy{
			ObjectMeta: metav1.ObjectMeta{Name: "lq-standard-policy"},
			Spec: kueuealpha.WalltimePolicySpec{
				TargetSelector: &kueuealpha.PolicyTargetSelector{
					Kind:          kueuealpha.PolicyTargetKindLocalQueue,
					LabelSelector: metav1.LabelSelector{MatchLabels: map[string]string{"tier": "standard"}},
				},
				Duration: &kueuealpha.DurationLimits{
					DefaultSeconds:         ptr.To[int32](14400),  // 4h
					MaxSeconds:             ptr.To[int32](172800), // 48h
					WarningLeadTimeSeconds: ptr.To[int32](1200),   // 20m
				},
				MaxPerJob: []kueuealpha.ResourceTimeLimit{
					{Name: gpuRes, LimitSeconds: 1382400}, // 384 GPU-hours
				},
			},
		},
		&kueuealpha.WalltimePolicy{
			ObjectMeta: metav1.ObjectMeta{Name: "qos-high-policy"},
			Spec: kueuealpha.WalltimePolicySpec{
				TargetRef: &kueuealpha.PolicyTargetReference{
					Kind: kueuealpha.PolicyTargetKindWorkloadPriorityClass,
					Name: "qos-high",
				},
				Duration: &kueuealpha.DurationLimits{
					MaxSeconds:             ptr.To[int32](259200), // 72h
					OverridePartitionMax:   &overrideAllow,
					WarningLeadTimeSeconds: ptr.To[int32](600), // 10m
				},
			},
		},
	}

	resolver := newFakeResolver(t, objs...)
	ctx := context.Background()

	t.Run("without QoS: ClusterQueue 24h max applies and LQ 4h default is injected", func(t *testing.T) {
		res, err := resolver.Evaluate(ctx, utilwalltime.WorkloadInput{
			Namespace: "team-ml",
			QueueName: "h100-training",
		})
		if err != nil {
			t.Fatalf("Evaluate() error: %v", err)
		}
		if res.HasViolations() {
			t.Fatalf("unexpected violations: %+v", res.Violations)
		}
		if res.DefaultedWalltimeSeconds == nil || *res.DefaultedWalltimeSeconds != 14400 {
			t.Errorf("DefaultedWalltimeSeconds = %v; want 14400", res.DefaultedWalltimeSeconds)
		}
		if res.DecisionOutcome != utilwalltime.DecisionOutcomeDefaulted {
			t.Errorf("DecisionOutcome = %q; want %q", res.DecisionOutcome, utilwalltime.DecisionOutcomeDefaulted)
		}

		// 36h exceeds ClusterQueue 24h max without QoS override.
		res36h, err := resolver.Evaluate(ctx, utilwalltime.WorkloadInput{
			Namespace:                "team-ml",
			QueueName:                "h100-training",
			RequestedWalltimeSeconds: ptr.To[int32](129600), // 36h
		})
		if err != nil {
			t.Fatalf("Evaluate(36h) error: %v", err)
		}
		if !res36h.HasViolations() || res36h.Violations[0].PolicyName != "cq-h100-policy" {
			t.Errorf("Evaluate(36h) violations = %+v; want denial from cq-h100-policy", res36h.Violations)
		}

		lead, err := resolver.ResolveWarningLeadTime(ctx, "team-ml", "h100-training", "")
		if err != nil {
			t.Fatalf("ResolveWarningLeadTime() error: %v", err)
		}
		if lead != 1200*time.Second {
			t.Errorf("ResolveWarningLeadTime() = %v; want 20m", lead)
		}
	})

	t.Run("with QoS OverPartQOS: 36h passes CQ 24h cap, 49h blocked by LQ 48h cap, 8 GPUs*49h also hits maxPerJob", func(t *testing.T) {
		res36h, err := resolver.Evaluate(ctx, utilwalltime.WorkloadInput{
			Namespace:                  "team-ml",
			QueueName:                  "h100-training",
			PriorityClassName:          "qos-high",
			RequestedWalltimeSeconds:   ptr.To[int32](129600), // 36h
			MaxTerminationGraceSeconds: ptr.To[int64](300),
			TotalResources: corev1.ResourceList{
				gpuRes: resource.MustParse("8"), // 288 GPU-h <= 384 GPU-h
			},
		})
		if err != nil {
			t.Fatalf("Evaluate(36h, qos-high) error: %v", err)
		}
		if res36h.HasViolations() {
			t.Fatalf("Evaluate(36h, qos-high) unexpected violations: %+v", res36h.Violations)
		}
		if res36h.DecisionOutcome != utilwalltime.DecisionOutcomeAllow {
			t.Errorf("DecisionOutcome = %q; want %q", res36h.DecisionOutcome, utilwalltime.DecisionOutcomeAllow)
		}

		// 49h exceeds LocalQueue 48h cap even with OverPartQOS.
		res49h, err := resolver.Evaluate(ctx, utilwalltime.WorkloadInput{
			Namespace:                "team-ml",
			QueueName:                "h100-training",
			PriorityClassName:        "qos-high",
			RequestedWalltimeSeconds: ptr.To[int32](176400), // 49h
			TotalResources: corev1.ResourceList{
				gpuRes: resource.MustParse("8"), // 392 GPU-h > 384 GPU-h
			},
		})
		if err != nil {
			t.Fatalf("Evaluate(49h, qos-high) error: %v", err)
		}
		if len(res49h.Violations) != 2 {
			t.Fatalf("len(Violations) = %d (%+v); want 2 (MaxWall + MaxTRESMinsPerJob)", len(res49h.Violations), res49h.Violations)
		}

		// QoS warningLeadTime (600s) overrides LocalQueue (1200s).
		lead, err := resolver.ResolveWarningLeadTime(ctx, "team-ml", "h100-training", "qos-high")
		if err != nil {
			t.Fatalf("ResolveWarningLeadTime(qos-high) error: %v", err)
		}
		if lead != 600*time.Second {
			t.Errorf("ResolveWarningLeadTime(qos-high) = %v; want 10m", lead)
		}
	})
}

func TestResolverCohortCycleProtectionAndImplicitCohort(t *testing.T) {
	t.Run("cyclic Cohort parent chain terminates cleanly", func(t *testing.T) {
		resolver := newFakeResolver(t,
			&kueuealpha.Cohort{
				ObjectMeta: metav1.ObjectMeta{Name: "cohort-a"},
				Spec:       kueuealpha.CohortSpec{Parent: "cohort-b"},
			},
			&kueuealpha.Cohort{
				ObjectMeta: metav1.ObjectMeta{Name: "cohort-b"},
				Spec:       kueuealpha.CohortSpec{Parent: "cohort-a"},
			},
			&kueuebeta.ClusterQueue{
				ObjectMeta: metav1.ObjectMeta{Name: "cq-1"},
				Spec:       kueuebeta.ClusterQueueSpec{Cohort: "cohort-a"},
			},
			&kueuebeta.LocalQueue{
				ObjectMeta: metav1.ObjectMeta{Name: "lq-1", Namespace: "ns-1"},
				Spec:       kueuebeta.LocalQueueSpec{ClusterQueue: "cq-1"},
			},
			&kueuealpha.WalltimePolicy{
				ObjectMeta: metav1.ObjectMeta{Name: "cohort-b-policy"},
				Spec: kueuealpha.WalltimePolicySpec{
					TargetRef: &kueuealpha.PolicyTargetReference{
						Kind: kueuealpha.PolicyTargetKindCohort,
						Name: "cohort-b",
					},
					Duration: &kueuealpha.DurationLimits{MaxSeconds: ptr.To[int32](3600)},
				},
			},
		)

		res, err := resolver.Evaluate(context.Background(), utilwalltime.WorkloadInput{
			Namespace:                "ns-1",
			QueueName:                "lq-1",
			RequestedWalltimeSeconds: ptr.To[int32](7200),
		})
		if err != nil {
			t.Fatalf("Evaluate() error: %v", err)
		}
		if !res.HasViolations() || res.Violations[0].PolicyName != "cohort-b-policy" {
			t.Errorf("Violations = %+v; want denial from cohort-b-policy", res.Violations)
		}
	})

	t.Run("implicit Cohort without CRD object still matches targetRef policy", func(t *testing.T) {
		resolver := newFakeResolver(t,
			&kueuebeta.ClusterQueue{
				ObjectMeta: metav1.ObjectMeta{Name: "cq-1"},
				Spec:       kueuebeta.ClusterQueueSpec{Cohort: "implicit-cohort"},
			},
			&kueuebeta.LocalQueue{
				ObjectMeta: metav1.ObjectMeta{Name: "lq-1", Namespace: "ns-1"},
				Spec:       kueuebeta.LocalQueueSpec{ClusterQueue: "cq-1"},
			},
			&kueuealpha.WalltimePolicy{
				ObjectMeta: metav1.ObjectMeta{Name: "implicit-cohort-policy"},
				Spec: kueuealpha.WalltimePolicySpec{
					TargetRef: &kueuealpha.PolicyTargetReference{
						Kind: kueuealpha.PolicyTargetKindCohort,
						Name: "implicit-cohort",
					},
					Duration: &kueuealpha.DurationLimits{
						DefaultSeconds:         ptr.To[int32](1800),
						WarningLeadTimeSeconds: ptr.To[int32](300),
					},
				},
			},
		)

		res, err := resolver.Evaluate(context.Background(), utilwalltime.WorkloadInput{
			Namespace: "ns-1",
			QueueName: "lq-1",
		})
		if err != nil {
			t.Fatalf("Evaluate() error: %v", err)
		}
		if res.DefaultedWalltimeSeconds == nil || *res.DefaultedWalltimeSeconds != 1800 {
			t.Errorf("DefaultedWalltimeSeconds = %v; want 1800", res.DefaultedWalltimeSeconds)
		}

		lead, err := resolver.ResolveWarningLeadTime(context.Background(), "ns-1", "lq-1", "")
		if err != nil {
			t.Fatalf("ResolveWarningLeadTime() error: %v", err)
		}
		if lead != 300*time.Second {
			t.Errorf("ResolveWarningLeadTime() = %v; want 5m", lead)
		}
	})
}

func TestResolverPolicyConflictDetectionAcrossAllTiers(t *testing.T) {
	baseObjs := func() []client.Object {
		return []client.Object{
			&kueuealpha.Cohort{
				ObjectMeta: metav1.ObjectMeta{Name: "shared-cohort", Labels: map[string]string{"org": "ai"}},
			},
			&kueuebeta.ClusterQueue{
				ObjectMeta: metav1.ObjectMeta{Name: "gpu-cq", Labels: map[string]string{"tier": "gpu"}},
				Spec:       kueuebeta.ClusterQueueSpec{Cohort: "shared-cohort"},
			},
			&kueuebeta.LocalQueue{
				ObjectMeta: metav1.ObjectMeta{Name: "team-q", Namespace: "team-a", Labels: map[string]string{"env": "prod"}},
				Spec:       kueuebeta.LocalQueueSpec{ClusterQueue: "gpu-cq"},
			},
			&kueuebeta.WorkloadPriorityClass{
				ObjectMeta: metav1.ObjectMeta{Name: "qos-gold", Labels: map[string]string{"qos": "gold"}},
			},
		}
	}

	tests := map[string][]client.Object{
		"Cohort conflict (targetRef + targetSelector)": {
			&kueuealpha.WalltimePolicy{
				ObjectMeta: metav1.ObjectMeta{Name: "cohort-ref"},
				Spec: kueuealpha.WalltimePolicySpec{
					TargetRef: &kueuealpha.PolicyTargetReference{Kind: kueuealpha.PolicyTargetKindCohort, Name: "shared-cohort"},
				},
			},
			&kueuealpha.WalltimePolicy{
				ObjectMeta: metav1.ObjectMeta{Name: "cohort-sel"},
				Spec: kueuealpha.WalltimePolicySpec{
					TargetSelector: &kueuealpha.PolicyTargetSelector{
						Kind:          kueuealpha.PolicyTargetKindCohort,
						LabelSelector: metav1.LabelSelector{MatchLabels: map[string]string{"org": "ai"}},
					},
				},
			},
		},
		"ClusterQueue conflict (two targetRefs)": {
			&kueuealpha.WalltimePolicy{
				ObjectMeta: metav1.ObjectMeta{Name: "cq-p1"},
				Spec: kueuealpha.WalltimePolicySpec{
					TargetRef: &kueuealpha.PolicyTargetReference{Kind: kueuealpha.PolicyTargetKindClusterQueue, Name: "gpu-cq"},
				},
			},
			&kueuealpha.WalltimePolicy{
				ObjectMeta: metav1.ObjectMeta{Name: "cq-p2"},
				Spec: kueuealpha.WalltimePolicySpec{
					TargetRef: &kueuealpha.PolicyTargetReference{Kind: kueuealpha.PolicyTargetKindClusterQueue, Name: "gpu-cq"},
				},
			},
		},
		"LocalQueue conflict (overlapping targetSelectors)": {
			&kueuealpha.WalltimePolicy{
				ObjectMeta: metav1.ObjectMeta{Name: "lq-p1"},
				Spec: kueuealpha.WalltimePolicySpec{
					TargetSelector: &kueuealpha.PolicyTargetSelector{
						Kind:          kueuealpha.PolicyTargetKindLocalQueue,
						LabelSelector: metav1.LabelSelector{MatchLabels: map[string]string{"env": "prod"}},
					},
				},
			},
			&kueuealpha.WalltimePolicy{
				ObjectMeta: metav1.ObjectMeta{Name: "lq-p2"},
				Spec: kueuealpha.WalltimePolicySpec{
					TargetRef: &kueuealpha.PolicyTargetReference{
						Kind:      kueuealpha.PolicyTargetKindLocalQueue,
						Namespace: ptr.To("team-a"),
						Name:      "team-q",
					},
				},
			},
		},
		"WorkloadPriorityClass conflict": {
			&kueuealpha.WalltimePolicy{
				ObjectMeta: metav1.ObjectMeta{Name: "wpc-p1"},
				Spec: kueuealpha.WalltimePolicySpec{
					TargetRef: &kueuealpha.PolicyTargetReference{Kind: kueuealpha.PolicyTargetKindWorkloadPriorityClass, Name: "qos-gold"},
				},
			},
			&kueuealpha.WalltimePolicy{
				ObjectMeta: metav1.ObjectMeta{Name: "wpc-p2"},
				Spec: kueuealpha.WalltimePolicySpec{
					TargetSelector: &kueuealpha.PolicyTargetSelector{
						Kind:          kueuealpha.PolicyTargetKindWorkloadPriorityClass,
						LabelSelector: metav1.LabelSelector{MatchLabels: map[string]string{"qos": "gold"}},
					},
				},
			},
		},
	}

	for name, conflictPolicies := range tests {
		t.Run(name, func(t *testing.T) {
			objs := append(baseObjs(), conflictPolicies...)
			resolver := newFakeResolver(t, objs...)

			res, err := resolver.Evaluate(context.Background(), utilwalltime.WorkloadInput{
				Namespace:         "team-a",
				QueueName:         "team-q",
				PriorityClassName: "qos-gold",
			})
			if err != nil {
				t.Fatalf("Evaluate() unexpected error: %v", err)
			}
			if !res.HasViolations() || res.DecisionOutcome != utilwalltime.DecisionOutcomeDeny {
				t.Fatalf("Evaluate() = %+v; want fail-closed denial", res)
			}
			if res.Violations[0].Reason != ReasonPolicyConflict {
				t.Errorf("Violations[0].Reason = %q; want %q", res.Violations[0].Reason, ReasonPolicyConflict)
			}

			_, err = resolver.ResolveWarningLeadTime(context.Background(), "team-a", "team-q", "qos-gold")
			if !errors.Is(err, ErrPolicyConflict) {
				t.Errorf("ResolveWarningLeadTime() err = %v; want ErrPolicyConflict", err)
			}
		})
	}
}

type failingReader struct {
	client.Reader
	listErr error
	getErr  error
}

func (f failingReader) List(ctx context.Context, list client.ObjectList, opts ...client.ListOption) error {
	if f.listErr != nil {
		return f.listErr
	}
	return f.Reader.List(ctx, list, opts...)
}

func (f failingReader) Get(ctx context.Context, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
	if f.getErr != nil {
		return f.getErr
	}
	return f.Reader.Get(ctx, key, obj, opts...)
}

func TestResolverEdgeAndErrorPaths(t *testing.T) {
	t.Run("nil reader returns error", func(t *testing.T) {
		r := NewResolver(nil)
		if _, err := r.Evaluate(context.Background(), utilwalltime.WorkloadInput{}); err == nil {
			t.Errorf("Evaluate() with nil reader = nil error; want error")
		}
		if _, err := r.ResolveWarningLeadTime(context.Background(), "ns", "q", ""); err == nil {
			t.Errorf("ResolveWarningLeadTime() with nil reader = nil error; want error")
		}
	})

	t.Run("cancelled context returns context error", func(t *testing.T) {
		r := newFakeResolver(t)
		ctx, cancel := context.WithCancel(context.Background())
		cancel()
		_, err := r.Evaluate(ctx, utilwalltime.WorkloadInput{Namespace: "ns", QueueName: "q"})
		if !errors.Is(err, context.Canceled) {
			t.Errorf("Evaluate(cancelled) err = %v; want context.Canceled", err)
		}
	})

	t.Run("reader List error propagates fail-closed", func(t *testing.T) {
		boom := errors.New("cache unavailable")
		r := NewResolver(failingReader{listErr: boom})
		_, err := r.Evaluate(context.Background(), utilwalltime.WorkloadInput{Namespace: "ns", QueueName: "q"})
		if !errors.Is(err, boom) {
			t.Errorf("Evaluate() err = %v; want wrapped %v", err, boom)
		}
	})

	t.Run("reader Get error propagates fail-closed", func(t *testing.T) {
		boom := errors.New("get failed")
		cl := fake.NewClientBuilder().WithScheme(newTestScheme(t)).WithObjects(
			&kueuealpha.WalltimePolicy{
				ObjectMeta: metav1.ObjectMeta{Name: "p1"},
				Spec: kueuealpha.WalltimePolicySpec{
					TargetRef: &kueuealpha.PolicyTargetReference{
						Kind: kueuealpha.PolicyTargetKindClusterQueue,
						Name: "cq-1",
					},
				},
			},
		).Build()
		r := NewResolver(failingReader{Reader: cl, getErr: boom})
		_, err := r.Evaluate(context.Background(), utilwalltime.WorkloadInput{Namespace: "ns", QueueName: "q"})
		if !errors.Is(err, boom) {
			t.Errorf("Evaluate() err = %v; want wrapped %v", err, boom)
		}
	})

	t.Run("zero policies fast path allows workload and returns zero warning lead time", func(t *testing.T) {
		r := newFakeResolver(t)
		req := int32(3600)
		res, err := r.Evaluate(context.Background(), utilwalltime.WorkloadInput{
			Namespace:                "ns",
			QueueName:                "missing-lq",
			RequestedWalltimeSeconds: &req,
		})
		if err != nil {
			t.Fatalf("Evaluate() error: %v", err)
		}
		if res.HasViolations() || res.DecisionOutcome != utilwalltime.DecisionOutcomeAllow {
			t.Errorf("Evaluate() = %+v; want allow with no violations", res)
		}
		if res.EffectiveWalltimeSeconds == nil || *res.EffectiveWalltimeSeconds != 3600 || res.EffectiveWalltimeSeconds == &req {
			t.Errorf("EffectiveWalltimeSeconds must be independent copy of 3600")
		}
		lead, err := r.ResolveWarningLeadTime(context.Background(), "ns", "missing-lq", "")
		if err != nil || lead != 0 {
			t.Errorf("ResolveWarningLeadTime() = (%v, %v); want (0, nil)", lead, err)
		}
	})

	t.Run("missing LocalQueue gracefully falls back to WorkloadPriorityClass", func(t *testing.T) {
		r := newFakeResolver(t,
			&kueuebeta.WorkloadPriorityClass{ObjectMeta: metav1.ObjectMeta{Name: "qos-only"}},
			&kueuealpha.WalltimePolicy{
				ObjectMeta: metav1.ObjectMeta{Name: "qos-policy"},
				Spec: kueuealpha.WalltimePolicySpec{
					TargetRef: &kueuealpha.PolicyTargetReference{
						Kind: kueuealpha.PolicyTargetKindWorkloadPriorityClass,
						Name: "qos-only",
					},
					Duration: &kueuealpha.DurationLimits{
						DefaultSeconds: ptr.To[int32](7200),
					},
				},
			},
		)

		res, err := r.Evaluate(context.Background(), utilwalltime.WorkloadInput{
			Namespace:         "ns",
			QueueName:         "nonexistent-lq",
			PriorityClassName: "qos-only",
		})
		if err != nil {
			t.Fatalf("Evaluate() error: %v", err)
		}
		if res.DefaultedWalltimeSeconds == nil || *res.DefaultedWalltimeSeconds != 7200 {
			t.Errorf("DefaultedWalltimeSeconds = %v; want 7200", res.DefaultedWalltimeSeconds)
		}
	})

	t.Run("concurrent Evaluate calls are race-free", func(t *testing.T) {
		r := newFakeResolver(t,
			&kueuebeta.ClusterQueue{ObjectMeta: metav1.ObjectMeta{Name: "cq-1"}},
			&kueuebeta.LocalQueue{
				ObjectMeta: metav1.ObjectMeta{Name: "lq-1", Namespace: "ns-1"},
				Spec:       kueuebeta.LocalQueueSpec{ClusterQueue: "cq-1"},
			},
			&kueuealpha.WalltimePolicy{
				ObjectMeta: metav1.ObjectMeta{Name: "p1"},
				Spec: kueuealpha.WalltimePolicySpec{
					TargetRef: &kueuealpha.PolicyTargetReference{
						Kind: kueuealpha.PolicyTargetKindClusterQueue,
						Name: "cq-1",
					},
					Duration: &kueuealpha.DurationLimits{
						DefaultSeconds: ptr.To[int32](3600),
						MaxSeconds:     ptr.To[int32](7200),
					},
				},
			},
		)

		var wg sync.WaitGroup
		for i := 0; i < 16; i++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				res, err := r.Evaluate(context.Background(), utilwalltime.WorkloadInput{
					Namespace: "ns-1",
					QueueName: "lq-1",
				})
				if err != nil {
					t.Errorf("Evaluate() error: %v", err)
					return
				}
				if res.DefaultedWalltimeSeconds == nil || *res.DefaultedWalltimeSeconds != 3600 {
					t.Errorf("DefaultedWalltimeSeconds = %v; want 3600", res.DefaultedWalltimeSeconds)
				}
			}()
		}
		wg.Wait()
	})
}
