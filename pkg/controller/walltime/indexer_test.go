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
	"slices"
	"testing"

	"github.com/google/go-cmp/cmp"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"

	kueuealpha "sigs.k8s.io/kueue/apis/kueue/v1alpha1"
	utiltesting "sigs.k8s.io/kueue/pkg/util/testing"
)

type failingFieldIndexer struct {
	failOnField string
	err         error
	registered  []string
}

func (f *failingFieldIndexer) IndexField(_ context.Context, _ client.Object, field string, _ client.IndexerFunc) error {
	if field == f.failOnField {
		return f.err
	}
	f.registered = append(f.registered, field)
	return nil
}

func TestIndexWalltimePolicyTargetKind(t *testing.T) {
	cases := map[string]struct {
		obj  client.Object
		want []string
	}{
		"wrong object type": {
			obj:  &corev1.Pod{},
			want: nil,
		},
		"typed nil policy": {
			obj:  (*kueuealpha.WalltimePolicy)(nil),
			want: nil,
		},
		"empty spec": {
			obj:  &kueuealpha.WalltimePolicy{},
			want: nil,
		},
		"targetRef ClusterQueue": {
			obj: &kueuealpha.WalltimePolicy{
				Spec: kueuealpha.WalltimePolicySpec{
					TargetRef: &kueuealpha.PolicyTargetReference{
						Kind: kueuealpha.PolicyTargetKindClusterQueue,
						Name: "gpu-cq",
					},
				},
			},
			want: []string{string(kueuealpha.PolicyTargetKindClusterQueue)},
		},
		"targetSelector LocalQueue": {
			obj: &kueuealpha.WalltimePolicy{
				Spec: kueuealpha.WalltimePolicySpec{
					TargetSelector: &kueuealpha.PolicyTargetSelector{
						Kind: kueuealpha.PolicyTargetKindLocalQueue,
					},
				},
			},
			want: []string{string(kueuealpha.PolicyTargetKindLocalQueue)},
		},
		"both targetRef and targetSelector same kind deduplicated": {
			obj: &kueuealpha.WalltimePolicy{
				Spec: kueuealpha.WalltimePolicySpec{
					TargetRef: &kueuealpha.PolicyTargetReference{
						Kind: kueuealpha.PolicyTargetKindCohort,
						Name: "root",
					},
					TargetSelector: &kueuealpha.PolicyTargetSelector{
						Kind: kueuealpha.PolicyTargetKindCohort,
					},
				},
			},
			want: []string{string(kueuealpha.PolicyTargetKindCohort)},
		},
		"both targetRef and targetSelector different kinds": {
			obj: &kueuealpha.WalltimePolicy{
				Spec: kueuealpha.WalltimePolicySpec{
					TargetRef: &kueuealpha.PolicyTargetReference{
						Kind: kueuealpha.PolicyTargetKindCohort,
						Name: "root",
					},
					TargetSelector: &kueuealpha.PolicyTargetSelector{
						Kind: kueuealpha.PolicyTargetKindClusterQueue,
					},
				},
			},
			want: []string{
				string(kueuealpha.PolicyTargetKindCohort),
				string(kueuealpha.PolicyTargetKindClusterQueue),
			},
		},
	}

	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			got := IndexWalltimePolicyTargetKind(tc.obj)
			if diff := cmp.Diff(tc.want, got); diff != "" {
				t.Errorf("IndexWalltimePolicyTargetKind() mismatch (-want +got):\n%s", diff)
			}
		})
	}
}

func TestIndexWalltimePolicyTargetRef(t *testing.T) {
	cases := map[string]struct {
		obj  client.Object
		want []string
	}{
		"wrong object type": {
			obj:  &corev1.Pod{},
			want: nil,
		},
		"typed nil policy": {
			obj:  (*kueuealpha.WalltimePolicy)(nil),
			want: nil,
		},
		"selector-only policy": {
			obj: &kueuealpha.WalltimePolicy{
				Spec: kueuealpha.WalltimePolicySpec{
					TargetSelector: &kueuealpha.PolicyTargetSelector{
						Kind: kueuealpha.PolicyTargetKindClusterQueue,
					},
				},
			},
			want: nil,
		},
		"ClusterQueue targetRef": {
			obj: &kueuealpha.WalltimePolicy{
				Spec: kueuealpha.WalltimePolicySpec{
					TargetRef: &kueuealpha.PolicyTargetReference{
						Kind: kueuealpha.PolicyTargetKindClusterQueue,
						Name: "gpu-cq",
					},
				},
			},
			want: []string{"ClusterQueue/gpu-cq"},
		},
		"ClusterQueue targetRef with invalid namespace": {
			obj: &kueuealpha.WalltimePolicy{
				Spec: kueuealpha.WalltimePolicySpec{
					TargetRef: &kueuealpha.PolicyTargetReference{
						Kind:      kueuealpha.PolicyTargetKindClusterQueue,
						Name:      "gpu-cq",
						Namespace: ptr.To("team-a"),
					},
				},
			},
			want: nil,
		},
		"LocalQueue targetRef with namespace": {
			obj: &kueuealpha.WalltimePolicy{
				Spec: kueuealpha.WalltimePolicySpec{
					TargetRef: &kueuealpha.PolicyTargetReference{
						Kind:      kueuealpha.PolicyTargetKindLocalQueue,
						Name:      "default-lq",
						Namespace: ptr.To("team-a"),
					},
				},
			},
			want: []string{"LocalQueue/team-a/default-lq"},
		},
		"LocalQueue targetRef missing namespace": {
			obj: &kueuealpha.WalltimePolicy{
				Spec: kueuealpha.WalltimePolicySpec{
					TargetRef: &kueuealpha.PolicyTargetReference{
						Kind: kueuealpha.PolicyTargetKindLocalQueue,
						Name: "default-lq",
					},
				},
			},
			want: nil,
		},
		"WorkloadPriorityClass targetRef": {
			obj: &kueuealpha.WalltimePolicy{
				Spec: kueuealpha.WalltimePolicySpec{
					TargetRef: &kueuealpha.PolicyTargetReference{
						Kind: kueuealpha.PolicyTargetKindWorkloadPriorityClass,
						Name: "high-priority",
					},
				},
			},
			want: []string{"WorkloadPriorityClass/high-priority"},
		},
		"Cohort targetRef": {
			obj: &kueuealpha.WalltimePolicy{
				Spec: kueuealpha.WalltimePolicySpec{
					TargetRef: &kueuealpha.PolicyTargetReference{
						Kind: kueuealpha.PolicyTargetKindCohort,
						Name: "research",
					},
				},
			},
			want: []string{"Cohort/research"},
		},
		"missing name": {
			obj: &kueuealpha.WalltimePolicy{
				Spec: kueuealpha.WalltimePolicySpec{
					TargetRef: &kueuealpha.PolicyTargetReference{
						Kind: kueuealpha.PolicyTargetKindCohort,
					},
				},
			},
			want: nil,
		},
	}

	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			got := IndexWalltimePolicyTargetRef(tc.obj)
			if diff := cmp.Diff(tc.want, got); diff != "" {
				t.Errorf("IndexWalltimePolicyTargetRef() mismatch (-want +got):\n%s", diff)
			}
		})
	}
}

func TestIndexWalltimePolicyTargetSelectorKind(t *testing.T) {
	cases := map[string]struct {
		obj  client.Object
		want []string
	}{
		"wrong object type": {
			obj:  &corev1.Pod{},
			want: nil,
		},
		"typed nil policy": {
			obj:  (*kueuealpha.WalltimePolicy)(nil),
			want: nil,
		},
		"targetRef-only policy": {
			obj: &kueuealpha.WalltimePolicy{
				Spec: kueuealpha.WalltimePolicySpec{
					TargetRef: &kueuealpha.PolicyTargetReference{
						Kind: kueuealpha.PolicyTargetKindClusterQueue,
						Name: "cq-1",
					},
				},
			},
			want: nil,
		},
		"targetSelector policy": {
			obj: &kueuealpha.WalltimePolicy{
				Spec: kueuealpha.WalltimePolicySpec{
					TargetSelector: &kueuealpha.PolicyTargetSelector{
						Kind: kueuealpha.PolicyTargetKindWorkloadPriorityClass,
					},
				},
			},
			want: []string{string(kueuealpha.PolicyTargetKindWorkloadPriorityClass)},
		},
	}

	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			got := IndexWalltimePolicyTargetSelectorKind(tc.obj)
			if diff := cmp.Diff(tc.want, got); diff != "" {
				t.Errorf("IndexWalltimePolicyTargetSelectorKind() mismatch (-want +got):\n%s", diff)
			}
		})
	}
}

func TestSetupIndexesErrors(t *testing.T) {
	ctx := context.Background()

	if err := SetupIndexes(ctx, nil); err == nil {
		t.Fatal("SetupIndexes(ctx, nil) error = nil, want non-nil error")
	}

	wantErr := errors.New("index registration failed")
	for _, field := range []string{TargetKindKey, TargetRefKey, TargetSelectorKindKey} {
		t.Run("fails on "+field, func(t *testing.T) {
			idx := &failingFieldIndexer{failOnField: field, err: wantErr}
			err := SetupIndexes(ctx, idx)
			if !errors.Is(err, wantErr) {
				t.Fatalf("SetupIndexes() error = %v, want errors.Is(_, %v)", err, wantErr)
			}
		})
	}
}

func TestSetupIndexesCachedQueries(t *testing.T) {
	ctx := context.Background()
	policies := []client.Object{
		&kueuealpha.WalltimePolicy{
			ObjectMeta: metav1.ObjectMeta{Name: "cq-ref"},
			Spec: kueuealpha.WalltimePolicySpec{
				TargetRef: &kueuealpha.PolicyTargetReference{
					Kind: kueuealpha.PolicyTargetKindClusterQueue,
					Name: "gpu-cq",
				},
			},
		},
		&kueuealpha.WalltimePolicy{
			ObjectMeta: metav1.ObjectMeta{Name: "cq-sel"},
			Spec: kueuealpha.WalltimePolicySpec{
				TargetSelector: &kueuealpha.PolicyTargetSelector{
					Kind: kueuealpha.PolicyTargetKindClusterQueue,
					LabelSelector: metav1.LabelSelector{
						MatchLabels: map[string]string{"tier": "gpu"},
					},
				},
			},
		},
		&kueuealpha.WalltimePolicy{
			ObjectMeta: metav1.ObjectMeta{Name: "lq-ref-a"},
			Spec: kueuealpha.WalltimePolicySpec{
				TargetRef: &kueuealpha.PolicyTargetReference{
					Kind:      kueuealpha.PolicyTargetKindLocalQueue,
					Namespace: ptr.To("team-a"),
					Name:      "train",
				},
			},
		},
		&kueuealpha.WalltimePolicy{
			ObjectMeta: metav1.ObjectMeta{Name: "lq-ref-b"},
			Spec: kueuealpha.WalltimePolicySpec{
				TargetRef: &kueuealpha.PolicyTargetReference{
					Kind:      kueuealpha.PolicyTargetKindLocalQueue,
					Namespace: ptr.To("team-b"),
					Name:      "train",
				},
			},
		},
		&kueuealpha.WalltimePolicy{
			ObjectMeta: metav1.ObjectMeta{Name: "cohort-sel"},
			Spec: kueuealpha.WalltimePolicySpec{
				TargetSelector: &kueuealpha.PolicyTargetSelector{
					Kind: kueuealpha.PolicyTargetKindCohort,
				},
			},
		},
	}

	builder := utiltesting.NewClientBuilder().WithObjects(policies...)
	if err := SetupIndexes(ctx, utiltesting.AsIndexer(builder)); err != nil {
		t.Fatalf("SetupIndexes() unexpected error: %v", err)
	}
	cl := builder.Build()

	cases := map[string]struct {
		filter client.MatchingFields
		want   []string
	}{
		"by TargetKind ClusterQueue": {
			filter: client.MatchingFields{TargetKindKey: string(kueuealpha.PolicyTargetKindClusterQueue)},
			want:   []string{"cq-ref", "cq-sel"},
		},
		"by TargetKind LocalQueue": {
			filter: client.MatchingFields{TargetKindKey: string(kueuealpha.PolicyTargetKindLocalQueue)},
			want:   []string{"lq-ref-a", "lq-ref-b"},
		},
		"by TargetKind WorkloadPriorityClass empty": {
			filter: client.MatchingFields{TargetKindKey: string(kueuealpha.PolicyTargetKindWorkloadPriorityClass)},
			want:   nil,
		},
		"by TargetRef ClusterQueue": {
			filter: client.MatchingFields{TargetRefKey: TargetRefIndexValue(kueuealpha.PolicyTargetKindClusterQueue, "", "gpu-cq")},
			want:   []string{"cq-ref"},
		},
		"by TargetRef LocalQueue namespace isolated": {
			filter: client.MatchingFields{TargetRefKey: TargetRefIndexValue(kueuealpha.PolicyTargetKindLocalQueue, "team-a", "train")},
			want:   []string{"lq-ref-a"},
		},
		"by TargetSelectorKind ClusterQueue": {
			filter: client.MatchingFields{TargetSelectorKindKey: string(kueuealpha.PolicyTargetKindClusterQueue)},
			want:   []string{"cq-sel"},
		},
		"by TargetSelectorKind Cohort": {
			filter: client.MatchingFields{TargetSelectorKindKey: string(kueuealpha.PolicyTargetKindCohort)},
			want:   []string{"cohort-sel"},
		},
	}

	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			var list kueuealpha.WalltimePolicyList
			if err := cl.List(ctx, &list, tc.filter); err != nil {
				t.Fatalf("List(%v) unexpected error: %v", tc.filter, err)
			}
			var got []string
			for i := range list.Items {
				got = append(got, list.Items[i].Name)
			}
			slices.Sort(got)
			if diff := cmp.Diff(tc.want, got); diff != "" {
				t.Errorf("List(%v) names mismatch (-want +got):\n%s", tc.filter, diff)
			}
		})
	}
}
