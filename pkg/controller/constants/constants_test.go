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

package constants

import (
	"testing"

	kueuealpha "sigs.k8s.io/kueue/apis/kueue/v1alpha1"
)

func TestWalltimeConstants(t *testing.T) {
	cases := []struct {
		name string
		got  string
		want string
	}{
		{
			name: "WalltimeLabel",
			got:  WalltimeLabel,
			want: "kueue.x-k8s.io/walltime",
		},
		{
			name: "WalltimeExpiringSoon",
			got:  WalltimeExpiringSoon,
			want: "WalltimeExpiringSoon",
		},
		{
			name: "PolicyConflictCondition",
			got:  PolicyConflictCondition,
			want: "PolicyConflict",
		},
		{
			name: "PolicyConflictCondition matches v1alpha1",
			got:  PolicyConflictCondition,
			want: kueuealpha.WalltimePolicyConditionPolicyConflict,
		},
		{
			name: "PolicyConflictReasonOverlappingTarget",
			got:  PolicyConflictReasonOverlappingTarget,
			want: "OverlappingTarget",
		},
		{
			name: "PolicyConflictReasonOverlappingTarget matches v1alpha1",
			got:  PolicyConflictReasonOverlappingTarget,
			want: kueuealpha.WalltimePolicyReasonOverlappingTarget,
		},
		{
			name: "PolicyConflictReasonNoConflict",
			got:  PolicyConflictReasonNoConflict,
			want: "NoConflict",
		},
		{
			name: "PolicyConflictReasonNoConflict matches v1alpha1",
			got:  PolicyConflictReasonNoConflict,
			want: kueuealpha.WalltimePolicyReasonNoConflict,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if tc.got != tc.want {
				t.Errorf("%s = %q, want %q", tc.name, tc.got, tc.want)
			}
		})
	}
}
