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

package v1beta1

import (
	"bytes"
	"encoding/json"
	"strings"
	"testing"
	"time"

	"github.com/google/go-cmp/cmp"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/utils/ptr"
)

func TestWorkloadStatusExpiresAtDeepCopyObject(t *testing.T) {
	expiry := metav1.NewTime(time.Date(2026, 12, 29, 16, 30, 0, 0, time.UTC))

	orig := &Workload{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "wl-1",
			Namespace: "team-ml",
		},
		Spec: WorkloadSpec{
			MaximumExecutionTimeSeconds: ptr.To[int32](14400),
		},
		Status: WorkloadStatus{
			ExpiresAt: &expiry,
		},
	}

	copiedObj := orig.DeepCopyObject()
	copied, ok := copiedObj.(*Workload)
	if !ok {
		t.Fatalf("DeepCopyObject returned %T, want *Workload", copiedObj)
	}
	if diff := cmp.Diff(orig, copied); diff != "" {
		t.Fatalf("DeepCopyObject mismatch (-orig +copied):\n%s", diff)
	}

	if copied.Status.ExpiresAt == nil {
		t.Fatal("copied.Status.ExpiresAt is nil, want non-nil")
	}
	if copied.Status.ExpiresAt == orig.Status.ExpiresAt {
		t.Fatal("copied.Status.ExpiresAt shares pointer with original")
	}

	// Mutate copy and verify original is preserved.
	copied.Status.ExpiresAt.Time = copied.Status.ExpiresAt.Add(time.Hour)
	if !orig.Status.ExpiresAt.Time.Equal(expiry.Time) {
		t.Errorf("orig.Status.ExpiresAt mutated: got %v, want %v", orig.Status.ExpiresAt.Time, expiry.Time)
	}

	// Verify nil ExpiresAt stays nil after DeepCopyObject.
	withoutExpiry := &Workload{
		ObjectMeta: metav1.ObjectMeta{Name: "wl-2", Namespace: "team-ml"},
	}
	copiedWithoutExpiry := withoutExpiry.DeepCopyObject().(*Workload)
	if copiedWithoutExpiry.Status.ExpiresAt != nil {
		t.Errorf("copiedWithoutExpiry.Status.ExpiresAt = %v, want nil", copiedWithoutExpiry.Status.ExpiresAt)
	}
}

func TestWorkloadStatusExpiresAtJSONRoundTrip(t *testing.T) {
	t.Run("with expiresAt populated", func(t *testing.T) {
		expiry := metav1.NewTime(time.Date(2026, 12, 29, 18, 0, 0, 0, time.UTC))
		orig := Workload{
			ObjectMeta: metav1.ObjectMeta{Name: "wl-expiry", Namespace: "default"},
			Spec: WorkloadSpec{
				MaximumExecutionTimeSeconds: ptr.To[int32](3600),
			},
			Status: WorkloadStatus{
				ExpiresAt: &expiry,
			},
		}

		data, err := json.Marshal(&orig)
		if err != nil {
			t.Fatalf("json.Marshal failed: %v", err)
		}
		if !strings.Contains(string(data), `"expiresAt":"2026-12-29T18:00:00Z"`) {
			t.Fatalf("marshaled JSON missing RFC3339 expiresAt field: %s", string(data))
		}

		var decoded Workload
		dec := json.NewDecoder(bytes.NewReader(data))
		dec.DisallowUnknownFields()
		if err := dec.Decode(&decoded); err != nil {
			t.Fatalf("strict JSON decode failed: %v", err)
		}
		if diff := cmp.Diff(orig, decoded); diff != "" {
			t.Fatalf("round-trip mismatch (-want +got):\n%s", diff)
		}
	})

	t.Run("omitempty when expiresAt is nil", func(t *testing.T) {
		orig := Workload{
			ObjectMeta: metav1.ObjectMeta{Name: "wl-no-expiry", Namespace: "default"},
			Spec: WorkloadSpec{
				MaximumExecutionTimeSeconds: ptr.To[int32](3600),
			},
		}

		data, err := json.Marshal(&orig)
		if err != nil {
			t.Fatalf("json.Marshal failed: %v", err)
		}
		if strings.Contains(string(data), `"expiresAt"`) {
			t.Fatalf("marshaled JSON should omit nil expiresAt, got: %s", string(data))
		}
	})
}

func TestWorkloadWalltimeConditionReasons(t *testing.T) {
	if WorkloadReasonInFlightWalltimeLimitExceeded != "InFlightWalltimeLimitExceeded" {
		t.Errorf("WorkloadReasonInFlightWalltimeLimitExceeded = %q, want %q",
			WorkloadReasonInFlightWalltimeLimitExceeded, "InFlightWalltimeLimitExceeded")
	}
}
