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

package workload

import (
	"math"
	"testing"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/utils/ptr"

	kueue "sigs.k8s.io/kueue/apis/kueue/v1beta1"
)

func TestComputeExpiresAt(t *testing.T) {
	t0 := time.Date(2026, 12, 30, 10, 0, 0, 0, time.UTC)
	t2 := time.Date(2026, 12, 30, 10, 30, 0, 0, time.UTC)
	est := time.FixedZone("EST", -5*3600)

	cases := map[string]struct {
		wl            *kueue.Workload
		wantExpiresAt time.Time
		wantOK        bool
	}{
		"nil workload": {
			wl:     nil,
			wantOK: false,
		},
		"missing maximumExecutionTimeSeconds": {
			wl: &kueue.Workload{
				Status: kueue.WorkloadStatus{
					Conditions: []metav1.Condition{
						{
							Type:               kueue.WorkloadAdmitted,
							Status:             metav1.ConditionTrue,
							LastTransitionTime: metav1.NewTime(t0),
						},
					},
				},
			},
			wantOK: false,
		},
		"zero maximumExecutionTimeSeconds": {
			wl: &kueue.Workload{
				Spec: kueue.WorkloadSpec{
					MaximumExecutionTimeSeconds: ptr.To[int32](0),
				},
				Status: kueue.WorkloadStatus{
					Conditions: []metav1.Condition{
						{
							Type:               kueue.WorkloadAdmitted,
							Status:             metav1.ConditionTrue,
							LastTransitionTime: metav1.NewTime(t0),
						},
					},
				},
			},
			wantOK: false,
		},
		"negative maximumExecutionTimeSeconds": {
			wl: &kueue.Workload{
				Spec: kueue.WorkloadSpec{
					MaximumExecutionTimeSeconds: ptr.To[int32](-60),
				},
				Status: kueue.WorkloadStatus{
					Conditions: []metav1.Condition{
						{
							Type:               kueue.WorkloadAdmitted,
							Status:             metav1.ConditionTrue,
							LastTransitionTime: metav1.NewTime(t0),
						},
					},
				},
			},
			wantOK: false,
		},
		"not admitted (no Admitted condition)": {
			wl: &kueue.Workload{
				Spec: kueue.WorkloadSpec{
					MaximumExecutionTimeSeconds: ptr.To[int32](3600),
				},
			},
			wantOK: false,
		},
		"Admitted condition False": {
			wl: &kueue.Workload{
				Spec: kueue.WorkloadSpec{
					MaximumExecutionTimeSeconds: ptr.To[int32](3600),
				},
				Status: kueue.WorkloadStatus{
					Conditions: []metav1.Condition{
						{
							Type:               kueue.WorkloadAdmitted,
							Status:             metav1.ConditionFalse,
							LastTransitionTime: metav1.NewTime(t0),
						},
					},
				},
			},
			wantOK: false,
		},
		"Admitted condition Unknown": {
			wl: &kueue.Workload{
				Spec: kueue.WorkloadSpec{
					MaximumExecutionTimeSeconds: ptr.To[int32](3600),
				},
				Status: kueue.WorkloadStatus{
					Conditions: []metav1.Condition{
						{
							Type:               kueue.WorkloadAdmitted,
							Status:             metav1.ConditionUnknown,
							LastTransitionTime: metav1.NewTime(t0),
						},
					},
				},
			},
			wantOK: false,
		},
		"Admitted condition with zero LastTransitionTime": {
			wl: &kueue.Workload{
				Spec: kueue.WorkloadSpec{
					MaximumExecutionTimeSeconds: ptr.To[int32](3600),
				},
				Status: kueue.WorkloadStatus{
					Conditions: []metav1.Condition{
						{
							Type:   kueue.WorkloadAdmitted,
							Status: metav1.ConditionTrue,
						},
					},
				},
			},
			wantOK: false,
		},
		"initial admission with no accumulated execution time": {
			wl: &kueue.Workload{
				Spec: kueue.WorkloadSpec{
					MaximumExecutionTimeSeconds: ptr.To[int32](3600),
				},
				Status: kueue.WorkloadStatus{
					Conditions: []metav1.Condition{
						{
							Type:               kueue.WorkloadAdmitted,
							Status:             metav1.ConditionTrue,
							LastTransitionTime: metav1.NewTime(t0),
						},
					},
				},
			},
			wantExpiresAt: t0.Add(3600 * time.Second),
			wantOK:        true,
		},
		"initial admission minimum 1s budget": {
			wl: &kueue.Workload{
				Spec: kueue.WorkloadSpec{
					MaximumExecutionTimeSeconds: ptr.To[int32](1),
				},
				Status: kueue.WorkloadStatus{
					Conditions: []metav1.Condition{
						{
							Type:               kueue.WorkloadAdmitted,
							Status:             metav1.ConditionTrue,
							LastTransitionTime: metav1.NewTime(t0),
						},
					},
				},
			},
			wantExpiresAt: t0.Add(time.Second),
			wantOK:        true,
		},
		"re-admission after eviction with accumulated T1 seconds": {
			wl: &kueue.Workload{
				Spec: kueue.WorkloadSpec{
					MaximumExecutionTimeSeconds: ptr.To[int32](3600),
				},
				Status: kueue.WorkloadStatus{
					AccumulatedPastExexcutionTimeSeconds: ptr.To[int32](600),
					Conditions: []metav1.Condition{
						{
							Type:               kueue.WorkloadAdmitted,
							Status:             metav1.ConditionTrue,
							LastTransitionTime: metav1.NewTime(t2),
						},
					},
				},
			},
			wantExpiresAt: t2.Add(3000 * time.Second),
			wantOK:        true,
		},
		"re-admission when accumulated equals maximumExecutionTimeSeconds": {
			wl: &kueue.Workload{
				Spec: kueue.WorkloadSpec{
					MaximumExecutionTimeSeconds: ptr.To[int32](3600),
				},
				Status: kueue.WorkloadStatus{
					AccumulatedPastExexcutionTimeSeconds: ptr.To[int32](3600),
					Conditions: []metav1.Condition{
						{
							Type:               kueue.WorkloadAdmitted,
							Status:             metav1.ConditionTrue,
							LastTransitionTime: metav1.NewTime(t2),
						},
					},
				},
			},
			wantExpiresAt: t2,
			wantOK:        true,
		},
		"re-admission when accumulated exceeds maximumExecutionTimeSeconds clamps to admittedAt": {
			wl: &kueue.Workload{
				Spec: kueue.WorkloadSpec{
					MaximumExecutionTimeSeconds: ptr.To[int32](3600),
				},
				Status: kueue.WorkloadStatus{
					AccumulatedPastExexcutionTimeSeconds: ptr.To[int32](4000),
					Conditions: []metav1.Condition{
						{
							Type:               kueue.WorkloadAdmitted,
							Status:             metav1.ConditionTrue,
							LastTransitionTime: metav1.NewTime(t2),
						},
					},
				},
			},
			wantExpiresAt: t2,
			wantOK:        true,
		},
		"negative accumulated time clamped to zero so budget is not extended": {
			wl: &kueue.Workload{
				Spec: kueue.WorkloadSpec{
					MaximumExecutionTimeSeconds: ptr.To[int32](600),
				},
				Status: kueue.WorkloadStatus{
					AccumulatedPastExexcutionTimeSeconds: ptr.To[int32](-120),
					Conditions: []metav1.Condition{
						{
							Type:               kueue.WorkloadAdmitted,
							Status:             metav1.ConditionTrue,
							LastTransitionTime: metav1.NewTime(t0),
						},
					},
				},
			},
			wantExpiresAt: t0.Add(600 * time.Second),
			wantOK:        true,
		},
		"max int32 maximumExecutionTimeSeconds without overflow": {
			wl: &kueue.Workload{
				Spec: kueue.WorkloadSpec{
					MaximumExecutionTimeSeconds: ptr.To[int32](math.MaxInt32),
				},
				Status: kueue.WorkloadStatus{
					Conditions: []metav1.Condition{
						{
							Type:               kueue.WorkloadAdmitted,
							Status:             metav1.ConditionTrue,
							LastTransitionTime: metav1.NewTime(t0),
						},
					},
				},
			},
			wantExpiresAt: t0.Add(time.Duration(math.MaxInt32) * time.Second),
			wantOK:        true,
		},
		"sub-second and non-UTC LastTransitionTime normalized to UTC whole seconds": {
			wl: &kueue.Workload{
				Spec: kueue.WorkloadSpec{
					MaximumExecutionTimeSeconds: ptr.To[int32](900),
				},
				Status: kueue.WorkloadStatus{
					Conditions: []metav1.Condition{
						{
							Type:               kueue.WorkloadAdmitted,
							Status:             metav1.ConditionTrue,
							LastTransitionTime: metav1.NewTime(t0.In(est).Add(750 * time.Millisecond)),
						},
					},
				},
			},
			wantExpiresAt: t0.Add(900 * time.Second),
			wantOK:        true,
		},
	}

	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			got, ok := ComputeExpiresAt(tc.wl)
			if ok != tc.wantOK {
				t.Fatalf("ComputeExpiresAt() ok = %v, want %v (got time = %v)", ok, tc.wantOK, got.Time)
			}
			if !tc.wantOK {
				if !got.IsZero() {
					t.Errorf("ComputeExpiresAt() time = %v, want zero time when ok=false", got.Time)
				}
				return
			}
			if !got.Time.Equal(tc.wantExpiresAt) {
				t.Errorf("ComputeExpiresAt() = %v, want %v", got.Time, tc.wantExpiresAt)
			}
			if got.Time.Location() != time.UTC {
				t.Errorf("ComputeExpiresAt() location = %v, want UTC", got.Time.Location())
			}
		})
	}
}

func TestExpiresAtEqual(t *testing.T) {
	t0 := time.Date(2026, 12, 30, 12, 0, 0, 0, time.UTC)
	est := time.FixedZone("EST", -5*3600)

	cases := map[string]struct {
		a, b *metav1.Time
		want bool
	}{
		"both nil": {
			want: true,
		},
		"left nil right non-nil": {
			b:    ptr.To(metav1.NewTime(t0)),
			want: false,
		},
		"left non-nil right nil": {
			a:    ptr.To(metav1.NewTime(t0)),
			want: false,
		},
		"equal UTC timestamps": {
			a:    ptr.To(metav1.NewTime(t0)),
			b:    ptr.To(metav1.NewTime(t0)),
			want: true,
		},
		"same instant different timezone": {
			a:    ptr.To(metav1.NewTime(t0)),
			b:    ptr.To(metav1.NewTime(t0.In(est))),
			want: true,
		},
		"same second different sub-second": {
			a:    ptr.To(metav1.NewTime(t0)),
			b:    ptr.To(metav1.NewTime(t0.Add(999 * time.Millisecond))),
			want: true,
		},
		"differ by one second": {
			a:    ptr.To(metav1.NewTime(t0)),
			b:    ptr.To(metav1.NewTime(t0.Add(time.Second))),
			want: false,
		},
	}

	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			if got := ExpiresAtEqual(tc.a, tc.b); got != tc.want {
				t.Errorf("ExpiresAtEqual(%v, %v) = %v, want %v", tc.a, tc.b, got, tc.want)
			}
		})
	}
}

func TestRemainingExecutionTime(t *testing.T) {
	t0 := time.Date(2026, 12, 30, 10, 0, 0, 0, time.UTC)

	admittedWL := &kueue.Workload{
		Spec: kueue.WorkloadSpec{
			MaximumExecutionTimeSeconds: ptr.To[int32](3600),
		},
		Status: kueue.WorkloadStatus{
			AccumulatedPastExexcutionTimeSeconds: ptr.To[int32](600),
			Conditions: []metav1.Condition{
				{
					Type:               kueue.WorkloadAdmitted,
					Status:             metav1.ConditionTrue,
					LastTransitionTime: metav1.NewTime(t0),
				},
			},
		},
	}

	cases := map[string]struct {
		wl            *kueue.Workload
		now           time.Time
		wantRemaining time.Duration
		wantOK        bool
	}{
		"unadmitted workload": {
			wl: &kueue.Workload{
				Spec: kueue.WorkloadSpec{MaximumExecutionTimeSeconds: ptr.To[int32](3600)},
			},
			now:    t0,
			wantOK: false,
		},
		"at admission time": {
			wl:            admittedWL,
			now:           t0,
			wantRemaining: 3000 * time.Second,
			wantOK:        true,
		},
		"midway through execution": {
			wl:            admittedWL,
			now:           t0.Add(1200 * time.Second),
			wantRemaining: 1800 * time.Second,
			wantOK:        true,
		},
		"one second before expiry": {
			wl:            admittedWL,
			now:           t0.Add(2999 * time.Second),
			wantRemaining: time.Second,
			wantOK:        true,
		},
		"exactly at expiry": {
			wl:            admittedWL,
			now:           t0.Add(3000 * time.Second),
			wantRemaining: 0,
			wantOK:        true,
		},
		"past expiry clamped to zero": {
			wl:            admittedWL,
			now:           t0.Add(3500 * time.Second),
			wantRemaining: 0,
			wantOK:        true,
		},
	}

	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			got, ok := RemainingExecutionTime(tc.wl, tc.now)
			if ok != tc.wantOK {
				t.Fatalf("RemainingExecutionTime() ok = %v, want %v", ok, tc.wantOK)
			}
			if got != tc.wantRemaining {
				t.Errorf("RemainingExecutionTime() = %v, want %v", got, tc.wantRemaining)
			}
		})
	}
}

func TestShouldEmitExpiryWarning(t *testing.T) {
	expiresAt := time.Date(2026, 12, 30, 11, 0, 0, 0, time.UTC)
	leadTime := 15 * time.Minute
	warningAt := expiresAt.Add(-leadTime) // 10:45:00

	cases := map[string]struct {
		expiresAt time.Time
		leadTime  time.Duration
		now       time.Time
		want      bool
	}{
		"zero expiresAt": {
			expiresAt: time.Time{},
			leadTime:  leadTime,
			now:       warningAt,
			want:      false,
		},
		"zero warningLeadTime disables warning": {
			expiresAt: expiresAt,
			leadTime:  0,
			now:       expiresAt,
			want:      false,
		},
		"negative warningLeadTime disables warning": {
			expiresAt: expiresAt,
			leadTime:  -5 * time.Minute,
			now:       expiresAt,
			want:      false,
		},
		"well before warning threshold": {
			expiresAt: expiresAt,
			leadTime:  leadTime,
			now:       warningAt.Add(-10 * time.Minute),
			want:      false,
		},
		"1ns before warning threshold (boundary)": {
			expiresAt: expiresAt,
			leadTime:  leadTime,
			now:       warningAt.Add(-time.Nanosecond),
			want:      false,
		},
		"exact warning threshold (now == expiresAt - warningLeadTime)": {
			expiresAt: expiresAt,
			leadTime:  leadTime,
			now:       warningAt,
			want:      true,
		},
		"1ns after warning threshold": {
			expiresAt: expiresAt,
			leadTime:  leadTime,
			now:       warningAt.Add(time.Nanosecond),
			want:      true,
		},
		"at expiry": {
			expiresAt: expiresAt,
			leadTime:  leadTime,
			now:       expiresAt,
			want:      true,
		},
		"leadTime larger than total walltime triggers immediately": {
			expiresAt: expiresAt,
			leadTime:  2 * time.Hour,
			now:       expiresAt.Add(-30 * time.Minute),
			want:      true,
		},
	}

	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			if got := ShouldEmitExpiryWarning(tc.expiresAt, tc.leadTime, tc.now); got != tc.want {
				t.Errorf("ShouldEmitExpiryWarning(expiresAt=%v, leadTime=%v, now=%v) = %v, want %v",
					tc.expiresAt, tc.leadTime, tc.now, got, tc.want)
			}
		})
	}
}

func TestNextExpiryRequeueDelay(t *testing.T) {
	expiresAt := time.Date(2026, 12, 30, 11, 0, 0, 0, time.UTC)
	leadTime := 15 * time.Minute
	warningAt := expiresAt.Add(-leadTime) // 10:45:00

	cases := map[string]struct {
		expiresAt      time.Time
		leadTime       time.Duration
		warningEmitted bool
		now            time.Time
		want           time.Duration
	}{
		"zero expiresAt": {
			expiresAt: time.Time{},
			leadTime:  leadTime,
			now:       expiresAt.Add(-time.Hour),
			want:      0,
		},
		"already expired at exact expiresAt": {
			expiresAt: expiresAt,
			leadTime:  leadTime,
			now:       expiresAt,
			want:      0,
		},
		"past expiresAt": {
			expiresAt: expiresAt,
			leadTime:  leadTime,
			now:       expiresAt.Add(time.Minute),
			want:      0,
		},
		"before warning threshold schedules requeue at warningAt": {
			expiresAt:      expiresAt,
			leadTime:       leadTime,
			warningEmitted: false,
			now:            expiresAt.Add(-time.Hour),
			want:           45 * time.Minute,
		},
		"1s before warning threshold schedules 1s": {
			expiresAt:      expiresAt,
			leadTime:       leadTime,
			warningEmitted: false,
			now:            warningAt.Add(-time.Second),
			want:           time.Second,
		},
		"at warning threshold schedules remaining until expiry": {
			expiresAt:      expiresAt,
			leadTime:       leadTime,
			warningEmitted: false,
			now:            warningAt,
			want:           15 * time.Minute,
		},
		"after warning threshold schedules remaining until expiry": {
			expiresAt:      expiresAt,
			leadTime:       leadTime,
			warningEmitted: true,
			now:            warningAt.Add(5 * time.Minute),
			want:           10 * time.Minute,
		},
		"warning already emitted before warning threshold schedules expiry": {
			expiresAt:      expiresAt,
			leadTime:       leadTime,
			warningEmitted: true,
			now:            expiresAt.Add(-time.Hour),
			want:           time.Hour,
		},
		"zero warningLeadTime schedules expiry": {
			expiresAt:      expiresAt,
			leadTime:       0,
			warningEmitted: false,
			now:            expiresAt.Add(-time.Hour),
			want:           time.Hour,
		},
		"negative warningLeadTime schedules expiry": {
			expiresAt:      expiresAt,
			leadTime:       -10 * time.Minute,
			warningEmitted: false,
			now:            expiresAt.Add(-time.Hour),
			want:           time.Hour,
		},
		"warningLeadTime greater than remaining schedules expiry": {
			expiresAt:      expiresAt,
			leadTime:       2 * time.Hour,
			warningEmitted: false,
			now:            expiresAt.Add(-30 * time.Minute),
			want:           30 * time.Minute,
		},
	}

	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			if got := NextExpiryRequeueDelay(tc.expiresAt, tc.leadTime, tc.warningEmitted, tc.now); got != tc.want {
				t.Errorf("NextExpiryRequeueDelay(expiresAt=%v, leadTime=%v, emitted=%v, now=%v) = %v, want %v",
					tc.expiresAt, tc.leadTime, tc.warningEmitted, tc.now, got, tc.want)
			}
		})
	}
}
