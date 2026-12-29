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
	"errors"
	"math"
	"testing"

	"github.com/google/go-cmp/cmp"
)

func int32Ptr(v int32) *int32 {
	return &v
}

func TestParseDuration(t *testing.T) {
	tests := map[string]struct {
		raw       string
		want      int32
		wantErr   bool
		wantErrIs error
	}{
		"hours KEP example": {
			raw:  "10h",
			want: 36000,
		},
		"days KEP example": {
			raw:  "3d",
			want: 259200,
		},
		"hours and minutes KEP example": {
			raw:  "1h30m",
			want: 5400,
		},
		"minutes": {
			raw:  "45m",
			want: 2700,
		},
		"seconds exceeding one minute": {
			raw:  "90s",
			want: 90,
		},
		"minimum positive duration 1s": {
			raw:  "1s",
			want: 1,
		},
		"combined all four units": {
			raw:  "1d2h3m4s",
			want: 93784,
		},
		"combined non-adjacent units days and minutes": {
			raw:  "2d15m",
			want: 173700,
		},
		"combined non-adjacent units days and seconds": {
			raw:  "1d5s",
			want: 86405,
		},
		"combined non-adjacent units hours and seconds": {
			raw:  "1h30s",
			want: 3630,
		},
		"hours exceeding 24": {
			raw:  "72h",
			want: 259200,
		},
		"zero trailing component with positive total": {
			raw:  "1h0m",
			want: 3600,
		},
		"zero leading component with positive total": {
			raw:  "0d10m",
			want: 600,
		},
		"leading zeros in component value": {
			raw:  "000000000000000000000000010h",
			want: 36000,
		},
		"max int32 minus one in seconds": {
			raw:  "2147483646s",
			want: math.MaxInt32 - 1,
		},
		"exact max int32 in seconds": {
			raw:  "2147483647s",
			want: math.MaxInt32,
		},
		"exact max int32 in combined d/h/m/s": {
			raw:  "24855d3h14m7s",
			want: math.MaxInt32,
		},
		"exact max int32 in minutes and seconds": {
			raw:  "35791394m7s",
			want: math.MaxInt32,
		},
		"empty string": {
			raw:       "",
			wantErr:   true,
			wantErrIs: ErrInvalidDuration,
		},
		"whitespace only": {
			raw:       "   ",
			wantErr:   true,
			wantErrIs: ErrInvalidDuration,
		},
		"leading whitespace": {
			raw:       " 10h",
			wantErr:   true,
			wantErrIs: ErrInvalidDuration,
		},
		"trailing whitespace": {
			raw:       "10h ",
			wantErr:   true,
			wantErrIs: ErrInvalidDuration,
		},
		"internal whitespace": {
			raw:       "1h 30m",
			wantErr:   true,
			wantErrIs: ErrInvalidDuration,
		},
		"zero seconds": {
			raw:       "0s",
			wantErr:   true,
			wantErrIs: ErrInvalidDuration,
		},
		"zero minutes": {
			raw:       "0m",
			wantErr:   true,
			wantErrIs: ErrInvalidDuration,
		},
		"zero hours": {
			raw:       "0h",
			wantErr:   true,
			wantErrIs: ErrInvalidDuration,
		},
		"zero days": {
			raw:       "0d",
			wantErr:   true,
			wantErrIs: ErrInvalidDuration,
		},
		"combined all zero components": {
			raw:       "0d0h0m0s",
			wantErr:   true,
			wantErrIs: ErrInvalidDuration,
		},
		"negative duration": {
			raw:       "-5m",
			wantErr:   true,
			wantErrIs: ErrInvalidDuration,
		},
		"negative zero": {
			raw:       "-0s",
			wantErr:   true,
			wantErrIs: ErrInvalidDuration,
		},
		"negative inner component": {
			raw:       "1h-30m",
			wantErr:   true,
			wantErrIs: ErrInvalidDuration,
		},
		"explicit plus sign": {
			raw:       "+5m",
			wantErr:   true,
			wantErrIs: ErrInvalidDuration,
		},
		"fractional hours": {
			raw:       "1.5h",
			wantErr:   true,
			wantErrIs: ErrInvalidDuration,
		},
		"fractional days": {
			raw:       "0.5d",
			wantErr:   true,
			wantErrIs: ErrInvalidDuration,
		},
		"fractional seconds with zero fraction": {
			raw:       "1.0s",
			wantErr:   true,
			wantErrIs: ErrInvalidDuration,
		},
		"leading decimal point": {
			raw:       ".5m",
			wantErr:   true,
			wantErrIs: ErrInvalidDuration,
		},
		"bare integer without unit": {
			raw:       "3600",
			wantErr:   true,
			wantErrIs: ErrInvalidDuration,
		},
		"trailing number without unit": {
			raw:       "1h30",
			wantErr:   true,
			wantErrIs: ErrInvalidDuration,
		},
		"unit without digits": {
			raw:       "h",
			wantErr:   true,
			wantErrIs: ErrInvalidDuration,
		},
		"malformed text": {
			raw:       "not-a-duration",
			wantErr:   true,
			wantErrIs: ErrInvalidDuration,
		},
		"unsupported sub-second unit ms": {
			raw:       "10ms",
			wantErr:   true,
			wantErrIs: ErrInvalidDuration,
		},
		"unsupported sub-second unit us": {
			raw:       "10us",
			wantErr:   true,
			wantErrIs: ErrInvalidDuration,
		},
		"unsupported sub-second unit ns": {
			raw:       "10ns",
			wantErr:   true,
			wantErrIs: ErrInvalidDuration,
		},
		"unsupported unit weeks": {
			raw:       "1w",
			wantErr:   true,
			wantErrIs: ErrInvalidDuration,
		},
		"unsupported unit years": {
			raw:       "1y",
			wantErr:   true,
			wantErrIs: ErrInvalidDuration,
		},
		"uppercase unit rejected": {
			raw:       "10H",
			wantErr:   true,
			wantErrIs: ErrInvalidDuration,
		},
		"duplicate unit rejected": {
			raw:       "1h2h",
			wantErr:   true,
			wantErrIs: ErrInvalidDuration,
		},
		"out-of-order units rejected": {
			raw:       "30m1h",
			wantErr:   true,
			wantErrIs: ErrInvalidDuration,
		},
		"overflow max int32 plus one in seconds": {
			raw:       "2147483648s",
			wantErr:   true,
			wantErrIs: ErrDurationOverflow,
		},
		"overflow max int32 plus one in combined units": {
			raw:       "24855d3h14m8s",
			wantErr:   true,
			wantErrIs: ErrDurationOverflow,
		},
		"overflow in days": {
			raw:       "24856d",
			wantErr:   true,
			wantErrIs: ErrDurationOverflow,
		},
		"overflow in hours after days": {
			raw:       "24855d4h",
			wantErr:   true,
			wantErrIs: ErrDurationOverflow,
		},
		"overflow in minutes after days and hours": {
			raw:       "24855d3h15m",
			wantErr:   true,
			wantErrIs: ErrDurationOverflow,
		},
		"overflow huge digit string exceeding uint64": {
			raw:       "999999999999999999999999999999s",
			wantErr:   true,
			wantErrIs: ErrDurationOverflow,
		},
		"overflow huge days exceeding int64 multiplication": {
			raw:       "1000000000000000d",
			wantErr:   true,
			wantErrIs: ErrDurationOverflow,
		},
	}

	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			got, err := ParseDuration(tc.raw)
			if tc.wantErr {
				if err == nil {
					t.Fatalf("ParseDuration(%q) = %d, nil; want error", tc.raw, got)
				}
				if tc.wantErrIs != nil && !errors.Is(err, tc.wantErrIs) {
					t.Errorf("ParseDuration(%q) error = %v; want errors.Is(_, %v)", tc.raw, err, tc.wantErrIs)
				}
				if got != 0 {
					t.Errorf("ParseDuration(%q) returned non-zero seconds %d alongside error %v", tc.raw, got, err)
				}
				return
			}
			if err != nil {
				t.Fatalf("ParseDuration(%q) returned unexpected error: %v", tc.raw, err)
			}
			if got != tc.want {
				t.Errorf("ParseDuration(%q) = %d; want %d", tc.raw, got, tc.want)
			}
		})
	}
}

func TestResolveWalltimeLabelValues(t *testing.T) {
	tests := map[string]struct {
		walltimeVal string
		hasWalltime bool
		maxExecVal  string
		hasMaxExec  bool

		wantSeconds      *int32
		wantFromWalltime bool
		wantErr          bool
		wantErrIs        error
	}{
		"neither label present": {
			hasWalltime:      false,
			hasMaxExec:       false,
			wantSeconds:      nil,
			wantFromWalltime: false,
		},
		"only walltime valid 10h": {
			walltimeVal:      "10h",
			hasWalltime:      true,
			wantSeconds:      int32Ptr(36000),
			wantFromWalltime: true,
		},
		"only walltime valid 1h30m": {
			walltimeVal:      "1h30m",
			hasWalltime:      true,
			wantSeconds:      int32Ptr(5400),
			wantFromWalltime: true,
		},
		"only walltime invalid empty": {
			walltimeVal:      "",
			hasWalltime:      true,
			wantFromWalltime: true,
			wantErr:          true,
			wantErrIs:        ErrInvalidDuration,
		},
		"only walltime invalid zero": {
			walltimeVal:      "0s",
			hasWalltime:      true,
			wantFromWalltime: true,
			wantErr:          true,
			wantErrIs:        ErrInvalidDuration,
		},
		"only walltime overflow": {
			walltimeVal:      "2147483648s",
			hasWalltime:      true,
			wantFromWalltime: true,
			wantErr:          true,
			wantErrIs:        ErrDurationOverflow,
		},
		"only max-exec-time-seconds valid": {
			maxExecVal:       "3600",
			hasMaxExec:       true,
			wantSeconds:      int32Ptr(3600),
			wantFromWalltime: false,
		},
		"only max-exec-time-seconds minimum 1": {
			maxExecVal:       "1",
			hasMaxExec:       true,
			wantSeconds:      int32Ptr(1),
			wantFromWalltime: false,
		},
		"only max-exec-time-seconds max int32": {
			maxExecVal:       "2147483647",
			hasMaxExec:       true,
			wantSeconds:      int32Ptr(math.MaxInt32),
			wantFromWalltime: false,
		},
		"only max-exec-time-seconds overflow": {
			maxExecVal:       "2147483648",
			hasMaxExec:       true,
			wantFromWalltime: false,
			wantErr:          true,
			wantErrIs:        ErrDurationOverflow,
		},
		"only max-exec-time-seconds zero": {
			maxExecVal:       "0",
			hasMaxExec:       true,
			wantFromWalltime: false,
			wantErr:          true,
			wantErrIs:        ErrInvalidDuration,
		},
		"only max-exec-time-seconds negative": {
			maxExecVal:       "-10",
			hasMaxExec:       true,
			wantFromWalltime: false,
			wantErr:          true,
			wantErrIs:        ErrInvalidDuration,
		},
		"only max-exec-time-seconds negative below min int32": {
			maxExecVal:       "-2147483649",
			hasMaxExec:       true,
			wantFromWalltime: false,
			wantErr:          true,
			wantErrIs:        ErrInvalidDuration,
		},
		"only max-exec-time-seconds explicit plus sign": {
			maxExecVal:       "+10",
			hasMaxExec:       true,
			wantFromWalltime: false,
			wantErr:          true,
			wantErrIs:        ErrInvalidDuration,
		},
		"only max-exec-time-seconds empty": {
			maxExecVal:       "",
			hasMaxExec:       true,
			wantFromWalltime: false,
			wantErr:          true,
			wantErrIs:        ErrInvalidDuration,
		},
		"only max-exec-time-seconds duration syntax rejected": {
			maxExecVal:       "10h",
			hasMaxExec:       true,
			wantFromWalltime: false,
			wantErr:          true,
			wantErrIs:        ErrInvalidDuration,
		},
		"only max-exec-time-seconds whitespace rejected": {
			maxExecVal:       " 10 ",
			hasMaxExec:       true,
			wantFromWalltime: false,
			wantErr:          true,
			wantErrIs:        ErrInvalidDuration,
		},
		"both labels present with equivalent values rejected": {
			walltimeVal:      "1h",
			hasWalltime:      true,
			maxExecVal:       "3600",
			hasMaxExec:       true,
			wantFromWalltime: false,
			wantErr:          true,
			wantErrIs:        ErrDualLabelConflict,
		},
		"both labels present with differing values rejected": {
			walltimeVal:      "2h",
			hasWalltime:      true,
			maxExecVal:       "3600",
			hasMaxExec:       true,
			wantFromWalltime: false,
			wantErr:          true,
			wantErrIs:        ErrDualLabelConflict,
		},
		"both labels present even when empty or invalid rejected as conflict": {
			walltimeVal:      "",
			hasWalltime:      true,
			maxExecVal:       "invalid",
			hasMaxExec:       true,
			wantFromWalltime: false,
			wantErr:          true,
			wantErrIs:        ErrDualLabelConflict,
		},
	}

	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			gotSeconds, gotFromWalltime, err := ResolveWalltimeLabelValues(tc.walltimeVal, tc.hasWalltime, tc.maxExecVal, tc.hasMaxExec)
			if tc.wantErr {
				if err == nil {
					t.Fatalf("ResolveWalltimeLabelValues(%q, %v, %q, %v) = (%v, %v, nil); want error",
						tc.walltimeVal, tc.hasWalltime, tc.maxExecVal, tc.hasMaxExec, gotSeconds, gotFromWalltime)
				}
				if tc.wantErrIs != nil && !errors.Is(err, tc.wantErrIs) {
					t.Errorf("ResolveWalltimeLabelValues error = %v; want errors.Is(_, %v)", err, tc.wantErrIs)
				}
				if gotSeconds != nil {
					t.Errorf("ResolveWalltimeLabelValues returned non-nil seconds %d alongside error %v", *gotSeconds, err)
				}
				if gotFromWalltime != tc.wantFromWalltime {
					t.Errorf("ResolveWalltimeLabelValues fromWalltimeLabel = %v; want %v", gotFromWalltime, tc.wantFromWalltime)
				}
				return
			}
			if err != nil {
				t.Fatalf("ResolveWalltimeLabelValues(%q, %v, %q, %v) unexpected error: %v",
					tc.walltimeVal, tc.hasWalltime, tc.maxExecVal, tc.hasMaxExec, err)
			}
			if diff := cmp.Diff(tc.wantSeconds, gotSeconds); diff != "" {
				t.Errorf("ResolveWalltimeLabelValues seconds mismatch (-want +got):\n%s", diff)
			}
			if gotFromWalltime != tc.wantFromWalltime {
				t.Errorf("ResolveWalltimeLabelValues fromWalltimeLabel = %v; want %v", gotFromWalltime, tc.wantFromWalltime)
			}
		})
	}
}
