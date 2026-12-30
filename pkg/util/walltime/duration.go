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
	"fmt"
	"math"
	"strconv"
	"strings"
)

const (
	// WalltimeLabel is the label key for human-readable walltime durations (e.g., "10h", "3d", "1h30m").
	WalltimeLabel = "kueue.x-k8s.io/walltime"

	// MaxExecTimeSecondsLabel is the label key for integer-seconds maximum execution time.
	MaxExecTimeSecondsLabel = "kueue.x-k8s.io/max-exec-time-seconds"

	secondsPerMinute int64 = 60
	secondsPerHour   int64 = 60 * secondsPerMinute
	secondsPerDay    int64 = 24 * secondsPerHour
)

var (
	// ErrInvalidDuration indicates a malformed, empty, zero, or non-positive walltime duration.
	ErrInvalidDuration = errors.New("invalid walltime duration")

	// ErrDurationOverflow indicates a walltime duration exceeds math.MaxInt32 seconds.
	ErrDurationOverflow = errors.New("walltime duration overflow")

	// ErrDualLabelConflict indicates both kueue.x-k8s.io/walltime and
	// kueue.x-k8s.io/max-exec-time-seconds are present on the same object.
	ErrDualLabelConflict = errors.New("cannot specify both kueue.x-k8s.io/walltime and kueue.x-k8s.io/max-exec-time-seconds")
)

func unitMultiplierAndRank(unit byte) (multiplier int64, rank int, ok bool) {
	switch unit {
	case 'd':
		return secondsPerDay, 0, true
	case 'h':
		return secondsPerHour, 1, true
	case 'm':
		return secondsPerMinute, 2, true
	case 's':
		return 1, 3, true
	default:
		return 0, 0, false
	}
}

// ParseDuration parses a human-readable positive walltime duration string
// supporting combined descending d/h/m/s units (e.g., "10h", "3d", "1h30m",
// "45m", "90s") into positive int32 seconds.
//
// It rejects empty strings, whitespace, explicit signs (+/-), fractional
// values, missing/unknown/duplicate/out-of-order units, zero durations, and
// values exceeding math.MaxInt32 seconds.
func ParseDuration(raw string) (int32, error) {
	if raw == "" {
		return 0, fmt.Errorf("%w: duration must not be empty", ErrInvalidDuration)
	}
	if raw[0] == '-' {
		return 0, fmt.Errorf("%w: duration %q must be positive", ErrInvalidDuration, raw)
	}

	var total int64
	lastRank := -1
	i := 0
	for i < len(raw) {
		digitStart := i
		for i < len(raw) && raw[i] >= '0' && raw[i] <= '9' {
			i++
		}
		if i == digitStart {
			return 0, fmt.Errorf("%w: invalid duration %q: expected digits at position %d", ErrInvalidDuration, raw, i)
		}
		if i >= len(raw) {
			return 0, fmt.Errorf("%w: invalid duration %q: missing unit suffix", ErrInvalidDuration, raw)
		}

		unit := raw[i]
		i++

		if unit == '.' {
			return 0, fmt.Errorf("%w: invalid duration %q: fractional values are not supported", ErrInvalidDuration, raw)
		}
		mult, rank, ok := unitMultiplierAndRank(unit)
		if !ok {
			return 0, fmt.Errorf("%w: invalid duration %q: unsupported unit %q (expected d, h, m, or s)", ErrInvalidDuration, raw, string(unit))
		}
		if rank <= lastRank {
			return 0, fmt.Errorf("%w: invalid duration %q: unit %q is duplicated or out of order (expected descending d, h, m, s)", ErrInvalidDuration, raw, string(unit))
		}
		lastRank = rank

		// Check against the remaining int32 budget before each decimal shift so
		// neither val nor val*mult can overflow int64 or exceed math.MaxInt32.
		maxVal := (int64(math.MaxInt32) - total) / mult
		var val int64
		for j := digitStart; j < i-1; j++ {
			digit := int64(raw[j] - '0')
			if digit > maxVal || val > (maxVal-digit)/10 {
				return 0, fmt.Errorf("%w: duration %q exceeds maximum int32 seconds (%d)", ErrDurationOverflow, raw, math.MaxInt32)
			}
			val = val*10 + digit
		}
		total += val * mult
	}

	if total <= 0 {
		return 0, fmt.Errorf("%w: duration %q must be greater than 0", ErrInvalidDuration, raw)
	}
	return int32(total), nil
}

// ResolveWalltimeLabelValues resolves walltime seconds from the
// kueue.x-k8s.io/walltime and kueue.x-k8s.io/max-exec-time-seconds label values.
//
// Resolution rules:
//   - If both labels are present, returns (nil, false, ErrDualLabelConflict).
//   - If neither label is present, returns (nil, false, nil).
//   - If only kueue.x-k8s.io/walltime is present, parses walltimeVal with
//     ParseDuration and returns (&seconds, true, nil) on success or (nil, true, err)
//     on parse failure.
//   - If only kueue.x-k8s.io/max-exec-time-seconds is present, parses maxExecVal
//     as a strictly positive base-10 int32 integer and returns (&seconds, false, nil)
//     on success or (nil, false, err) on parse failure.
func ResolveWalltimeLabelValues(walltimeVal string, hasWalltime bool, maxExecVal string, hasMaxExec bool) (seconds *int32, fromWalltimeLabel bool, err error) {
	if hasWalltime && hasMaxExec {
		return nil, false, ErrDualLabelConflict
	}
	if !hasWalltime && !hasMaxExec {
		return nil, false, nil
	}
	if hasWalltime {
		parsed, err := ParseDuration(walltimeVal)
		if err != nil {
			return nil, true, fmt.Errorf("invalid %s label value %q: %w", WalltimeLabel, walltimeVal, err)
		}
		return &parsed, true, nil
	}

	parsed, err := parseMaxExecSeconds(maxExecVal)
	if err != nil {
		return nil, false, fmt.Errorf("invalid %s label value %q: %w", MaxExecTimeSecondsLabel, maxExecVal, err)
	}
	return &parsed, false, nil
}

func parseMaxExecSeconds(raw string) (int32, error) {
	if raw == "" {
		return 0, fmt.Errorf("%w: value must not be empty", ErrInvalidDuration)
	}
	if strings.HasPrefix(raw, "+") {
		return 0, fmt.Errorf("%w: explicit '+' sign is not allowed", ErrInvalidDuration)
	}

	v, err := strconv.ParseInt(raw, 10, 32)
	if err != nil {
		if errors.Is(err, strconv.ErrRange) {
			if strings.HasPrefix(raw, "-") {
				return 0, fmt.Errorf("%w: value must be greater than 0", ErrInvalidDuration)
			}
			return 0, fmt.Errorf("%w: value exceeds maximum int32 seconds (%d)", ErrDurationOverflow, math.MaxInt32)
		}
		return 0, fmt.Errorf("%w: %v", ErrInvalidDuration, err)
	}
	if v <= 0 {
		return 0, fmt.Errorf("%w: value must be greater than 0", ErrInvalidDuration)
	}
	return int32(v), nil
}
