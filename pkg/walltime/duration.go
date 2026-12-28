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
	"errors"
	"fmt"
	"math"
	"strconv"
	"strings"
	"time"
	"unicode"

	"sigs.k8s.io/controller-runtime/pkg/client"

	controllerconstants "sigs.k8s.io/kueue/pkg/controller/constants"
)

var (
	// ErrDualWalltimeLabels is returned when both kueue.x-k8s.io/walltime and
	// kueue.x-k8s.io/max-exec-time-seconds are present on the same object.
	ErrDualWalltimeLabels = errors.New("cannot set both kueue.x-k8s.io/walltime and kueue.x-k8s.io/max-exec-time-seconds")
)

// ParseWalltimeDuration parses a human-readable walltime duration string supporting
// "d" (days = 24h), "h" (hours), "m" (minutes), and "s" (seconds) suffixes, e.g.
// "10h", "3d", "1h30m", "2d12h". It returns the total duration in whole seconds
// validated to fit in a positive int32.
func ParseWalltimeDuration(raw string) (int32, error) {
	s := strings.TrimSpace(raw)
	if s == "" {
		return 0, errors.New("walltime duration must not be empty")
	}
	if strings.HasPrefix(s, "-") {
		return 0, fmt.Errorf("walltime duration %q must be greater than 0", raw)
	}
	s = strings.TrimPrefix(s, "+")

	var totalSeconds int64
	seenUnit := false
	i := 0
	for i < len(s) {
		numStart := i
		for i < len(s) && unicode.IsDigit(rune(s[i])) {
			i++
		}
		if i == numStart {
			return 0, fmt.Errorf("invalid walltime duration %q: expected number at position %d", raw, i)
		}
		val, err := strconv.ParseInt(s[numStart:i], 10, 64)
		if err != nil {
			return 0, fmt.Errorf("invalid walltime duration %q: %w", raw, err)
		}
		if i >= len(s) {
			return 0, fmt.Errorf("invalid walltime duration %q: missing unit suffix (supported: d, h, m, s)", raw)
		}
		unit := s[i]
		i++

		var mult int64
		switch unit {
		case 'd':
			mult = 86400
		case 'h':
			mult = 3600
		case 'm':
			mult = 60
		case 's':
			mult = 1
		default:
			return 0, fmt.Errorf("invalid walltime duration %q: unsupported unit %q (supported: d, h, m, s)", raw, string(unit))
		}
		if val > math.MaxInt64/mult {
			return 0, fmt.Errorf("walltime duration %q exceeds maximum supported int32 seconds (%d)", raw, math.MaxInt32)
		}
		part := val * mult
		if totalSeconds > math.MaxInt64-part {
			return 0, fmt.Errorf("walltime duration %q exceeds maximum supported int32 seconds (%d)", raw, math.MaxInt32)
		}
		totalSeconds += part
		seenUnit = true
	}

	if !seenUnit || totalSeconds <= 0 {
		return 0, fmt.Errorf("walltime duration %q must be greater than 0", raw)
	}
	if totalSeconds > math.MaxInt32 {
		return 0, fmt.Errorf("walltime duration %q (%ds) exceeds maximum supported int32 seconds (%d)", raw, totalSeconds, math.MaxInt32)
	}
	return int32(totalSeconds), nil
}

// FormatDuration formats a time.Duration into a concise human-readable string
// (e.g., "4h", "48h", "1h30m", "5m", "90s").
func FormatDuration(d time.Duration) string {
	if d <= 0 {
		return "0s"
	}
	totalSecs := int64(d / time.Second)
	if totalSecs == 0 {
		return d.String()
	}
	hours := totalSecs / 3600
	mins := (totalSecs % 3600) / 60
	secs := totalSecs % 60

	var b strings.Builder
	if hours > 0 {
		fmt.Fprintf(&b, "%dh", hours)
	}
	if mins > 0 {
		fmt.Fprintf(&b, "%dm", mins)
	}
	if secs > 0 || b.Len() == 0 {
		fmt.Fprintf(&b, "%ds", secs)
	}
	return b.String()
}

// ParseObjectWalltimeLabels parses walltime labels on an object.
// It rejects objects that specify both kueue.x-k8s.io/walltime and
// kueue.x-k8s.io/max-exec-time-seconds to prevent ambiguity.
func ParseObjectWalltimeLabels(obj client.Object) (seconds *int32, sourceLabel string, err error) {
	labels := obj.GetLabels()
	walltimeStr, hasWalltime := labels[controllerconstants.WalltimeLabel]
	maxExecStr, hasMaxExec := labels[controllerconstants.MaxExecTimeSecondsLabel]

	if hasWalltime && hasMaxExec {
		return nil, controllerconstants.WalltimeLabel, ErrDualWalltimeLabels
	}
	if hasWalltime {
		v, err := ParseWalltimeDuration(walltimeStr)
		if err != nil {
			return nil, controllerconstants.WalltimeLabel, err
		}
		return &v, controllerconstants.WalltimeLabel, nil
	}
	if hasMaxExec {
		v, err := strconv.ParseInt(maxExecStr, 10, 64)
		if err != nil {
			return nil, controllerconstants.MaxExecTimeSecondsLabel, err
		}
		if v <= 0 {
			return nil, controllerconstants.MaxExecTimeSecondsLabel, errors.New("should be greater than 0")
		}
		if v > math.MaxInt32 {
			return nil, controllerconstants.MaxExecTimeSecondsLabel, fmt.Errorf("should be less than or equal to %d", math.MaxInt32)
		}
		res := int32(v)
		return &res, controllerconstants.MaxExecTimeSecondsLabel, nil
	}
	return nil, "", nil
}
