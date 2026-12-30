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
	"time"

	kueue "sigs.k8s.io/kueue/apis/kueue/v1beta1"
)

func TestInFlightWalltimeConstants(t *testing.T) {
	if got, want := InFlightWalltimeLimitExceeded, "InFlightWalltimeLimitExceeded"; got != want {
		t.Errorf("InFlightWalltimeLimitExceeded = %q, want %q", got, want)
	}
	if got, want := InFlightWalltimeLimitExceeded, kueue.WorkloadReasonInFlightWalltimeLimitExceeded; got != want {
		t.Errorf("InFlightWalltimeLimitExceeded = %q, want v1beta1 reason %q", got, want)
	}
	if got, want := DefaultInFlightBurnDownMinRequeueInterval, 30*time.Second; got != want {
		t.Errorf("DefaultInFlightBurnDownMinRequeueInterval = %v, want %v", got, want)
	}
}
