/*
Copyright 2023 The Kubernetes Authors.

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

package features

import (
	"testing"

	utilfeature "k8s.io/apiserver/pkg/util/feature"
	"k8s.io/component-base/featuregate"
	featuregatetesting "k8s.io/component-base/featuregate/testing"
)

func TestFeatureGate(t *testing.T) {
	featuregatetesting.SetFeatureGateDuringTest(t, utilfeature.DefaultFeatureGate, QueueVisibility, true)

	if !utilfeature.DefaultFeatureGate.Enabled(PartialAdmission) {
		t.Error("feature gate should be enabled")
	}
}

func TestWalltimePolicyFeatureGateDefault(t *testing.T) {
	spec, ok := defaultFeatureGates[WalltimePolicy]
	if !ok {
		t.Fatalf("feature gate %q is not registered in defaultFeatureGates", WalltimePolicy)
	}
	if spec.PreRelease != featuregate.Alpha {
		t.Errorf("WalltimePolicy PreRelease = %q, want %q", spec.PreRelease, featuregate.Alpha)
	}
	if spec.Default {
		t.Errorf("WalltimePolicy Default = %v, want false", spec.Default)
	}
	if Enabled(WalltimePolicy) {
		t.Error("WalltimePolicy should be disabled by default")
	}

	t.Run("can be enabled via SetFeatureGateDuringTest", func(t *testing.T) {
		SetFeatureGateDuringTest(t, WalltimePolicy, true)
		if !Enabled(WalltimePolicy) {
			t.Error("WalltimePolicy should be enabled during test override")
		}
	})

	if Enabled(WalltimePolicy) {
		t.Error("WalltimePolicy should return to disabled after subtest cleanup")
	}
}
