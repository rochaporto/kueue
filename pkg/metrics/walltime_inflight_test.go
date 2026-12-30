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

package metrics

import (
	"testing"

	"github.com/prometheus/client_golang/prometheus/testutil"
)

func TestWalltimeInFlightCommittedResourceSecondsMetric(t *testing.T) {
	WalltimeInFlightCommittedResourceSeconds.Reset()
	t.Cleanup(WalltimeInFlightCommittedResourceSeconds.Reset)

	ReportWalltimeInFlightCommittedResourceSeconds("LocalQueue", "team-ml/h100", "nvidia.com/gpu", 14400)
	ReportWalltimeInFlightCommittedResourceSeconds("LocalQueue", "team-ml/h100", "cpu", 7200)
	ReportWalltimeInFlightCommittedResourceSeconds("ClusterQueue", "gpu-cq", "nvidia.com/gpu", 28800)

	if got := testutil.ToFloat64(WalltimeInFlightCommittedResourceSeconds.WithLabelValues("LocalQueue", "team-ml/h100", "nvidia.com/gpu")); got != 14400 {
		t.Fatalf("LocalQueue GPU gauge = %v, want 14400", got)
	}
	if got := testutil.ToFloat64(WalltimeInFlightCommittedResourceSeconds.WithLabelValues("ClusterQueue", "gpu-cq", "nvidia.com/gpu")); got != 28800 {
		t.Fatalf("ClusterQueue GPU gauge = %v, want 28800", got)
	}
	if got := testutil.CollectAndCount(WalltimeInFlightCommittedResourceSeconds); got != 3 {
		t.Fatalf("CollectAndCount = %d, want 3", got)
	}

	ClearWalltimeInFlightCommittedResource("LocalQueue", "team-ml/h100", "cpu")
	if got := testutil.CollectAndCount(WalltimeInFlightCommittedResourceSeconds); got != 2 {
		t.Fatalf("CollectAndCount after resource clear = %d, want 2", got)
	}

	ClearWalltimeInFlightCommittedScope("LocalQueue", "team-ml/h100")
	if got := testutil.CollectAndCount(WalltimeInFlightCommittedResourceSeconds); got != 1 {
		t.Fatalf("CollectAndCount after scope clear = %d, want 1", got)
	}
}
