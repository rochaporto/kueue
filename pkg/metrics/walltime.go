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

package metrics

import (
	"github.com/prometheus/client_golang/prometheus"
	"sigs.k8s.io/controller-runtime/pkg/metrics"

	"sigs.k8s.io/kueue/pkg/constants"
)

var (
	// WorkloadWalltimeRemainingSeconds tracks the remaining execution time (in seconds)
	// for admitted workloads with a maximumExecutionTimeSeconds limit, powering Alertmanager
	// pre-expiry rules and dashboards.
	//
	// +metricsdoc:group=walltime
	// +metricsdoc:labels=namespace="the namespace of the Workload",localqueue="the name of the LocalQueue",clusterqueue="the name of the ClusterQueue",workload="the name of the Workload"
	WorkloadWalltimeRemainingSeconds = prometheus.NewGaugeVec(
		prometheus.GaugeOpts{
			Subsystem: constants.KueueName,
			Name:      "workload_walltime_remaining_seconds",
			Help:      "Remaining execution time in seconds for an admitted workload before walltime eviction.",
		},
		[]string{"namespace", "localqueue", "clusterqueue", "workload"},
	)

	// WalltimeInFlightCommittedResourceSeconds tracks live in-flight committed resource-seconds
	// (GrpTRESRunMins) per WalltimePolicy scope and resource.
	//
	// +metricsdoc:group=walltime
	// +metricsdoc:labels=scope="the canonical WalltimePolicy target scope key (for example `LocalQueue/team-a/h100`)",resource="the resource name"
	WalltimeInFlightCommittedResourceSeconds = prometheus.NewGaugeVec(
		prometheus.GaugeOpts{
			Subsystem: constants.KueueName,
			Name:      "walltime_inflight_committed_resource_seconds",
			Help:      "Live in-flight committed resource-seconds across admitted workloads for a WalltimePolicy scope and resource.",
		},
		[]string{"scope", "resource"},
	)

	// WalltimePolicyDecisionsTotal counts Audit and Enforce WalltimePolicy decisions
	// (defaults, rejections, conflicts, and in-flight holds).
	//
	// +metricsdoc:group=walltime
	// +metricsdoc:labels=policy="the name of the governing WalltimePolicy",mode="the enforcement mode (`Audit` or `Enforce`)",action="the decision action (`default`, `reject`, `warn`, `conflict`, or `hold`)",reason="the decision reason"
	WalltimePolicyDecisionsTotal = prometheus.NewCounterVec(
		prometheus.CounterOpts{
			Subsystem: constants.KueueName,
			Name:      "walltime_policy_decisions_total",
			Help:      "Total number of WalltimePolicy admission and scheduling decisions.",
		},
		[]string{"policy", "mode", "action", "reason"},
	)
)

// RegisterWalltimeMetrics registers KEP 1 walltime Prometheus metrics.
func RegisterWalltimeMetrics() {
	metrics.Registry.MustRegister(
		WorkloadWalltimeRemainingSeconds,
		WalltimeInFlightCommittedResourceSeconds,
		WalltimePolicyDecisionsTotal,
	)
}

// ReportWorkloadWalltimeRemaining sets the remaining walltime gauge for an admitted workload.
func ReportWorkloadWalltimeRemaining(namespace, localQueue, clusterQueue, workloadName string, remainingSeconds float64) {
	if remainingSeconds < 0 {
		remainingSeconds = 0
	}
	WorkloadWalltimeRemainingSeconds.WithLabelValues(namespace, localQueue, clusterQueue, workloadName).Set(remainingSeconds)
}

// ClearWorkloadWalltimeRemaining removes the remaining walltime gauge when a workload is no longer admitted.
func ClearWorkloadWalltimeRemaining(namespace, localQueue, clusterQueue, workloadName string) {
	WorkloadWalltimeRemainingSeconds.DeleteLabelValues(namespace, localQueue, clusterQueue, workloadName)
}

// ReportWalltimeInFlightCommitted updates the live in-flight committed resource-seconds gauge.
func ReportWalltimeInFlightCommitted(scope, resource string, committedSeconds float64) {
	if committedSeconds < 0 {
		committedSeconds = 0
	}
	WalltimeInFlightCommittedResourceSeconds.WithLabelValues(scope, resource).Set(committedSeconds)
}

// ReportWalltimePolicyDecision increments the walltime policy decision counter.
func ReportWalltimePolicyDecision(policy, mode, action, reason string) {
	WalltimePolicyDecisionsTotal.WithLabelValues(policy, mode, action, reason).Inc()
}
