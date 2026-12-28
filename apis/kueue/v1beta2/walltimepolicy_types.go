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

package v1beta2

import (
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

// EnforcementMode defines how a WalltimePolicy is evaluated.
// +kubebuilder:validation:Enum=Audit;Enforce
type EnforcementMode string

const (
	// EnforcementModeAudit records metrics and admission warnings without mutating
	// workloads, rejecting admissions, or blocking scheduling.
	EnforcementModeAudit EnforcementMode = "Audit"

	// EnforcementModeEnforce actively defaults, validates, and enforces limits.
	EnforcementModeEnforce EnforcementMode = "Enforce"
)

// PartitionMaxOverridePolicy controls whether a WorkloadPriorityClass-scoped
// policy may override the ClusterQueue's maximum execution time (Slurm OverPartQOS).
// +kubebuilder:validation:Enum=Never;Allow
type PartitionMaxOverridePolicy string

const (
	// PartitionMaxOverrideNever keeps the ClusterQueue max duration in the effective min calculation.
	PartitionMaxOverrideNever PartitionMaxOverridePolicy = "Never"

	// PartitionMaxOverrideAllow excludes the ClusterQueue max duration when this QoS policy matches.
	PartitionMaxOverrideAllow PartitionMaxOverridePolicy = "Allow"
)

// PolicyTargetKind identifies the kind of Kueue object targeted by a WalltimePolicy.
// +kubebuilder:validation:Enum=Cohort;ClusterQueue;LocalQueue;WorkloadPriorityClass
type PolicyTargetKind string

const (
	PolicyTargetKindCohort                PolicyTargetKind = "Cohort"
	PolicyTargetKindClusterQueue          PolicyTargetKind = "ClusterQueue"
	PolicyTargetKindLocalQueue            PolicyTargetKind = "LocalQueue"
	PolicyTargetKindWorkloadPriorityClass PolicyTargetKind = "WorkloadPriorityClass"
)

const (
	// WalltimePolicyActive indicates whether the WalltimePolicy is valid and active.
	WalltimePolicyActive = "Active"

	// WalltimePolicyConflict indicates that another WalltimePolicy targets the same
	// object at the same hierarchy tier.
	WalltimePolicyConflict = "PolicyConflict"
)

// PolicyTargetReference identifies a single target object for a WalltimePolicy.
type PolicyTargetReference struct {
	// kind is the kind of the target object: Cohort, ClusterQueue, LocalQueue, or WorkloadPriorityClass.
	// +required
	Kind PolicyTargetKind `json:"kind,omitempty"`

	// name is the name of the target object.
	// +required
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=253
	Name string `json:"name"`

	// namespace is the namespace of the target object. Required when kind is LocalQueue;
	// must be omitted for cluster-scoped kinds.
	// +optional
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=63
	Namespace *string `json:"namespace,omitempty"`
}

// PolicyTargetSelector selects multiple target objects of a given kind by labels.
type PolicyTargetSelector struct {
	// kind is the kind of the target objects: Cohort, ClusterQueue, LocalQueue, or WorkloadPriorityClass.
	// +required
	Kind PolicyTargetKind `json:"kind,omitempty"`

	// labelSelector selects target objects matching the label selector.
	// +required
	LabelSelector metav1.LabelSelector `json:"labelSelector,omitempty"`
}

// ResourceTimeLimit pairs a resource name with a resource-time budget in resource-seconds.
type ResourceTimeLimit struct {
	// name is the name of the resource (e.g., "nvidia.com/gpu").
	// +required
	Name corev1.ResourceName `json:"name"`

	// limitSeconds is the resource-time ceiling in resource-seconds (e.g., 1382400 for 384 GPU-hours).
	// +required
	// +kubebuilder:validation:Minimum=1
	LimitSeconds int64 `json:"limitSeconds,omitempty"`
}

// DurationLimits bounds per-workload execution duration (in seconds) and configures pre-expiry notifications.
type DurationLimits struct {
	// defaultSeconds is the execution time in seconds injected when a workload omits walltime (Slurm DefaultTime).
	// Emits a Kubernetes AdmissionResponse warning when applied (skipped in Audit mode).
	// +optional
	// +kubebuilder:validation:Minimum=1
	DefaultSeconds *int32 `json:"defaultSeconds,omitempty"`

	// maxSeconds is the maximum allowed execution time in seconds (Slurm MaxTime / MaxWall).
	// +optional
	// +kubebuilder:validation:Minimum=1
	MaxSeconds *int32 `json:"maxSeconds,omitempty"`

	// gracePeriodSeconds defines a validating ceiling in seconds on PodSpec.terminationGracePeriodSeconds
	// (never mutates user PodSpecs; Slurm OverTimeLimit).
	// +optional
	// +kubebuilder:validation:Minimum=1
	GracePeriodSeconds *int32 `json:"gracePeriodSeconds,omitempty"`

	// warningLeadTimeSeconds triggers pre-expiry Kubernetes Warning Events (WalltimeExpiringSoon)
	// this many seconds before expiry.
	// +optional
	// +kubebuilder:validation:Minimum=1
	WarningLeadTimeSeconds *int32 `json:"warningLeadTimeSeconds,omitempty"`

	// overridePartitionMax controls whether a WorkloadPriorityClass-scoped policy may override
	// the ClusterQueue's duration.maxSeconds (Slurm OverPartQOS).
	// Setting "Allow" is only valid when the policy targets WorkloadPriorityClass.
	// +optional
	// +kubebuilder:default=Never
	OverridePartitionMax *PartitionMaxOverridePolicy `json:"overridePartitionMax,omitempty"`
}

// WalltimePolicySpec defines the desired state of WalltimePolicy.
// +kubebuilder:validation:XValidation:rule="has(self.targetRef) != has(self.targetSelector)",message="exactly one of targetRef or targetSelector must be set"
type WalltimePolicySpec struct {
	// enforcementMode controls whether violations are logged/metered only ("Audit" — strictly
	// non-destructive: no defaulting mutation, no rejection, no inFlightLimit block)
	// or actively enforced ("Enforce"). Defaults to "Enforce".
	// +kubebuilder:default=Enforce
	// +optional
	EnforcementMode *EnforcementMode `json:"enforcementMode,omitempty"`

	// targetRef identifies a single Cohort, ClusterQueue, LocalQueue, or WorkloadPriorityClass.
	// Exactly one of targetRef or targetSelector must be set.
	// +optional
	TargetRef *PolicyTargetReference `json:"targetRef,omitempty"`

	// targetSelector selects multiple objects of a given kind via labelSelector (e.g., all
	// LocalQueues with tier=standard). Limits such as inFlightLimit apply independently per
	// matched object. Any overlapping match sets a PolicyConflict condition and fails closed.
	// +optional
	TargetSelector *PolicyTargetSelector `json:"targetSelector,omitempty"`

	// duration bounds per-workload execution time (maximumExecutionTimeSeconds)
	// and configures pre-expiry warning lead times.
	// +optional
	Duration *DurationLimits `json:"duration,omitempty"`

	// maxPerJob caps the product of requested resource quantity and requested walltime
	// for a single workload (Slurm MaxTRESMinsPerJob).
	// +optional
	// +listType=map
	// +listMapKey=name
	// +kubebuilder:validation:MaxItems=64
	MaxPerJob []ResourceTimeLimit `json:"maxPerJob,omitempty"`

	// inFlightLimit caps the sum of (requested_TRES * remaining_walltime) across all
	// currently Admitted workloads in each matched target scope (Slurm GrpTRESRunMins).
	// Evaluated in Kueue's core admission loop before QuotaReserved; non-preempting in v1.
	// +optional
	// +listType=map
	// +listMapKey=name
	// +kubebuilder:validation:MaxItems=64
	InFlightLimit []ResourceTimeLimit `json:"inFlightLimit,omitempty"`
}

// WalltimePolicyStatus defines the observed state of WalltimePolicy.
type WalltimePolicyStatus struct {
	// conditions hold the latest available observations of the WalltimePolicy's state.
	// +optional
	// +listType=map
	// +listMapKey=type
	// +kubebuilder:validation:MaxItems=16
	Conditions []metav1.Condition `json:"conditions,omitempty"`

	// matchedTargets is the number of target objects currently matched by this policy.
	// +optional
	// +kubebuilder:validation:Minimum=0
	MatchedTargets *int32 `json:"matchedTargets,omitempty"`

	// conflictingTargets lists canonical target keys (e.g., "LocalQueue/team-a/h100")
	// where another WalltimePolicy also matches the same target object.
	// +optional
	// +listType=atomic
	// +kubebuilder:validation:MaxItems=256
	// +kubebuilder:validation:items:MaxLength=317
	ConflictingTargets []string `json:"conflictingTargets,omitempty"`
}

// +genclient
// +genclient:nonNamespaced
// +kubebuilder:object:root=true
// +kubebuilder:storageversion
// +kubebuilder:subresource:status
// +kubebuilder:resource:scope=Cluster,shortName={wp,wtp}
// +kubebuilder:printcolumn:name="Mode",JSONPath=".spec.enforcementMode",type=string,description="Enforcement mode (Audit or Enforce)"
// +kubebuilder:printcolumn:name="Matched",JSONPath=".status.matchedTargets",type=integer,description="Number of matched target objects"
// +kubebuilder:printcolumn:name="Age",JSONPath=".metadata.creationTimestamp",type=date

// WalltimePolicy is the Schema for the walltimepolicies API.
type WalltimePolicy struct {
	metav1.TypeMeta `json:",inline"`

	// metadata is the metadata of the WalltimePolicy.
	// +optional
	metav1.ObjectMeta `json:"metadata,omitempty"`

	// spec is the specification of the WalltimePolicy.
	// +optional
	Spec WalltimePolicySpec `json:"spec,omitempty"`

	// status is the status of the WalltimePolicy.
	// +optional
	Status WalltimePolicyStatus `json:"status,omitempty"`
}

// +kubebuilder:object:root=true

// WalltimePolicyList contains a list of WalltimePolicy.
type WalltimePolicyList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitempty"`
	Items           []WalltimePolicy `json:"items"`
}
