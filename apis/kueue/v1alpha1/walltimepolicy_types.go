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

package v1alpha1

import (
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

// EnforcementMode controls whether a WalltimePolicy enforces limits or only audits them.
// +kubebuilder:validation:Enum=Audit;Enforce
type EnforcementMode string

const (
	// EnforcementModeAudit records metrics and emits admission warnings without
	// mutating maximumExecutionTimeSeconds or rejecting workloads.
	EnforcementModeAudit EnforcementMode = "Audit"

	// EnforcementModeEnforce defaults omitted walltimes and rejects workloads
	// exceeding effective duration, grace period, or per-job resource-time limits.
	EnforcementModeEnforce EnforcementMode = "Enforce"
)

// PartitionMaxOverridePolicy controls whether a WorkloadPriorityClass-scoped
// WalltimePolicy may override a ClusterQueue's duration.maxSeconds ceiling.
// +kubebuilder:validation:Enum=Never;Allow
type PartitionMaxOverridePolicy string

const (
	// PartitionMaxOverrideNever enforces the ClusterQueue duration.maxSeconds ceiling.
	PartitionMaxOverrideNever PartitionMaxOverridePolicy = "Never"

	// PartitionMaxOverrideAllow excludes the ClusterQueue duration.maxSeconds ceiling
	// from effective max calculation (Slurm OverPartQOS semantics).
	PartitionMaxOverrideAllow PartitionMaxOverridePolicy = "Allow"
)

// PolicyTargetKind identifies the Kueue API kind targeted by a WalltimePolicy.
// +kubebuilder:validation:Enum=Cohort;ClusterQueue;LocalQueue;WorkloadPriorityClass
type PolicyTargetKind string

const (
	// PolicyTargetKindCohort targets Cohort resources.
	PolicyTargetKindCohort PolicyTargetKind = "Cohort"

	// PolicyTargetKindClusterQueue targets ClusterQueue resources.
	PolicyTargetKindClusterQueue PolicyTargetKind = "ClusterQueue"

	// PolicyTargetKindLocalQueue targets LocalQueue resources.
	PolicyTargetKindLocalQueue PolicyTargetKind = "LocalQueue"

	// PolicyTargetKindWorkloadPriorityClass targets WorkloadPriorityClass resources.
	PolicyTargetKindWorkloadPriorityClass PolicyTargetKind = "WorkloadPriorityClass"
)

// PolicyTargetReference explicitly identifies a single target object for a WalltimePolicy.
type PolicyTargetReference struct {
	// kind is the Kueue API kind of the target resource.
	// +required
	Kind PolicyTargetKind `json:"kind"`

	// name is the name of the target resource.
	// +required
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=253
	Name string `json:"name"`

	// namespace is required when kind is LocalQueue; must be omitted for cluster-scoped kinds.
	// +optional
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=63
	Namespace *string `json:"namespace,omitempty"`
}

// PolicyTargetSelector selects one or more target resources of a given kind by label selector.
type PolicyTargetSelector struct {
	// kind is the Kueue API kind of the target resources to select.
	// +required
	Kind PolicyTargetKind `json:"kind"`

	// labelSelector selects target resources of the specified kind.
	// +required
	LabelSelector metav1.LabelSelector `json:"labelSelector"`
}

// ResourceTimeLimit pairs a resource name with a resource-time ceiling in resource-seconds.
type ResourceTimeLimit struct {
	// name is the Kubernetes resource name (e.g., nvidia.com/gpu, cpu).
	// +required
	Name corev1.ResourceName `json:"name"`

	// limitSeconds is the resource-time ceiling in resource-seconds (e.g., 1382400 for 384 GPU-hours).
	// +required
	// +kubebuilder:validation:Minimum=1
	LimitSeconds int64 `json:"limitSeconds"`
}

// DurationLimits defines execution time defaults, ceilings, grace period validation,
// pre-expiry warning lead times, and partition-max override semantics.
type DurationLimits struct {
	// defaultSeconds is the execution time in seconds injected when a workload omits walltime
	// (Slurm DefaultTime). Emits a Kubernetes AdmissionResponse warning when applied
	// (skipped in Audit mode).
	// +optional
	// +kubebuilder:validation:Minimum=1
	DefaultSeconds *int32 `json:"defaultSeconds,omitempty"`

	// maxSeconds is the maximum allowed execution time in seconds (Slurm MaxTime / MaxWall).
	// +optional
	// +kubebuilder:validation:Minimum=1
	MaxSeconds *int32 `json:"maxSeconds,omitempty"`

	// gracePeriodSeconds is a validating ceiling in seconds on PodSpec.terminationGracePeriodSeconds
	// (never mutates user PodSpecs; Slurm OverTimeLimit).
	// +optional
	// +kubebuilder:validation:Minimum=1
	GracePeriodSeconds *int32 `json:"gracePeriodSeconds,omitempty"`

	// warningLeadTimeSeconds triggers pre-expiry Kubernetes Warning Events (WalltimeExpiringSoon)
	// this many seconds before expiry (paired with Prometheus kueue_workload_walltime_remaining_seconds).
	// +optional
	// +kubebuilder:validation:Minimum=1
	WarningLeadTimeSeconds *int32 `json:"warningLeadTimeSeconds,omitempty"`

	// overridePartitionMax controls whether a WorkloadPriorityClass-scoped policy may override
	// the ClusterQueue's duration.maxSeconds (Slurm OverPartQOS). "Allow" is only valid for
	// WorkloadPriorityClass.
	// +optional
	// +kubebuilder:default=Never
	OverridePartitionMax *PartitionMaxOverridePolicy `json:"overridePartitionMax,omitempty"`
}

// WalltimePolicySpec defines the desired state of WalltimePolicy.
// +kubebuilder:validation:XValidation:rule="has(self.targetRef) != has(self.targetSelector)",message="exactly one of targetRef or targetSelector must be set"
type WalltimePolicySpec struct {
	// enforcementMode controls whether this policy enforces limits or runs in non-destructive Audit mode.
	// +kubebuilder:default=Enforce
	// +optional
	EnforcementMode *EnforcementMode `json:"enforcementMode,omitempty"`

	// targetRef explicitly targets a single Cohort, ClusterQueue, LocalQueue, or WorkloadPriorityClass.
	// Mutually exclusive with targetSelector.
	// +optional
	TargetRef *PolicyTargetReference `json:"targetRef,omitempty"`

	// targetSelector targets Cohort, ClusterQueue, LocalQueue, or WorkloadPriorityClass resources
	// matching the labelSelector. Mutually exclusive with targetRef.
	// +optional
	TargetSelector *PolicyTargetSelector `json:"targetSelector,omitempty"`

	// duration configures walltime defaults, maximums, grace period ceilings, warning lead times,
	// and partition-max overrides.
	// +optional
	Duration *DurationLimits `json:"duration,omitempty"`

	// maxPerJob caps the product of requested resource quantity and requested walltime for a single
	// workload (Slurm MaxTRESMinsPerJob).
	// +optional
	// +listType=map
	// +listMapKey=name
	// +kubebuilder:validation:MaxItems=64
	MaxPerJob []ResourceTimeLimit `json:"maxPerJob,omitempty"`

	// inFlightLimit caps the sum of (requested_TRES * remaining_walltime) across all
	// currently in-flight (QuotaReserved or Admitted) workloads in each matched target scope
	// (Slurm GrpTRESRunMins).
	// Evaluated in Kueue's core admission loop before QuotaReserved; non-preempting in v1.
	// The WalltimePolicy validating webhook requires duration.defaultSeconds when set.
	// +optional
	// +listType=map
	// +listMapKey=name
	// +kubebuilder:validation:MaxItems=64
	InFlightLimit []ResourceTimeLimit `json:"inFlightLimit,omitempty"`
}

// WalltimePolicyStatus defines the observed state of WalltimePolicy.
type WalltimePolicyStatus struct {
	// conditions hold the latest available observations of the WalltimePolicy's current state.
	// +optional
	// +listType=map
	// +listMapKey=type
	// +patchStrategy=merge
	// +patchMergeKey=type
	// +kubebuilder:validation:MaxItems=16
	Conditions []metav1.Condition `json:"conditions,omitempty" patchStrategy:"merge" patchMergeKey:"type"`

	// matchedTargets is the number of target objects currently matched by this policy.
	// +optional
	// +kubebuilder:validation:Minimum=0
	MatchedTargets *int32 `json:"matchedTargets,omitempty"`

	// conflictingTargets lists target object keys (e.g., "<name>" or "<namespace>/<name>")
	// matched by both this policy and at least one other WalltimePolicy.
	// +optional
	// +listType=atomic
	// +kubebuilder:validation:MaxItems=256
	// +kubebuilder:validation:items:MaxLength=317
	ConflictingTargets []string `json:"conflictingTargets,omitempty"`
}

const (
	// WalltimePolicyConditionPolicyConflict indicates whether this WalltimePolicy
	// conflicts with another WalltimePolicy targeting the same object.
	WalltimePolicyConditionPolicyConflict string = "PolicyConflict"

	// WalltimePolicyReasonOverlappingTarget indicates that one or more targets matched
	// by this WalltimePolicy are also matched by another WalltimePolicy.
	WalltimePolicyReasonOverlappingTarget string = "OverlappingTarget"

	// WalltimePolicyReasonNoConflict indicates that no targets matched by this
	// WalltimePolicy overlap with another WalltimePolicy.
	WalltimePolicyReasonNoConflict string = "NoConflict"
)

// +genclient
// +genclient:nonNamespaced
// +kubebuilder:object:root=true
// +kubebuilder:storageversion
// +kubebuilder:subresource:status
// +kubebuilder:resource:scope=Cluster,shortName={wp}
// +kubebuilder:printcolumn:name="Mode",JSONPath=".spec.enforcementMode",type="string",description="Enforcement mode of the walltime policy"
// +kubebuilder:printcolumn:name="Matched Targets",JSONPath=".status.matchedTargets",type="integer",description="Number of targets matched by this policy"
// +kubebuilder:printcolumn:name="Conflict",JSONPath=".status.conditions[?(@.type=='PolicyConflict')].status",type="string",description="Whether this policy conflicts with another policy"
// +kubebuilder:printcolumn:name="Age",JSONPath=".metadata.creationTimestamp",type="date",description="Time this walltime policy was created"

// WalltimePolicy is the Schema for the walltimepolicies API.
type WalltimePolicy struct {
	metav1.TypeMeta   `json:",inline"`
	metav1.ObjectMeta `json:"metadata,omitempty"`

	Spec   WalltimePolicySpec   `json:"spec,omitempty"`
	Status WalltimePolicyStatus `json:"status,omitempty"`
}

// +kubebuilder:object:root=true

// WalltimePolicyList contains a list of WalltimePolicy.
type WalltimePolicyList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitempty"`
	Items           []WalltimePolicy `json:"items"`
}

func init() {
	SchemeBuilder.Register(&WalltimePolicy{}, &WalltimePolicyList{})
}
