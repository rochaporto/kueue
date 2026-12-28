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
	Kind PolicyTargetKind `json:"kind"`

	// name is the name of the target object.
	// +required
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=253
	Name string `json:"name"`

	// namespace is the namespace of the target object. Required when kind is LocalQueue;
	// must be empty for cluster-scoped kinds.
	// +optional
	// +kubebuilder:validation:MaxLength=63
	Namespace string `json:"namespace,omitempty"`
}

// PolicyTargetSelector selects multiple target objects of a given kind by labels.
type PolicyTargetSelector struct {
	// kind is the kind of the target objects: Cohort, ClusterQueue, LocalQueue, or WorkloadPriorityClass.
	// +required
	Kind PolicyTargetKind `json:"kind"`

	// matchLabels selects target objects matching all specified key-value pairs.
	// +required
	// +kubebuilder:validation:MinProperties=1
	MatchLabels map[string]string `json:"matchLabels"`
}

// DurationLimits bounds per-workload execution duration and configures pre-expiry notifications.
type DurationLimits struct {
	// default is the execution time injected when a workload omits walltime (Slurm DefaultTime).
	// Emits a Kubernetes AdmissionResponse warning when applied (skipped in Audit mode).
	// +optional
	Default *metav1.Duration `json:"default,omitempty"`

	// max is the maximum allowed execution time (Slurm MaxTime / MaxWall).
	// +optional
	Max *metav1.Duration `json:"max,omitempty"`

	// gracePeriod defines a validating ceiling on PodSpec.terminationGracePeriodSeconds
	// (never mutates user PodSpecs; Slurm OverTimeLimit).
	// +optional
	GracePeriod *metav1.Duration `json:"gracePeriod,omitempty"`

	// warningLeadTime triggers pre-expiry Kubernetes Warning Events (WalltimeExpiringSoon)
	// this long before expiry.
	// +optional
	WarningLeadTime *metav1.Duration `json:"warningLeadTime,omitempty"`

	// overridePartitionMax allows a WorkloadPriorityClass-scoped policy to override
	// the ClusterQueue's Duration.Max (Slurm OverPartQOS).
	// Only valid when the policy targets WorkloadPriorityClass.
	// +optional
	OverridePartitionMax bool `json:"overridePartitionMax,omitempty"`
}

// WalltimePolicySpec defines the desired state of WalltimePolicy.
// +kubebuilder:validation:XValidation:rule="has(self.targetRef) != has(self.targetSelector)",message="exactly one of targetRef or targetSelector must be set"
type WalltimePolicySpec struct {
	// enforcementMode controls whether violations are logged/metered only ("Audit" — strictly
	// non-destructive: no defaulting mutation, no rejection, no inFlightLimit block)
	// or actively enforced ("Enforce"). Defaults to "Enforce".
	// +kubebuilder:default=Enforce
	// +optional
	EnforcementMode EnforcementMode `json:"enforcementMode,omitempty"`

	// targetRef identifies a single Cohort, ClusterQueue, LocalQueue, or WorkloadPriorityClass.
	// Exactly one of targetRef or targetSelector must be set.
	// +optional
	TargetRef *PolicyTargetReference `json:"targetRef,omitempty"`

	// targetSelector selects multiple objects of a given kind via matchLabels (e.g., all
	// LocalQueues with tier=standard). Limits such as inFlightLimit apply independently per
	// matched object. Any overlapping match sets a PolicyConflict condition and fails closed.
	// +optional
	TargetSelector *PolicyTargetSelector `json:"targetSelector,omitempty"`

	// duration bounds per-workload execution time (maximumExecutionTimeSeconds)
	// and configures pre-expiry warning lead times.
	// +optional
	Duration *DurationLimits `json:"duration,omitempty"`

	// maxPerJob caps the product of requested resource quantity and requested walltime
	// for a single workload (Slurm MaxTRESMinsPerJob), e.g., "384h" for 384 GPU-hours.
	// +optional
	MaxPerJob map[corev1.ResourceName]metav1.Duration `json:"maxPerJob,omitempty"`

	// inFlightLimit caps the sum of (requested_TRES * remaining_walltime) across all
	// currently Admitted workloads in each matched target scope (Slurm GrpTRESRunMins).
	// Evaluated in Kueue's core admission loop before QuotaReserved; non-preempting in v1.
	// +optional
	InFlightLimit map[corev1.ResourceName]metav1.Duration `json:"inFlightLimit,omitempty"`
}

// WalltimePolicyStatus defines the observed state of WalltimePolicy.
type WalltimePolicyStatus struct {
	// conditions hold the latest available observations of the WalltimePolicy's state.
	// +optional
	// +listType=map
	// +listMapKey=type
	// +patchStrategy=merge
	// +patchMergeKey=type
	Conditions []metav1.Condition `json:"conditions,omitempty" patchStrategy:"merge" patchMergeKey:"type"`

	// matchedTargets is the number of target objects currently matched by this policy.
	// +optional
	MatchedTargets int32 `json:"matchedTargets,omitempty"`

	// conflictingTargets lists canonical target keys (e.g., "LocalQueue/team-a/h100")
	// where another WalltimePolicy also matches the same target object.
	// +optional
	// +listType=atomic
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
