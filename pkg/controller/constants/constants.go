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

package constants

import (
	kueuealpha "sigs.k8s.io/kueue/apis/kueue/v1alpha1"
)

const (
	// QueueLabel is the label key in the workload that holds the queue name.
	QueueLabel = "kueue.x-k8s.io/queue-name"

	// QueueAnnotation is the annotation key in the workload that holds the queue name.
	//
	// Deprecated: Use QueueLabel as a label key.
	QueueAnnotation = QueueLabel

	// PrebuiltWorkloadLabel is the label key of the job holding the name of the pre-built workload to use.
	PrebuiltWorkloadLabel = "kueue.x-k8s.io/prebuilt-workload-name"

	// JobUIDLabel is the label key in the workload resource, that holds the UID of
	// the owner job.
	JobUIDLabel = "kueue.x-k8s.io/job-uid"

	// WorkloadPriorityClassLabel is the label key in the workload that holds the
	// workloadPriorityClass name.
	// This label is always mutable because it might be useful for the preemption.
	WorkloadPriorityClassLabel = "kueue.x-k8s.io/priority-class"

	// ProvReqAnnotationPrefix is the prefix for annotations that should be pass to ProvisioningRequest as Parameters.
	ProvReqAnnotationPrefix = "provreq.kueue.x-k8s.io/"

	// MaxExecTimeSecondsLabel is the label key in the job that holds the maximum execution time.
	MaxExecTimeSecondsLabel = `kueue.x-k8s.io/max-exec-time-seconds`

	// WalltimeLabel is the label key on a job or workload that holds the human-readable
	// walltime duration (e.g., "10h", "3d", "1h30m").
	WalltimeLabel = "kueue.x-k8s.io/walltime"

	// WalltimeExpiringSoon is the Kubernetes Warning Event reason emitted when an admitted
	// workload's remaining execution time reaches the configured warningLeadTimeSeconds.
	WalltimeExpiringSoon = "WalltimeExpiringSoon"

	// PolicyConflictCondition is the status condition type set on a WalltimePolicy when
	// multiple policies target the same object.
	PolicyConflictCondition = kueuealpha.WalltimePolicyConditionPolicyConflict

	// PolicyConflictReasonOverlappingTarget is the condition reason indicating that one or
	// more targets matched by a WalltimePolicy overlap with another WalltimePolicy.
	PolicyConflictReasonOverlappingTarget = kueuealpha.WalltimePolicyReasonOverlappingTarget

	// PolicyConflictReasonNoConflict is the condition reason indicating that no targets
	// matched by a WalltimePolicy overlap with another WalltimePolicy.
	PolicyConflictReasonNoConflict = kueuealpha.WalltimePolicyReasonNoConflict

	// InFlightWalltimeLimitExceeded is the QuotaReserved=False condition reason and
	// WalltimePolicy decision metric reason emitted when a workload is held due to
	// a WalltimePolicy spec.inFlightLimit ceiling.
	InFlightWalltimeLimitExceeded = "InFlightWalltimeLimitExceeded"
)
