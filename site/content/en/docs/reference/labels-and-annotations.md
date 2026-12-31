---
title: "Labels and Annotations"
linkTitle: "Labels and Annotations"
date: 2024-10-09
---

This page serves as a reference for all labels and annotations in Kueue.


### kueue.x-k8s.io/is-group-workload

Type: Annotation

Example: `kueue.x-k8s.io/is-group-workload: "true"`

Used on: [Workload](/docs/concepts/workload/).

The annotation key indicates that this workload is used for a group of Pods.


### kueue.x-k8s.io/job-completions-equal-parallelism

Type: Annotation

Example: `kueue.x-k8s.io/job-completions-equal-parallelism: "true"`

Used on: [batch/Job](/docs/tasks/run/jobs/).

The annotation key is used to keep `completions` and `parallelism` in sync


### kueue.x-k8s.io/job-min-parallelism

Type: Annotation

Example: `kueue.x-k8s.io/job-min-parallelism: "5"`

Used on: [batch/Job](/docs/tasks/run/jobs/).

The annotation key indicates the minimum `parallelism` acceptable for the job in the case of partial admission.


### kueue.x-k8s.io/job-uid

Type: Label

Example: `kueue.x-k8s.io/job-uid: "46ef6b23-a7d9-42b1-b0f8-071bbb29a94d"`

Used on: [Workload](/docs/concepts/workload/).

The label key in the workload resource holds the UID of the owner job.


### kueue.x-k8s.io/managed

Type: Label

Example: `kueue.x-k8s.io/managed: "true"`

Used on: [Plain Pods](/docs/tasks/run/plain_pods/) and [ProvisioningRequest](/docs/admission-check-controllers/provisioning.md).

The label key that indicates which pods and ProvisioningRequest are managed by Kueuue.


### kueue.x-k8s.io/max-exec-time-seconds

Type: Label

Example: `kueue.x-k8s.io/max-exec-time-seconds: "120"`

Used on: Kueue-managed Jobs.

The value of this label is passed in the Job's Workload `spec.maximumExecutionTimeSeconds` and used by the [Maximum execution time](/docs/concepts/workload/#maximum-execution-time) feature.
Mutually exclusive with [`kueue.x-k8s.io/walltime`](#kueuex-k8siowalltime).


### kueue.x-k8s.io/multikueue-origin

Type: Label

Example: `kueue.x-k8s.io/multikueue-origin: "true"`

Used on: [MultiKueue](/docs/concepts/multikueue/).

The label key is used to track the creator of MultiKueue remote objects in Worker Cluster.


### kueue.x-k8s.io/pod-group-fast-admission

Type: Annotation

Example: `kueue.x-k8s.io/pod-group-fast-admission: "true"`

Used on: [Plain Pods](/docs/tasks/run/plain_pods/).

The annotation key is used to allow admitting a PodGroup as soon as the first pod in the group is created.


### kueue.x-k8s.io/pod-group-name

Type: Label

Example: `kueue.x-k8s.io/pod-group-name: "my-pod-group-name"`

Used on: [Plain Pods](/docs/tasks/run/plain_pods/).

The label key indicates the name of the group of Pods that should be admitted together.


### kueue.x-k8s.io/pod-group-total-count

Type: Annotation

Example: `kueue.x-k8s.io/pod-group-total-count: "2"`

Used on: [Plain Pods](/docs/tasks/run/plain_pods/).

The annotation key is used to indicate how many Pods to expect in the group.


### kueue.x-k8s.io/prebuilt-workload-name

Type: Label

Example: `kueue.x-k8s.io/prebuilt -workload-name: "my-prebuild-workload-name"`

Used on: Kueue-managed Jobs.

The label key of the job holds the name of the pre-built workload to be used.
The intended use of prebuilt workload is to create the Job once the workload 
is created. In other scenarios the behavior is undefined.


### kueue.x-k8s.io/priority-class

Type: Label

Example: `kueue.x-k8s.io/priority-class: "my-priority-class-name"`

Used on: Kueue-managed Jobs.

The label key in the workload holds the `workloadPriorityClass` name.
This label is always mutable, as it may be useful for preemption.
For more details, see [Workload Priority Class](/docs/concepts/workload_priority_class/).


### kueue.x-k8s.io/queue-name

Type: Label

Example: `kueue.x-k8s.io/queue-name: "my-local-queue"`

Used on: Kueue-managed Jobs.

The label key in the workload holds the queue name.


### kueue.x-k8s.io/queue-name (deprecated)

Type: Annotation

Example: `kueue.x-k8s.io/queue-name: "my-local-queue"`

Used on: Kueue-managed Jobs.

The annotation key in the workload holds the queue name.

{{% alert title="Warning" color="warning" %}}
Starting from `v1beta1` this annotation is deprecated.
Please use [kueue.x-k8s.io/queue-name label](#kueuex-k8sioqueue-name) instead.
{{% /alert %}}


### kueue.x-k8s.io/retriable-in-group

Type: Annotation

Example: `kueue.x-k8s.io/retriable-in-group: "false"`

Used on: [Plain Pods](/docs/tasks/run/plain_pods/).

The annotation key is used to finalize the group if at least one terminated Pod (either Failed or Succeeded)
has the `retriable-in-group: false` annotation.


### kueue.x-k8s.io/role-hash

Type: Annotation

Example: `kueue.x-k8s.io/role-hash: "b54683bb"`

Used on: [Plain Pods](/docs/tasks/run/plain_pods/).

The annotation key is used as the name for a Workload podSet.


### kueue.x-k8s.io/walltime

Type: Label

Example: `kueue.x-k8s.io/walltime: "2h30m"`

Used on: Kueue-managed Jobs and [Workload](/docs/concepts/workload/).

Requires the `WalltimePolicy` [feature gate](/docs/installation/#change-the-feature-gates-configuration) (`Alpha`).

Specifies a human-readable maximum execution time duration that Kueue translates into integer seconds (`kueue.x-k8s.io/max-exec-time-seconds` on Jobs and `spec.maximumExecutionTimeSeconds` on Workloads).

- **Duration syntax:** Must be a strictly positive combination of integer tokens using the unit suffixes `d` (days), `h` (hours), `m` (minutes), and `s` (seconds) in strictly descending order with no repeated units (for example, `"10h"`, `"3d"`, `"2h30m"`, `"45m"`, or `"90s"`). The total duration must be greater than `0` and at most `2147483647` seconds (`math.MaxInt32`). Empty strings, whitespace, explicit signs (`+`/`-`), fractional values (such as `"1.5h"`), unsupported or missing units (such as `"10w"`), duplicate or out-of-order units (such as `"30m1h"` or `"1h2h"`), and zero durations (such as `"0s"`) are rejected.
- **Mutual exclusivity:** Cannot be set together with [`kueue.x-k8s.io/max-exec-time-seconds`](#kueuex-k8siomax-exec-time-seconds); objects specifying both labels are rejected at admission.
- **Post-admission immutability:** Once a Job is unsuspended or its Workload is admitted, `kueue.x-k8s.io/walltime` (as well as `kueue.x-k8s.io/max-exec-time-seconds` and `Workload.spec.maximumExecutionTimeSeconds`) is immutable and cannot be modified or removed.


### kueue.x-k8s.io/walltime-defaulted

Type: Annotation

Example: `kueue.x-k8s.io/walltime-defaulted: "14400"`

Used on: Kueue-managed Jobs and [Workload](/docs/concepts/workload/).

Controller-managed annotation written by Kueue's mutating webhooks when a `WalltimePolicy` in `Enforce` mode injects `duration.defaultSeconds`. Do not set or modify this annotation manually.


### kueue.x-k8s.io/walltime-translated

Type: Annotation

Example: `kueue.x-k8s.io/walltime-translated: "9000"`

Used on: Kueue-managed Jobs.

Controller-managed annotation written by Kueue's mutating webhooks to record the integer-seconds value translated from `kueue.x-k8s.io/walltime` into `kueue.x-k8s.io/max-exec-time-seconds`. Do not set or modify this annotation manually.


### kueue.x-k8s.io/walltime-warning-emitted-epoch

Type: Annotation

Example: `kueue.x-k8s.io/walltime-warning-emitted-epoch: "2026-12-31T10:00:00Z"`

Used on: [Workload](/docs/concepts/workload/).

Controller-managed annotation written by Kueue's Workload controller to record the RFC3339 `Admitted` transition timestamp for which a `WalltimeExpiringSoon` warning event was emitted so deduplication survives controller restarts. Do not set or modify this annotation manually.
