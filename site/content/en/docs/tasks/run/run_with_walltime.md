---
title: "Run Workloads with Walltime"
linkTitle: "Workloads with Walltime"
date: 2026-12-31
weight: 8
description: >
  Submit time-bounded Jobs, JobSets, Pods, and StatefulSets with Kueue walltime labels,
  configure graceful checkpointing before eviction, and diagnose expiry and in-flight quota waits.
---

{{< feature-state state="alpha" for_version="v0.10" >}}

This page shows you how to submit time-bounded workloads using the
`kueue.x-k8s.io/walltime` label, configure graceful checkpointing before walltime
expiry, and diagnose admission warnings, runtime expiry timestamps, and in-flight
resource-time quota holds.

The intended audience for this page are [batch users](/docs/tasks/#batch-user)
and [serving users](/docs/tasks/#serving-user) running time-bounded workloads
in a Kubernetes cluster with Kueue enabled.

## Before you begin

Make sure the following conditions are met:

- A Kubernetes cluster is running and `kubectl` is configured to communicate with it.
- [Kueue is installed](/docs/installation/) with the `WalltimePolicy`
  [feature gate](/docs/installation/#change-the-feature-gates-configuration) enabled
  (and `InFlightResourceTimeQuotas` enabled if your cluster enforces in-flight
  resource-time limits).
- Your cluster administrator has [configured quotas](/docs/tasks/manage/administer_cluster_quotas/)
  and created a `LocalQueue` in your namespace (for example, `user-queue`).
- For `JobSet` workloads, the [JobSet Operator](https://jobset.sigs.k8s.io/docs/installation/)
  is installed and enabled in Kueue.
- For interactive `Pod` and `StatefulSet` workloads, the `pod` (and `statefulset`)
  integrations are enabled in Kueue (see [Run Plain Pods](/docs/tasks/run/plain_pods/#before-you-begin)
  and [Run StatefulSet](/docs/tasks/run/statefulset/#before-you-begin)).

Check the `LocalQueue` objects available in your namespace:

```shell
kubectl get localqueues
```

If your cluster grants you [read-only access to `WalltimePolicy` objects](/docs/tasks/manage/rbac/#viewing-walltimepolicies-batch-user), you can
also inspect active policy ceilings (`kubectl get wp` / `kubectl describe walltimepolicy`).

## Requesting walltime (`kueue.x-k8s.io/walltime`)

Add the [`kueue.x-k8s.io/walltime`](/docs/reference/labels-and-annotations/#kueuex-k8siowalltime)
label to your workload's `metadata.labels` to declare its maximum execution time in
human-readable form. When the `WalltimePolicy` feature gate is enabled, Kueue's
mutating webhook translates `kueue.x-k8s.io/walltime` into integer seconds
(`kueue.x-k8s.io/max-exec-time-seconds` on the job object and
`spec.maximumExecutionTimeSeconds` on the corresponding [Workload](/docs/concepts/workload/#maximum-execution-time))
and validates the request against applicable
[`WalltimePolicy`](/docs/reference/kueue-alpha.v1alpha1/#kueue-x-k8s-io-v1alpha1-WalltimePolicy)
rules.

### Duration syntax

The `kueue.x-k8s.io/walltime` value must be a strictly positive combination of
integer tokens using the unit suffixes `d` (days), `h` (hours), `m` (minutes),
and `s` (seconds) in **strictly descending order** with no repeated units, up to
`2147483647` seconds (`math.MaxInt32`):

| Category | Examples | Result |
| :--- | :--- | :--- |
| **Valid** | `"10h"`, `"3d"`, `"2h30m"`, `"1d12h30m"`, `"45m"`, `"90s"` | Accepted and translated to seconds |
| **Fractional** | `"1.5h"`, `"0.5d"` | Rejected at admission |
| **Out of order or duplicate units** | `"30m1h"`, `"1h2h"` | Rejected at admission |
| **Zero, negative, or signed** | `"0s"`, `"0m"`, `"-2h"`, `"+1h"` | Rejected at admission |
| **Unsupported or missing units** | `"10w"`, `"3600"` | Rejected at admission |
| **Empty, whitespace, or overflow** | `""`, `"2h 30m"`, `"99999d"` | Rejected at admission |

### Single-label exclusivity

`kueue.x-k8s.io/walltime` and
[`kueue.x-k8s.io/max-exec-time-seconds`](/docs/reference/labels-and-annotations/#kueuex-k8siomax-exec-time-seconds)
are **mutually exclusive**. Setting both labels on the same object is rejected at
admission with:

```text
cannot specify both kueue.x-k8s.io/walltime and kueue.x-k8s.io/max-exec-time-seconds
```

Use only one label in your manifests. (Kueue internally adds
`kueue.x-k8s.io/max-exec-time-seconds` and controller-managed annotations such as
`kueue.x-k8s.io/walltime-translated` or `kueue.x-k8s.io/walltime-defaulted` during
mutating admission; do not set those annotations manually.)

### Default walltime when omitted

If you omit `kueue.x-k8s.io/walltime` (and `kueue.x-k8s.io/max-exec-time-seconds`):

- Under an `Enforce`-mode `WalltimePolicy` with `duration.defaultSeconds`, Kueue
  automatically injects the policy's default walltime and returns a warning from
  `kubectl`:

  ```text
  Warning: no walltime specified; applied default 4h (14400s) from LocalQueue policy standard-tenant-queues (max: 48h).
  ```

- Under an `Audit`-mode policy, Kueue does not mutate the workload and returns a
  non-blocking `[Audit]` warning showing what `Enforce` mode would apply:

  ```text
  Warning: [Audit] no walltime specified; policy cluster-queue-audit would apply default 4h (14400s) under Enforce mode.
  ```

### Post-admission immutability and QoS overrides

{{% alert title="Important" color="warning" %}}
Walltime is **immutable after admission**. Once a `Job` or `JobSet` is unsuspended,
a `Pod` is ungated, or a `Workload` is admitted, Kueue rejects any attempt to modify
or remove `kueue.x-k8s.io/walltime`, `kueue.x-k8s.io/max-exec-time-seconds`, or
`Workload.spec.maximumExecutionTimeSeconds`. For `StatefulSet`, which has no
`suspend` field, the walltime label is immutable on update immediately after creation.
{{% /alert %}}

While a `Job`, `JobSet`, or `Pod` is still suspended or gated prior to admission, you
can still adjust `kueue.x-k8s.io/walltime`, and Kueue re-evaluates applicable
`WalltimePolicy` ceilings on update.

If your workload needs to run longer than your `ClusterQueue`'s `duration.maxSeconds`
ceiling, plan ahead **before submission**: select an administrator-configured
[WorkloadPriorityClass](/docs/concepts/workload_priority_class/) backed by a
`WalltimePolicy` with `duration.overridePartitionMax: Allow` using the
`kueue.x-k8s.io/priority-class` label (see the [JobSet example](#2-distributed-jobset-with-qos-override)
below and [Run job with WorkloadPriority](/docs/tasks/manage/run_job_with_workload_priority/)).

## Runnable workload examples

The examples below use `metadata.generateName`, so submit them with `kubectl create -f`
rather than `kubectl apply`.

### 1. Batch `Job`

The following manifest submits a suspended `batch/v1` `Job` requesting a `2h30m`
(`9000` seconds) walltime and a `120`-second Pod termination grace period:

{{< include "examples/walltime/sample-job.yaml" "yaml" >}}

Create the `Job`:

```shell
kubectl create -f sample-job.yaml
```

Inspect the created `Job` and its Kueue `Workload`:

```shell
kubectl get jobs,workloads
```

### 2. Distributed `JobSet` with QoS override

The following manifest submits a distributed `JobSet` requesting `36h` (`129600`
seconds) of walltime, a `180`-second termination grace period on each worker Pod,
and `kueue.x-k8s.io/priority-class: long-running-training`:

{{< include "examples/walltime/sample-jobset.yaml" "yaml" >}}

Setting `kueue.x-k8s.io/priority-class: long-running-training` attaches the `JobSet`
to a QoS `WorkloadPriorityClass` whose `WalltimePolicy` sets
`duration.overridePartitionMax: Allow` (allowing a `36h` run even when the
`ClusterQueue` sets a shorter default maximum). Note that any applicable `maxPerJob`
resource-time cap is evaluated against the **total** requested resources across all
`replicatedJobs` (`replicas * parallelism * per-pod requests`) multiplied by the
effective walltime.

Create the `JobSet`:

```shell
kubectl create -f sample-jobset.yaml
```

### 3. Interactive `Pod` and `StatefulSet`

#### Interactive `Pod`

For standalone interactive Pods (with the `pod` integration enabled), set
`kueue.x-k8s.io/walltime` on `Pod.metadata.labels` and `terminationGracePeriodSeconds`
directly on `Pod.spec`:

{{< include "examples/walltime/sample-pod.yaml" "yaml" >}}

Create the `Pod`:

```shell
kubectl create -f sample-pod.yaml
```

#### Interactive `StatefulSet`

When running a `StatefulSet` with the `pod` and `statefulset` integrations enabled:

- **Place Kueue labels on `StatefulSet.metadata.labels`:** Set
  `kueue.x-k8s.io/queue-name` and `kueue.x-k8s.io/walltime` (and optionally
  `kueue.x-k8s.io/priority-class`) on `StatefulSet.metadata.labels` — do **not**
  duplicate `kueue.x-k8s.io/walltime` on `spec.template.metadata.labels`. During
  mutating admission, Kueue's `StatefulSet` webhook translates
  `kueue.x-k8s.io/walltime` into `kueue.x-k8s.io/max-exec-time-seconds` (or injects
  the policy's `duration.defaultSeconds` in `Enforce` mode) and automatically
  propagates `kueue.x-k8s.io/max-exec-time-seconds` into
  `spec.template.metadata.labels` so the managed Pods and PodGroup `Workload` inherit
  the walltime limit.
- **Set `terminationGracePeriodSeconds` on the Pod template:** Configure
  `spec.template.spec.terminationGracePeriodSeconds` within your policy's
  `duration.gracePeriodSeconds` ceiling. Kueue validates this field on both create
  and update without mutating it.
- **Immutability:** Because `StatefulSet` has no `suspend` field,
  `kueue.x-k8s.io/walltime` is immutable on update after creation.

```yaml
apiVersion: apps/v1
kind: StatefulSet
metadata:
  name: interactive-notebook
  labels:
    app: interactive-notebook
    kueue.x-k8s.io/queue-name: user-queue
    kueue.x-k8s.io/walltime: "4h"
spec:
  replicas: 1
  serviceName: interactive-notebook
  selector:
    matchLabels:
      app: interactive-notebook
  template:
    metadata:
      labels:
        app: interactive-notebook
    spec:
      terminationGracePeriodSeconds: 120
      containers:
        - name: session
          image: registry.k8s.io/busybox:1.27.2
          command: ["sh", "-c", "sleep 300"]
          resources:
            requests:
              cpu: "1"
              memory: 200Mi
```

{{% alert title="Note" color="primary" %}}
The same `kueue.x-k8s.io/walltime` label on `metadata.labels` works across all other
Kueue native integrations (`PyTorchJob`, `MPIJob`, `RayJob`, `RayCluster`,
`Deployment`) as well as directly on `Workload` objects for custom integrations.
{{% /alert %}}

## Graceful checkpointing and eviction handling

Walltime tracks **cumulative `Admitted` execution time** — time spent waiting in a
queue does not count toward your walltime limit. If a workload is preempted and
later re-admitted, Kueue accounts for prior `Admitted` time
(`status.accumulatedPastExexcutionTimeSeconds`) and recomputes `status.expiresAt`
upon re-admission.

When a workload reaches `status.expiresAt`:

1. Kueue sets condition `DeactivationTarget=True` with reason
   `MaximumExecutionTimeExceeded` and emits a `Warning` event
   `MaximumExecutionTimeExceeded` (`The maximum execution time (<N>s) exceeded`).
2. Kueue clears `status.expiresAt`, deactivates the `Workload` (`spec.active=false`,
   condition `Evicted=True`, reason `InactiveWorkload`), and suspends the Job or
   deletes its Pods.
3. Kubernetes sends `SIGTERM` to every container in the terminating Pods and waits
   up to `terminationGracePeriodSeconds` before sending `SIGKILL`.

### Align `terminationGracePeriodSeconds` for checkpoints

Kubernetes defaults `terminationGracePeriodSeconds` to **30 seconds**, which is
often too short to flush large model checkpoints and results in truncated state when
`SIGKILL` arrives.

To checkpoint reliably on walltime expiry:

- Handle `SIGTERM` in your training or application process to flush an atomic
  checkpoint and exit cleanly.
- Set `terminationGracePeriodSeconds` on the PodSpec to cover your worst-case
  checkpoint write time, **at or below** your effective `WalltimePolicy`'s
  `duration.gracePeriodSeconds` ceiling:
  - `Job` and `StatefulSet`: `spec.template.spec.terminationGracePeriodSeconds`
  - `JobSet`: `spec.replicatedJobs[].template.spec.template.spec.terminationGracePeriodSeconds`
  - `Pod`: `spec.terminationGracePeriodSeconds`
- Remember that `duration.gracePeriodSeconds` is **strictly validating**: Kueue
  never silently clamps or mutates `terminationGracePeriodSeconds`. Submitting or
  updating a workload with a value above `duration.gracePeriodSeconds` is rejected.

### Watch for `WalltimeExpiringSoon` events

When an applicable `WalltimePolicy` sets `duration.warningLeadTimeSeconds` (for
example, `1800` for 30 minutes before expiry), Kueue emits a `Warning` Kubernetes
Event with reason `WalltimeExpiringSoon` once per admission epoch once
`now >= status.expiresAt - warningLeadTimeSeconds`.

Kueue records this event on **both** the `Workload` and its owning controller object
(such as the `Job` or `JobSet`), with the message format:

```text
Workload <workload-name> walltime expiring soon: 29m59s remaining (expiresAt=2026-12-31T14:30:00Z)
```

You can stream pre-expiry warnings for your namespace with:

```shell
kubectl get events --field-selector reason=WalltimeExpiringSoon -w
```

Training orchestration scripts or sidecars can also watch `WalltimeExpiringSoon`
events or read `Workload.status.expiresAt` directly to start a proactive checkpoint
before `SIGTERM` is delivered.

## Runtime and queue diagnostics (`kubectl describe workload`)

### Inspect `status.expiresAt` and `WalltimeExpiringSoon`

Once your workload is admitted, inspect its computed expiry timestamp and events:

```shell
kubectl get workload <workload-name> -o jsonpath='{.status.expiresAt}{"\n"}'
kubectl describe workload <workload-name>
```

The `kubectl describe workload` output for an admitted workload approaching expiry
looks similar to:

```text
Name:         job-sample-walltime-job-x7k2p-a1b2c
Namespace:    default
API Version:  kueue.x-k8s.io/v1beta1
Kind:         Workload
Spec:
  Active:                          true
  Maximum Execution Time Seconds:  9000
  Queue Name:                      user-queue
Status:
  Admission:
    Cluster Queue:  cluster-queue
  Conditions:
    Last Transition Time:  2026-12-31T12:00:00Z
    Message:               Quota reserved in ClusterQueue cluster-queue
    Reason:                QuotaReserved
    Status:                True
    Type:                  QuotaReserved
    Last Transition Time:  2026-12-31T12:00:00Z
    Message:               The workload is admitted
    Reason:                Admitted
    Status:                True
    Type:                  Admitted
  Expires At:              2026-12-31T14:30:00Z
Events:
  Type     Reason                Age   From                       Message
  ----     ------                ----  ----                       -------
  Normal   QuotaReserved         2h    kueue-admission            Quota reserved in ClusterQueue cluster-queue
  Normal   Admitted              2h    kueue-admission            Admitted by ClusterQueue cluster-queue
  Warning  WalltimeExpiringSoon  1m    kueue-workload-controller  Workload job-sample-walltime-job-x7k2p-a1b2c walltime expiring soon: 29m59s remaining (expiresAt=2026-12-31T14:30:00Z)
```

`status.expiresAt` is stamped once per `Admitted` transition and cleared
automatically when the workload is evicted, deactivated, or finishes. If your
cluster exports Kueue Prometheus metrics, you can also track remaining time via
`kueue_workload_walltime_remaining_seconds` (see [Walltime policy metrics](/docs/reference/metrics/#walltime-policy)).

### Diagnose in-flight quota holds (`InFlightWalltimeLimitExceeded`)

When the `InFlightResourceTimeQuotas` feature gate is enabled and an applicable
`WalltimePolicy` defines `spec.inFlightLimit`, Kueue caps the total live committed
resource-seconds (`sum(requested_resource * remaining_walltime)`) across admitted
workloads in that scope.

If admitting your workload would exceed `spec.inFlightLimit`, Kueue does **not**
reject the submission at webhook time — instead, it keeps the `Workload` queued with
condition `QuotaReserved=False` and `Reason=InFlightWalltimeLimitExceeded` and
records a `Warning` event with the same reason. Running `kubectl describe workload`
shows output similar to:

```text
Status:
  Conditions:
    Last Transition Time:  2026-12-31T12:05:00Z
    Message:               In-flight nvidia.com/gpu 6912000s + 691200s exceeds 7372800s limit (scope LocalQueue:default/user-queue, policy standard-tenant-queues); estimated burn-down 1h20m0s
    Reason:                InFlightWalltimeLimitExceeded
    Status:                False
    Type:                  QuotaReserved
Events:
  Type     Reason                         Age   From             Message
  ----     ------                         ----  ----             -------
  Warning  InFlightWalltimeLimitExceeded  30s   kueue-admission  In-flight nvidia.com/gpu 6912000s + 691200s exceeds 7372800s limit (scope LocalQueue:default/user-queue, policy standard-tenant-queues); estimated burn-down 1h20m0s
```

How to act on `InFlightWalltimeLimitExceeded`:

- **Wait for burn-down (normal case):** When the message includes
  `estimated burn-down <duration>`, Kueue has automatically scheduled a burn-down
  requeue timer and will admit your workload as running workloads consume their
  remaining walltime or finish.
- **Reduce requested walltime or resources:** Lowering `kueue.x-k8s.io/walltime` (on
  a suspended workload, or by recreating the workload) or requesting fewer
  accelerators/Pods reduces your workload's committed resource-seconds so it fits
  sooner.
- **Cannot clear via burn-down:** If the message ends with
  `cannot clear via burn-down`, your workload's own `requested_resource * walltime`
  exceeds the scope's `inFlightLimit` (or no active workloads are burning down).
  Shorten `kueue.x-k8s.io/walltime` or scale down requested resources.
- **Blocked by legacy unbounded workloads:** If the message mentions
  `blocked by legacy unbounded admitted workload without maximumExecutionTimeSeconds`,
  an already-running workload admitted before walltime enforcement has no upper
  bound; wait for it to complete or coordinate with your cluster administrator.
- **Queue ordering note:** On a `ClusterQueue` using `BestEffortFIFO`, shorter
  workloads that fit the remaining in-flight headroom can still be admitted behind a
  larger held workload. On a `StrictFIFO` `ClusterQueue`, a held head-of-line
  workload blocks queued workloads behind it until headroom frees up.

### Troubleshooting admission warnings and denials

| Symptom / Error Pattern | Cause | Resolution |
| :--- | :--- | :--- |
| `Warning: no walltime specified; applied default ...` | You omitted `kueue.x-k8s.io/walltime` under an `Enforce` policy with `duration.defaultSeconds`. | Informational. Set `kueue.x-k8s.io/walltime` explicitly if you want a different duration within policy limits. |
| `Warning: [Audit] ... would be rejected under Enforce mode.` | An `Audit`-mode policy detected a rule violation without blocking submission. | Adjust walltime, grace period, or resources before your administrator switches the policy to `Enforce`. |
| `invalid kueue.x-k8s.io/walltime label value ...` | Malformed duration (decimals like `"1.5h"`, out-of-order units like `"30m1h"`, zero/negative, or unsupported units). | Use strictly descending positive integer `d`/`h`/`m`/`s` tokens (for example, `"2h30m"`). |
| `cannot specify both kueue.x-k8s.io/walltime and kueue.x-k8s.io/max-exec-time-seconds` | Both walltime labels were set on the same object. | Remove one of the two labels. |
| `requested <X> exceeds effective max <Y>` | Requested walltime exceeds the effective `duration.maxSeconds` ceiling. | Shorten `kueue.x-k8s.io/walltime`, or set `kueue.x-k8s.io/priority-class` to a `WorkloadPriorityClass` with `overridePartitionMax: Allow`. |
| `terminationGracePeriodSeconds <N>s exceeds effective gracePeriod <M>` | A PodSpec's `terminationGracePeriodSeconds` exceeds `duration.gracePeriodSeconds`. | Reduce `terminationGracePeriodSeconds` to be less than or equal to the policy ceiling. |
| `requested <resource> resource-time <X>s exceeds effective maxPerJob <Y>s` | `total_requested_resource * walltime` exceeds the policy's `maxPerJob` cap. | Shorten `kueue.x-k8s.io/walltime` or reduce total requested Pods/resources. |
| `field is immutable` on walltime update | Attempted to change or remove `kueue.x-k8s.io/walltime` after admission (or on an existing `StatefulSet`). | Walltime cannot be extended after admission; resubmit with the required duration or QoS `WorkloadPriorityClass`. |
| `PolicyConflict` admission denial | Multiple `Enforce` `WalltimePolicy` objects matched the same target (Kueue fails closed). | Contact your cluster administrator to resolve overlapping `WalltimePolicy` targets. |

## What's next

- Learn how policy hierarchy, precedence, and in-flight quotas work in [Walltime Policy concepts](/docs/concepts/walltime_policy/).
- For cluster administrators, follow [Setup Walltime Policies](/docs/tasks/manage/setup_walltime_policy/) to configure `Audit`-to-`Enforce` rollouts and alerting, or see the end-to-end [CERN NGT Walltime Recipe](/docs/tasks/manage/recipes/cern_ngt_walltime/) for mixed `Job`, ContainerSSH `Pod`, and Kubeflow `Notebook` clusters.
- Read the [`kueue.x-k8s.io/walltime` label reference](/docs/reference/labels-and-annotations/#kueuex-k8siowalltime).
- Review the [`WalltimePolicy` v1alpha1 API reference](/docs/reference/kueue-alpha.v1alpha1/#kueue-x-k8s-io-v1alpha1-WalltimePolicy).
- Learn about [Workload maximum execution time](/docs/concepts/workload/#maximum-execution-time) and [Workload Priority Classes](/docs/concepts/workload_priority_class/).
- Explore [Walltime policy Prometheus metrics](/docs/reference/metrics/#walltime-policy).
