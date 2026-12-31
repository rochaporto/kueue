---
title: "Walltime Policy"
date: 2026-12-31
weight: 9
description: >
  Cluster-scoped policies that govern workload execution-time defaults, ceilings, per-job resource-time caps, and in-flight resource-time quotas across Kueue's hierarchy.
---

{{< feature-state state="alpha" for_version="v0.10" >}}

A `WalltimePolicy` (short name `wp`) is a cluster-scoped `kueue.x-k8s.io/v1alpha1` resource that lets batch administrators govern workload execution times centrally across [`Cohort`](/docs/concepts/cluster_queue/#cohort), [`ClusterQueue`](/docs/concepts/cluster_queue/), [`LocalQueue`](/docs/concepts/local_queue/), and [`WorkloadPriorityClass`](/docs/concepts/workload_priority_class/) tiers.

Without `WalltimePolicy`, administrators have to rely on users setting `kueue.x-k8s.io/max-exec-time-seconds` manually on every job, leaving clusters exposed to unbounded workloads, oversized GPU-hour requests, and queue monopolization. `WalltimePolicy` separates execution-time governance into three control surfaces:

- **Per-workload execution bounds (`spec.duration`):** Injects a default execution time when users omit a walltime (`defaultSeconds`), enforces maximum duration ceilings (`maxSeconds`), validates Pod shutdown grace periods (`gracePeriodSeconds`), triggers pre-expiry warnings (`warningLeadTimeSeconds`), and supports QoS partition-max overrides (`overridePartitionMax`).
- **Per-job resource-time caps (`spec.maxPerJob`):** Limits the product of a single workload's requested resource quantity and effective execution duration (`requested_resource * effective_walltime`, measured in resource-seconds) across all PodSets.
- **Aggregate in-flight resource-time quotas (`spec.inFlightLimit`):** Limits the live sum of `requested_resource * remaining_walltime` across all currently `Admitted` workloads in each matched target scope before Kueue reserves quota.

{{% alert title="Note" color="primary" %}}
`WalltimePolicy` requires the `WalltimePolicy` [feature gate](/docs/installation/#change-the-feature-gates-configuration) (`Alpha`, default `false`). Using `spec.inFlightLimit` additionally requires the `InFlightResourceTimeQuotas` feature gate (`Alpha`, default `false`), which depends on `WalltimePolicy` and fails closed if `WalltimePolicy` is disabled. Enable both together with `--feature-gates=WalltimePolicy=true,InFlightResourceTimeQuotas=true`.
{{% /alert %}}

An example `WalltimePolicy` targeting labeled `LocalQueue` resources looks like the following:

{{< include "examples/walltime/tenant-policy.yaml" "yaml" >}}

## Policy Hierarchy and Composition

### Target Selection (`targetRef` vs. `targetSelector`)

Every `WalltimePolicy` must specify **exactly one** of `spec.targetRef` or `spec.targetSelector` (the two fields are mutually exclusive). Both accept a `kind` from the four Kueue policy target kinds (`Cohort`, `ClusterQueue`, `LocalQueue`, or `WorkloadPriorityClass`):

- **`spec.targetRef`:** Targets a single named object. When `kind` is `LocalQueue`, `targetRef.namespace` is required. For cluster-scoped kinds (`Cohort`, `ClusterQueue`, `WorkloadPriorityClass`), `targetRef.namespace` must be omitted.
- **`spec.targetSelector`:** Targets all objects of `kind` matching a Kubernetes `labelSelector`. For `spec.inFlightLimit`, each matched object receives its own independent accounting scope (`<namespace>/<name>` for `LocalQueue`, `<name>` for cluster-scoped kinds) rather than pooling limits across all matched targets.

### Tier Precedence and Composition Rules

When evaluating a workload, Kueue walks its hierarchy from most specific to least specific:

```text
WorkloadPriorityClass  >  LocalQueue  >  ClusterQueue  >  Cohort (child -> parent -> ... -> root)
```

Fields compose across matched tiers using deterministic rules:

| Policy Field | Composition Rule | Notes |
| :--- | :--- | :--- |
| `spec.duration.defaultSeconds` | **Most specific wins** | First value found along `WorkloadPriorityClass` > `LocalQueue` > `ClusterQueue` > `Cohort` (child to root). |
| `spec.duration.warningLeadTimeSeconds` | **Most specific wins** | First value found along `WorkloadPriorityClass` > `LocalQueue` > `ClusterQueue` > `Cohort` (child to root). |
| `spec.duration.maxSeconds` | **Tightest (minimum) ceiling wins** | Minimum across all matched tiers, unless excluded on `ClusterQueue` by `overridePartitionMax: Allow`. |
| `spec.duration.gracePeriodSeconds` | **Tightest (minimum) ceiling wins** | Minimum validating ceiling across all matched tiers; never mutates `PodSpec`. |
| `spec.maxPerJob` | **Tightest (minimum) per resource wins** | Minimum `limitSeconds` per resource name across all matched tiers. |
| `spec.inFlightLimit` | **All matched scopes enforced independently** | Evaluated across `LocalQueue`, `ClusterQueue`, `Cohort` (child to root), and `WorkloadPriorityClass`; every enforced scope must have headroom. |

### Partition-Max Override (`overridePartitionMax: Allow`)

By default, `spec.duration.overridePartitionMax` is `Never`, meaning a `ClusterQueue`'s `duration.maxSeconds` acts as a hard partition ceiling even if a `WorkloadPriorityClass` specifies a longer `maxSeconds`.

To allow privileged QoS classes to run longer than a `ClusterQueue` ceiling (Slurm `OverPartQOS` semantics), set `spec.duration.overridePartitionMax: Allow` on a `WalltimePolicy` targeting a `WorkloadPriorityClass`:

- The validating webhook permits `overridePartitionMax: Allow` **only** when the policy targets `WorkloadPriorityClass`; setting it on `Cohort`, `ClusterQueue`, or `LocalQueue` is rejected.
- When `overridePartitionMax: Allow` is active, the `ClusterQueue` policy's `duration.maxSeconds` is excluded from effective `maxSeconds` composition. Any `maxSeconds` ceilings configured on the `WorkloadPriorityClass`, `LocalQueue`, or ancestor `Cohort` tiers continue to apply.

{{< include "examples/walltime/qos-override-policy.yaml" "yaml" >}}

## Enforcement Modes and Conflict Semantics

### `Audit` vs. `Enforce` Modes

`spec.enforcementMode` controls how a `WalltimePolicy` acts on workloads and defaults to `Enforce`:

- **`Audit` (non-destructive dry run):**
  - Never mutates job labels or `Workload.spec.maximumExecutionTimeSeconds`.
  - Never rejects workloads at admission and never holds workloads in the scheduler on `inFlightLimit`.
  - Emits `[Audit]` Kubernetes `AdmissionResponse` warnings and increments the `kueue_walltime_policy_decisions_total` counter with `mode="Audit"` so administrators can measure impact before enforcing.
- **`Enforce`:**
  - Injects `duration.defaultSeconds` into workloads that omit a walltime, emitting an `AdmissionResponse` warning (for example, `no walltime specified; applied default 4h (14400s) from LocalQueue policy standard-tenant-queues (max: 48h).`) and recording the controller-managed `kueue.x-k8s.io/walltime-defaulted` annotation.
  - Rejects workloads at admission when they violate effective `duration.maxSeconds` (reason `MaxWall`), `duration.gracePeriodSeconds` (reason `GracePeriod`), or `maxPerJob` (reason `MaxTRESMinsPerJob`), or when an unbounded workload is submitted under an enforced `inFlightLimit`.
  - Holds workloads in the scheduler (`QuotaReserved=False`, reason `InFlightWalltimeLimitExceeded`) when admitting them would exceed `inFlightLimit`.

When a workload traverses a hierarchy containing both `Audit` and `Enforce` policies, Kueue evaluates the enforced layer strictly from `Enforce`-mode policies so an `Audit`-mode policy can neither strengthen nor weaken `Enforce` decisions.

### `PolicyConflict` Fail-Closed Semantics

At most one `WalltimePolicy` may match a given target object. If two or more policies match the same `Cohort`, `ClusterQueue`, `LocalQueue`, or `WorkloadPriorityClass` (via `targetRef`, overlapping `targetSelector` rules, or a combination of both), Kueue marks every conflicting policy with a `PolicyConflict` condition rather than merging or arbitrarily choosing a winner:

- The `WalltimePolicy` controller reconciles `status.matchedTargets`, `status.conflictingTargets` (listing overlapping target keys as `<namespace>/<name>` for `LocalQueue` or `<name>` for cluster-scoped kinds), and the `PolicyConflict` status condition (`status: "True"`, `reason: OverlappingTarget` when overlapping; `status: "False"`, `reason: NoConflict` when clean).
- `kubectl get wp` surfaces conflict status directly via its `MODE`, `MATCHED TARGETS`, and `CONFLICT` columns.
- **Fail-closed behavior:** If any conflicting policy on a target runs in `Enforce` mode, Kueue fails closed—admission rejects workloads traversing that target with `PolicyConflict` without mutating or defaulting, and increments `kueue_walltime_policy_decisions_total{action=~"conflict|deny",reason="PolicyConflict"}`. If *all* conflicting policies on that target run in `Audit` mode, Kueue emits an `[Audit]` warning and conflict metric without rejecting workloads.

## Resource-Time Limits and Queueing Behavior

### Why `duration.defaultSeconds` Is Required

Both `spec.maxPerJob` and `spec.inFlightLimit` calculate resource-time consumption by multiplying requested resources by a finite execution duration:

- `maxPerJob`: `total_requested_resource * effective_walltime <= limitSeconds`
- `inFlightLimit`: `sum(admitted_resource * remaining_walltime) + candidate_resource * candidate_remaining_walltime <= limitSeconds`

If a workload could enter a policy scope with an unbounded execution time, its resource-time commitment would be undefined and could bypass accounting. To prevent this, the `WalltimePolicy` validating webhook requires `spec.duration.defaultSeconds` to be set whenever `spec.maxPerJob` or `spec.inFlightLimit` is configured. In addition, the `Workload` validating webhook rejects unbounded `Workload` objects (missing `spec.maximumExecutionTimeSeconds`) when an `Enforce`-mode `inFlightLimit` policy applies.

`maxPerJob` is validated at admission using exact arbitrary-precision arithmetic over the summed resource requests across all PodSets, rejecting workloads that exceed the effective per-resource cap with reason `MaxTRESMinsPerJob`.

### `inFlightLimit` Burn-Down Timers and `InFlightWalltimeLimitExceeded`

Unlike `maxPerJob`, which is checked once at admission, `spec.inFlightLimit` is enforced dynamically inside Kueue's core scheduling loop **before** `QuotaReserved` is granted:

1. Kueue maintains live committed resource-seconds for each matched scope across all currently `Admitted` workloads and exports the total on the `kueue_walltime_inflight_committed_resource_seconds` Prometheus gauge (`scope_kind`, `scope_name`, `resource`).
2. Before admitting a candidate workload, Kueue checks every applicable `inFlightLimit` scope. If `committed + candidate > limitSeconds`, the workload is **not** admitted and does not preempt running workloads (non-preempting in `v1alpha1`). Instead, Kueue sets `QuotaReserved=False` with reason `InFlightWalltimeLimitExceeded` and increments `kueue_walltime_policy_decisions_total{action="in_flight_hold",reason="InFlightWalltimeLimitExceeded"}`.
3. Because the remaining walltime of running workloads decreases linearly over time at rate `activeTRES`, Kueue computes a **piecewise burn-down delay** (`DeltaT = ceil(excess / activeTRES)`, clamped to a minimum requeue interval of 30 seconds by default) and coalesces a single earliest wake-up timer per scope. When the timer fires—or sooner if a running workload finishes or is evicted—Kueue requeues the affected `ClusterQueue` for admission evaluation.
4. **Legacy unbounded workloads:** Workloads admitted before `WalltimePolicy` was enabled (with no `spec.maximumExecutionTimeSeconds`) remain unbounded and are accounted for conservatively in `inFlightLimit` scopes. If the governing policy configures `duration.maxSeconds`, Kueue bounds their remaining contribution using `duration.maxSeconds`; otherwise, new candidates requesting that resource in the same scope are held until the unbounded workloads complete.

### `StrictFIFO` vs. `BestEffortFIFO` Queueing Behavior

The `ClusterQueue` [queueing strategy](/docs/concepts/cluster_queue/#queueing-strategy) significantly affects how workloads wait when `inFlightLimit` holds a workload:

- **`StrictFIFO`:** All workloads targeting a `ClusterQueue` share a single strict head-of-line queue. If the head workload is held with `InFlightWalltimeLimitExceeded`—even because of a `LocalQueue`-scoped `inFlightLimit`—it blocks all workloads queued behind it on that `ClusterQueue`, including workloads from sibling `LocalQueue`s that still have in-flight headroom.
- **`BestEffortFIFO`:** When a workload is held with `InFlightWalltimeLimitExceeded`, the scheduler leaves it inadmissible and continues evaluating subsequent workloads in the queue, admitting shorter jobs or jobs from sibling `LocalQueue`s while the blocked workload waits for burn-down.

{{% alert title="Warning" color="warning" %}}
When configuring `spec.inFlightLimit` on shared `ClusterQueue`s (especially with `LocalQueue`-scoped policies), use `queueingStrategy: BestEffortFIFO` or isolate tenants onto dedicated `ClusterQueue`s so an in-flight hold in one `LocalQueue` does not head-of-line block sibling queues.
{{% /alert %}}

## Runtime Lifecycle and Pre-Expiry Observability

### The `kueue.x-k8s.io/walltime` Label and Immutability

Users request a workload walltime using the human-readable [`kueue.x-k8s.io/walltime`](/docs/reference/labels-and-annotations/#kueuex-k8siowalltime) label on supported Kueue-managed workloads (`Job`, `JobSet`, `PyTorchJob`, `MPIJob`, `RayJob`, `RayCluster`, `Deployment`, `StatefulSet`, `Pod`, or directly on a `Workload` for custom CRDs):

- **Duration syntax:** Strictly positive integer tokens using `d` (days), `h` (hours), `m` (minutes), and `s` (seconds) in strictly descending order with no repeated units, whitespace, signs, decimals, or zero (for example, `"2h30m"`, `"3d"`, or `"90s"`, up to `2147483647` seconds).
- **Exclusivity with `kueue.x-k8s.io/max-exec-time-seconds`:** Mutating webhooks translate `kueue.x-k8s.io/walltime` into integer seconds (`kueue.x-k8s.io/max-exec-time-seconds` on jobs and `spec.maximumExecutionTimeSeconds` on `Workload`, tracked via the internal `kueue.x-k8s.io/walltime-translated` annotation). Specifying **both** `kueue.x-k8s.io/walltime` and `kueue.x-k8s.io/max-exec-time-seconds` manually on the same object is rejected at admission.
- **Post-admission immutability:** Once a job is unsuspended or its `Workload` transitions to `Admitted`, `kueue.x-k8s.io/walltime`, `kueue.x-k8s.io/max-exec-time-seconds`, and `Workload.spec.maximumExecutionTimeSeconds` become immutable and cannot be modified or removed.

### `Workload.status.expiresAt` and Preemption Accounting

Walltime measures cumulative `Admitted` execution time (excluding time spent waiting in queues). Once a bounded `Workload` becomes `Admitted`, Kueue computes and stamps a static UTC RFC3339 timestamp in `Workload.status.expiresAt`:

```text
expiresAt = admittedAt + max(0, maximumExecutionTimeSeconds - accumulatedPastExexcutionTimeSeconds)
```

- If a workload is preempted or evicted and later re-admitted, Kueue recomputes `status.expiresAt` from the new `Admitted` transition time minus previously accumulated execution time.
- When a workload is evicted, deactivated, or finished, Kueue clears `status.expiresAt` and removes its `kueue_workload_walltime_remaining_seconds` gauge series.
- When `expiresAt` elapses, Kueue deactivates the workload with reason `MaximumExecutionTimeExceeded` as part of [maximum execution time](/docs/concepts/workload/#maximum-execution-time) enforcement.

### Pre-Expiry Warnings (`WalltimeExpiringSoon`) and Grace Periods

To help workloads checkpoint cleanly before deactivation, `WalltimePolicy` provides two complementary settings:

- **`duration.warningLeadTimeSeconds`:** When remaining execution time reaches or falls below the effective `warningLeadTimeSeconds` (`now >= expiresAt - warningLeadTimeSeconds`), Kueue emits a `Warning` Kubernetes Event with reason `WalltimeExpiringSoon` on **both** the `Workload` and its controller owner (such as a `Job` or `JobSet`). Warnings are deduplicated to at most once per admission epoch using the controller-managed `kueue.x-k8s.io/walltime-warning-emitted-epoch` annotation so restarts and leader failovers do not duplicate events. In parallel, Kueue exports live remaining seconds on the `kueue_workload_walltime_remaining_seconds` Prometheus gauge for Alertmanager rules.
- **`duration.gracePeriodSeconds` vs. `PodSpec.terminationGracePeriodSeconds`:** `duration.gracePeriodSeconds` is a **validating ceiling** on each Pod template's `terminationGracePeriodSeconds`. Kueue **never mutates** `PodSpec.terminationGracePeriodSeconds`; instead, under `Enforce` mode, workloads whose `terminationGracePeriodSeconds` exceeds the effective `gracePeriodSeconds` are rejected at admission with reason `GracePeriod`. Users should set `terminationGracePeriodSeconds` explicitly within the policy's `gracePeriodSeconds` ceiling (and pair with `WalltimeExpiringSoon`) so checkpointing completes before forced termination.

## Slurm Parity Mapping

For operators familiar with Slurm partitions, QOS, and TRES time limits, the table below maps Slurm walltime concepts to their `WalltimePolicy` equivalents in Kueue:

| Slurm Concept | Kueue Equivalent | Notes |
| :--- | :--- | :--- |
| `--time` (`sbatch` / `srun`) | `kueue.x-k8s.io/walltime` label | Human-readable `d`/`h`/`m`/`s` syntax translated to `Workload.spec.maximumExecutionTimeSeconds` (mutually exclusive with `kueue.x-k8s.io/max-exec-time-seconds`). |
| `DefaultTime` | `spec.duration.defaultSeconds` | Most specific tier wins; injected under `Enforce` mode with an `AdmissionResponse` warning. |
| `MaxTime` / `MaxWall` | `spec.duration.maxSeconds` | Tightest ceiling across tiers wins; rejected at admission with reason `MaxWall`. |
| `OverPartQOS` | `spec.duration.overridePartitionMax: Allow` | Permitted only on `WalltimePolicy` targeting `WorkloadPriorityClass`; excludes `ClusterQueue` `duration.maxSeconds`. |
| `MaxTRESMins` / `MaxTRESMinsPerJob` | `spec.maxPerJob` (`name`, `limitSeconds`) | Tightest per-resource cap in resource-seconds; requires `duration.defaultSeconds`; rejected with reason `MaxTRESMinsPerJob`. |
| `GrpTRESRunMins` | `spec.inFlightLimit` (`name`, `limitSeconds`) | Aggregate live resource-seconds across `Admitted` workloads per scope; requires `InFlightResourceTimeQuotas` + `duration.defaultSeconds`; holds with `InFlightWalltimeLimitExceeded`. |
| `OverTimeLimit` | `spec.duration.gracePeriodSeconds` | Validating ceiling on `PodSpec.terminationGracePeriodSeconds` (never mutates user PodSpecs); rejected with reason `GracePeriod`. |
| `--signal` (pre-expiry notice) | `spec.duration.warningLeadTimeSeconds` | Emits deduplicated `WalltimeExpiringSoon` Warning Events on `Workload` and owner, paired with `kueue_workload_walltime_remaining_seconds`. |

## Alpha Limitations

- **Feature gates disabled by default:** Both `WalltimePolicy` and `InFlightResourceTimeQuotas` are `Alpha` (`v0.10`) and disabled by default.
- **Non-preempting `inFlightLimit`:** `spec.inFlightLimit` holds incoming workloads until running workloads burn down or finish; it does not preempt running workloads to free in-flight resource-time capacity.
- **Stateless in-flight accounting only:** `WalltimePolicy` governs per-workload bounds (`duration`, `maxPerJob`) and live in-flight admitted commitments (`inFlightLimit`). Historical or cumulative multi-job accounting across completed workloads is not part of the `v1alpha1` API.

## What's next?

- Enable the `WalltimePolicy` and `InFlightResourceTimeQuotas` [feature gates](/docs/installation/#change-the-feature-gates-configuration).
- For cluster administrators, follow [Setup Walltime Policies](/docs/tasks/manage/setup_walltime_policy/) to roll out policies from `Audit` to `Enforce`, configure `inFlightLimit`, and deploy Alertmanager rules, review the end-to-end [CERN NGT Walltime Recipe](/docs/tasks/manage/recipes/cern_ngt_walltime/), and configure least-privilege permissions in [Setup RBAC](/docs/tasks/manage/rbac/#giving-permissions-for-walltimepolicies).
- For workload users, follow [Run Workloads with Walltime](/docs/tasks/run/run_with_walltime/) for runnable `Job`, `JobSet`, `Pod`, and `StatefulSet` examples, checkpointing guidance, and diagnostics.
- Read the [v1alpha1 API reference](/docs/reference/kueue-alpha.v1alpha1/#kueue-x-k8s-io-v1alpha1-WalltimePolicy) for `WalltimePolicy`.
- Review the [`kueue.x-k8s.io/walltime` label reference](/docs/reference/labels-and-annotations/#kueuex-k8siowalltime) and [walltime Prometheus metrics](/docs/reference/metrics/#walltime-policy).
- Learn more about [Workload maximum execution time](/docs/concepts/workload/#maximum-execution-time).
