---
title: "Walltime Policies"
date: 2026-12-22
weight: 12
description: >
  Hierarchical execution duration limits, pre-expiry warnings, and stateless in-flight resource-time quotas (GrpTRESRunMins) for Kueue workloads.
---

{{< feature-state state="alpha" for_version="v0.22" >}}

{{% alert title="Note" color="primary" %}}
`WalltimePolicy` and `InFlightResourceTimeQuotas` are currently Alpha features and are disabled by default.

Enable `WalltimePolicy=true` for hierarchical duration policies, human-readable walltime labels, `Workload.status.expiresAt`, and pre-expiry observability. Enable `InFlightResourceTimeQuotas=true` (requires `WalltimePolicy=true`) to also enforce stateless `inFlightLimit` (`GrpTRESRunMins`) quotas in the scheduler. Check the [Installation](/docs/installation/#change-the-feature-gates-configuration) guide for details on feature gate configuration.
{{% /alert %}}

# Walltime Policies

A `WalltimePolicy` is a cluster-scoped policy resource that extends Kueue's per-workload execution limit (`Workload.spec.maximumExecutionTimeSeconds`) with:

1. **Hierarchical duration policies** across `Cohort`, `ClusterQueue`, `LocalQueue`, and `WorkloadPriorityClass` — including default walltimes (`DefaultTime`), maximum walltimes (`MaxTime`/`MaxWall`), QoS partition overrides (`OverPartQOS`), `terminationGracePeriodSeconds` ceilings (`gracePeriodSeconds`), per-job resource-time ceilings (`maxPerJob` / `MaxTRESMinsPerJob`), and safe `Audit` rollout mode.
2. **Unified batch & interactive UX** — human-readable `kueue.x-k8s.io/walltime` labels (e.g., `12h`, `3d`, `1h30m`) across all Kueue-managed workloads (`Job`, `JobSet`, `PyTorchJob`, `RayJob`, plain `Pod`, Kubeflow `Notebook`), static `Workload.status.expiresAt` visibility, and pre-expiry `WalltimeExpiringSoon` Events and Prometheus metrics.
3. **Stateless in-flight resource-time quotas** (`inFlightLimit` / Slurm `GrpTRESRunMins`) — bounds the total committed `requested_TRES × remaining_walltime` across admitted workloads in a scope directly inside Kueue's core admission loop, without external database dependencies.

## Policy Targeting and Conflict Detection

Each `WalltimePolicy` must set **exactly one** of:

- `spec.targetRef`: targets a single `Cohort`, `ClusterQueue`, `LocalQueue` (requires `namespace`), or `WorkloadPriorityClass`.
- `spec.targetSelector`: targets all objects of a given `kind` matching `labelSelector` (for example, all `LocalQueue`s labeled `tier: standard`). Limits such as `inFlightLimit` apply independently to each matched object.

If two or more `WalltimePolicy` objects match the same target object, the `WalltimePolicy` controller sets the `PolicyConflict=True` and `Active=False` status conditions and lists the overlapping target keys in `status.conflictingTargets`. Rather than silently merging conflicting policies, Kueue **fails closed** on conflicting targets (or emits an `[Audit]` warning if all conflicting policies are in `Audit` mode).

## Precedence and Validation Semantics

Static defaulting and validation run synchronously in Kueue's jobframework webhooks (with the `Workload` webhook acting as a safety net for out-of-tree integrations):

1. **Label translation & dual-label check**: `kueue.x-k8s.io/walltime` supports `d`, `h`, `m`, and `s` suffixes (e.g., `12h`, `3d`, `1h30m`). Setting both `kueue.x-k8s.io/walltime` and `kueue.x-k8s.io/max-exec-time-seconds` on the same object is rejected immediately to prevent ambiguity.
2. **Default injection (`duration.defaultSeconds`)**: If a workload omits walltime and `enforcementMode: Enforce`, Kueue injects the most specific `duration.defaultSeconds` in order:
   `WorkloadPriorityClass` → `LocalQueue` → `ClusterQueue` → `Cohort` (child → root), and returns a Kubernetes `AdmissionResponse` warning naming the governing policy.
3. **Effective max duration (`duration.maxSeconds`)**:
   - Standard resolution takes the tightest (`min`) limit across all matched tiers:
     `min(ClusterQueue.maxSeconds, Cohort.maxSeconds..., LocalQueue.maxSeconds, WorkloadPriorityClass.maxSeconds)`.
   - If the matched `WorkloadPriorityClass` policy sets `duration.overridePartitionMax: Allow` (Slurm `OverPartQOS`), `ClusterQueue.maxSeconds` is excluded from the `min(...)` calculation (tighter `LocalQueue` or `WorkloadPriorityClass` limits still apply).
4. **Grace period ceiling (`duration.gracePeriodSeconds`)**: Validates that no PodTemplate sets `terminationGracePeriodSeconds` above `duration.gracePeriodSeconds`. Kueue never mutates user PodSpecs.
5. **Per-job resource-time (`maxPerJob`)**: For each entry `{name, limitSeconds}` in `maxPerJob`, Kueue checks `sum(requested(name)) * maximumExecutionTimeSeconds <= limitSeconds` across all `PodSets`. Webhook validation requires `duration.defaultSeconds` whenever `maxPerJob` or `inFlightLimit` is configured so unbounded workloads cannot bypass resource-time math.
6. **Post-admission immutability**: Once a workload is admitted (or reserves quota), increasing or removing `maximumExecutionTimeSeconds` (or changing the job's walltime label while unsuspended) is rejected.

## Audit vs. Enforce Mode

`spec.enforcementMode` supports two values:

- `Enforce` (default): Actively injects `duration.defaultSeconds`, rejects static ceiling violations, and holds workloads that exceed `inFlightLimit`.
- `Audit`: Strictly non-destructive. Never mutates `maximumExecutionTimeSeconds`, never rejects admissions, and never blocks scheduling. Instead, it emits `[Audit]` `AdmissionResponse` warnings and increments `kueue_walltime_policy_decisions_total{mode="Audit",...}` so cluster administrators can validate policy impact before switching to `Enforce`.

## In-Flight Resource-Time Quotas (`inFlightLimit`)

When `InFlightResourceTimeQuotas` is enabled, Kueue evaluates each applicable `inFlightLimit` during the core scheduling cycle **before** reserving spatial `QuotaReserved`:

```text
Committed(r) = sum_{w in Admitted(scope)} requested(w, r) * max(0, remainingExecTime(w))
admissible iff Committed(r) + requested(candidate, r) * remainingBudget(candidate) <= inFlightLimit[r]
```

Where `remainingExecTime(w)` is computed deterministically from `Workload.spec.maximumExecutionTimeSeconds - Workload.status.accumulatedPastExecutionTimeSeconds - (now - Admitted.LastTransitionTime)`.

- If the check fails in `Enforce` mode, Kueue leaves the workload inadmissible with `QuotaReserved=False, Reason=InFlightWalltimeLimitExceeded` without pinning spatial quota, allowing sibling queues/tenants to be admitted immediately.
- `inFlightLimit` is **non-preempting** in Alpha: blocked workloads wait for active workloads to complete or burn down remaining walltime, and Kueue automatically schedules a burn-down retry timer.

## Pre-Expiry Observability

- **Static `Workload.status.expiresAt`**: Written once upon each `Admitted` transition (zero periodic etcd churn) and cleared when the workload is deactivated or no longer admitted.
- **Pre-expiry Kubernetes Events**: When remaining execution time reaches `duration.warningLeadTimeSeconds`, Kueue emits a `Warning` Event with reason `WalltimeExpiringSoon` on both the `Workload` and its controller owner (e.g., `Job`, `JobSet`, `Pod`, `Notebook`).
- **Prometheus metrics**:
  - `kueue_workload_walltime_remaining_seconds{namespace, localqueue, clusterqueue, workload}`
  - `kueue_walltime_inflight_committed_resource_seconds{scope, resource}`
  - `kueue_walltime_policy_decisions_total{policy, mode, action, reason}`

## Slurm Parity Mapping

| Slurm Level | Slurm Primitives | Kueue Equivalent |
| :--- | :--- | :--- |
| **Job / Session** | `--time`, `--signal` | `kueue.x-k8s.io/walltime` / `max-exec-time-seconds`, `terminationGracePeriodSeconds` |
| **Global / Account** | Global `slurm.conf`, Account hierarchy | Root / Parent `Cohort` + `WalltimePolicy` |
| **Partition / Tier** | `MaxTime`, `DefaultTime`, `OverTimeLimit` | `ClusterQueue` + `WalltimePolicy` |
| **Association** | `MaxWall`, `MaxTRESMinsPerJob`, `GrpTRESRunMins` | `LocalQueue` + `WalltimePolicy` |
| **QoS** | `Priority`, `MaxWall`, `OverPartQOS` | `WorkloadPriorityClass` + `WalltimePolicy` (`overridePartitionMax: Allow`) |
