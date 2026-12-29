# KEP-PPPP: Stateless In-Flight Resource-Time Quotas (`GrpTRESRunMins`)

> **Companion Proposals (3-KEP Series):** This is **KEP 1B of 3**. It builds additively on **KEP 1A: Walltime Policies and Workload Execution-Time UX** by adding stateless in-flight resource-time quotas (`spec.inFlightLimit` / Slurm `GrpTRESRunMins`) to `WalltimePolicy` and Kueue's core admission loop. Hard cumulative tenant budgets (`GrpTRESMins` / `GrpWall`) follow in **KEP 2: Hard Cumulative Resource-Time Budgets**.

<!-- toc -->
- [Summary](#summary)
- [Motivation](#motivation)
  - [Goals](#goals)
  - [Non-Goals](#non-goals)
- [Proposal](#proposal)
  - [User Stories](#user-stories)
    - [Story 1: Preventing Multi-Day Jobs from Locking Up Cluster Capacity](#story-1-preventing-multi-day-jobs-from-locking-up-cluster-capacity)
    - [Story 2: Scaling Per-Tenant In-Flight Caps via <code>targetSelector</code>](#story-2-scaling-per-tenant-in-flight-caps-via-targetselector)
  - [Slurm Parity Mapping](#slurm-parity-mapping)
  - [Notes/Constraints/Caveats](#notesconstraintscaveats)
  - [Risks and Mitigations](#risks-and-mitigations)
- [Design Details](#design-details)
  - [Architecture &amp; Core Scheduler Flow](#architecture--core-scheduler-flow)
  - [API Changes](#api-changes)
  - [In-Flight Resource-Time Accounting (<code>GrpTRESRunMins</code>)](#in-flight-resource-time-accounting-grptresrunmins)
  - [Scheduler Integration, Burn-Down Timers &amp; Interactions](#scheduler-integration-burn-down-timers--interactions)
  - [Observability, RBAC &amp; Rollback](#observability-rbac--rollback)
  - [Feature Gates](#feature-gates)
  - [Test Plan](#test-plan)
    - [Unit Tests](#unit-tests)
    - [Integration Tests](#integration-tests)
    - [E2E Tests](#e2e-tests)
  - [Graduation Criteria](#graduation-criteria)
    - [Alpha](#alpha)
    - [Beta](#beta)
    - [GA](#ga)
- [Implementation History](#implementation-history)
- [Drawbacks](#drawbacks)
- [Alternatives](#alternatives)
  - [Alternative 1: Enforcing <code>inFlightLimit</code> via <code>AdmissionCheck</code> (<code>State: Retry</code>)](#alternative-1-enforcing-inflightlimit-via-admissioncheck-state-retry)
  - [Alternative 2: Integrating <code>inFlightLimit</code> into Kueue's Preemptor in Alpha](#alternative-2-integrating-inflightlimit-into-kueues-preemptor-in-alpha)
<!-- /toc -->

## Summary

This proposal extends the `WalltimePolicy` CRD introduced in **KEP 1A** with an optional, additive `spec.inFlightLimit` field that enforces **stateless in-flight resource-time quotas** (corresponding to Slurm's `GrpTRESRunMins`) directly inside Kueue's core admission loop—using live in-memory `Workload` state with zero external database dependencies and zero spatial `QuotaReserved` pinning.

## Motivation

In the **resource–time continuum** model introduced in **KEP 1A**, spatial quotas (`ClusterQueue` `nominalQuota`) bound *how many accelerators a tenant holds right now*, and KEP 1A's duration ceilings (`DefaultTime`, `MaxWall`, `MaxTRESMinsPerJob`) bound *any individual job*. However, neither prevents a tenant from submitting dozens of `48h` jobs concurrently and locking up all available GPUs for days—starving short turnaround experiments, interactive sessions, and maintenance drain windows.

Slurm solves this with **`GrpTRESRunMins`**: a cap on the sum of `TRES × remaining_walltime` across all currently running jobs in a partition, account, association, or QoS. As running jobs progress, their remaining walltime decays continuously and new workloads become eligible automatically without waiting for full job completion.

Splitting `inFlightLimit` into **KEP 1B** isolates all `pkg/scheduler` hot-path changes, burn-down re-evaluation timers, and scale benchmarks into a dedicated, reviewable proposal—keeping KEP 1A free of scheduler risk and KEP 2 focused strictly on cumulative historical budgets.

### Goals

- **100% additive API extension**: Add optional `spec.inFlightLimit` (`[]ResourceTimeLimit`, keyed by `name` with integer `limitSeconds`—matching KEP 1A's `maxPerJob` and Kubernetes API Linter rules) to `WalltimePolicy`, scoping independently per matched `Cohort`, `ClusterQueue`, `LocalQueue`, or `WorkloadPriorityClass` (including per-object scoping for `targetSelector`).
- **Stateless core admission gating (zero spatial quota starvation)**: Evaluate `inFlightLimit` inside Kueue's core admission cycle *before* reserving `QuotaReserved`, so blocked workloads never pin spatial GPUs or trigger `AdmissionCheck` `State: Retry` churn.
- **Deterministic bounded-walltime invariant**: Enforce via the `WalltimePolicy` validating webhook that any `WalltimePolicy` setting `inFlightLimit` also configures `duration.defaultSeconds`, preventing unbounded workloads from breaking resource-time sums.
- **Safe rollout & observability**: Honor `enforcementMode: Audit | Enforce` and export live committed resource-time via `kueue_walltime_inflight_committed_resource_seconds`.

### Non-Goals

- **`inFlightLimit`-triggered preemption in Alpha/v1**: High-priority workloads blocked by `inFlightLimit` wait for burn-down or completion in v1; integrating `inFlightLimit` into Kueue's preemptor is deferred to Beta/v2.
- **Historical cumulative budgets (`GrpTRESMins`, `GrpWall`)**: Scoped to **KEP 2**.
- **Walltime-aware backfill scheduling**: Fitting short jobs into gang drain gaps is deferred to a future KEP.

## Proposal

### User Stories

#### Story 1: Preventing Multi-Day Jobs from Locking Up Cluster Capacity
As a cluster administrator, I want to cap each tenant `LocalQueue`'s total in-flight committed resource-time (`sum(requested_TRES * remaining_walltime)` across admitted workloads) to `2048 GPU-hours` (`GrpTRESRunMins`), so a single tenant can run either 64 GPUs for 32 hours or 256 GPUs for 8 hours—never locking up 256 GPUs for 48 hours and starving short turnaround jobs.

#### Story 2: Scaling Per-Tenant In-Flight Caps via `targetSelector`
As a platform operator managing 100+ tenant `LocalQueue`s labeled `tier: standard`, I want to attach a single `WalltimePolicy` with `targetSelector` and `inFlightLimit: [{name: nvidia.com/gpu, limitSeconds: 7372800}]` (`2048 GPU-hours`) that applies an independent `2048 GPU-hour` in-flight budget to each matched `LocalQueue`.

### Slurm Parity Mapping

| Slurm Mechanism | Slurm Primitive | Kueue Equivalent (KEP 1B) | Enforcement Layer |
| :--- | :--- | :--- | :--- |
| **In-flight commitment cap** | `GrpTRESRunMins` | `WalltimePolicy.spec.inFlightLimit` | Kueue Core Admission Loop (`pkg/scheduler`) |
| **Scoped per tenant / partition / QoS** | Assoc / Partition / QoS `GrpTRESRunMins` | `targetRef` or `targetSelector` (per matched object) | `WalltimePolicy` + `pkg/scheduler` |

### Notes/Constraints/Caveats

- **Pre-existing unbounded workloads**: If an `Admitted` workload has `maximumExecutionTimeSeconds == nil` (e.g., admitted before `WalltimePolicy` was enabled), the scheduler treats its remaining time conservatively (using `duration.max` if configured, or blocking new admissions with a clear condition/warning until the legacy workload finishes).
- **Interaction with `Cohort` borrowing and `FairSharing`**: Spatial borrowing (`Cohort` / `FairSharing`) and `inFlightLimit` are conjunctive gates—a workload must satisfy both spatial quota (including borrowable capacity) and every applicable `inFlightLimit` along its `LocalQueue` → `ClusterQueue` → `Cohort` → `WorkloadPriorityClass` chain.
- **Interaction with `BestEffortFIFO`**: When a head-of-line workload is inadmissible solely due to `inFlightLimit`, `BestEffortFIFO` allows a smaller or shorter workload behind it (whose `TRES × requested_walltime` fits inside the remaining `inFlightLimit` headroom) to be admitted immediately—naturally rewarding short turnaround jobs.

### Risks and Mitigations

| Risk | Mitigation |
| :--- | :--- |
| **Time-dependent eligibility drift** (workloads become eligible purely as time passes, with no K8s API events) | Track the minimum time delta $\Delta t$ needed for the highest-priority `inFlightLimit`-blocked workload per scope to fit (`excess / total_running_TRES`) and schedule a bounded requeue timer (clamped to a configurable minimum interval, e.g. `30s`) alongside immediate re-evaluation on any `Workload` completion/eviction. |
| **Scheduler hot-path overhead at 10k+ workloads** | Baseline evaluation scans active admitted workloads per scope using exact $\max(0, \text{expiresAt} - \text{now})$ arithmetic. For large-scale optimization, pair incremental per-scope sums of $(\sum \text{TRES},\ \sum \text{TRES} \times \text{expiresAt})$ with a per-scope expiration-ordered min-heap: purge all entries with $\text{expiresAt} \le \text{now}$ before evaluating $\sum(\text{TRES} \times \text{expiresAt}) - \text{now} \times \sum \text{TRES}$ so expired-but-not-yet-evicted workloads never inject negative terms, preserving exactness in amortized $O(1)$ time per check. |
| **Unbounded workloads breaking `inFlightLimit` math** | The `WalltimePolicy` validating webhook rejects any `WalltimePolicy` with `inFlightLimit` unless `duration.defaultSeconds` is also configured, and `WorkloadWebhook` rejects `nil` `maximumExecutionTimeSeconds` under `Enforce` policies. |

## Design Details

### Architecture & Core Scheduler Flow

```mermaid
sequenceDiagram
    autonumber
    participant S as Kueue Scheduler (pkg/scheduler)
    participant C as In-Memory Cache (Admitted Workloads)
    participant T as Burn-Down Requeue Timer

    S->>S: Pick candidate Workload (AFS / Priority order)
    S->>C: Evaluate spatial quota + inFlightLimit check (purge expired)
    alt Exceeds inFlightLimit (Enforce)
        S->>S: Mark inadmissible (InFlightWalltimeLimitExceeded, no QuotaReserved)
        S->>T: Schedule wake-up at max(30s, excess / active_TRES)
        Note over S: Under BestEffortFIFO, shorter jobs behind it can admit immediately
    else Fits spatial quota AND inFlightLimit
        S->>C: Reserve QuotaReserved & Admit Workload
        C->>C: Update per-scope in-flight accumulators & expiry min-heap
    end
```

### API Changes

Extends `WalltimePolicySpec` from **KEP 1A** with one optional map-typed list (`[]ResourceTimeLimit`, honoring Kubernetes API Linter `nomaps`/`nodurations` rules):

```go
type WalltimePolicySpec struct {
	// ...all KEP 1A fields unchanged (EnforcementMode, TargetRef, TargetSelector, Duration, MaxPerJob)...

	// InFlightLimit caps the sum of (requested_TRES * remaining_walltime) across all
	// currently Admitted workloads in each matched target scope (Slurm GrpTRESRunMins).
	// Evaluated in Kueue's core admission loop before QuotaReserved; non-preempting in v1.
	// The WalltimePolicy validating webhook requires Duration.DefaultSeconds when set.
	// +optional
	// +listType=map
	// +listMapKey=name
	// +kubebuilder:validation:MaxItems=64
	InFlightLimit []ResourceTimeLimit `json:"inFlightLimit,omitempty"`
}
```

Example:
```yaml
apiVersion: kueue.x-k8s.io/v1beta2
kind: WalltimePolicy
metadata:
  name: standard-tenant-queues
spec:
  enforcementMode: Enforce
  targetSelector:
    kind: LocalQueue
    labelSelector:
      matchLabels:
        tier: standard
  duration:
    defaultSeconds: 14400          # 4h
    maxSeconds: 172800             # 48h
  inFlightLimit:
    - name: nvidia.com/gpu
      limitSeconds: 7372800        # 2048 GPU-hours per matched LocalQueue
```

### In-Flight Resource-Time Accounting (`GrpTRESRunMins`)

For each matched scope (`LocalQueue`, `ClusterQueue`, `Cohort`, `WorkloadPriorityClass`) with `inFlightLimit`, Kueue computes:

$$\text{remainingExecTime}(w) = \max\Big(0,\ \text{maximumExecutionTimeSeconds}(w) - \text{accumulatedPastExecutionTimeSeconds}(w) - (\text{now} - \text{admittedTransition}(w))\Big)$$

$$\text{Committed}(r) = \sum_{w \in \text{Admitted}(\text{scope})} \text{requested}(w, r) \times \text{remainingExecTime}(w)$$

A candidate workload $c$ is admissible iff for every resource $r$ in `inFlightLimit` across all governing policies:

$$\text{Committed}(r) + \text{requested}(c, r) \times \text{remainingExecTime}(c) \le \text{inFlightLimit}[r]$$

*(Note: for a preempted workload being re-admitted, $\text{remainingExecTime}(c) = \text{maximumExecutionTimeSeconds}(c) - \text{accumulatedPastExecutionTimeSeconds}(c)$, so prior run time is not double-counted.)*

**Handling expired-but-not-yet-evicted workloads (`expiresAt < now`) in cached accumulators:**
Because $\max(0, \text{expiresAt} - \text{now})$ is non-linear, naively keeping an expired `Admitted` workload (whose eviction/cleanup is still in progress) inside a linear accumulator $\sum(\text{TRES} \times \text{expiresAt}) - \text{now} \times \sum \text{TRES}$ would inject a negative term and undercount committed resource-time. The baseline implementation evaluates $\max(0, \text{remainingExecTime}(w))$ directly per scope; when cached accumulators are enabled for scale, each scope pairs $(\sum \text{TRES},\ \sum \text{TRES} \times \text{expiresAt})$ with an expiration-ordered min-heap and purges all workloads with $\text{expiresAt} \le \text{now}$ prior to reading the sum, preserving exact equivalence to the $\max(0, \dots)$ formula in amortized $O(1)$ time per evaluation.

### Scheduler Integration, Burn-Down Timers & Interactions

- **Pre-`QuotaReserved` check**: `inFlightLimit` runs alongside spatial quota checks in `pkg/scheduler` before `QuotaReserved` is granted. On failure under `enforcementMode: Enforce`, Kueue records `Condition QuotaReserved=False, Reason=InFlightWalltimeLimitExceeded` with exact numeric values (e.g., `In-flight nvidia.com/gpu 1980h + 96h exceeds 2048h limit; retrying when 28h clears`) and releases nothing because no spatial quota was pinned.
- **Burn-down wake-up**: Because $\text{Committed}(r)$ decays at rate $\sum_{w \in \text{Admitted}} \text{requested}(w, r)$ per second, the earliest time the excess clears (assuming no early completions) is $\Delta t = \text{excess} / \sum \text{requested}(w, r)$. Kueue schedules a per-scope timer at `max(minRequeueInterval, Δt)` (default `minRequeueInterval = 30s`) and cancels/fires early whenever any admitted workload in that scope completes or is evicted.
- **`Audit` mode**: When `enforcementMode == Audit`, `inFlightLimit` overages are recorded in `kueue_walltime_policy_decisions_total{mode="Audit", action="in_flight_hold"}` without blocking admission.

### Observability, RBAC & Rollback

- **Prometheus metrics**:
  - `kueue_walltime_inflight_committed_resource_seconds{scope_kind, scope_name, resource}` — live committed resource-seconds per governed scope.
  - `kueue_walltime_policy_decisions_total{policy, mode, action, reason}` — counts `InFlightWalltimeLimitExceeded` holds (`Audit` vs. `Enforce`).
- **RBAC**: Inherits KEP 1A's cluster-scoped `WalltimePolicy` RBAC unchanged.
- **Rollback**: Flip `enforcementMode` to `Audit`, remove `spec.inFlightLimit`, or disable the `InFlightResourceTimeQuotas` feature gate.

### Feature Gates

- `InFlightResourceTimeQuotas` (Alpha, default `false`; requires `WalltimePolicy` enabled): Enables `spec.inFlightLimit` validation, in-memory accumulators, core admission checks, and burn-down wake-up timers.

### Test Plan

#### Unit Tests
- `inFlightLimit` arithmetic, including preempted/re-admitted workloads with non-zero `accumulatedPastExecutionTimeSeconds`, multi-PodSet workloads, and expired-but-terminating workloads (`max(0, ...)`).
- Amortized $O(1)$ min-heap-purged accumulator equivalence vs. direct $\max(0, \dots)$ sum across admit, expiry-before-eviction (`expiresAt < now`), evict, and finish transitions.
- `WalltimePolicy` validating webhook rejecting `inFlightLimit` without `duration.defaultSeconds`.

#### Integration Tests
- Workload held with `InFlightWalltimeLimitExceeded` without pinning spatial `QuotaReserved`, verifying sibling `LocalQueue`s are admitted immediately and shorter jobs behind it admit under `BestEffortFIFO`.
- Automatic re-admission triggered both by active workload completion and by burn-down timer expiry.
- `Audit` mode metering projected holds without blocking admission.

#### E2E Tests
- Multi-tenant cluster verifying `GrpTRESRunMins` across two `LocalQueue`s sharing a `ClusterQueue` (with `targetSelector`), confirming zero spatial quota starvation and predictable short-job turnaround.

### Graduation Criteria

#### Alpha
- Feature gate `InFlightResourceTimeQuotas` implemented with unit and integration tests.
- Documented interaction with `BestEffortFIFO`, `Cohort`, and `AdmissionFairSharing`.

#### Beta
- E2E tests running in CI and Prometheus metrics stable.
- Evaluate demand for `inFlightLimit`-triggered preemption before GA.

#### GA
- Scale benchmarks confirming `< 5%` admission throughput overhead at 10k+ queued workloads.
- MultiKueue compatibility verified.

## Implementation History

- `2026-12-28`: Split out from KEP 1 into dedicated **KEP 1B** to isolate `pkg/scheduler` changes from KEP 1A's zero-scheduler-impact policies and UX.

## Drawbacks

- Introduces time-dependent admission eligibility into `pkg/scheduler`, requiring careful timer coalescing (`minRequeueInterval`) to avoid scheduling storms at scale.
- Non-preempting v1 behavior means a high-priority job can still wait behind lower-priority jobs if `inFlightLimit` is saturated (mitigated by setting higher `inFlightLimit` on high-priority QoS or enabling preemption in Beta/v2).

## Alternatives

### Alternative 1: Enforcing `inFlightLimit` via `AdmissionCheck` (`State: Retry`)
Evaluate `GrpTRESRunMins` in a built-in `AdmissionCheck` after `QuotaReserved=True`, emitting `State: Retry` on overage.
- **Pros**: Keeps `pkg/scheduler` untouched.
- **Cons**: Introduces reserve-and-release spatial quota churn under contention and breaks `BestEffortFIFO` short-job bypass. Because `inFlightLimit` is purely stateless over Kueue's already-cached `Workload`s, core admission-loop evaluation is cleaner and faster (while `AdmissionCheck` remains the right boundary for external/cumulative budgets in **KEP 2**).

### Alternative 2: Integrating `inFlightLimit` into Kueue's Preemptor in Alpha
Allow high-priority workloads to preempt lower-priority workloads solely to free `inFlightLimit` GPU-hours in v1.
- **Pros**: Strict priority ordering even when `inFlightLimit` is the bottleneck.
- **Cons**: Preempting a job frees `TRES × remaining_walltime` (a 2D knapsack problem), significantly expanding Alpha review complexity. Keeping v1 non-preempting de-risks Alpha and lets real operator demand guide Beta/v2 preemption heuristics.
