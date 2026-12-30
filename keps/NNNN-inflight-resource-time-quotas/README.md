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

- **Pre-existing unbounded workloads**: If an in-flight (`QuotaReserved` or `Admitted`) workload has `maximumExecutionTimeSeconds == nil` (e.g., admitted before `WalltimePolicy` was enabled), the scheduler treats its remaining time conservatively (using `duration.maxSeconds` if configured, or blocking new admissions with a clear condition/warning until the legacy workload finishes).
- **Interaction with `Cohort` borrowing and `FairSharing`**: Spatial borrowing (`Cohort` / `FairSharing`) and `inFlightLimit` are conjunctive gates—a workload must satisfy both spatial quota (including borrowable capacity) and every applicable `inFlightLimit` along its `LocalQueue` → `ClusterQueue` → `Cohort` → `WorkloadPriorityClass` chain.
- **Interaction with `BestEffortFIFO` vs. `StrictFIFO`**:
  - Under **`BestEffortFIFO`**, when a head-of-line workload is inadmissible solely due to `inFlightLimit`, a smaller or shorter workload behind it (whose `TRES × requested_walltime` fits inside the remaining `inFlightLimit` headroom) is admitted immediately—naturally rewarding short turnaround jobs.
  - Under **`StrictFIFO`**, Kueue's `ClusterQueue` queue (`pkg/queue/cluster_queue.go`) uses a single heap where any non-`NamespaceMismatch` pushback keeps the blocked head-of-line workload in front. Consequently, an `inFlightLimit`-blocked head-of-line workload in one `LocalQueue` will stall sibling `LocalQueue`s sharing the same `StrictFIFO` `ClusterQueue`. Operators requiring per-`LocalQueue` `inFlightLimit` isolation should use `BestEffortFIFO` or separate `ClusterQueue`s.
- **Workloads with pending `AdmissionChecks` (`QuotaReserved=True`, `Admitted=False`)**: Because `AssumeWorkload` (`pkg/cache`) adds `QuotaReserved` workloads to `ClusterQueue.Workloads` before `Admitted=True` (when `admittedTransition` is still `nil`), `inFlightLimit` counts all `QuotaReserved` and `Admitted` workloads from reservation time onward—preventing concurrent over-commitment while `AdmissionChecks` are pending.

### Risks and Mitigations

| Risk | Mitigation |
| :--- | :--- |
| **Time-dependent eligibility drift** (workloads become eligible purely as time passes, with no K8s API events) | Compute the exact burn-down clearance delta $\Delta t$ via **piecewise integration over the per-scope expiration min-heap** (accounting for burn-rate step-downs as earlier workloads expire, rather than naive linear `excess / sum(requested)`), guard `candidate_cost > inFlightLimit[r]` (withholding timers instead of dividing by zero or busy-looping every `30s`), and schedule a bounded `ClusterQueue`/cohort requeue timer clamped to `minRequeueInterval` (default `30s`) alongside immediate re-evaluation on any `Workload` admission, completion, or eviction. |
| **Scheduler hot-path overhead at 10k+ workloads** | Baseline evaluation scans in-flight (`QuotaReserved` + `Admitted`) workloads per scope using exact $\max(0, \text{expiresAt} - \text{now})$ arithmetic over an extended lock-free `cache.Snapshot` (including `WalltimePolicy`, `LocalQueue`, `ClusterQueue`/`Cohort`, and `WorkloadPriorityClass` labels for `targetSelector`). For large-scale optimization, pair incremental per-scope sums of $(\sum \text{TRES},\ \sum \text{TRES} \times \text{expiresAt})$ with a per-scope expiration-ordered min-heap: purge all entries with $\text{expiresAt} \le \text{now}$ before evaluating $\sum(\text{TRES} \times \text{expiresAt}) - \text{now} \times \sum \text{TRES}$ so expired-but-not-yet-evicted workloads never inject negative terms, preserving exactness in amortized $O(1)$ time per check. |
| **Unnecessary preemption when blocked by `inFlightLimit`** | Evaluate `inFlightLimit` compatibility **before** issuing asynchronous preemptions in `pkg/scheduler/scheduler.go`, ensuring Kueue never preempts running workloads for a candidate that cannot satisfy `inFlightLimit`. |
| **Unbounded workloads breaking `inFlightLimit` math** | The `WalltimePolicy` validating webhook rejects any `WalltimePolicy` with `inFlightLimit` unless `duration.defaultSeconds` is also configured, and `WorkloadWebhook` rejects `nil` `maximumExecutionTimeSeconds` under `Enforce` policies. |

## Design Details

### Architecture & Core Scheduler Flow

```mermaid
sequenceDiagram
    autonumber
    participant S as Kueue Scheduler (pkg/scheduler)
    participant C as Cache Snapshot (QuotaReserved + Admitted + Policies)
    participant T as Piecewise Burn-Down Timer

    S->>S: Pick candidate Workload (AFS / Priority order)
    S->>C: Evaluate spatial quota + inFlightLimit (before async preemption)
    alt Candidate alone > inFlightLimit[r] (Enforce)
        S->>S: Mark inadmissible (Reason=InFlightWalltimeLimitExceeded, no timer)
    else Exceeds inFlightLimit[r] with active commitments (Enforce)
        S->>S: Mark inadmissible (Reason=InFlightWalltimeLimitExceeded, no QuotaReserved)
        S->>T: Schedule CQ/cohort wake-up at max(30s, piecewise_clear_dt)
        Note over S: BestEffortFIFO admits shorter jobs; StrictFIFO holds CQ head
    else Fits spatial quota AND inFlightLimit
        S->>C: Reserve QuotaReserved (AssumeWorkload tracks from reservation)
        C->>C: Update per-scope in-flight accumulators & expiry min-heap
    end
```

### API Changes

Extends `WalltimePolicySpec` from **KEP 1A** with one optional map-typed list (`[]ResourceTimeLimit`, honoring Kubernetes API Linter `nomaps`/`nodurations` rules):

```go
type WalltimePolicySpec struct {
	// ...all KEP 1A fields unchanged (EnforcementMode, TargetRef, TargetSelector, Duration, MaxPerJob)...

	// InFlightLimit caps the sum of (requested_TRES * remaining_walltime) across all
	// currently in-flight (QuotaReserved or Admitted) workloads in each matched target scope (Slurm GrpTRESRunMins).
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

For each matched scope (`LocalQueue`, `ClusterQueue`, `Cohort`, `WorkloadPriorityClass`) with `inFlightLimit`, Kueue sums over all **in-flight (`QuotaReserved` or `Admitted`)** workloads $w \in \text{InFlight}(\text{scope})$ tracked in `ClusterQueue.Workloads` (via `AssumeWorkload` in `pkg/cache`):

- If $w$ is **`Admitted`** (`admittedTransition(w) != nil`):
  $$\text{remainingExecTime}(w) = \max\Big(0,\ \text{maximumExecutionTimeSeconds}(w) - \text{accumulatedPastExecutionTimeSeconds}(w) - (\text{now} - \text{admittedTransition}(w))\Big)$$
- If $w$ is **`QuotaReserved`-only** (`admittedTransition(w) == nil`, e.g., awaiting `AdmissionChecks`):
  $$\text{remainingExecTime}(w) = \max\Big(0,\ \text{maximumExecutionTimeSeconds}(w) - \text{accumulatedPastExecutionTimeSeconds}(w)\Big)$$

$$\text{Committed}(r) = \sum_{w \in \text{InFlight}(\text{scope})} \text{requested}(w, r) \times \text{remainingExecTime}(w)$$

Let $\text{Cost}(c, r) = \text{requested}(c, r) \times \text{remainingExecTime}(c)$ be the candidate workload's resource-time demand (for a preempted workload being re-admitted, $\text{remainingExecTime}(c) = \text{maximumExecutionTimeSeconds}(c) - \text{accumulatedPastExecutionTimeSeconds}(c)$, so prior run time is not double-counted).

A candidate workload $c$ is admissible iff for every resource $r$ in `inFlightLimit` across all governing policies:

$$\text{Committed}(r) + \text{Cost}(c, r) \le \text{inFlightLimit}[r]$$

**Handling expired-but-not-yet-evicted workloads (`expiresAt < now`) in cached accumulators:**
Because $\max(0, \text{expiresAt} - \text{now})$ is non-linear, naively keeping an expired `Admitted` workload (whose eviction/cleanup is still in progress) inside a linear accumulator $\sum(\text{TRES} \times \text{expiresAt}) - \text{now} \times \sum \text{TRES}$ would inject a negative term and undercount committed resource-time. The baseline implementation evaluates $\max(0, \text{remainingExecTime}(w))$ directly per scope; when cached accumulators are enabled for scale, each scope pairs $(\sum \text{TRES},\ \sum \text{TRES} \times \text{expiresAt})$ with an expiration-ordered min-heap and purges all workloads with $\text{expiresAt} \le \text{now}$ prior to reading the sum (while tracking `QuotaReserved`-only workloads separately as fixed non-burning commitments until `Admitted`), preserving exact equivalence to the $\max(0, \dots)$ formula in amortized $O(1)$ time per evaluation.

### Scheduler Integration, Burn-Down Timers & Interactions

- **`cache.Snapshot` extension (`pkg/cache`)**: Because `pkg/cache/snapshot.go` and `pkg/cache/clusterqueue_snapshot.go` do not currently snapshot `LocalQueue`s, `WorkloadPriorityClass`es, `WalltimePolicy` objects, or target object labels needed by `targetSelector`, KEP 1B extends `cache.Snapshot` to capture immutable views of `WalltimePolicy` specs and the labels/hierarchy of `LocalQueue`, `ClusterQueue`, `Cohort`, and `WorkloadPriorityClass` objects. This keeps `inFlightLimit` evaluation 100% in-memory and lock-free during the scheduling cycle.
- **Pre-`QuotaReserved` check, preemption compatibility & status `Reason`**:
  - `inFlightLimit` runs inside `pkg/scheduler` alongside spatial quota checks **before** `QuotaReserved` is granted and **before** issuing asynchronous preemptions (`pkg/scheduler/scheduler.go`), so Kueue never preempts running workloads for a candidate that would still be inadmissible due to `inFlightLimit` (recall that Kueue's scheduler issues preemptions asynchronously and re-queues without admitting in the same cycle).
  - Update the scheduler's inadmissible status patch path (`UnsetQuotaReservationWithCondition` in `pkg/scheduler/scheduler.go`, which currently hardcodes `Reason: "Pending"`) so `inFlightLimit` rejections under `enforcementMode: Enforce` record `Condition QuotaReserved=False, Reason=InFlightWalltimeLimitExceeded` with exact numeric values (e.g., `In-flight nvidia.com/gpu 1980h + 96h exceeds 2048h limit; retrying when 28h clears`) and release nothing because no spatial quota was pinned.
- **Unsatisfiable candidate guard (`Cost(c, r) > inFlightLimit[r]`)**: Because `maxPerJob` is optional, a candidate may alone exceed `inFlightLimit[r]` and can never fit even when `Committed(r) == 0`. Whenever $\text{Cost}(c, r) > \text{inFlightLimit}[r]$, Kueue marks the workload inadmissible (`Reason=InFlightWalltimeLimitExceeded`, noting that the single workload exceeds the scope's `inFlightLimit`) and **withholds burn-down timers**—preventing divide-by-zero (`active_TRES == 0`) and `30s` busy-loop requeues.
- **Piecewise burn-down wake-up over the expiration min-heap**:
  - A naive linear estimate `excess / sum(requested)` wakes prematurely whenever an earlier-expiring workload finishes and drops the scope's burn rate before the excess clears. For example, given `W1` (`100 GPUs`, `0.5h` remaining) and `W2` (`10 GPUs`, `5h` remaining) with `excess = 70 GPU-hours`, linear `70 / 110 = 0.636h` wakes too early (at `0.5h`, `W1` expires having burned only `50 GPU-hours`, leaving `20 GPU-hours` at `10 GPUs/h`), whereas the true clearance time is `0.5h + 20 / 10 = 2.5h`.
  - Instead, Kueue computes exact clearance time $\Delta t$ by **piecewise integration over the scope's expiration-ordered min-heap** of actively burning `Admitted` workloads ($t_0 = \text{now} < t_1 \le t_2 \le \dots \le t_k$):
    1. Initialize remaining excess $E = \text{Committed}(r) + \text{Cost}(c, r) - \text{inFlightLimit}[r]$ and active burn rate $R = \sum_{j=1}^k \text{requested}(w_j, r)$ (excluding `QuotaReserved`-only workloads, whose `Admitted` clock has not started).
    2. For each segment $[t_{i-1}, t_i]$, compute maximum burn $D_i = R \cdot (t_i - t_{i-1})$.
    3. If $E \le D_i$, return exact clear time $\Delta t = (t_{i-1} - \text{now}) + E / R$. Otherwise set $E \leftarrow E - D_i$, $R \leftarrow R - \text{requested}(w_i, r)$, and advance to the next expiration boundary.
    4. If all `Admitted` workloads expire and $E > 0$ still remains (e.g., remaining commitment is held solely by `QuotaReserved`-only workloads pending `AdmissionChecks`), withhold the timer and rely on normal admission/eviction/completion event re-evaluation.
  - For scopes blocking multiple resources, take $\max_r \Delta t_r$, clamp to `max(minRequeueInterval, Δt)` (default `minRequeueInterval = 30s`), and schedule a requeue via `QueueInadmissibleWorkloads` (`pkg/queue/manager.go`, which requeues at `ClusterQueue`/cohort granularity)—cancelling or firing early whenever any in-flight workload in that scope completes or is evicted.
- **`StrictFIFO` vs. `BestEffortFIFO` queueing**: Under `BestEffortFIFO`, shorter workloads behind an `inFlightLimit`-blocked head admit immediately. Under `StrictFIFO`, `pkg/queue/cluster_queue.go` keeps the blocked head at the front of the single `ClusterQueue` heap (stalling sibling `LocalQueue`s on the same `ClusterQueue`), which is documented explicitly for operators.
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
*(Place new scheduler and cache tests in dedicated files such as `pkg/scheduler/inflight_walltime_test.go` and `pkg/cache/inflight_walltime_test.go` to keep existing test files maintainable.)*
- `inFlightLimit` arithmetic, including preempted/re-admitted workloads with non-zero `accumulatedPastExecutionTimeSeconds`, `QuotaReserved`-only workloads (`admittedTransition == nil`), multi-PodSet workloads, and expired-but-terminating workloads (`max(0, ...)`).
- Unsatisfiable candidate guard (`requested(c, r) * remainingExecTime(c) > inFlightLimit[r]`) verifying no divide-by-zero (`active_TRES == 0`) and no burn-down timer scheduling.
- Piecewise expiration-heap burn-down integration (including staggered expiries such as `W1: 100 GPUs × 0.5h` + `W2: 10 GPUs × 5h`, `excess = 70 GPUh` → exact `2.5h` clear time, and `QuotaReserved`-only non-burning commitments).
- Amortized $O(1)$ min-heap-purged accumulator equivalence vs. direct $\max(0, \dots)$ sum across reserve, admit, expiry-before-eviction (`expiresAt < now`), evict, and finish transitions.
- `cache.Snapshot` propagation of `WalltimePolicy`, `LocalQueue`, `ClusterQueue`/`Cohort`, and `WorkloadPriorityClass` labels for `targetSelector`.
- `WalltimePolicy` validating webhook rejecting `inFlightLimit` without `duration.defaultSeconds`.

#### Integration Tests
- Workload held with `QuotaReserved=False, Reason=InFlightWalltimeLimitExceeded` (never hardcoded `Pending`) without pinning spatial `QuotaReserved`, verifying sibling `LocalQueue`s admit immediately and shorter jobs behind it admit under `BestEffortFIFO` (while documenting and verifying `StrictFIFO` single-heap head-of-line behavior).
- Async preemption guard: verify Kueue does not issue preemptions for a candidate that fails `inFlightLimit`.
- `QuotaReserved`-only workload (pending `AdmissionCheck`) counted toward `Committed(r)` immediately upon `AssumeWorkload`.
- Automatic re-admission triggered both by active workload completion and by piecewise burn-down timer expiry (`QueueInadmissibleWorkloads`).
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
- `2026-12-30`: Refined piecewise expiration-heap burn-down calculation (with `candidate > inFlightLimit` guard), `QuotaReserved`-only accounting, `cache.Snapshot` label/policy extension, pre-preemption `inFlightLimit` ordering, `InFlightWalltimeLimitExceeded` status reason wiring, and `StrictFIFO` single-heap queueing semantics.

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
