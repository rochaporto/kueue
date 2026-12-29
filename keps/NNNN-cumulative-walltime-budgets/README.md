# KEP-MMMM: Hard Cumulative Resource-Time Budgets (`GrpTRESMins` / `GrpWall`)

> **Companion Proposals (3-KEP Series):** This is **KEP 2 of 3** (3rd in sequence). It builds additively on **KEP 1A: Walltime Policies and Workload Execution-Time UX**, **KEP 1B: Stateless In-Flight Resource-Time Quotas**, and Kueue's native **Admission Fair Sharing (AFS)** to introduce hard cumulative tenant budgets (`GrpTRESMins`, `GrpWall`, `DenyOnLimit`) without embedding a billing database inside Kueue.

<!-- toc -->
- [Summary](#summary)
- [Motivation](#motivation)
  - [Goals](#goals)
  - [Non-Goals](#non-goals)
- [Proposal](#proposal)
  - [User Stories](#user-stories)
    - [Story 1: Zero-DB Hard Cumulative Stop Paired with AFS](#story-1-zero-db-hard-cumulative-stop-paired-with-afs)
    - [Story 2: Exact Fixed-Window GPU-Hour Allocations via Pluggable Ledger](#story-2-exact-fixed-window-gpu-hour-allocations-via-pluggable-ledger)
    - [Story 3: Immediate Rejection on Exhausted Budget (<code>DenyOnLimit</code>)](#story-3-immediate-rejection-on-exhausted-budget-denyonlimit)
  - [Slurm Parity Mapping](#slurm-parity-mapping)
  - [Notes/Constraints/Caveats](#notesconstraintscaveats)
  - [Risks and Mitigations](#risks-and-mitigations)
- [Design Details](#design-details)
  - [Architecture &amp; AdmissionCheck Flow](#architecture--admissioncheck-flow)
  - [API Changes](#api-changes)
    - [1. Additive <code>HardBudget</code> Extension on <code>WalltimePolicy</code>](#1-additive-hardbudget-extension-on-walltimepolicy)
    - [2. <code>ClusterQueue</code> &amp; <code>AdmissionCheck</code> Wiring with AFS](#2-clusterqueue--admissioncheck-wiring-with-afs)
  - [Interaction with Admission Fair Sharing (AFS)](#interaction-with-admission-fair-sharing-afs)
  - [Ledger Mode: Reservations, Clock Semantics &amp; Reconciliation](#ledger-mode-reservations-clock-semantics--reconciliation)
  - [Non-Blocking Queueing (<code>State: Retry</code>) &amp; Failure Policy](#non-blocking-queueing-state-retry--failure-policy)
  - [Security, RBAC Invariants &amp; Rollback](#security-rbac-invariants--rollback)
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
  - [Alternative 1: Built-in Historical Accounting Database (<code>slurmdbd</code> Equivalent) in Kueue](#alternative-1-built-in-historical-accounting-database-slurmdbd-equivalent-in-kueue)
  - [Alternative 2: Holding Over-Budget Workloads in <code>AdmissionCheck</code> <code>State: Pending</code>](#alternative-2-holding-over-budget-workloads-in-admissioncheck-state-pending)
  - [Alternative 3: Purely Out-of-Tree Custom CRDs Without <code>WalltimePolicy</code> Integration](#alternative-3-purely-out-of-tree-custom-crds-without-walltimepolicy-integration)
<!-- /toc -->

## Summary

This proposal extends the `WalltimePolicy` CRD introduced in **KEP 1A** with an optional, additive `spec.hardBudget` field to enforce hard cumulative resource-time quotas—pairing cleanly with Kueue's native **Admission Fair Sharing (AFS)**. Specifically, it introduces (with the corresponding Slurm concepts noted in parentheses for comparison):

1. **Zero-DB hard cumulative gating (`hardBudget.afs`)**: Gates workload admission against Kueue's native `LocalQueue.status.fairSharing.admissionFairSharingStatus.consumedResources` EWMA—letting AFS handle soft fairshare ordering below the cap and hard-stopping over-consuming tenants with zero external database dependencies.
2. **Pluggable exact accounting backend (`hardBudget.ledger`)**: Defines a clean `AdmissionCheck` contract for external accounting ledgers (`slurmdbd` equivalents) to enforce exact fixed-window or rolling-decay `GrpTRESMins` and `GrpWall` allocations with pessimistic upfront reservation and unused-time refunds.
3. **Non-blocking overage semantics (`Queue` vs. `Reject`)**: Uses `AdmissionCheck` `State: Retry` under `overageAction: Queue` (immediately releasing spatial `QuotaReserved` for sibling tenants) and `State: Rejected` under `overageAction: Reject` (`DenyOnLimit`).

## Motivation

Viewed through the **resource–time continuum** model introduced in **KEP 1A**, spatial quotas cap *instantaneous width* (GPUs held now) and **KEP 1B**'s `inFlightLimit` (`GrpTRESRunMins`) caps *near-term trajectory* (committed GPU-hours currently running)—while hard cumulative budgets (`GrpTRESMins`, `GrpWall`) cap the **total integrated spacetime volume** (`resources × duration`) a tenant may consume across a billing or decay window.

**KEP 1A** and **KEP 1B** solve per-job duration ceilings (`DefaultTime`, `MaxWall`, `OverPartQOS`), per-job resource-time caps (`MaxTRESMinsPerJob`), and stateless in-flight commitments (`GrpTRESRunMins`). Meanwhile, Kueue's native **Admission Fair Sharing (AFS)** tracks exponentially decayed historical resource consumption per `LocalQueue` (`usageHalfLifeTime`, `usageSamplingInterval`, `resourceWeights`).

However, AFS is strictly a **soft admission-ordering mechanism**:
- When a `ClusterQueue` is contended, AFS prioritizes `LocalQueue`s with lower historical usage.
- When a `ClusterQueue` has idle capacity, AFS **still admits** a heavy tenant indefinitely—it never blocks or rejects workloads when a team exhausts a cumulative GPU-hour allocation (`GrpTRESMins`) or job-hour cap (`GrpWall`). Upstream tracking issues [`kubernetes-sigs/kueue#28`](https://github.com/kubernetes-sigs/kueue/issues/28) (*"Add support for budgets"*) and [`kubernetes-sigs/kueue#6587`](https://github.com/kubernetes-sigs/kueue/issues/6587) (*"Wall time limits for ClusterQueues"*) specifically highlight the demand for time-windowed resource/cost budgets that halt admission when exhausted; this KEP provides a concrete, incremental implementation (zero-DB AFS gating in-tree, plus a pluggable `AdmissionCheck` ledger contract for fixed-window or cost-weighted budgets).
- Furthermore, AFS's `usageHalfLifeTime` is global and exponentially decaying; it cannot express fixed weekly/monthly allocations (`NoDecay`) or cross-cluster (MultiKueue) tenant budgets without an external ledger.

Separating this capability into KEP 2 keeps KEP 1 free of storage, billing-clock, and reservation-reconciliation complexity, while giving HPC/AI operators a standardized, composable API for hard cumulative budgets.

### Goals

- **100% additive API extension**: Add an optional `spec.hardBudget` discriminated union (`afs` | `ledger`) to `WalltimePolicy` without breaking KEP 1 policies.
- **Zero-DB v1 path (`hardBudget.afs`)**: Ship an in-tree `AdmissionCheck` controller (`walltime-budget-check`) that gates admission using Kueue's existing AFS `consumedResources` status.
- **Pluggable exact ledger contract (`hardBudget.ledger`)**: Define deterministic reservation, true-up/refund, and `FailClosed` / `FailOpen` semantics so external accounting services (Postgres, Spanner, Prometheus/TSDB) can enforce exact `GrpTRESMins` and `GrpWall` caps.
- **Zero spatial quota starvation**: Guarantee that over-budget workloads under `overageAction: Queue` emit `State: Retry` so Kueue immediately releases `QuotaReserved` for other tenants.

### Non-Goals

- **Embedding a durable billing database inside Kueue**: etcd is unsuitable for append-only historical accounting records; exact multi-week/monthly ledgers remain out-of-tree services behind the `hardBudget.ledger` contract.
- **Financial chargeback / invoicing UI**: This KEP enforces scheduling quotas and exports Prometheus budget metrics, not invoices.
- **Replacing Kueue AFS or Cohort Fair Sharing**: Soft decaying queue ordering and borrowing weights remain owned by native Kueue.

## Proposal

### User Stories

#### Story 1: Zero-DB Hard Cumulative Stop Paired with AFS
As a cluster administrator running Kueue with AFS (`usageHalfLifeTime: 168h`), I want to cap a `LocalQueue`'s decayed GPU usage at a hard threshold (`maxConsumedResources["nvidia.com/gpu"]: "60"`) without operating an external database, so a heavy tenant cannot monopolize idle GPUs past its rolling allocation.

#### Story 2: Exact Fixed-Window GPU-Hour Allocations via Pluggable Ledger
As a capacity lead allocating `10,000 GPU-hours` per month (`GrpTRESMins`) and `5,000 job-hours` (`GrpWall`) to `team-ml-research`, I want Kueue to reserve `TRES × requested_walltime` at admission (preventing mid-run budget kills), refund unused time when jobs finish early or OOM, and hold new jobs in queue once the monthly allocation is exhausted.

#### Story 3: Immediate Rejection on Exhausted Budget (`DenyOnLimit`)
As a platform operator managing an interactive or burst `LocalQueue`, I want over-budget submissions to fail fast (`overageAction: Reject`) instead of sitting in the queue indefinitely, giving users immediate feedback to switch queues or request a budget top-up.

### Slurm Parity Mapping

| Slurm Mechanism | Slurm Primitives | Kueue Equivalent (KEP 2) | Notes |
| :--- | :--- | :--- | :--- |
| **Fairshare ordering** | `PriorityDecayHalfLife`, `TRESBillingWeights` | Native Kueue AFS (`UsageBasedAdmissionFairSharing`) | Soft ordering below hard cap |
| **Approximate rolling cap** | `GrpTRESMins` (with `PriorityDecayHalfLife`) | `WalltimePolicy.spec.hardBudget.afs` | Zero external DB; reads `LocalQueue.status` EWMA |
| **Exact cumulative cap** | `GrpTRESMins`, `GrpWall`, `Flags=NoDecay` | `WalltimePolicy.spec.hardBudget.ledger` | Pluggable external ledger; supports `FixedWindow` & `RollingDecay` |
| **Over-budget behavior** | Default (`PENDING`) vs. `Flags=DenyOnLimit` | `overageAction: Queue` (`State: Retry`) vs. `Reject` (`State: Rejected`) | `State: Retry` releases `QuotaReserved` |

### Notes/Constraints/Caveats

- **AFS Approximate vs. Ledger Exact Semantics**: `LocalQueue.status.fairSharing.admissionFairSharingStatus.consumedResources` stores an exponentially decayed moving average in resource units (e.g., `nvidia.com/gpu: "64"`), not an exact cumulative GPU-hour integral. Operators who need exact fixed-window chargeback or `Cohort`/MultiKueue rollups should use `hardBudget.ledger`.
- **Billing Clock Start (Ledger Mode)**: Kueue's `maximumExecutionTimeSeconds` starts at `Workload` `Admitted`, which includes node autoscaling and image pull latency. External ledgers should default to billing from `Pod` `ContainersReady` to `Terminated` (avoiding charging tenants for cluster provisioning delays) while keeping Kueue's `Admitted` timer as the hard upper bound.
- **MultiKueue Accounting**: For multi-cluster deployments, `walltime-budget-check` runs on the **management cluster** against a centralized ledger, while `maximumExecutionTimeSeconds` enforcement runs locally on worker clusters.

### Risks and Mitigations

| Risk | Mitigation |
| :--- | :--- |
| **Spatial quota starvation** when over budget | Under `overageAction: Queue`, emit `AdmissionCheck` `State: Retry` (never `Pending`) so Kueue immediately releases `QuotaReserved` for sibling tenants. |
| **Phantom budget lock on OOM / controller crash** (Pessimistic Ledger mode) | Key reservations idempotently by `(workload_uid, admission_attempt_id)`. Reconcile terminal `Workload` (`Finished`/`Evicted`) transitions to refund `(requested - actual)` within 60s, backed by periodic orphan sweeps. |
| **External ledger outage blocking cluster** | Per-policy `failurePolicy: FailClosed \| FailOpen` (default `FailClosed` for strict budgets, `FailOpen` for best-effort queues), emitting `LedgerUnavailable` conditions and Prometheus alerts. |
| **Reservation over-estimation reducing utilization** | Default to `Pessimistic` reservation (guarantees no mid-run budget evictions and incentivizes accurate walltime estimates), with `Optimistic` periodic heartbeat debiting available as an opt-in mode. |

## Design Details

### Architecture & AdmissionCheck Flow

```mermaid
sequenceDiagram
    autonumber
    participant K as Kueue (AFS + Quota)
    participant C as walltime-budget-check
    participant A as LocalQueue AFS Status
    participant L as External Usage Ledger

    K->>K: AFS orders LocalQueues + reserves QuotaReserved
    K->>C: Evaluate AdmissionCheck (walltime-budget-check)
    alt hardBudget.afs configured
        C->>A: Read consumedResources vs. maxConsumedResources
    else hardBudget.ledger configured
        C->>L: Check cumulative budget + request reservation
    end
    alt Over budget & overageAction == Queue
        C-->>K: State=Retry (release QuotaReserved immediately)
    else Over budget & overageAction == Reject
        C-->>K: State=Rejected (deactivate Workload)
    else Under budget
        C-->>K: State=Ready (Kueue admits Workload)
        K-->>C: Workload Finished / Evicted (actual runtime)
        C->>L: True-up actual usage & refund unused reservation
    end
```

### API Changes

#### 1. Additive `HardBudget` Extension on `WalltimePolicy`

Extends `WalltimePolicySpec` from **KEP 1A** with one optional struct:

```go
type WalltimePolicySpec struct {
	// ...all KEP 1A and KEP 1B fields unchanged...

	// HardBudget optionally enforces a hard cumulative cap (Slurm GrpTRESMins / GrpWall).
	// Soft fairshare ordering remains delegated to Kueue's native Admission Fair Sharing (AFS).
	// +optional
	HardBudget *HardBudgetSpec `json:"hardBudget,omitempty"`
}

// HardBudgetSpec is a discriminated union: exactly one of AFS or Ledger must be set.
// +kubebuilder:validation:XValidation:rule="has(self.afs) != has(self.ledger)",message="exactly one of afs or ledger must be set"
type HardBudgetSpec struct {
	// OverageAction controls behavior when budget is exhausted:
	// "Queue" (AdmissionCheck State=Retry, releasing spatial quota) or "Reject" (Slurm DenyOnLimit).
	// +required
	OverageAction OverageAction `json:"overageAction"`

	// AFS gates admission against LocalQueue.status.fairSharing.admissionFairSharingStatus.consumedResources
	// with zero external database dependencies.
	// +optional
	AFS *AFSHardBudget `json:"afs,omitempty"`

	// Ledger delegates exact cumulative accounting (FixedWindow / RollingDecay, Pessimistic reservation)
	// to a pluggable external accounting service.
	// +optional
	Ledger *LedgerHardBudget `json:"ledger,omitempty"`
}

type AFSHardBudget struct {
	// MaxConsumedResources caps the decayed AFS consumedResources values per resource.
	// +required
	MaxConsumedResources corev1.ResourceList `json:"maxConsumedResources"`
}

type LedgerHardBudget struct {
	// Window controls how historical consumption resets or decays: "FixedWindow" or "RollingDecay".
	// +required
	Window BudgetWindow `json:"window"`

	// ReservationMode controls debit timing: "Pessimistic" (default) or "Optimistic".
	// +kubebuilder:default=Pessimistic
	// +optional
	ReservationMode *ReservationMode `json:"reservationMode,omitempty"`

	// FailurePolicy controls behavior if the external ledger is unreachable:
	// "FailClosed" (default) or "FailOpen".
	// +kubebuilder:default=FailClosed
	// +optional
	FailurePolicy *FailurePolicy `json:"failurePolicy,omitempty"`

	// Limits maps resource names (or "walltime" for GrpWall) to cumulative ceilings in resource-seconds.
	// +required
	// +listType=map
	// +listMapKey=name
	// +kubebuilder:validation:MaxItems=64
	Limits []ResourceTimeLimit `json:"limits"`
}
```

#### 2. `ClusterQueue` & `AdmissionCheck` Wiring with AFS

```yaml
apiVersion: config.kueue.x-k8s.io/v1beta2
kind: Configuration
admissionFairSharing:
  usageHalfLifeTime: "168h"
  usageSamplingInterval: "5m"
  resourceWeights:
    nvidia.com/gpu: 10.0
    cpu: 1.0
    memory: 1.0
---
apiVersion: kueue.x-k8s.io/v1beta2
kind: ClusterQueue
metadata:
  name: h100-training
spec:
  namespaceSelector: {}
  admissionScope:
    admissionMode: UsageBasedAdmissionFairSharing
  admissionChecksStrategy:
    admissionChecks:
      - name: walltime-budget-check
  resourceGroups:
    - coveredResources: ["cpu", "memory", "nvidia.com/gpu"]
      flavors:
        - name: h100-flavor
          resources:
            - name: "nvidia.com/gpu"
              nominalQuota: 512
---
apiVersion: kueue.x-k8s.io/v1beta2
kind: AdmissionCheck
metadata:
  name: walltime-budget-check
spec:
  controllerName: kueue.x-k8s.io/walltime-budget-controller
```

### Interaction with Admission Fair Sharing (AFS)

- **Layered responsibilities**: AFS orders competing `LocalQueue`s when capacity is contended; `walltime-budget-check` acts as a hard stop once a tenant exceeds `hardBudget`.
- **Zero-DB `hardBudget.afs` check**: For every resource $r$ in `maxConsumedResources`, the controller compares `LocalQueue.status.fairSharing.admissionFairSharingStatus.consumedResources[r]` against `maxConsumedResources[r]`. When usage decays below the threshold on subsequent AFS sampling intervals (`usageSamplingInterval`), retried workloads become eligible automatically.

### Ledger Mode: Reservations, Clock Semantics & Reconciliation

For `hardBudget.ledger`:
1. **Idempotent reservation**: On admission check, the controller requests a reservation keyed by `(workload_uid, admission_attempt_id)` for $\text{requested}(r) \times \text{maximumExecutionTimeSeconds}$ (under `Pessimistic` mode).
2. **Preemption & re-admission**: If a workload is preempted, the controller settles actual usage for that admission attempt, refunds the unused remainder, and requests a fresh reservation for the remaining walltime upon re-admission.
3. **Completion & orphan sweep**: On `Workload` `Finished` or `Evicted`, the controller records actual runtime (defaulting to `Pod.ContainersReady` → `Terminated`, capped by `Admitted` duration) and refunds unused reservation within `<= 60s`. A periodic reconciler sweeps orphaned reservations whose `Workload` no longer exists or is terminal.

### Non-Blocking Queueing (`State: Retry`) & Failure Policy

- **No `WalltimePolicy` / no `hardBudget`**: `walltime-budget-check` immediately marks `State: Ready` (pass-through) so opt-out queues incur zero blocking overhead.
- **`overageAction: Queue`**: Emits `State: Retry` with `Reason: CumulativeBudgetExhausted` and exact numeric delta (`consumed vs. limit`), releasing `QuotaReserved` immediately.
- **`overageAction: Reject`**: Emits `State: Rejected`, causing Kueue to deactivate the workload with a clear budget-exhaustion message.
- **`Audit` mode**: When `WalltimePolicy.spec.enforcementMode == Audit`, `walltime-budget-check` emits metrics/events for projected overages and returns `State: Ready`.

### Security, RBAC Invariants & Rollback

- **Least-privilege controller**: `walltime-budget-controller` holds read access to `Workload`, `LocalQueue`, `ClusterQueue`, `Cohort`, `WorkloadPriorityClass`, and `WalltimePolicy`, and write access strictly to `Workload.status` (`admissionChecks`) and `WalltimePolicy.status`.
- **Rollback & kill-switch**:
  1. *Per-policy*: Switch `enforcementMode` to `Audit` or remove `spec.hardBudget`.
  2. *Cluster-wide*: Remove `walltime-budget-check` from `ClusterQueue.spec.admissionChecksStrategy.admissionChecks` or disable the `CumulativeWalltimeBudgets` feature gate.

### Feature Gates

- `CumulativeWalltimeBudgets` (Alpha, default `false`): Enables `WalltimePolicy.spec.hardBudget` validation and the `walltime-budget-check` `AdmissionCheck` controller.

### Test Plan

#### Unit Tests
- Discriminated union validation (`afs` vs. `ledger` mutually exclusive; required fields per mode).
- `hardBudget.afs` threshold evaluation against `LocalQueue.status.fairSharing.admissionFairSharingStatus.consumedResources`.
- Pessimistic reservation, early-exit refund math, preemption/re-admission true-up, and `FailClosed`/`FailOpen` error handling.

#### Integration Tests
- `walltime-budget-check` emitting `State: Retry` on overage and verifying immediate `QuotaReserved` release so a second `LocalQueue` is admitted.
- `overageAction: Reject` deactivating workloads with `CumulativeBudgetExhausted`.
- Idempotent crash recovery and orphan reservation sweep against a mock ledger backend.

#### E2E Tests
- Two `LocalQueue`s sharing an AFS-enabled `ClusterQueue`, verifying AFS fair ordering below the cap, hard stop at `maxConsumedResources`, automatic recovery after decay, and `< 0.5%` 24h drift in `ledger` mode.

### Graduation Criteria

#### Alpha
- Feature gate `CumulativeWalltimeBudgets` implemented with `hardBudget.afs` and pluggable `hardBudget.ledger` interface.
- Unit and integration tests passing for `State: Retry` quota release, `Reject`, and `Audit` mode.

#### Beta
- Reference out-of-tree ledger adapter published and tested in CI.
- Prometheus metrics (`kueue_walltime_budget_consumed_resource_seconds`, `kueue_walltime_budget_ledger_drift_seconds`) stable.
- API promoted to `v1beta2`.

#### GA
- MultiKueue centralized ledger compatibility verified.
- Performance benchmarks confirming `<= 2s` p99 `AdmissionCheck` evaluation latency and `99.99%` zero-orphan reservation reconciliation.

## Implementation History

- `2026-12-21`: Split from unified walltime proposal into KEP 2 (hard cumulative budgets) building additively on KEP 1.

## Drawbacks

- `AdmissionCheck` runs after `QuotaReserved=True`, so `State: Retry` involves a brief spatial-quota reserve-and-release cycle when a tenant is over budget.
- Exact fixed-window accounting (`hardBudget.ledger`) requires operating an external ledger service alongside Kueue.

## Alternatives

### Alternative 1: Built-in Historical Accounting Database (`slurmdbd` Equivalent) in Kueue
Store full historical `Workload` execution records inside Kueue (via CRDs or an embedded database).
- **Pros**: Complete out-of-the-box Slurm parity without external components.
- **Cons**: etcd is poorly suited for append-only historical ledgers; introduces heavy retention, backup, and scaling burdens to Kueue's control plane.

### Alternative 2: Holding Over-Budget Workloads in `AdmissionCheck` `State: Pending`
Leave `AdmissionCheckState` in `Pending` until budget frees up.
- **Pros**: Simpler retry loop.
- **Cons**: Pins `QuotaReserved=True` on the `ClusterQueue`, starving other tenants of idle GPUs while the blocked tenant waits for its budget window to reset or decay.

### Alternative 3: Purely Out-of-Tree Custom CRDs Without `WalltimePolicy` Integration
Define a separate third-party CRD for cumulative budgets unrelated to `WalltimePolicy`.
- **Pros**: Zero changes to `WalltimePolicy`.
- **Cons**: Fragments admin configuration across two policy CRDs targeting the same `LocalQueue`/`ClusterQueue`/`Cohort` scopes. Adding `spec.hardBudget` to `WalltimePolicy` keeps a single, coherent policy surface.
