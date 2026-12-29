# KEP-NNNN: Walltime Policies and Workload Execution-Time UX

> **Companion Proposals (3-KEP Series):** This is **KEP 1A of 3**. It introduces zero-scheduler-impact walltime policies (`WalltimePolicy` CRD, admission webhooks) and batch/interactive execution-time UX (`kueue.x-k8s.io/walltime`, `expiresAt`, pre-expiry Events/metrics). Stateless in-flight resource-time quotas (`GrpTRESRunMins`) build additively in **KEP 1B: Stateless In-Flight Resource-Time Quotas**, and hard cumulative tenant budgets (`GrpTRESMins` / `GrpWall`) build additively in **KEP 2: Hard Cumulative Resource-Time Budgets**.

<!-- toc -->
- [Summary](#summary)
- [Motivation](#motivation)
  - [Goals](#goals)
  - [Non-Goals](#non-goals)
- [Proposal](#proposal)
  - [User Stories](#user-stories)
    - [Story 1: Cluster Admin Enforcing Partition, Tenant &amp; QoS Walltime Ceilings](#story-1-cluster-admin-enforcing-partition-tenant--qos-walltime-ceilings)
    - [Story 2: Researcher Running Batch Jobs and Interactive GPU Sessions](#story-2-researcher-running-batch-jobs-and-interactive-gpu-sessions)
  - [Slurm Parity Mapping](#slurm-parity-mapping)
  - [Notes/Constraints/Caveats](#notesconstraintscaveats)
  - [Risks and Mitigations](#risks-and-mitigations)
- [Design Details](#design-details)
  - [Architecture &amp; Admission Flow](#architecture--admission-flow)
  - [API Changes](#api-changes)
    - [1. <code>WalltimePolicy</code> CRD](#1-walltimepolicy-crd)
    - [2. Workload Expression &amp; CLI Diagnostics](#2-workload-expression--cli-diagnostics)
  - [Precedence and Validation Semantics](#precedence-and-validation-semantics)
  - [Pre-Expiry Warnings &amp; Observability](#pre-expiry-warnings--observability)
  - [Security, RBAC Invariants &amp; Rollback](#security-rbac-invariants--rollback)
  - [Feature Gates](#feature-gates)
  - [Phased Implementation PR Plan](#phased-implementation-pr-plan)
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
  - [Alternative 1: Inline Fields on <code>ClusterQueue</code>, <code>LocalQueue</code>, <code>Cohort</code>, and <code>WorkloadPriorityClass</code>](#alternative-1-inline-fields-on-clusterqueue-localqueue-cohort-and-workloadpriorityclass)
  - [Alternative 2: Relying on External Admission Policy Engines (Kyverno / OPA Gatekeeper)](#alternative-2-relying-on-external-admission-policy-engines-kyverno--opa-gatekeeper)
  - [Alternative 3: Standalone Non-Kueue Pod Controller for Interactive Sessions](#alternative-3-standalone-non-kueue-pod-controller-for-interactive-sessions)
<!-- /toc -->

## Summary

This proposal extends Kueue's existing per-workload execution limit (`maximumExecutionTimeSeconds`) with hierarchical walltime policies and batch/interactive execution-time UX—with **zero changes to Kueue's core scheduling loop (`pkg/scheduler`)** and zero external database dependencies. Specifically, it introduces (with the corresponding Slurm concepts noted in parentheses for comparison):

1. **Hierarchical execution duration policies** (`WalltimePolicy` CRD) across `Cohort` (global/account), `ClusterQueue` (Partition / accelerator tier), `LocalQueue` (Association/tenant), and `WorkloadPriorityClass` (QoS), including default walltimes (`DefaultTime`) with `AdmissionResponse` warnings, maximum walltimes (`MaxTime`/`MaxWall`), QoS overrides (`OverPartQOS`), validating `gracePeriod` ceilings (`OverTimeLimit`), strictly non-destructive `Audit` rollout mode, and per-job resource-time ceilings (`MaxTRESMinsPerJob`).
2. **Unified batch & interactive UX on native Kueue constructs**: uniform walltime enforcement across Kueue-managed batch jobs (`Job`, `JobSet`, `PyTorchJob`, `RayJob`) and interactive sessions (plain `Pod`, `StatefulSet`, ContainerSSH—with out-of-tree integrations such as Kubeflow `Notebook` covered via their underlying `Pod`/`StatefulSet` or `Workload`) via Kueue's existing jobframework webhooks (+ `Workload` safety net)—adding human-readable duration input (`kueue.x-k8s.io/walltime`, e.g., `10h`, `3d`), static `Workload.status.expiresAt` visibility (zero etcd churn), and configurable pre-expiry warnings (`warningLeadTime`) via Kubernetes Events and Prometheus/Alertmanager.

## Motivation

Like spacetime in physics, cluster capacity is not purely spatial—it is a **resource–time continuum** (`resources × duration`). Knowing CPU, memory, and GPU quotas tells the scheduler *what fits right now*, whereas walltime defines the **trajectory of the cluster**: how long capacity remains committed and when gaps will open up for upcoming workloads. Scheduling without walltime is like managing a parking garage with no exit times—you can count occupied bays, but you cannot predict when space will clear or prevent a single long-running workload from monopolizing the garage for days.

Organizations migrating batch AI/ML training, scientific computing, and interactive GPU sessions (e.g., plain `Pod`s, `StatefulSet`s, ContainerSSH, or notebooks backed by `StatefulSet`s/`Pod`s) from Slurm or custom in-house controllers to Kubernetes with Kueue rely on walltime limits as a primary capacity-management primitive. Today, Kueue provides:

- **Spatial quotas** (`ClusterQueue` `nominalQuota`, `borrowingLimit`, `lendingLimit`): how many resources a tenant may hold *concurrently*.
- **Per-workload execution caps** (`Workload.spec.maximumExecutionTimeSeconds` via `kueue.x-k8s.io/max-exec-time-seconds`, introduced in `kubernetes-sigs/kueue#3125` / `#3302`): cumulative `Admitted` runtime enforcement across preemption/eviction cycles, excluding queue wait time.
- **Broad workload integrations**: native support for batch frameworks (`Job`, `JobSet`, Kubeflow `PyTorchJob`/`TFJob`/`JAXJob`/`XGBoostJob`/`PaddleJob`, `RayJob`) plus `StatefulSet`s and plain `Pod`s (with out-of-tree frameworks supported via the `Workload` API).

However, three policy and UX gaps remain—echoed by upstream community requests such as [`kubernetes-sigs/kueue#7029`](https://github.com/kubernetes-sigs/kueue/issues/7029) (*"Provide a default timeout on a job"*), [`kubernetes-sigs/kueue#6587`](https://github.com/kubernetes-sigs/kueue/issues/6587) (*"Wall time limits for ClusterQueues"*), and scientific computing platforms like [CERN's Next Generation Triggers (NGT)](https://endusers.cncf.io/architectures/cern-scientific-computing/) that currently rely on custom Kyverno policies and external stop scripts. Closing these gaps also provides the bounded walltime foundation required by in-flight quotas (**KEP 1B**) and long-term time-windowed budgets ([`kubernetes-sigs/kueue#28`](https://github.com/kubernetes-sigs/kueue/issues/28) / **KEP 2**):

- **No policy enforcement or ergonomics for `maximumExecutionTimeSeconds`**: Cluster admins cannot declare a mandatory `DefaultTime` (with a user-visible admission warning), enforce `MaxTime`/`MaxWall` ceilings across `Cohort`, `ClusterQueue`, `LocalQueue`, and `WorkloadPriorityClass` (including `OverPartQOS`), or accept human-readable durations (`10h`, `3d`). Omitting the label leaves runtime unbounded, allowing stuck jobs or forgotten notebooks to pin accelerators indefinitely. External admission policy engines such as **Kyverno** or **OPA Gatekeeper** lack native awareness of Kueue's `LocalQueue` → `ClusterQueue` → `Cohort` → `WorkloadPriorityClass` hierarchy, `OverPartQOS` precedence, and multi-PodSet resource totals (`MaxTRESMinsPerJob`).
- **No pre-expiry warnings or per-workload countdown visibility**: Interactive GPU users and long-running training jobs need a configurable lead-time warning (Kubernetes Event + Prometheus/Alertmanager) and `kubectl`-readable `expiresAt` / `remaining` visibility before eviction triggers.
- **No per-job resource-time cap (`MaxTRESMinsPerJob`)**: Admins cannot bound the product of job size and duration (e.g., allowing 8 GPUs for 48h or 16 GPUs for 24h, capped at 384 GPU-hours per job).

### Goals

- **Hierarchical walltime policies with safe rollout**: Allow administrators to declare `default`, `max`, `gracePeriod` (validating ceiling), `warningLeadTime`, `overridePartitionMax`, `maxPerJob`, and strictly non-destructive `enforcementMode` (`Audit` | `Enforce`) scoped via `targetRef` or `targetSelector` (`matchLabels`) to `Cohort`, `ClusterQueue`, `LocalQueue`, and `WorkloadPriorityClass` with deterministic precedence and `PolicyConflict` detection.
- **Standardize on Kueue's native workload constructs**: Cover both batch workloads (`Job`, `JobSet`, `PyTorchJob`, `RayJob`) and interactive GPU sessions (plain `Pod`, `StatefulSet`, ContainerSSH) through Kueue's existing jobframework webhooks—with the `Workload` webhook providing a safety net for out-of-tree frameworks (such as future or external Kubeflow `Notebook` integrations)—and default `LocalQueue`s.
- **Ergonomic user experience & pre-expiry observability**: Add label `kueue.x-k8s.io/walltime` (`10h`, `3d`, `1h30m`) alongside `kueue.x-k8s.io/max-exec-time-seconds` (rejecting dual-label conflicts), return Kubernetes `AdmissionResponse` warnings when defaults are injected, persist static `expiresAt` in `Workload.status` (zero etcd write churn), and emit configurable lead-time warnings via Kubernetes Events and Prometheus (`kueue_workload_walltime_remaining_seconds`, delegating external notifications to Alertmanager).
- **Zero scheduler hot-path impact**: Deliver full policy and UX value via webhooks and lightweight status/event reconciliation without modifying `pkg/scheduler`.

### Non-Goals

- **In-flight resource-time quotas (`GrpTRESRunMins`)**: Scoped to **KEP 1B**, which adds `spec.inFlightLimit` to `WalltimePolicy` and integrates with `pkg/scheduler`.
- **Hard cumulative tenant budgets (`GrpTRESMins`, `GrpWall`)**: Scoped to **KEP 2**, which adds `spec.hardBudget` (`afs` | `ledger`) to `WalltimePolicy`.
- **Runtime walltime extensions & admin cap overrides (post-v1 candidate)**: Allowing users to extend/shorten a running workload up to `originalStart + effectiveMax` or admins to grant per-workload exceptions beyond `duration.max` is noted as a possible post-v1 enhancement; v1 enforces post-admission immutability.
- **Per-`ResourceFlavor` lifetime overrides inside a single multi-flavor `ClusterQueue` (post-v1 candidate)**: v1 relies on 1 `ClusterQueue`/`LocalQueue` per accelerator tier (e.g., B300 vs. T4) and a root `Cohort` for global defaults.
- **`PodsReady` clock start (post-Alpha candidate)**: KEP 1A strictly reuses Kueue's existing `Admitted` clock for `maximumExecutionTimeSeconds`; configurable `clockStart: Admitted | PodsReady` (paired with `waitForPodsReady.timeout`) is deferred to a follow-up enhancement.
- **Outbound HTTP webhook dispatchers in Kueue core & standalone non-Kueue pod controllers**: Kueue emits Kubernetes `Warning` Events and Prometheus gauges (Alertmanager handles external webhooks/Slack/email); interactive sessions standardize on Kueue's native `Pod`/`StatefulSet` integrations (or out-of-tree `Workload` integrations).

## Proposal

### User Stories

#### Story 1: Cluster Admin Enforcing Partition, Tenant & QoS Walltime Ceilings
As a cluster administrator managing accelerator `ClusterQueue`s (`h100-training`, `t4-interactive`) under a root `Cohort`, I want to roll out walltime policies in non-destructive `Audit` mode first, default omitted walltimes to `4h` (with an admission warning to the user), cap standard workloads at `48h` and `384 GPU-hours` per job, validate `terminationGracePeriodSeconds <= 5m`, and allow `qos-high-priority` (`WorkloadPriorityClass`) to override the partition cap up to `72h` (Slurm `OverPartQOS`).

#### Story 2: Researcher Running Batch Jobs and Interactive GPU Sessions
As an ML researcher or scientific computing user submitting a `JobSet`, `Job`, `PyTorchJob`, `RayJob`, `StatefulSet`, or plain `Pod` to a Kueue `LocalQueue`, I want to declare my expected walltime in hours or days (`12h`, `3d`) without touching admin CRDs, see a clear warning if a default applies, inspect `expiresAt` and `remaining` with `kubectl`, receive a pre-expiry warning (Kubernetes Event / Alertmanager) before eviction, and checkpoint or save my work cleanly during `terminationGracePeriodSeconds`.

### Slurm Parity Mapping

| Slurm Level | Slurm Primitives | Kueue Equivalent (KEP 1A) | Enforcement Layer |
| :--- | :--- | :--- | :--- |
| **Job / Session** | `--time`, `--signal` | `kueue.x-k8s.io/walltime` / `max-exec-time-seconds`, `terminationGracePeriodSeconds` | Webhook + Native Kueue + K8s |
| **Global / Account** | Global `slurm.conf`, Account hierarchy | Root / Parent `Cohort` + `WalltimePolicy` | Webhook |
| **Partition / Tier** | `MaxTime`, `DefaultTime`, `OverTimeLimit` | `ClusterQueue` (1 per accelerator tier in v1) + `WalltimePolicy` | Webhook + Kueue |
| **Association** | `MaxWall`, `MaxTRESMinsPerJob` | `LocalQueue` + `WalltimePolicy` | Webhook |
| **QoS** | `Priority`, `MaxWall`, `OverPartQOS` | `WorkloadPriorityClass` + `WalltimePolicy` | Webhook |

### Notes/Constraints/Caveats

- **Admitted Time vs. Pod Running Time**: KEP 1A strictly reuses Kueue's existing `maximumExecutionTimeSeconds` clock, which tracks cumulative time in the `Admitted` state (excluding queue wait time, and accumulating across suspend/evict/re-admit cycles). A future `clockStart: Admitted | PodsReady` option (paired with `waitForPodsReady.timeout`) is left as a follow-up enhancement.
- **Grace Period Timing (`--signal` vs. `terminationGracePeriodSeconds`)**: In Slurm, `--signal=B:TERM@300` fires before `--time` expires, while `OverTimeLimit` adds cushion after. In Kueue, eviction triggers *when* `maximumExecutionTimeSeconds` expires, and Pod `terminationGracePeriodSeconds` runs *after*. Configurable `warningLeadTime` notifications (Events + Prometheus/Alertmanager) bridge interactive save/checkpoint workflows in v1, while `duration.gracePeriod` acts strictly as a validating ceiling on `PodSpec.terminationGracePeriodSeconds` (never mutating user PodSpecs).

### Risks and Mitigations

| Risk | Mitigation |
| :--- | :--- |
| **Surprise disruption on rollout** for existing CI/CD templates omitting walltime | Support strictly non-destructive `enforcementMode: Audit` (never mutates `maximumExecutionTimeSeconds` or rejects; logs metrics and emits `[Audit]` `AdmissionResponse.Warnings` only) before flipping to `Enforce`. |
| **Policy overlap / hierarchy ambiguity** across `targetRef`, `targetSelector`, and queue tiers | Define strict deterministic precedence across tiers (`Cohort`, `ClusterQueue`, `LocalQueue`, `QoS`). Within the same target object, any overlapping match between policies sets a `PolicyConflict` status condition and fails closed (or emits an `Audit` warning) rather than silently merging. |
| **etcd write amplification** from tracking remaining walltime | Persist **only static `expiresAt`** once per `Admitted` transition in `Workload.status` (zero periodic status writes); compute `remaining` dynamically in Prometheus and `kubectl` / `kjobctl`. |

## Design Details

### Architecture & Admission Flow

```mermaid
flowchart LR
    subgraph Clients["Users & Admins"]
        user["User (JobSet / Job / Pod)"]
        admin["Cluster Admin"]
    end

    subgraph PolicyLayer["Admission & Policy (KEP 1A)"]
        webhook["Jobframework + Workload Webhooks<br/>(Translate, Default, Validate, Warn)"]
        policy[("WalltimePolicy CRD")]
    end

    subgraph KueueCore["Existing Kueue Core (Unchanged Scheduler)"]
        sched["Kueue Scheduler"]
        timer["Exec Timer + Pre-Expiry Reconciler"]
    end

    subgraph Obs["Observability"]
        metrics[("K8s Events / Prometheus / Alertmanager")]
    end

    user --> webhook
    admin --> policy
    policy -.-> webhook
    webhook --> sched
    sched --> timer
    timer --> metrics
```

```mermaid
sequenceDiagram
    autonumber
    participant U as User (kubectl)
    participant W as Jobframework / Workload Webhook
    participant K as Kueue Core (Unchanged)
    participant T as Pre-Expiry & Exec Timer

    U->>W: Submit JobSet / Job / Pod (walltime: 12h)
    W->>W: Resolve policies, check PolicyConflict, translate h/d
    alt Exceeds MaxWall / MaxTRESMinsPerJob / gracePeriod (Enforce)
        W-->>U: 403 Denied (governing policy error)
    else Valid manifest (or Audit mode)
        W-->>U: Created (+ AdmissionResponse warning if defaulted/Audit)
        W-->>K: Create suspended Workload (max-exec-time-seconds set)
        K->>T: Admit Workload & write static status.expiresAt
        T-->>U: Emit WalltimeExpiringSoon Event & Prometheus gauge (warningLeadTime)
        T->>T: Evict at timeout (MaximumExecutionTimeExceeded)
    end
```

### API Changes

#### 1. `WalltimePolicy` CRD

Introduce a **cluster-scoped** declarative policy resource `WalltimePolicy` (designed so **KEP 1B** adds `spec.inFlightLimit` and **KEP 2** adds `spec.hardBudget` with zero breaking changes):

```go
// +kubebuilder:validation:Enum=Audit;Enforce
type EnforcementMode string

const (
	EnforcementModeAudit   EnforcementMode = "Audit"
	EnforcementModeEnforce EnforcementMode = "Enforce"
)

// +kubebuilder:validation:Enum=Never;Allow
type PartitionMaxOverridePolicy string

const (
	PartitionMaxOverrideNever PartitionMaxOverridePolicy = "Never"
	PartitionMaxOverrideAllow PartitionMaxOverridePolicy = "Allow"
)

// +kubebuilder:validation:Enum=Cohort;ClusterQueue;LocalQueue;WorkloadPriorityClass
type PolicyTargetKind string

type PolicyTargetReference struct {
	// +required
	Kind PolicyTargetKind `json:"kind"`

	// +required
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=253
	Name string `json:"name"`

	// Required when kind is LocalQueue; must be omitted for cluster-scoped kinds.
	// +optional
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=63
	Namespace *string `json:"namespace,omitempty"`
}

type PolicyTargetSelector struct {
	// +required
	Kind PolicyTargetKind `json:"kind"`

	// +required
	LabelSelector metav1.LabelSelector `json:"labelSelector"`
}

// ResourceTimeLimit pairs a resource name with a resource-time ceiling in resource-seconds.
type ResourceTimeLimit struct {
	// +required
	Name corev1.ResourceName `json:"name"`

	// Resource-time ceiling in resource-seconds (e.g., 1382400 for 384 GPU-hours).
	// +required
	// +kubebuilder:validation:Minimum=1
	LimitSeconds int64 `json:"limitSeconds"`
}

type DurationLimits struct {
	// Execution time in seconds injected when a workload omits walltime (Slurm DefaultTime).
	// Emits a Kubernetes AdmissionResponse warning when applied (skipped in Audit mode).
	// +optional
	// +kubebuilder:validation:Minimum=1
	DefaultSeconds *int32 `json:"defaultSeconds,omitempty"`

	// Maximum allowed execution time in seconds (Slurm MaxTime / MaxWall).
	// +optional
	// +kubebuilder:validation:Minimum=1
	MaxSeconds *int32 `json:"maxSeconds,omitempty"`

	// Validating ceiling in seconds on PodSpec.terminationGracePeriodSeconds
	// (never mutates user PodSpecs; Slurm OverTimeLimit).
	// +optional
	// +kubebuilder:validation:Minimum=1
	GracePeriodSeconds *int32 `json:"gracePeriodSeconds,omitempty"`

	// Triggers pre-expiry Kubernetes Warning Events (WalltimeExpiringSoon) this many seconds
	// before expiry (paired with Prometheus kueue_workload_walltime_remaining_seconds).
	// +optional
	// +kubebuilder:validation:Minimum=1
	WarningLeadTimeSeconds *int32 `json:"warningLeadTimeSeconds,omitempty"`

	// Controls whether a WorkloadPriorityClass-scoped policy may override the ClusterQueue's
	// duration.maxSeconds (Slurm OverPartQOS). "Allow" is only valid for WorkloadPriorityClass.
	// +optional
	// +kubebuilder:default=Never
	OverridePartitionMax *PartitionMaxOverridePolicy `json:"overridePartitionMax,omitempty"`
}

// +kubebuilder:validation:XValidation:rule="has(self.targetRef) != has(self.targetSelector)",message="exactly one of targetRef or targetSelector must be set"
type WalltimePolicySpec struct {
	// +kubebuilder:default=Enforce
	// +optional
	EnforcementMode *EnforcementMode `json:"enforcementMode,omitempty"`

	// +optional
	TargetRef *PolicyTargetReference `json:"targetRef,omitempty"`

	// +optional
	TargetSelector *PolicyTargetSelector `json:"targetSelector,omitempty"`

	// +optional
	Duration *DurationLimits `json:"duration,omitempty"`

	// Caps the product of requested resource quantity and requested walltime for a single
	// workload (Slurm MaxTRESMinsPerJob).
	// +optional
	// +listType=map
	// +listMapKey=name
	// +kubebuilder:validation:MaxItems=64
	MaxPerJob []ResourceTimeLimit `json:"maxPerJob,omitempty"`
}

type WalltimePolicyStatus struct {
	// +optional
	// +listType=map
	// +listMapKey=type
	// +kubebuilder:validation:MaxItems=16
	Conditions []metav1.Condition `json:"conditions,omitempty"`

	// +optional
	// +kubebuilder:validation:Minimum=0
	MatchedTargets *int32 `json:"matchedTargets,omitempty"`

	// +optional
	// +listType=atomic
	// +kubebuilder:validation:MaxItems=256
	// +kubebuilder:validation:items:MaxLength=317
	ConflictingTargets []string `json:"conflictingTargets,omitempty"`
}
```

Example tenant selector policy and QoS override policy:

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
    gracePeriodSeconds: 300        # 5m
    warningLeadTimeSeconds: 1800   # 30m
  maxPerJob:
    - name: nvidia.com/gpu
      limitSeconds: 1382400        # 384 GPU-hours
---
apiVersion: kueue.x-k8s.io/v1beta2
kind: WalltimePolicy
metadata:
  name: qos-high-priority-policy
spec:
  targetRef:
    kind: WorkloadPriorityClass
    name: qos-high-priority
  duration:
    maxSeconds: 259200             # 72h
    overridePartitionMax: Allow
  maxPerJob:
    - name: nvidia.com/gpu
      limitSeconds: 2764800        # 768 GPU-hours
```

#### 2. Workload Expression & CLI Diagnostics

Users express walltime on any Kueue-integrated workload (`Job`, `JobSet`, `PyTorchJob`, `RayJob`, `StatefulSet`, plain `Pod`—or out-of-tree workloads via `Workload`) using either human-readable durations (`10h`, `3d`, `1h30m`) or Kueue's native integer-seconds label:

```yaml
apiVersion: jobset.x-k8s.io/v1alpha2
kind: JobSet
metadata:
  name: llama-pretrain-run-42
  namespace: team-ml-research
  labels:
    kueue.x-k8s.io/queue-name: h100-training
    kueue.x-k8s.io/priority-class: qos-high-priority
    kueue.x-k8s.io/walltime: "12h"                  # Translated to maximumExecutionTimeSeconds: 43200
spec:
  replicatedJobs:
    - name: workers
      template:
        spec:
          template:
            spec:
              terminationGracePeriodSeconds: 300
              containers:
                - name: trainer
                  resources:
                    requests:
                      nvidia.com/gpu: "8"
```

**Actionable CLI feedback:**
- **Default applied (`AdmissionResponse.Warnings`):** `Warning: no walltime specified; applied default 4h (14400s) from LocalQueue policy standard-tenant-queues (max: 48h).`
- **Audit mode (`AdmissionResponse.Warnings`):** `Warning: [Audit] no walltime specified; policy standard-tenant-queues would apply default 4h under Enforce mode.`
- **Static rejection (`kubectl apply`):** `admission webhook "walltime.kueue.x-k8s.io" denied request: requested 72h exceeds effective max 48h (LocalQueue policy standard-tenant-queues; use a QoS with overridePartitionMax=Allow or shorten walltime).`

### Precedence and Validation Semantics

Static defaulting and validation run synchronously in **Kueue's existing jobframework webhooks** (`Job`, `JobSet`, `PyTorchJob`, `RayJob`, `StatefulSet`, `Pod`, etc.) so users receive immediate `kubectl apply` rejections and `AdmissionResponse.Warnings`, with the **`Workload` webhook** acting as a safety net for out-of-tree integrations (such as Kubeflow `Notebook` controllers creating `Workload`s directly):

1. **Policy Conflict Detection**: For each tier (`Cohort`, `ClusterQueue`, `LocalQueue`, `WorkloadPriorityClass`), if two policies (`targetRef` or `targetSelector`) match the same target object, the controller sets a `PolicyConflict` status condition and fails closed (or emits an `Audit` warning) rather than silently merging.
2. **Translation & Defaulting (`DefaultTime`)**:
   - If `kueue.x-k8s.io/walltime` (supporting `m`, `h`, `d` suffixes, e.g., `12h`, `3d`, `1h30m`) is present, parse and translate it into `Workload.spec.maximumExecutionTimeSeconds`. If **both** `kueue.x-k8s.io/walltime` and `kueue.x-k8s.io/max-exec-time-seconds` are set on the same object, reject immediately to prevent ambiguity.
   - If unset and `enforcementMode: Enforce`, inject the most specific `duration.defaultSeconds` in order: `WorkloadPriorityClass` → `LocalQueue` → `ClusterQueue` → `Cohort` (child → root), and attach a Kubernetes `AdmissionResponse` warning naming the governing policy.
   - Under `enforcementMode: Audit`, **never** mutate `maximumExecutionTimeSeconds` or reject—emit metrics and an `[Audit]` `AdmissionResponse` warning only.
3. **Effective Max Duration (`MaxTime` / `MaxWall`) & `gracePeriod` Ceiling**:
   - Standard resolution:
     $$\text{EffectiveMax} = \min(\text{ClusterQueue.max},\ \text{Cohort.max},\ \text{LocalQueue.max},\ \text{QoS.max})$$
   - If the `WorkloadPriorityClass` policy sets `overridePartitionMax: Allow` (Slurm `OverPartQOS`), `ClusterQueue.max` is excluded from the `min(...)` calculation (tighter `LocalQueue` or `QoS` limits still apply).
   - Reject at admission if requested duration exceeds `EffectiveMax` or if any PodTemplate's `terminationGracePeriodSeconds` exceeds `duration.gracePeriodSeconds` (validating ceiling only; never mutates user PodSpecs).
4. **Per-Job Resource-Time (`MaxTRESMinsPerJob`)**:
   - For each resource $r$ in `maxPerJob`, compute $\text{requested}(r) \times \text{maximumExecutionTimeSeconds}$ across all `PodSets` of the `Workload`. Reject immediately if it exceeds the effective `maxPerJob[r]`.
   - The `WalltimePolicy` validating webhook requires `duration.defaultSeconds` whenever `maxPerJob` is configured (complementing the CRD CEL rule that enforces mutual exclusivity between `targetRef` and `targetSelector`).
5. **Post-Admission Immutability (v1)**:
   - Validating webhook blocks post-admission increases to `maximumExecutionTimeSeconds` and unauthorized label removal. *(Post-v1 candidate: bounded runtime extension up to `originalStart + effectiveMax` and RBAC-gated admin cap overrides.)*

### Pre-Expiry Warnings & Observability

- **Per-workload `kubectl` visibility (zero etcd churn)**: Upon each `Admitted` transition, Kueue persists **only the static `expiresAt` (RFC3339)** timestamp in `Workload.status` (1 write per admission; `remaining` is never periodically rewritten to etcd and is computed dynamically by Prometheus and `kubectl` / `kjobctl`).
- **Prometheus metrics**:
  - `kueue_workload_walltime_remaining_seconds{namespace, localqueue, clusterqueue, workload}` — powers Alertmanager pre-expiry rules (routing to Slack, email, PagerDuty, or external webhooks) and dashboards.
  - `kueue_walltime_policy_decisions_total{policy, mode, action, reason}` — tracks `Audit` vs. `Enforce` defaults, rejections, and `PolicyConflict` events.
- **Pre-expiry notifications (`warningLeadTime`)**: When `remainingExecTime <= warningLeadTime`, Kueue emits a `Warning` Kubernetes Event (`WalltimeExpiringSoon`) on both the `Workload` and its owner object (e.g., `JobSet`, `Job`, `StatefulSet`, `Pod`). External HTTP webhook delivery is intentionally delegated to Alertmanager.

### Security, RBAC Invariants & Rollback

- **Cluster-scoped policy authority**: Only `cluster-admin` or a dedicated `kueue-walltime-policy-admin` ClusterRole may mutate `WalltimePolicy`. Namespace users receive read-only (`get`, `list`, `watch`) access and cannot forge `overridePartitionMax`.
- **Workload webhook enforcement & immutability guard**: `WorkloadWebhook` serves as the fail-closed safety net for direct or out-of-tree `Workload` creations—defaulting omitted `spec.maximumExecutionTimeSeconds` under `Enforce` policies (with `AdmissionResponse` warnings), rejecting `nil` `maximumExecutionTimeSeconds` whenever an `Enforce` policy requires bounded walltime (`duration.defaultSeconds`, `maxPerJob`, or `inFlightLimit`), validating static ceilings (`maxSeconds`, `gracePeriodSeconds`, `maxPerJob`), and blocking post-admission increases or removal via `ValidateUpdate`.
- **Rollback & kill-switch**:
  1. *Per-policy bypass*: Flip `WalltimePolicy.spec.enforcementMode` from `Enforce` to `Audit`.
  2. *Cluster-wide kill switch*: Disable the `WalltimePolicy` feature gate; running workloads continue undisturbed under existing `maximumExecutionTimeSeconds`.

### Feature Gates

- `WalltimePolicy` (Alpha, default `false`): Enables `WalltimePolicy` CRD, `PolicyConflict` detection, duration translation/defaulting with warnings, validation webhooks (`duration`, `gracePeriod`, `maxPerJob`), and pre-expiry observability.

### Phased Implementation PR Plan

To keep upstream code reviews small and fast, implementation is split into three incremental PRs behind the `WalltimePolicy` feature gate:

1. **PR 1 — API & Policy Controller:** `WalltimePolicy` CRD (`targetRef` / `targetSelector`), CRD CEL validation (`targetRef` vs. `targetSelector` exclusivity) plus `WalltimePolicy` validating webhook rules (including requiring `duration.defaultSeconds` when `maxPerJob` is set), and `PolicyConflict` status reconciliation.
2. **PR 2 — Webhooks & Duration Translation:** Jobframework + `Workload` webhook integration for `kueue.x-k8s.io/walltime` parsing, dual-label conflict rejection, `DefaultTime` + `AdmissionResponse.Warnings`, `MaxWall` / `OverPartQOS`, validating `gracePeriod` ceiling, `MaxTRESMinsPerJob`, and strictly non-destructive `Audit` mode.
3. **PR 3 — Observability & Pre-Expiry:** Static `Workload.status.expiresAt`, `WalltimeExpiringSoon` Kubernetes Event emission at `warningLeadTime`, and Prometheus metrics (`kueue_workload_walltime_remaining_seconds`, `kueue_walltime_policy_decisions_total`).

### Test Plan

#### Unit Tests
- Precedence resolution across `Cohort`, `ClusterQueue`, `LocalQueue`, and `WorkloadPriorityClass` (with and without `overridePartitionMax`), plus `PolicyConflict` overlap detection.
- Human-readable duration parsing (`10h`, `3d`, `1h30m`), dual-label rejection (`walltime` + `max-exec-time-seconds`), strictly non-destructive `Audit` behavior, and validating `gracePeriod` ceiling.
- `maxPerJob` calculation across multi-PodSet workloads (`JobSet`, `PyTorchJob`, `RayJob`) and interactive workloads (plain `Pod`, `StatefulSet`).

#### Integration Tests
- Jobframework webhook defaulting (`DefaultTime`) returning `AdmissionResponse.Warnings`, static rejection (`MaxWall`, `MaxTRESMinsPerJob`, `gracePeriod`), and `Workload` webhook safety net for out-of-tree frameworks.
- Post-admission immutability enforcement.
- Static `Workload.status.expiresAt` update on admission, `WalltimeExpiringSoon` Event emission, and `kueue_workload_walltime_remaining_seconds` metric accuracy at `warningLeadTime`.

#### E2E Tests
- Multi-tenant cluster mixing `JobSet` and plain `Pod`/`StatefulSet` workloads across `LocalQueue`s, verifying `Audit` → `Enforce` rollout, `OverPartQOS`, pre-expiry warnings, and eviction at `maximumExecutionTimeSeconds`.

### Graduation Criteria

#### Alpha
- Feature gate `WalltimePolicy` implemented across PRs 1–3.
- Unit and integration tests passing for `PolicyConflict`, defaulting/warnings, `MaxWall`, `MaxTRESMinsPerJob`, `gracePeriod`, and pre-expiry Events/metrics.
- Documentation and Slurm/Kyverno-to-Kueue walltime migration guide published.

#### Beta
- E2E tests running in CI covering batch and interactive workload integrations.
- Prometheus metrics stable and documented with example Alertmanager rules.
- Feedback incorporated from HPC/AI cluster operators; API promoted to `v1beta2`.

#### GA
- MultiKueue compatibility verified.
- Webhook latency benchmarks confirming `< 50 ms` p50 and `< 150 ms` p99 admission overhead.

## Implementation History

- `2026-12-21`: Initial split into KEP 1 (core walltime + in-flight) and KEP 2 (hard cumulative budgets).
- `2026-12-28`: Split KEP 1 into **KEP 1A** (zero-scheduler-impact `WalltimePolicy` + execution-time UX) and **KEP 1B** (`inFlightLimit` / `GrpTRESRunMins` in `pkg/scheduler`) for faster upstream review velocity.

## Drawbacks

- Adds a new cluster-scoped policy CRD (`WalltimePolicy`) alongside `ClusterQueue`, `LocalQueue`, and `Cohort`.
- Intercepting jobframework webhooks requires maintaining walltime label extraction across Kueue's supported integrations (mitigated by shared `jobframework` helpers + `Workload` webhook fallback).

## Alternatives

### Alternative 1: Inline Fields on `ClusterQueue`, `LocalQueue`, `Cohort`, and `WorkloadPriorityClass`
Embed `executionTimeLimits` directly inside existing Kueue CRDs instead of creating `WalltimePolicy`.
- **Pros**: Fewer CRDs; configuration lives directly on objects admins already manage.
- **Cons**: Couples walltime policy RBAC with queue/priority-class RBAC, cannot target multiple `LocalQueue`s via `targetSelector`, and bloats core Kueue CRDs as **KEP 1B** (`inFlightLimit`) and **KEP 2** (`hardBudget`) evolve.

### Alternative 2: Relying on External Admission Policy Engines (Kyverno / OPA Gatekeeper)
Leave walltime defaulting and ceilings to external Kubernetes admission policy engines.
- **Pros**: Zero changes to Kueue APIs.
- **Cons**: Forces every HPC/AI operator to re-implement Kueue hierarchy resolution (`LocalQueue` → `ClusterQueue` → `Cohort` → `WorkloadPriorityClass` + `OverPartQOS`) and multi-PodSet `MaxTRESMinsPerJob` math outside Kueue, with no `Workload.status.expiresAt` or pre-expiry integration.

### Alternative 3: Standalone Non-Kueue Pod Controller for Interactive Sessions
Build a separate namespace-labeled controller to enforce walltime on interactive `Pod`s and notebook `StatefulSet`s outside Kueue.
- **Pros**: Works on clusters not running Kueue for interactive sessions.
- **Cons**: Duplicates queueing, eviction, clock semantics, and policy resolution outside Kueue. Standardizing on Kueue's native `Pod` and `StatefulSet` integrations (plus the `Workload` webhook for out-of-tree controllers) keeps one unified enforcement path.
