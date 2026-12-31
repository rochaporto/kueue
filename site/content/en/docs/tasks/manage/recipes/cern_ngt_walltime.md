---
title: "Enforce Session and Job Walltime (CERN NGT Recipe)"
linkTitle: "CERN NGT Walltime"
date: 2026-12-31
weight: 1
description: >
  End-to-end Kueue WalltimePolicy recipe modeled on CERN's Next Generation Triggers (NGT) platform, covering batch Jobs, ContainerSSH Pods, Kubeflow Notebooks, hardware-tier caps, phased Audit-to-Enforce cutover, and Alertmanager pre-expiry notifications.
---

{{< feature-state state="alpha" for_version="v0.10" >}}

This recipe walks through an end-to-end, native-Kueue wall-clock execution limit architecture modeled on scientific computing platforms such as [CERN's Next Generation Triggers (NGT)](https://endusers.cncf.io/architectures/cern-scientific-computing/) that run **batch `Job`s**, **ContainerSSH interactive plain `Pod`s**, and **Kubeflow `Notebook`s** on shared Kubernetes clusters.

It replaces custom Kyverno walltime rules and external session-reaper scripts with Kueue's [`WalltimePolicy`](/docs/concepts/walltime_policy/), hardware-tier `ClusterQueue`s under a shared `Cohort`, a native Kubernetes `ValidatingAdmissionPolicy` exception guard, and Prometheus/Alertmanager pre-expiry alerting—while providing a safe, phased `Audit`-to-`Enforce` cutover playbook and an honest accounting of v1 boundaries.

The intended audience for this page is a [batch administrator](/docs/tasks/#batch-administrator) migrating an existing mixed-workload cluster to native Kueue walltime governance.

## Overview and NGT requirements coverage

The table below maps the 11 core and nice-to-have CERN NGT wall-clock requirements onto native Kueue capabilities and calls out external integrations or v1 caveats explicitly:

| NGT Requirement Area | Production Need | Native Kueue Coverage | Recipe Disposition |
| :--- | :--- | :--- | :--- |
| **Declaring the limit** | Users set session or job lifetime at creation in hours or days (`"10h"`, `"3d"`). | `kueue.x-k8s.io/walltime: "10h"` / `"3d"` translated to `Workload.spec.maximumExecutionTimeSeconds`. | Covered natively |
| **Defaults and caps** | Admin-configured default (`24h`) and max (`7d`), scoped globally, per workload class, or per queue; reject invalid values; warn when default is applied. | `WalltimePolicy` (`defaultSeconds: 86400`, `maxSeconds: 604800` / `259200` / `1209600`) via `targetRef` or `targetSelector` on `Cohort`, `ClusterQueue`, `LocalQueue`, or `WorkloadPriorityClass` + `AdmissionResponse.Warnings`. | Covered natively |
| **Clock semantics** | Execution time counted from session start; queued wait time excluded. | `spec.maximumExecutionTimeSeconds` counts cumulative `Admitted` time (excludes queued wait). | Covered (see [`Admitted` vs. `PodsReady` delta](#clock-semantics-and-suspendresume-accounting)) |
| **Changes at run time** | Users extend or shorten running sessions up to `7d`; admins grant deadline exceptions beyond the standard cap. | Post-admission immutability is enforced in v1. Pre-declared `WorkloadPriorityClass` with `overridePartitionMax: Allow` covers planned deadline runs. | Partial (**v1 gap** — see [Pre-declared deadline exception QoS](#pre-declared-deadline-exception-qos-qos-deadline-exception) and [Honest v1 limitations](#honest-v1-limitations-clock-semantics-and-future-work)) |
| **Before expiry** | Pre-expiry warning at configurable lead time via Kubernetes Event and pluggable notification channel. | `duration.warningLeadTimeSeconds` emits deduplicated `WalltimeExpiringSoon` Warning Events; `kueue_workload_walltime_remaining_seconds` drives Alertmanager webhook, Slack, or email routing. | Covered (via Alertmanager) |
| **At expiry** | Graceful stop (`SIGTERM`, configurable grace period, then `SIGKILL`) with termination reason recorded. | Kueue evicts (`Evicted=True, Reason=MaximumExecutionTimeExceeded`); Pod runs `terminationGracePeriodSeconds` (validated against `duration.gracePeriodSeconds`). | Covered natively |
| **Visibility** | Expiry timestamp and remaining time inspectable via `kubectl` and exported to Prometheus. | Static UTC `Workload.status.expiresAt` (RFC3339) + Prometheus gauge `kueue_workload_walltime_remaining_seconds`. | Covered natively |
| **Workload coverage** | Plain `Pod`s (ContainerSSH), Kubeflow `Notebook`s, and Kueue batch `Job`s in opted-in namespaces. | Native `batch/job`, `pod`, and `statefulset` integrations + `integrations.podOptions.namespaceSelector` + explicit `kueue.x-k8s.io/queue-name` labels in `v0.10` (`v0.11+` adds `v1beta2` `managedJobsNamespaceSelector` and `LocalQueueDefaulting`). | Covered with **Notebook caveat** (`v0.10` requires propagating `kueue.x-k8s.io/queue-name` onto child `StatefulSet`s; `v0.11+` `LocalQueueDefaulting` removes that need for default `24h` notebooks) |
| **Dry-run mode *(nice-to-have)*** | Validate policy decisions before enabling destructive enforcement. | `WalltimePolicy.spec.enforcementMode: Audit` emits `[Audit]` warnings and `kueue_walltime_policy_decisions_total{mode="Audit"}` with zero mutations or denials. | Covered natively |
| **Per-flavor lifetimes *(nice-to-have)*** | Tighter ceilings on scarce accelerators (for example, `3d` on B300 vs. `7d` on T4). | Separate per-tier `ClusterQueue`s (`b300-gpu` `3d` max, `t4-gpu` `7d` max via `targetSelector`) sharing a root `Cohort`. | Covered via queue topology (multi-flavor single-`ClusterQueue` caps deferred) |
| **Suspend / resume rule *(nice-to-have)*** | Deterministic execution-time accounting across suspension or preemption. | Kueue accumulates `Admitted` seconds across admit/evict cycles in `status.accumulatedPastExecutionTimeSeconds`. | Covered natively |

### Target architecture

```text
Workloads in ngt-managed=true namespaces (with kueue.x-k8s.io/queue-name label on v0.10)
  Batch Job / ContainerSSH Pod / Kubeflow Notebook (child StatefulSet)
        |
        v
  Kueue Admission Webhooks (WalltimePolicy + ValidatingAdmissionPolicy)
        |
        +---> LocalQueue: default / t4-queue  ---> ClusterQueue: t4-gpu   (7d max via targetSelector) --+
        |                                                                                               |---> Cohort: ngt-cohort
        +---> LocalQueue: b300-queue          ---> ClusterQueue: b300-gpu (3d max, ngt-tier=b300)    --+     (24h default, 14d ceiling, 5m grace, 1h warning)
        |
        +---> WorkloadPriorityClass: qos-deadline-exception (14d max, overridePartitionMax: Allow, guarded by VAP)
        |
        v
  Admitted Workload -> status.expiresAt (RFC3339) -> T-1h WalltimeExpiringSoon Event & Alertmanager -> T=0 Evict (SIGTERM + 5m)
```

## Before you begin

Verify the following prerequisites before starting the rollout:

- **Kubernetes cluster and `kubectl`:** A Kubernetes `v1.30+` cluster (required for GA `admissionregistration.k8s.io/v1` `ValidatingAdmissionPolicy`). All manifests except the Kubeflow `Notebook` CR can also be verified directly on a CPU-only Kind cluster.
- **Kueue installed with the `WalltimePolicy` feature gate:** [Kueue installed](/docs/installation/) with `--feature-gates=WalltimePolicy=true` passed to `kueue-controller-manager` on `v0.10`. (On Kueue `v0.11+`, you can optionally also enable `v1beta2` `LocalQueueDefaulting` and `managedJobsNamespaceSelector`.)
- **Administrator RBAC:** Cluster-scoped permissions to manage `walltimepolicies`, `clusterqueues`, `cohorts`, `workloadpriorityclasses`, and `validatingadmissionpolicies` (see [Setup RBAC](/docs/tasks/manage/rbac/#giving-permissions-for-walltimepolicies)).
- **Prometheus and Alertmanager (for Step 5):** Prometheus scraping Kueue metrics (see [Add metrics scraping for prometheus-operator](/docs/installation/#add-metrics-scraping-for-prometheus-operator)) and the `monitoring.coreos.com/v1` `PrometheusRule` CRD installed.

## Step 1: Configure Kueue integrations and namespace safety pre-flight

To govern batch `Job`s, ContainerSSH plain `Pod`s, and Kubeflow `Notebook` child `StatefulSet`s on Kueue `v0.10` (`config.kueue.x-k8s.io/v1beta1`) without intercepting cluster system workloads:

- Keep `manageJobsWithoutQueueName: false` so Kueue only manages workloads that explicitly carry `kueue.x-k8s.io/queue-name`.
- Scope `integrations.podOptions.namespaceSelector` strictly to namespaces carrying `ngt-managed: "true"` so `kube-system`, `kueue-system`, and Kubeflow control-plane pods are never intercepted or suspended.
- Pass `--feature-gates=WalltimePolicy=true` on the `kueue-controller-manager` CLI (feature gates are configured via CLI flags rather than `v1beta1` `Configuration` YAML in `v0.10`).

{{< include "examples/walltime/cern-ngt/kueue-config.yaml" "yaml" >}}

{{% alert title="Note" color="primary" %}}
In Kueue `v0.10`, the StatefulSet framework name is `"statefulset"` and requires `"pod"` to be enabled alongside it (newer Kueue releases accept `"apps/statefulset"`). Keep `integrations.podOptions.namespaceSelector` restricted to `ngt-managed: "true"` so plain `Pod`s and `StatefulSet` pods are only managed in opted-in user namespaces. On Kueue `v0.11+` (`config.kueue.x-k8s.io/v1beta2`), you can additionally adopt `managedJobsNamespaceSelector` and `LocalQueueDefaulting`—do not place those `v1beta2` keys in `v0.10` `v1beta1` `Configuration` YAML.
{{% /alert %}}

Apply the configuration to your Kueue controller ConfigMap (or Helm values) and wait for `kueue-controller-manager` to become ready:

```shell
kubectl rollout status deployment/kueue-controller-manager -n kueue-system
```

### Mandatory safety pre-flight check

{{% alert title="Warning" color="warning" %}}
Enabling the `pod` and `statefulset` integrations broadly without a restrictive namespace selector can suspend critical pods in `kube-system`, `kueue-system`, or Kubeflow control-plane namespaces. Always run the pre-flight check below before onboarding namespaces or switching policies to `Enforce`.
{{% /alert %}}

Confirm that **none** of `kube-system`, `kueue-system`, or Kubeflow control-plane namespaces (`kubeflow`, `kubeflow-system`, `istio-system`, `cert-manager`) match `ngt-managed=true`:

```shell
kubectl get namespaces -l ngt-managed=true \
  -o custom-columns=NAME:.metadata.name,NGT_MANAGED:.metadata.labels.ngt-managed
```

Expected output before onboarding user namespaces (or containing **only** opted-in researcher namespaces such as `ngt-alice` afterward):

```text
No resources found
```

Explicitly verify the control-plane namespaces have no `ngt-managed` label:

```shell
kubectl get namespaces kube-system kueue-system kubeflow --ignore-not-found \
  -o custom-columns=NAME:.metadata.name,NGT_MANAGED:.metadata.labels.ngt-managed
```

Expected output:

```text
NAME           NGT_MANAGED
kube-system    <none>
kueue-system   <none>
kubeflow       <none>
```

Proceed only when every system and Kubeflow control-plane namespace reports `<none>`.

## Step 2: Deploy hardware-tier topology and exception QoS guard

Because per-flavor walltime overrides inside a single multi-flavor `ClusterQueue` are deferred in v1, model each hardware tier with its own `ClusterQueue` (`t4-gpu` for standard T4 GPUs and CPU sessions, `b300-gpu` for scarce B300 GPUs) under a shared root `Cohort` (`ngt-cohort`):

- **`Namespace` `ngt-alice`:** Labeled `ngt-managed: "true"` to opt into Kueue management.
- **`ResourceFlavor`s (`b300-gpu`, `t4-gpu`, `cpu-default`):** Empty `spec: {}` works on CPU-only Kind clusters; uncomment `spec.nodeLabels` on production GPU clusters.
- **`Cohort` `ngt-cohort`:** Served under `kueue.x-k8s.io/v1alpha1`. Anchors cluster-wide defaults (`24h` default, `14d` Cohort safety ceiling, `5m` grace ceiling, `1h` warning lead time).
- **`ClusterQueue`s (`t4-gpu` and `b300-gpu`):** Join `ngt-cohort` via `spec.cohort: ngt-cohort` and restrict access to `ngt-managed: "true"` namespaces. `b300-gpu` carries `metadata.labels["ngt-tier"]: "b300"` so `ngt-t4-tier-cap`'s `targetSelector` (`ngt-tier NotIn ["b300"]`) governs `t4-gpu` and any future unlabeled `ClusterQueue` with zero `PolicyConflict`.
- **`LocalQueue`s (`default`, `t4-queue`, `b300-queue`):** `default` points to `t4-gpu`. On Kueue `v0.10` (`manageJobsWithoutQueueName: false`), workloads explicitly set `kueue.x-k8s.io/queue-name: default` (or `t4-queue`/`b300-queue`); on Kueue `v0.11+` with `v1beta2` `LocalQueueDefaulting`, workloads omitting `kueue.x-k8s.io/queue-name` can bind to `default` automatically.
- **`WorkloadPriorityClass` `qos-deadline-exception`:** Pre-declared priority class (`value: 1000`) for admin-authorized long-running deadline workloads.

{{< include "examples/walltime/cern-ngt/queue-topology.yaml" "yaml" >}}

Apply the topology:

```shell
kubectl apply -f queue-topology.yaml
```

Verify the `ClusterQueue`s, `LocalQueue`s, and `WorkloadPriorityClass` are active:

```shell
kubectl get cohort,clusterqueues,workloadpriorityclasses
kubectl -n ngt-alice get localqueues
```

Expected output:

```text
NAME                            AGE
cohort.kueue.x-k8s.io/ngt-cohort   5s

NAME                                  COHORT       PENDING WORKLOADS   ADMITTED WORKLOADS
clusterqueue.kueue.x-k8s.io/b300-gpu  ngt-cohort   0                   0
clusterqueue.kueue.x-k8s.io/t4-gpu    ngt-cohort   0                   0

NAME                                                         VALUE   AGE
workloadpriorityclass.kueue.x-k8s.io/qos-deadline-exception  1000    5s

NAME         CLUSTERQUEUE   PENDING WORKLOADS   ADMITTED WORKLOADS
b300-queue   b300-gpu       0                   0
default      t4-gpu         0                   0
t4-queue     t4-gpu         0                   0
```

### Guard `qos-deadline-exception` with a native `ValidatingAdmissionPolicy`

Without an admission guard, any user who can submit Pods, Jobs, or StatefulSets in an `ngt-managed=true` namespace could attach `kueue.x-k8s.io/priority-class: qos-deadline-exception` and self-escalate past the `b300-gpu` `3d` tier ceiling.

Deploy the native Kubernetes `ValidatingAdmissionPolicy` and `ValidatingAdmissionPolicyBinding` below before creating `WalltimePolicy` objects. It denies any `Pod`, `Job`, or `StatefulSet` referencing `qos-deadline-exception` unless an administrator has explicitly labeled the target namespace with `ngt.cern.ch/deadline-exception-allowed=true`:

{{< include "examples/walltime/cern-ngt/exception-qos-guard.yaml" "yaml" >}}

Apply the guard:

```shell
kubectl apply -f exception-qos-guard.yaml
kubectl get validatingadmissionpolicy,validatingadmissionpolicybinding | grep ngt-guard
```

Expected output:

```text
validatingadmissionpolicy.admissionregistration.k8s.io/ngt-guard-deadline-exception-qos                 2026-12-31T12:00:00Z
validatingadmissionpolicybinding.admissionregistration.k8s.io/ngt-guard-deadline-exception-qos-binding  2026-12-31T12:00:00Z
```

## Step 3: Phased Kyverno-to-Kueue dry-run cutover playbook (`Audit` mode)

Never switch straight from legacy Kyverno policies and stop scripts to enforced Kueue walltime policies on a live cluster. Instead, run all four NGT `WalltimePolicy` objects in `enforcementMode: Audit` **alongside** your existing Kyverno rules and session-reaper scripts:

- **`ngt-global-defaults` (`Cohort/ngt-cohort`):** `defaultSeconds: 86400` (`24h`), `maxSeconds: 1209600` (`14d` Cohort safety ceiling), `gracePeriodSeconds: 300` (`5m`), `warningLeadTimeSeconds: 3600` (`1h`).
- **`ngt-t4-tier-cap` (`targetSelector`: `ClusterQueue` matching `ngt-tier NotIn ["b300"]`):** `maxSeconds: 604800` (`7d` general cap governing `t4-gpu` and any future unlabeled `ClusterQueue` with zero `PolicyConflict`).
- **`ngt-b300-tier-cap` (`ClusterQueue/b300-gpu`):** `maxSeconds: 259200` (`3d`).
- **`ngt-deadline-exception-qos` (`WorkloadPriorityClass/qos-deadline-exception`):** `maxSeconds: 1209600` (`14d`), `overridePartitionMax: Allow` (exempts `ClusterQueue`-level caps while remaining bounded by the `14d` Cohort safety ceiling).

In `Audit` mode, Kueue evaluates the full policy hierarchy, returns `[Audit]` `AdmissionResponse.Warnings`, and increments `kueue_walltime_policy_decisions_total{mode="Audit"}` without mutating `spec.maximumExecutionTimeSeconds` or rejecting any submission.

{{< include "examples/walltime/cern-ngt/walltime-policies-audit.yaml" "yaml" >}}

### Phase 1: Deploy `Audit` policies and check for target conflicts

```shell
kubectl apply -f walltime-policies-audit.yaml
kubectl get wp
```

Expected output:

```text
NAME                         MODE    MATCHED TARGETS   CONFLICT   AGE
ngt-b300-tier-cap            Audit   1                 False      5s
ngt-deadline-exception-qos   Audit   1                 False      5s
ngt-global-defaults          Audit   1                 False      5s
ngt-t4-tier-cap              Audit   1                 False      5s
```

Verify that every policy shows `MATCHED TARGETS=1` and `CONFLICT=False`.

### Phase 2: Validate `[Audit]` admission warnings and Prometheus parity

Submit a test workload without a walltime label (see [`job-default-walltime.yaml`](#batch-job-default-walltime-and-admission-warning)) while policies are in `Audit` mode:

```shell
kubectl apply -f job-default-walltime.yaml
```

Expected output (admitted without mutating walltime, with an `[Audit]` warning):

```text
Warning: [Audit] no walltime specified; policy ngt-global-defaults would apply default 24h (86400s) under Enforce mode.
job.batch/analysis-default-walltime-01 created
```

Clean up the dry-run test Job before enforcing:

```shell
kubectl delete -f job-default-walltime.yaml
```

Monitor dry-run decisions in Prometheus over at least one representative user workload cycle (for example, 24–72 hours) and compare the counts against your legacy Kyverno policy report:

```promql
# Breakdown of all dry-run defaults, projected rejections, and conflicts
sum by (policy, action, reason) (
  increase(kueue_walltime_policy_decisions_total{mode="Audit"}[24h])
)
```

Confirm all four cutover readiness checks pass before flipping to `Enforce`:

1. **Zero `PolicyConflict` findings:** `kueue_walltime_policy_decisions_total{reason="PolicyConflict"}` is `0`.
2. **Expected default rate:** Workloads triggering `action="default", reason="DefaultTime"` correspond to sessions that previously received the legacy Kyverno `24h` default.
3. **Zero unexpected `MaxWall` or `GracePeriod` rejections:** Every workload triggering `action="reject"` either violates your intended `3d`/`7d` tier cap or sets `terminationGracePeriodSeconds > 300` and has been remediated.
4. **Namespace onboarding verified:** Every namespace labeled `ngt-managed=true` contains a `LocalQueue` named `default`, and workloads carry `kueue.x-k8s.io/queue-name` (`v0.10` with `manageJobsWithoutQueueName: false` leaves unlabeled workloads unmanaged; `v0.11+` with `LocalQueueDefaulting` still requires a `default` `LocalQueue` in each managed namespace).

### Phase 3: Cut over to `Enforce` and retire legacy scripts

`walltime-policies-enforce.yaml` mirrors `walltime-policies-audit.yaml` 1:1 in resource names, targets (`targetRef` and `targetSelector`), and numeric bounds, changing only `spec.enforcementMode` from `Audit` to `Enforce`:

{{< include "examples/walltime/cern-ngt/walltime-policies-enforce.yaml" "yaml" >}}

Execute the cutover in order:

1. **Apply enforced policies in place:**

   ```shell
   kubectl apply -f walltime-policies-enforce.yaml
   kubectl get wp
   ```

   Expected output:

   ```text
   NAME                         MODE      MATCHED TARGETS   CONFLICT   AGE
   ngt-b300-tier-cap            Enforce   1                 False      10m
   ngt-deadline-exception-qos   Enforce   1                 False      10m
   ngt-global-defaults          Enforce   1                 False      10m
   ngt-t4-tier-cap              Enforce   1                 False      10m
   ```

2. **Deploy Alertmanager pre-expiry rules** (see [Step 5](#step-5-wire-pre-expiry-alerting-and-visibility)) so researchers receive `T-1h` notifications from Kueue before retiring legacy notification hooks.
3. **Disable legacy Kyverno walltime rules:** Remove or switch the legacy Kyverno mutation/validation policies for the custom `lifetime` label to `Audit` first, then delete them once Kueue enforces all new submissions cleanly.
4. **Drain and retire the legacy stop script:** Keep the legacy stop script running **only** for sessions admitted before the cutover (which lack `Workload.spec.maximumExecutionTimeSeconds`), or verify no unbounded pre-cutover workloads remain, then decommission the legacy stop script.

### Instant non-destructive rollback

If an unexpected admission rejection or misconfiguration occurs during cutover, immediately revert all four policies back to `Audit` mode in one command:

```shell
kubectl apply -f walltime-policies-audit.yaml
```

Reverting to `Audit` stops admission-time mutations and denials immediately while preserving telemetry. Workloads that were already admitted keep their existing `spec.maximumExecutionTimeSeconds` and `status.expiresAt` undisturbed.

## Step 4: Workload walkthroughs and runnable verification commands

The examples below exercise every NGT workload type and admission edge case against the enforced policies from Step 3.

### Batch `Job`: explicit walltime (`"10h"` / up to `"3d"` on `b300-queue`)

Users set `kueue.x-k8s.io/walltime` using strictly descending positive integer `d`/`h`/`m`/`s` tokens (for example, `"10h"`, `"3d"`, or `"1d12h"`). On `b300-queue`, any duration up to `"3d"` (`259200s`) is accepted.

{{< include "examples/walltime/cern-ngt/job-explicit-walltime.yaml" "yaml" >}}

Submit the Job and verify that Kueue translated `"10h"` to `36000` seconds on the created `Workload` and stamped `status.expiresAt` once admitted:

```shell
kubectl apply -f job-explicit-walltime.yaml
kubectl -n ngt-alice get workloads \
  -o custom-columns=NAME:.metadata.name,QUEUE:.spec.queueName,MAX_SEC:.spec.maximumExecutionTimeSeconds,EXPIRES_AT:.status.expiresAt
```

Expected output:

```text
job.batch/hlt-model-train-01 created
NAME                           QUEUE        MAX_SEC   EXPIRES_AT
job-hlt-model-train-01-a1b2c   b300-queue   36000     2026-12-31T22:30:00Z
```

### Batch `Job`: default walltime and admission warning

When a user omits `kueue.x-k8s.io/walltime`, Kueue injects the `24h` (`86400s`) default from `ngt-global-defaults` and returns an `AdmissionResponse` warning naming the governing policy and effective cap.

{{< include "examples/walltime/cern-ngt/job-default-walltime.yaml" "yaml" >}}

Apply the Job and inspect the warning and resulting `Workload`:

```shell
kubectl apply -f job-default-walltime.yaml
kubectl -n ngt-alice get workloads \
  -o custom-columns=NAME:.metadata.name,QUEUE:.spec.queueName,MAX_SEC:.spec.maximumExecutionTimeSeconds,EXPIRES_AT:.status.expiresAt
```

Expected output:

```text
Warning: no walltime specified; applied default 24h (86400s) from Cohort policy ngt-global-defaults (max: 168h).
job.batch/analysis-default-walltime-01 created
NAME                                    QUEUE     MAX_SEC   EXPIRES_AT
job-analysis-default-walltime-01-d3e4f  default   86400     2027-01-01T12:30:00Z
```

### Batch `Job`: over-cap, malformed duration, and dual-label rejections

Requests exceeding the effective tier cap (`> 7d` on `t4-gpu`/`default`, or `> 3d` on `b300-gpu`) are rejected synchronously at admission with reason `MaxWall`.

{{< include "examples/walltime/cern-ngt/job-over-cap-rejected.yaml" "yaml" >}}

Verify synchronous rejection:

```shell
kubectl apply -f job-over-cap-rejected.yaml
```

Expected output:

```text
Error from server (Forbidden): error when creating "job-over-cap-rejected.yaml": admission webhook "vjob.kb.io" denied the request: metadata.labels.kueue.x-k8s.io/walltime: Forbidden: requested 240h exceeds effective max 168h (ClusterQueue policy ngt-t4-tier-cap; use a QoS with overridePartitionMax=Allow or shorten walltime)
```

Kueue also rejects syntactically invalid values (such as `"10w"`, `"-5h"`, `"1.5h"`, or `"30m1h"`) and prevents silent precedence conflicts when both `kueue.x-k8s.io/walltime` and `kueue.x-k8s.io/max-exec-time-seconds` are set on the same object:

```shell
# Invalid duration unit ("10w") -> rejected immediately
kubectl -n ngt-alice create job bad-walltime --image=registry.k8s.io/busybox:1.27.2 -- sleep 10 \
  --dry-run=client -o yaml | \
  kubectl label --local -f - kueue.x-k8s.io/queue-name=default kueue.x-k8s.io/walltime=10w -o yaml | \
  kubectl apply -f -
```

Expected output:

```text
Error from server (Forbidden): ... invalid kueue.x-k8s.io/walltime label value "10w": ...
```

Setting both `kueue.x-k8s.io/walltime` and `kueue.x-k8s.io/max-exec-time-seconds` on the same workload returns:

```text
cannot specify both kueue.x-k8s.io/walltime and kueue.x-k8s.io/max-exec-time-seconds
```

### Pre-declared deadline exception QoS (`qos-deadline-exception`)

For planned runs that legitimately exceed the `b300-gpu` `3d` or `t4-gpu` `7d` partition ceilings (for example, a pre-conference training run), an administrator authorizes the user's namespace and the user attaches `kueue.x-k8s.io/priority-class: qos-deadline-exception`.

{{< include "examples/walltime/cern-ngt/job-deadline-exception.yaml" "yaml" >}}

{{% alert title="Note" color="primary" %}}
**How `overridePartitionMax: Allow` interacts with the `Cohort` ceiling:** In Kueue `v1alpha1`, `duration.overridePartitionMax: Allow` excludes only the **`ClusterQueue`**-level `maxSeconds` (`ngt-b300-tier-cap` `3d` and `ngt-t4-tier-cap` `7d`) from effective ceiling resolution; a `maxSeconds` set on the parent `Cohort` (`ngt-global-defaults`) still applies as an upper safety ceiling.

Because `ngt-global-defaults` sets the `Cohort` safety ceiling to **`14d` (`1209600s`)** while `ngt-t4-tier-cap` (`targetSelector`: `ngt-tier NotIn ["b300"]`) enforces **`7d` (`604800s`)** on `t4-gpu` and any future unlabeled `ClusterQueue` and `ngt-b300-tier-cap` enforces **`3d` (`259200s`)** on `b300-gpu`, standard workloads stay capped at `7d`/`3d` and `job-deadline-exception.yaml` (`14d`) works **out of the box** without modifying `ngt-global-defaults`.
{{% /alert %}}

First verify that `exception-qos-guard.yaml` blocks unapproved self-escalation when `ngt-alice` lacks the approval label:

```shell
kubectl apply -f job-deadline-exception.yaml
```

Expected output (denied by the `ValidatingAdmissionPolicy`):

```text
Error from server (Forbidden): error when creating "job-deadline-exception.yaml": jobs.batch "hlt-deadline-run-14d" is forbidden: ValidatingAdmissionPolicy 'ngt-guard-deadline-exception-qos' with binding 'ngt-guard-deadline-exception-qos-binding' denied request: qos-deadline-exception requires an admin-approved namespace (ngt.cern.ch/deadline-exception-allowed=true).
```

Now authorize the namespace as an administrator, resubmit, and confirm `1209600` seconds (`14d`) is accepted without clamping:

```shell
kubectl label namespace ngt-alice ngt.cern.ch/deadline-exception-allowed=true
kubectl apply -f job-deadline-exception.yaml
kubectl -n ngt-alice get workloads \
  -o custom-columns=NAME:.metadata.name,QUEUE:.spec.queueName,MAX_SEC:.spec.maximumExecutionTimeSeconds,EXPIRES_AT:.status.expiresAt
```

Expected output:

```text
namespace/ngt-alice labeled
job.batch/hlt-deadline-run-14d created
NAME                             QUEUE        MAX_SEC   EXPIRES_AT
job-hlt-deadline-run-14d-e5f6a   b300-queue   1209600   2027-01-14T12:30:00Z
```

Revoke the namespace label after the planned deadline run is submitted so future jobs return to the standard `3d`/`7d` guardrails:

```shell
kubectl label namespace ngt-alice ngt.cern.ch/deadline-exception-allowed-
```

### ContainerSSH interactive plain `Pod`

ContainerSSH spawns interactive user sessions as plain `Pod`s in the user's namespace. Configure your ContainerSSH Pod template with `terminationGracePeriodSeconds: 300` (matching `ngt-global-defaults`'s `gracePeriodSeconds: 300` validating ceiling) and a `SIGTERM` handler that flushes shell state cleanly before `SIGKILL`.

{{< include "examples/walltime/cern-ngt/pod-containerssh.yaml" "yaml" >}}

Submit the Pod and verify Kueue creates a bounded `Workload` with `36000` seconds (`10h`):

```shell
kubectl apply -f pod-containerssh.yaml
kubectl -n ngt-alice get workloads \
  -o custom-columns=NAME:.metadata.name,QUEUE:.spec.queueName,MAX_SEC:.spec.maximumExecutionTimeSeconds,EXPIRES_AT:.status.expiresAt
```

Expected output:

```text
pod/containerssh-alice-gpu-01 created
NAME                                   QUEUE     MAX_SEC   EXPIRES_AT
pod-containerssh-alice-gpu-01-b7c8d    default   36000     2026-12-31T22:30:00Z
```

{{% alert title="Note" color="primary" %}}
Two operational details for ContainerSSH sessions:
1. **`gracePeriodSeconds` is a validating ceiling, never a mutator:** Kueue never mutates `PodSpec.terminationGracePeriodSeconds`. If a Pod template omits `terminationGracePeriodSeconds`, Kubernetes defaults it to `30s`; if a Pod sets `terminationGracePeriodSeconds: 600` (above `300s`), Kueue rejects admission with `GracePeriod`. Set `terminationGracePeriodSeconds: 300` explicitly in your ContainerSSH Pod template.
2. **Programmatic API clients hide `AdmissionResponse.Warnings`:** Unlike `kubectl`, programmatic clients such as ContainerSSH do not print Kubernetes `AdmissionResponse.Warnings` to the interactive SSH terminal when a default `24h` walltime is applied. Surface `Workload.status.expiresAt` in the session MOTD (or via `kubectl`) and rely on Alertmanager pre-expiry notifications (Step 5) to notify interactive users.
{{% /alert %}}

### Kubeflow `Notebook` (and child `StatefulSet` label-drop behavior)

Standard upstream Kubeflow `notebook-controller` creates a child `StatefulSet` in the user's namespace **without copying arbitrary `Notebook.metadata.labels`** onto the child `StatefulSet`. Because Kueue governs the child `StatefulSet` rather than the `Notebook` CR directly, any `kueue.x-k8s.io/*` label placed solely on the `Notebook` CR is dropped by `notebook-controller`.

On Kueue `v0.10` (`manageJobsWithoutQueueName: false`), Kueue only reconciles a child `StatefulSet` when `kueue.x-k8s.io/queue-name: default` (or another `LocalQueue`) is propagated onto `StatefulSet.metadata.labels`—for example, via a small admission mutator or controller bridge owned by your Kubeflow deployment. (On Kueue `v0.11+` with `v1beta2` `LocalQueueDefaulting` enabled, child `StatefulSet`s in `ngt-managed=true` namespaces can bind to the `default` `LocalQueue` automatically without propagating `kueue.x-k8s.io/queue-name`.)

This recipe supports two clear operational paths:

#### Path A (Default `24h` enforcement on `Notebook` sessions)

Propagate `kueue.x-k8s.io/queue-name: default` onto the child `StatefulSet` in `v0.10` (or enable `v0.11+` `LocalQueueDefaulting`) and omit `kueue.x-k8s.io/walltime`. Kueue binds the child `StatefulSet` to the `default` `LocalQueue` (`t4-gpu`) and applies the `24h` default (`86400s`), `7d` cap, and `5m` grace ceiling automatically.

{{< include "examples/walltime/cern-ngt/notebook-default-walltime.yaml" "yaml" >}}

On a cluster with Kubeflow Notebooks installed (with `kueue.x-k8s.io/queue-name: default` propagated to the child `StatefulSet` on `v0.10`, or with `v0.11+` `LocalQueueDefaulting`), apply the `Notebook` and verify the child `StatefulSet`'s `Workload` received the `24h` (`86400s`) default:

```shell
kubectl apply -f notebook-default-walltime.yaml
kubectl -n ngt-alice get statefulsets alice-analysis-notebook
kubectl -n ngt-alice get workloads \
  -o custom-columns=NAME:.metadata.name,QUEUE:.spec.queueName,MAX_SEC:.spec.maximumExecutionTimeSeconds,EXPIRES_AT:.status.expiresAt
```

Expected output:

```text
notebook.kubeflow.org/alice-analysis-notebook created
NAME                      READY   AGE
alice-analysis-notebook   1/1     10s
NAME                                              QUEUE     MAX_SEC   EXPIRES_AT
statefulset-alice-analysis-notebook-c9d0e         default   86400     2027-01-01T12:30:00Z
```

When a Notebook reaches `MaximumExecutionTimeExceeded`, Kueue sets `Workload.spec.active = false` and terminates the Notebook Pod cleanly (`SIGTERM` + `terminationGracePeriodSeconds`) without entering a restart loop. The parent `Notebook` CR remains visible in the Kubeflow UI until the user stops or recreates the session.

<details>
<summary><strong>Path B: Custom per-Notebook durations via label propagation onto the child <code>StatefulSet</code></strong></summary>

When users need custom per-Notebook durations (such as `"3d"` up to the `7d` cap)—and to bind child `StatefulSet`s on Kueue `v0.10`—propagate `kueue.x-k8s.io/queue-name` and `kueue.x-k8s.io/walltime` onto the child `StatefulSet.metadata.labels` (for example, via a small admission mutator or controller bridge owned by your Kubeflow deployment).

Place `kueue.x-k8s.io/walltime` **only** on `StatefulSet.metadata.labels`—never duplicate it on `spec.template.metadata.labels`. Kueue's StatefulSet webhook translates it into `kueue.x-k8s.io/max-exec-time-seconds` and propagates that label onto the Pod template automatically.

The manifest below shows the resulting child `StatefulSet` (and can also be applied directly on a Kind cluster without Kubeflow CRDs installed):

{{< include "examples/walltime/cern-ngt/notebook-statefulset-propagated.yaml" "yaml" >}}

Verify on Kind or a live cluster:

```shell
kubectl apply -f notebook-statefulset-propagated.yaml
kubectl -n ngt-alice get workloads \
  -o custom-columns=NAME:.metadata.name,QUEUE:.spec.queueName,MAX_SEC:.spec.maximumExecutionTimeSeconds,EXPIRES_AT:.status.expiresAt
```

Expected output (`3d` = `259200s`):

```text
statefulset.apps/alice-analysis-notebook created
NAME                                              QUEUE     MAX_SEC   EXPIRES_AT
statefulset-alice-analysis-notebook-c9d0e         default   259200    2027-01-03T12:30:00Z
```

</details>

## Step 5: Wire pre-expiry alerting and visibility

Kueue provides three complementary visibility mechanisms for active sessions:

1. **Static RFC3339 expiry timestamp (`Workload.status.expiresAt`):** Stamped once when a bounded `Workload` transitions to `Admitted` (recomputed after preemption/re-admission and cleared upon eviction or completion):

   ```shell
   kubectl -n ngt-alice get workloads \
     -o custom-columns=NAME:.metadata.name,QUEUE:.spec.queueName,MAX_SEC:.spec.maximumExecutionTimeSeconds,EXPIRES_AT:.status.expiresAt
   ```

2. **Kubernetes Warning Event (`WalltimeExpiringSoon`):** Because `ngt-global-defaults` sets `warningLeadTimeSeconds: 3600` (`1h`), Kueue emits a deduplicated `WalltimeExpiringSoon` Warning Event on both the `Workload` and its owning `Job`, `Pod`, or `StatefulSet` once remaining execution time enters the final hour:

   ```shell
   kubectl -n ngt-alice get events \
     --field-selector reason=WalltimeExpiringSoon
   ```

   Expected output:

   ```text
   LAST SEEN   TYPE      REASON                 OBJECT                                         MESSAGE
   12s         Warning   WalltimeExpiringSoon   pod/containerssh-alice-gpu-01                  Workload pod-containerssh-alice-gpu-01-b7c8d walltime expiring soon: 59m59s remaining (expiresAt=2026-12-31T22:30:00Z)
   12s         Warning   WalltimeExpiringSoon   workload/pod-containerssh-alice-gpu-01-b7c8d   Workload pod-containerssh-alice-gpu-01-b7c8d walltime expiring soon: 59m59s remaining (expiresAt=2026-12-31T22:30:00Z)
   ```

3. **Prometheus gauge and Alertmanager routing (`kueue_workload_walltime_remaining_seconds`):** Deploy the `PrometheusRule` below to fire:
   - **`NGTSessionWalltimeExpiringSoon`** (`warning`): Fires when `kueue_workload_walltime_remaining_seconds` is between `0` and `3600` seconds (`1h`), routed to `channel: ngt-session-webhook`.
   - **`NGTWalltimeAuditDecisionsObserved`** (`info`): Tracks `kueue_walltime_policy_decisions_total{mode="Audit"}` during Step 3 dry-run parity checks.
   - **`NGTWalltimePolicyConflict`** (`critical`): Alerts platform operations immediately if overlapping `WalltimePolicy` targets trigger `PolicyConflict`.

{{< include "examples/walltime/cern-ngt/prometheus-rule.yaml" "yaml" >}}

Apply the `PrometheusRule`:

```shell
kubectl apply -f prometheus-rule.yaml
kubectl -n kueue-system get prometheusrule ngt-walltime-pre-expiry
```

Route the `ngt-session-webhook` and `ngt-platform-ops` channels in Alertmanager to your generic webhook, Slack, or email receivers (storing any real webhook tokens or SMTP credentials in Kubernetes Secrets):

{{< include "examples/walltime/cern-ngt/alertmanager-config.yaml" "yaml" >}}

## Step 6: Verify graceful expiry and eviction semantics

When an admitted workload reaches its effective execution limit:

1. Kueue sets `DeactivationTarget=True` and `Evicted=True` with `Reason=MaximumExecutionTimeExceeded` on the `Workload`, deactivates it (`spec.active: false`), and clears `status.expiresAt` and the `kueue_workload_walltime_remaining_seconds` gauge series.
2. Kueue emits a `Warning` Event (`Reason=MaximumExecutionTimeExceeded`) recording the exceeded duration.
3. Kubelet sends `SIGTERM` to running containers, waits up to `terminationGracePeriodSeconds` (capped at `300s` by `ngt-global-defaults`), and sends `SIGKILL` only if the process has not exited cleanly.

To verify expiry end-to-end quickly on a test cluster, submit a short-lived Job (for example, `kueue.x-k8s.io/walltime: "2m"`) and inspect its `Workload` conditions and events after 2 minutes:

```shell
kubectl -n ngt-alice get workload <workload-name> \
  -o jsonpath='{range .status.conditions[*]}{.type}={.status} ({.reason}: {.message}){"\n"}{end}'
kubectl -n ngt-alice get events --field-selector involvedObject.name=<workload-name>
```

Expected output after expiry:

```text
QuotaReserved=False (Pending: ...)
Admitted=False (MaximumExecutionTimeExceeded: The workload is deactivated due to exceeding the maximum execution time)
Evicted=True (MaximumExecutionTimeExceeded: The workload is deactivated due to exceeding the maximum execution time)
```

```text
LAST SEEN   TYPE      REASON                         OBJECT                     MESSAGE
1m          Warning   WalltimeExpiringSoon           workload/<workload-name>   Workload <workload-name> walltime expiring soon: ...
5s          Warning   MaximumExecutionTimeExceeded   workload/<workload-name>   The maximum execution time (120s) exceeded
```

Check the terminated container logs to confirm your `SIGTERM` trap flushed checkpoints before exit:

```shell
kubectl -n ngt-alice logs -l job-name=<job-name>
```

## Honest v1 limitations, clock semantics, and future work

Plan around the following explicit v1 boundaries before migrating production workloads:

### Post-admission immutability (no live runtime extensions in v1)

In v1, `kueue.x-k8s.io/walltime` and `Workload.spec.maximumExecutionTimeSeconds` are **immutable once a workload is admitted** (and on existing `StatefulSet`s):

- **User self-extension gap:** Researchers cannot extend or shorten a running session's walltime in place.
- **Ad-hoc live admin extension gap:** Administrators cannot extend an already-running session past its original deadline without resubmitting.
- **v1 workaround:** For planned multi-day runs (such as pre-conference deadlines), use the pre-declared `qos-deadline-exception` `WorkloadPriorityClass` (`overridePartitionMax: Allow`) with `exception-qos-guard.yaml` at submission time.
- **Roadmap:** Post-admission live walltime extensions (user self-extension up to cap and admin exception extensions) are tracked for a follow-up post-v1 KEP.

### Clock semantics and suspend/resume accounting

- **`Admitted` vs. `PodsReady` delta:** Kueue's execution clock starts when the `Workload` transitions to `Admitted`—not when containers reach `PodsReady`. Queued wait time before admission is excluded, but container image pull time and node autoscaling time after admission count against `maximumExecutionTimeSeconds`. Size `defaultSeconds` (`24h`) and tier caps (`3d`/`7d`) with startup overhead in mind, or combine with [WaitForPodsReady](/docs/tasks/manage/setup_wait_for_pods_ready/) where appropriate.
- **Suspend, resume, and preemption accounting:** Time spent `Suspended` or re-queued after preemption is excluded from execution time. Kueue accumulates prior `Admitted` intervals across admit/evict cycles in `Workload.status.accumulatedPastExecutionTimeSeconds` and recomputes `status.expiresAt` on re-admission. Once a workload is deactivated (`spec.active: false`), accumulated execution time resets to `0`.

### Multi-flavor single-`ClusterQueue` caps deferred

A `WalltimePolicy` targets `Cohort`, `ClusterQueue`, `LocalQueue`, or `WorkloadPriorityClass`—not individual `ResourceFlavor`s within a multi-flavor `ClusterQueue`. Model distinct accelerator lifetime ceilings (such as `b300-gpu` `3d` vs. `t4-gpu` `7d`) using separate hardware-tier `ClusterQueue`s joined under a shared `Cohort`, as demonstrated in [Step 2](#step-2-deploy-hardware-tier-topology-and-exception-qos-guard).

{{% alert title="Future Extensions" color="primary" %}}
A complementary job duration estimator could supply advisory runtime predictions alongside the `24h` hard default to inform future walltime-aware backfill scheduling. Duration estimation and walltime-aware backfilling are out of scope for v1 and do not change the hard `WalltimePolicy` enforcement semantics documented in this recipe.
{{% /alert %}}

## What's next

- Review [Walltime Policy concepts](/docs/concepts/walltime_policy/) for full tier-composition rules and Slurm parity details.
- See [Setup Walltime Policies](/docs/tasks/manage/setup_walltime_policy/) for general administrator rollout guidance and troubleshooting.
- Share [Run Workloads with Walltime](/docs/tasks/run/run_with_walltime/) with cluster users for duration syntax, checkpointing patterns, and diagnostic commands.
- Configure least-privilege RBAC for `walltimepolicies` in [Setup RBAC](/docs/tasks/manage/rbac/#giving-permissions-for-walltimepolicies).
- Monitor walltime decisions and remaining execution time in [Prometheus Metrics](/docs/reference/metrics/#walltime-policy).
