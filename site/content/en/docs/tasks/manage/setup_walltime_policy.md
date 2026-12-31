---
title: "Setup Walltime Policies"
date: 2026-12-31
weight: 11
description: >
  Configure hierarchical WalltimePolicies, in-flight resource-time quotas, OverPartQOS exceptions, and pre-expiry alerting in Kueue.
---

{{< feature-state state="alpha" for_version="v0.10" >}}

This page shows how to enable and roll out [WalltimePolicy](/docs/concepts/walltime_policy/) safely from `Audit` mode to `Enforce` mode, configure per-job (`maxPerJob`) and in-flight (`inFlightLimit`) resource-time quotas, grant `OverPartQOS` duration exceptions via `WorkloadPriorityClass`, set up Alertmanager rules, and troubleshoot or roll back policies.

The intended audience for this page is a [batch administrator](/docs/tasks#batch-administrator).

## Before you begin

Make sure the following conditions are met:

- A Kubernetes cluster is running and `kubectl` can communicate with it.
- [Kueue is installed](/docs/installation/) with at least one [ClusterQueue](/docs/concepts/cluster_queue/) and [LocalQueue](/docs/concepts/local_queue/) configured (see [Administer Cluster Quotas](/docs/tasks/manage/administer_cluster_quotas/)).
- You have cluster-scoped RBAC permissions to manage `walltimepolicies` and read `walltimepolicies/status` (see [Setup RBAC](/docs/tasks/manage/rbac/#giving-permissions-for-walltimepolicies)).

### Enable feature gates

Both `WalltimePolicy` and `InFlightResourceTimeQuotas` are Alpha features introduced in Kueue `v0.10` and are disabled by default. To enable hierarchical walltime policies together with in-flight resource-time quotas (`spec.inFlightLimit`), edit the `kueue-controller-manager` Deployment in `kueue-system` to pass both feature gates in the `manager` container arguments (see [Change the feature gates configuration](/docs/installation/#change-the-feature-gates-configuration)):

```diff
kind: Deployment
...
spec:
  ...
  template:
    ...
    spec:
      containers:
      - name: manager
        args:
        - --config=/controller_manager_config.yaml
        - --zap-log-level=2
+       - --feature-gates=WalltimePolicy=true,InFlightResourceTimeQuotas=true
```

{{% alert title="Warning" color="warning" %}}
`InFlightResourceTimeQuotas` depends on `WalltimePolicy` and **fails closed** when `WalltimePolicy` is disabled. If you enable `InFlightResourceTimeQuotas=true` without `WalltimePolicy=true`, the validating webhook rejects `WalltimePolicy` manifests and in-flight quota enforcement remains inactive. Always enable both gates together when using `spec.inFlightLimit`.
{{% /alert %}}

{{% alert title="Note" color="primary" %}}
Workloads already admitted before enabling `WalltimePolicy` remain unbounded until completion and are accounted for conservatively by `inFlightLimit` while running.
{{% /alert %}}

Wait for the `kueue-controller-manager` rollout to complete before creating policies:

```shell
kubectl rollout status deployment/kueue-controller-manager -n kueue-system
```

## 1. Start in `Audit` mode

Before enforcing walltime defaults or ceilings on production queues, deploy a `WalltimePolicy` with `spec.enforcementMode: Audit`. In `Audit` mode, Kueue evaluates policies, emits `[Audit]` admission warnings, and increments Prometheus metrics without mutating `spec.maximumExecutionTimeSeconds` or rejecting workloads.

The following example attaches an `Audit`-mode policy to the `cluster-queue` `ClusterQueue` with a 4-hour default duration, a 24-hour maximum, a 5-minute `terminationGracePeriodSeconds` ceiling, and a 30-minute pre-expiry warning lead time:

{{< include "examples/walltime/audit-policy.yaml" "yaml" >}}

Apply the policy:

```shell
kubectl apply -f audit-policy.yaml
```

Verify that the policy matched its target and has no target overlaps using the `wp` short name:

```shell
kubectl get wp
```

The output should look similar to:

```
NAME                  MODE    MATCHED TARGETS   CONFLICT   AGE
cluster-queue-audit   Audit   1                 False      10s
```

Confirm that `MATCHED TARGETS` is `1` and `CONFLICT` is `False`.

### Inspect metrics before enforcing

Before switching to `Enforce`, monitor the [Walltime policy Prometheus metrics](/docs/reference/metrics/#walltime-policy) across a representative workload cycle:

- `kueue_walltime_policy_decisions_total{mode="Audit"}`: Tracks every policy decision by `policy`, `mode`, `action` (for example, `default`, `reject`, `audit`, `conflict`, `in_flight_hold`), and `reason` (for example, `DefaultTime`, `MaxWall`, `GracePeriod`, `MaxTRESMinsPerJob`, `PolicyConflict`, `InFlightLimit`, `InFlightWalltimeLimitExceeded`).
- `kueue_workload_walltime_remaining_seconds`: Tracks live remaining execution seconds per admitted workload (`namespace`, `localqueue`, `clusterqueue`, `workload`).
- `kueue_walltime_inflight_committed_resource_seconds`: Tracks live committed in-flight resource-seconds by `scope_kind`, `scope_name`, and `resource` when `InFlightResourceTimeQuotas` is enabled.

For example, query recent `Audit` findings by policy, action, and reason in Prometheus:

```promql
sum by (policy, action, reason) (
  increase(kueue_walltime_policy_decisions_total{mode="Audit"}[1h])
)
```

Verify that there are zero unexpected `reject` or `conflict` findings and that workloads omitting an explicit walltime can safely run within `duration.defaultSeconds`.

## 2. Roll out `Enforce` mode (`targetRef` vs `targetSelector`)

A `WalltimePolicy` targets Kueue hierarchy objects (`Cohort`, `ClusterQueue`, `LocalQueue`, or `WorkloadPriorityClass`) using one of two mutually exclusive fields:

- **`spec.targetRef`**: Targets a single object explicitly by `kind`, `name`, and (for `LocalQueue` only) `namespace`. Omit `namespace` for cluster-scoped kinds (`Cohort`, `ClusterQueue`, `WorkloadPriorityClass`).
- **`spec.targetSelector`**: Targets all objects of a given `kind` matching a Kubernetes `labelSelector` (`matchLabels` or `matchExpressions`). Use `targetSelector` to govern groups of tenant `LocalQueue`s consistently without duplicating one policy per queue.

Only one `WalltimePolicy` may match any individual target object. If two policies match the same target, both report `PolicyConflict=True` and workloads are denied fail-closed under `Enforce` mode.

### Configure `maxPerJob` and `inFlightLimit`

You can pair duration limits with two resource-time quotas (expressed in `resource-seconds`, such as `GPU count * seconds`):

- **`spec.maxPerJob`**: Caps `requested_resource * requested_walltime` for a single workload at admission time.
- **`spec.inFlightLimit`**: Caps the sum of `requested_resource * remaining_walltime` across all currently `Admitted` workloads in each matched target scope. Kueue evaluates `inFlightLimit` in the core scheduler before granting `QuotaReserved` and does not preempt already-running workloads.

{{% alert title="Note" color="primary" %}}
Whenever `spec.maxPerJob` or `spec.inFlightLimit` is configured, the validating webhook **requires `spec.duration.defaultSeconds` to be set** so workloads submitted without an explicit walltime receive a bounded default duration before resource-time usage is computed. Once a Job is unsuspended or its Workload is admitted, `kueue.x-k8s.io/walltime` and `spec.maximumExecutionTimeSeconds` become immutable so users cannot extend limits after admission.
{{% /alert %}}

Label the tenant `LocalQueue`s you want to govern with `tier=standard`:

```shell
kubectl label localqueue user-queue -n default tier=standard
```

The following manifest enforces a 4-hour default, 48-hour maximum, 384 GPU-hour `maxPerJob` ceiling (`1382400` GPU-seconds), and 2048 GPU-hour per-`LocalQueue` `inFlightLimit` (`7372800` GPU-seconds) on every `LocalQueue` labeled `tier: standard`:

{{< include "examples/walltime/tenant-policy.yaml" "yaml" >}}

Apply the policy and verify that it matches the labeled `LocalQueue`s without conflicts:

```shell
kubectl apply -f tenant-policy.yaml
kubectl get wp
```

### Choose `BestEffortFIFO` vs `StrictFIFO` on the `ClusterQueue`

When `inFlightLimit` holds a workload back from admission, Kueue sets `QuotaReserved=False` with `Reason=InFlightWalltimeLimitExceeded` and schedules an automatic burn-down re-evaluation as running workloads consume their remaining walltime.

{{% alert title="Warning" color="warning" %}}
Under `spec.queueingStrategy: StrictFIFO`, a single head-of-line workload blocked by `InFlightWalltimeLimitExceeded` holds the entire `ClusterQueue` scheduling heap and **stalls newer workloads from sibling `LocalQueue`s** on the same `ClusterQueue`, even if those sibling queues have available in-flight capacity. Use `BestEffortFIFO` (the default) on shared `ClusterQueue`s, or isolate tenants into separate `ClusterQueue`s if `StrictFIFO` is required.
{{% /alert %}}

Verify or configure `spec.queueingStrategy: BestEffortFIFO` on the governing `ClusterQueue` (see [Queueing strategy](/docs/concepts/cluster_queue/#queueing-strategy)):

```yaml
apiVersion: kueue.x-k8s.io/v1beta1
kind: ClusterQueue
metadata:
  name: cluster-queue
spec:
  queueingStrategy: BestEffortFIFO
  namespaceSelector: {}
```

## 3. Configure `OverPartQOS` exceptions

When multiple `WalltimePolicy` tiers apply to a workload (`Cohort` → `ClusterQueue` → `LocalQueue` → `WorkloadPriorityClass`), Kueue normally resolves `duration.maxSeconds` to the **tightest** ceiling across all tiers.

To allow designated high-priority workloads to run longer than a `ClusterQueue`'s `duration.maxSeconds` ceiling (Slurm `OverPartQOS` semantics), set `spec.duration.overridePartitionMax: Allow` on a policy targeting a [WorkloadPriorityClass](/docs/concepts/workload_priority_class/). When set to `Allow`, the `ClusterQueue`'s `duration.maxSeconds` is excluded from the effective maximum calculation for workloads using that priority class.

{{% alert title="Warning" color="warning" %}}
`duration.overridePartitionMax: Allow` is **only valid when targeting `WorkloadPriorityClass`**. The validating webhook rejects `overridePartitionMax: Allow` on policies targeting `Cohort`, `ClusterQueue`, or `LocalQueue`. The default value is `Never`. Restrict write permissions on `walltimepolicies` and carefully control which tenants can reference privileged `WorkloadPriorityClass`es.
{{% /alert %}}

Create the target `WorkloadPriorityClass` (if it does not already exist) and apply the override policy:

{{< include "examples/walltime/qos-override-policy.yaml" "yaml" >}}

```shell
kubectl apply -f qos-override-policy.yaml
kubectl get wp qos-long-running-training
```

## 4. Configure alerting and pre-expiry monitoring

When `duration.warningLeadTimeSeconds` is set, Kueue emits a `WalltimeExpiringSoon` Kubernetes Warning Event on admitted Workloads and their controller owners once their remaining execution time falls within the lead-time window. To alert operators and teams proactively via Prometheus and Alertmanager, deploy a `PrometheusRule` backed by Kueue's [walltime Prometheus metrics](/docs/reference/metrics/#walltime-policy).

{{% alert title="Note" color="primary" %}}
Applying the `PrometheusRule` manifest below requires the `monitoring.coreos.com/v1` `PrometheusRule` CRD (for example, installed via [Prometheus Operator](https://prometheus-operator.dev/) or `kube-prometheus-stack`) and Prometheus scraping enabled for Kueue (see [Add metrics scraping for prometheus-operator](/docs/installation/#add-metrics-scraping-for-prometheus-operator)).
{{% /alert %}}

The following `PrometheusRule` defines three operational alerts:

- **`KueueWorkloadWalltimeExpiringSoon`** (`warning`): Fires when `kueue_workload_walltime_remaining_seconds` is positive and below `1800` seconds (30 minutes).
- **`KueueWalltimePolicyConflict`** (`critical`): Fires when `kueue_walltime_policy_decisions_total` records any `action=~"conflict|deny", reason="PolicyConflict"` decision over 5 minutes.
- **`KueueWalltimeInFlightHoldSpike`** (`warning`): Fires when `kueue_walltime_policy_decisions_total` records `action="in_flight_hold", reason="InFlightWalltimeLimitExceeded"` holds over 15 minutes.

{{< include "examples/walltime/alert-rule.yaml" "yaml" >}}

Apply the `PrometheusRule`:

```shell
kubectl apply -f alert-rule.yaml
```

For the full list of walltime metrics and labels, see [Prometheus Metrics](/docs/reference/metrics/).

## 5. Troubleshooting and rollback

### Troubleshooting common issues

| Symptom | Cause | Diagnosis & Resolution |
| :--- | :--- | :--- |
| `kubectl get wp` shows `CONFLICT=True` and workloads are rejected with `PolicyConflict` | Two or more `WalltimePolicy` objects match the same target (via `targetRef` or overlapping `targetSelector` labels). Under `Enforce`, overlapping policies fail closed. | Run `kubectl describe wp <name>` and inspect `status.conflictingTargets` and the `PolicyConflict` (`OverlappingTarget`) condition. Narrow `targetSelector` labels, remove duplicate `targetRef` targets, or delete one of the overlapping policies. |
| Webhook rejects policy with `duration.defaultSeconds must be set when maxPerJob/inFlightLimit is configured` | `spec.maxPerJob` or `spec.inFlightLimit` is configured without `spec.duration.defaultSeconds`. | Add a positive `spec.duration.defaultSeconds` (and ensure `defaultSeconds <= maxSeconds` if `maxSeconds` is also set). |
| Webhook rejects policy with `overridePartitionMax=Allow is only permitted when targeting WorkloadPriorityClass` | `spec.duration.overridePartitionMax: Allow` was set on a policy targeting `Cohort`, `ClusterQueue`, or `LocalQueue`. | Change the policy target to a `WorkloadPriorityClass`, or set `overridePartitionMax: Never` (the default). |
| Webhook rejects policy with `feature gate WalltimePolicy is not enabled` or `feature gate InFlightResourceTimeQuotas is not enabled` | Required Alpha feature gate is disabled on `kueue-controller-manager` (or `InFlightResourceTimeQuotas=true` was set while `WalltimePolicy=false`, which fails closed). | Pass `--feature-gates=WalltimePolicy=true,InFlightResourceTimeQuotas=true` to the `manager` container and wait for rollout completion. |
| Webhook rejects policy target configuration | Neither or both of `targetRef` and `targetSelector` are set, `targetRef.namespace` is omitted for `LocalQueue`, or `targetRef.namespace` is set for a cluster-scoped kind (`Cohort`, `ClusterQueue`, `WorkloadPriorityClass`). | Specify exactly one of `targetRef` or `targetSelector`, set `targetRef.namespace` only when `kind: LocalQueue`, and ensure the label selector syntax is valid. |
| Pending workloads show `QuotaReserved=False, Reason=InFlightWalltimeLimitExceeded` and stall sibling `LocalQueue`s | A head-of-line workload exceeds `spec.inFlightLimit` while the `ClusterQueue` uses `queueingStrategy: StrictFIFO`. | Inspect `kubectl describe workload <name>` and `kueue_walltime_inflight_committed_resource_seconds` by `scope_kind`, `scope_name`, and `resource`. Switch the `ClusterQueue` to `queueingStrategy: BestEffortFIFO`, separate tenants onto dedicated `ClusterQueue`s, or raise `spec.inFlightLimit`. |

### Fast rollback

If a newly enforced policy causes unexpected rejections or scheduling holds, roll back immediately using one of the following options:

1. **Revert a policy to `Audit` mode (preserves telemetry without blocking workloads):**

   ```shell
   kubectl patch walltimepolicy standard-tenant-queues --type=merge \
     -p '{"spec":{"enforcementMode":"Audit"}}'
   ```

2. **Delete a specific `WalltimePolicy` immediately:**

   ```shell
   kubectl delete walltimepolicy standard-tenant-queues
   ```

   Switching to `Audit` or deleting a policy takes effect immediately for subsequent workload admissions and scheduling cycles. Workloads that were already admitted keep their existing `spec.maximumExecutionTimeSeconds` and `status.expiresAt`.

3. **Disable the Alpha feature gates cluster-wide:**

   Remove `WalltimePolicy=true` and `InFlightResourceTimeQuotas=true` (or set both to `false`) in the `kueue-controller-manager` Deployment arguments and roll out the Deployment.

## What's next

- Follow the end-to-end [CERN NGT Walltime Recipe](/docs/tasks/manage/recipes/cern_ngt_walltime/) for a complete mixed-workload rollout (`Job`, ContainerSSH `Pod`, and Kubeflow `Notebook`) with hardware-tier `ClusterQueue`s, a `ValidatingAdmissionPolicy` exception guard, and a phased Kyverno-to-Kueue cutover playbook.
- Learn more about policy hierarchy, composition rules, and Slurm parity in [Walltime Policy concepts](/docs/concepts/walltime_policy/).
- Share [Run Workloads with Walltime](/docs/tasks/run/run_with_walltime/) with cluster users for runnable `Job`, `JobSet`, `Pod`, and `StatefulSet` examples and checkpointing guidance.
- Configure least-privilege RBAC for `walltimepolicies` in [Setup RBAC](/docs/tasks/manage/rbac/#giving-permissions-for-walltimepolicies).
- Review the full `WalltimePolicy` schema in the [v1alpha1 API Reference](/docs/reference/kueue-alpha.v1alpha1/#kueue-x-k8s-io-v1alpha1-WalltimePolicy).
- Check the `kueue.x-k8s.io/walltime` label rules in [Labels and Annotations](/docs/reference/labels-and-annotations/#kueuex-k8siowalltime).
- Monitor policy decisions and remaining execution time with [Prometheus Metrics](/docs/reference/metrics/#walltime-policy).
