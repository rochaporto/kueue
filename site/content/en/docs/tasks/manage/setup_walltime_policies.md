---
title: "Setup Walltime Policies"
date: 2026-12-22
weight: 175
description: >
  Configure hierarchical walltime policies, safe Audit rollouts, in-flight resource-time quotas, and pre-expiry alerts.
---

{{< feature-state state="alpha" for_version="v0.22" >}}

This guide explains how cluster administrators enable and configure `WalltimePolicy` resources to enforce execution duration defaults, maximum ceilings, per-job resource-time limits (`MaxTRESMinsPerJob`), and stateless in-flight resource-time quotas (`GrpTRESRunMins`).

## Prerequisites

- A running Kueue installation at **v0.22** or newer.
- Enable the `WalltimePolicy` feature gate (and optionally `InFlightResourceTimeQuotas`) on the Kueue controller manager:

```yaml
# Example featureGates in Kueue controller manager flags or Configuration
--feature-gates=WalltimePolicy=true,InFlightResourceTimeQuotas=true
```

Check the [Installation](/docs/installation/#change-the-feature-gates-configuration) guide for full instructions on configuring feature gates.

## 1. Roll Out Safely in `Audit` Mode First

Before enforcing walltime limits on existing CI/CD pipelines or interactive notebooks, start with `enforcementMode: Audit`. In `Audit` mode, Kueue never mutates workloads, never rejects submissions, and never blocks scheduling — it only emits `[Audit]` admission warnings and increments `kueue_walltime_policy_decisions_total{mode="Audit"}`.

```yaml
apiVersion: kueue.x-k8s.io/v1beta2
kind: WalltimePolicy
metadata:
  name: cq-h100-audit
spec:
  enforcementMode: Audit
  targetRef:
    kind: ClusterQueue
    name: h100-training
  duration:
    defaultSeconds: 14400        # 4h
    maxSeconds: 172800           # 48h
    gracePeriodSeconds: 300      # 5m
    warningLeadTimeSeconds: 1800 # 30m
  maxPerJob:
    - name: "nvidia.com/gpu"
      limitSeconds: 1382400      # 384 GPU-hours
  inFlightLimit:
    - name: "nvidia.com/gpu"
      limitSeconds: 7372800      # 2048 GPU-hours
```

Verify that the policy is active and has no overlapping target conflicts:

```bash
kubectl get walltimepolicies
kubectl describe walltimepolicy cq-h100-audit
```

Once `kueue_walltime_policy_decisions_total{policy="cq-h100-audit",mode="Audit"}` confirms that workloads are compliant, flip `spec.enforcementMode` to `Enforce`.

## 2. Configure Hierarchical Policies (`Cohort`, `ClusterQueue`, `LocalQueue`, QoS)

You can layer policies across your queue hierarchy and allow privileged `WorkloadPriorityClass` tiers to override the `ClusterQueue` partition ceiling (`overridePartitionMax: Allow`, equivalent to Slurm `OverPartQOS`):

```yaml
apiVersion: kueue.x-k8s.io/v1beta2
kind: WalltimePolicy
metadata:
  name: team-ml-research-h100
spec:
  enforcementMode: Enforce
  targetRef:
    kind: LocalQueue
    namespace: team-ml-research
    name: h100-training
  duration:
    defaultSeconds: 14400        # 4h
    maxSeconds: 172800           # 48h
    gracePeriodSeconds: 300      # 5m
    warningLeadTimeSeconds: 1800 # 30m
  maxPerJob:
    - name: "nvidia.com/gpu"
      limitSeconds: 1382400      # 384 GPU-hours
  inFlightLimit:
    - name: "nvidia.com/gpu"
      limitSeconds: 7372800      # 2048 GPU-hours
---
apiVersion: kueue.x-k8s.io/v1beta2
kind: WalltimePolicy
metadata:
  name: qos-high-priority-policy
spec:
  enforcementMode: Enforce
  targetRef:
    kind: WorkloadPriorityClass
    name: qos-high-priority
  duration:
    defaultSeconds: 28800        # 8h
    maxSeconds: 259200           # 72h
    overridePartitionMax: Allow
  maxPerJob:
    - name: "nvidia.com/gpu"
      limitSeconds: 2764800      # 768 GPU-hours
  inFlightLimit:
    - name: "nvidia.com/gpu"
      limitSeconds: 14745600     # 4096 GPU-hours
```

### Selecting Multiple Queues with `targetSelector`

To apply the same policy independently to every `LocalQueue` carrying a label (without duplicating one policy per namespace), use `targetSelector`:

```yaml
apiVersion: kueue.x-k8s.io/v1beta2
kind: WalltimePolicy
metadata:
  name: standard-tier-localqueues
spec:
  enforcementMode: Enforce
  targetSelector:
    kind: LocalQueue
    labelSelector:
      matchLabels:
        tier: standard
  duration:
    defaultSeconds: 14400        # 4h
    maxSeconds: 86400            # 24h
    warningLeadTimeSeconds: 900  # 15m
  inFlightLimit:
    - name: "nvidia.com/gpu"
      limitSeconds: 3686400      # 1024 GPU-hours
```

{{% alert title="Warning" color="warning" %}}
Avoid creating two policies (via `targetRef` or `targetSelector`) that match the same target object. Overlapping matches set `PolicyConflict=True` on both policies and fail closed in `Enforce` mode.
{{% /alert %}}

## 3. Configure Pre-Expiry Alerts with Prometheus & Alertmanager

Kueue emits `WalltimeExpiringSoon` Kubernetes Events automatically when `duration.warningLeadTimeSeconds` is set. To route external notifications (Slack, email, PagerDuty, webhooks), add a Prometheus alerting rule on `kueue_workload_walltime_remaining_seconds`:

```yaml
groups:
  - name: kueue-walltime
    rules:
      - alert: KueueWorkloadWalltimeExpiringSoon
        expr: kueue_workload_walltime_remaining_seconds > 0 and kueue_workload_walltime_remaining_seconds <= 1800
        for: 1m
        labels:
          severity: warning
        annotations:
          summary: "Workload {{ $labels.namespace }}/{{ $labels.workload }} expires in <30m"
          description: "Admitted workload in LocalQueue {{ $labels.localqueue }} (ClusterQueue {{ $labels.clusterqueue }}) has {{ $value | humanizeDuration }} remaining before walltime eviction."
```

## 4. Slurm-to-Kueue Walltime Migration Quick Reference

| Slurm Configuration | Kueue `WalltimePolicy` Configuration |
| :--- | :--- |
| `PartitionName=h100 DefaultTime=04:00:00 MaxTime=2-00:00:00` | `targetRef: {kind: ClusterQueue, name: h100}` with `duration.defaultSeconds: 14400`, `duration.maxSeconds: 172800` |
| `sacctmgr modify qos high set MaxWall=3-00:00:00 Flags=OverPartQOS` | `targetRef: {kind: WorkloadPriorityClass, name: high}` with `duration.maxSeconds: 259200`, `duration.overridePartitionMax: Allow` |
| `sacctmgr modify account team-a set MaxTRESMins=gres/gpu=23040` | `targetRef: {kind: LocalQueue, namespace: team-a, name: h100}` with `maxPerJob: [{name: "nvidia.com/gpu", limitSeconds: 1382400}]` |
| `sacctmgr modify account team-a set GrpTRESRunMins=gres/gpu=122880` | `targetRef: {kind: LocalQueue, namespace: team-a, name: h100}` with `inFlightLimit: [{name: "nvidia.com/gpu", limitSeconds: 7372800}]` |
| `OverTimeLimit=5` | `duration.gracePeriodSeconds: 300` (validates `PodSpec.terminationGracePeriodSeconds <= 300`) |

## 5. Rollback & Kill Switch

- **Per-policy bypass**: Patch `spec.enforcementMode` from `Enforce` to `Audit`.
- **Cluster-wide disable**: Disable the `WalltimePolicy` and `InFlightResourceTimeQuotas` feature gates. Already-running workloads continue undisturbed under their existing `maximumExecutionTimeSeconds`.
