---
title: "Run Workloads with Walltime Limits"
date: 2026-12-22
weight: 11
description: >
  Declare human-readable walltimes on batch jobs and interactive GPU sessions, inspect expiry timestamps, and handle pre-expiry warnings.
---

{{< feature-state state="alpha" for_version="v0.22" >}}

When your cluster administrator enables `WalltimePolicy`, you can declare execution time limits on any Kueue-managed workload (`Job`, `JobSet`, `PyTorchJob`, `RayJob`, plain `Pod`, or Kubeflow `Notebook`) using human-readable durations.

## 1. Specify Walltime with `kueue.x-k8s.io/walltime`

Add the `kueue.x-k8s.io/walltime` label using `d` (days), `h` (hours), `m` (minutes), or `s` (seconds) suffixes (for example, `12h`, `3d`, or `1h30m`).

```yaml
apiVersion: jobset.x-k8s.io/v1alpha2
kind: JobSet
metadata:
  name: llama-pretrain-run-42
  namespace: team-ml-research
  labels:
    kueue.x-k8s.io/queue-name: h100-training
    kueue.x-k8s.io/priority-class: qos-high-priority
    kueue.x-k8s.io/walltime: "12h"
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
                  image: nvcr.io/nvidia/pytorch:24.09-py3
                  resources:
                    requests:
                      nvidia.com/gpu: "8"
```

{{% alert title="Note" color="primary" %}}
Do not set both `kueue.x-k8s.io/walltime` and `kueue.x-k8s.io/max-exec-time-seconds` on the same object — Kueue rejects dual-label specifications to avoid ambiguity.
{{% /alert %}}

## 2. Understanding Admission Feedback

- **Default walltime injected**: If you omit the walltime label and your queue has an enforced `duration.defaultSeconds`, `kubectl apply` succeeds with an admission warning showing the applied default and maximum:
  ```text
  Warning: no walltime specified; applied default 4h (14400s) from LocalQueue policy team-ml-research-h100 (max: 48h).
  ```
- **Static ceiling exceeded (`duration.maxSeconds` or `maxPerJob`)**: `kubectl apply` is rejected immediately with the governing policy name and limit:
  ```text
  Error from server (Forbidden): admission webhook denied the request: requested 72h exceeds effective max 48h (LocalQueue policy team-ml-research-h100; use a QoS with overridePartitionMax=Allow or shorten walltime)
  ```
- **In-flight quota wait (`inFlightLimit`)**: If your team's currently running jobs already fill the `inFlightLimit`, your workload stays queued (without pinning GPUs) until running workloads complete or burn down enough remaining time:
  ```bash
  kubectl describe workload -n team-ml-research
  # Condition QuotaReserved=False, Reason=InFlightWalltimeLimitExceeded
  # Message: In-flight nvidia.com/gpu 1980h + 96h exceeds 2048h limit (policy team-ml-research-h100, scope LocalQueue/team-ml-research/h100-training); retrying when 28h clears
  ```

## 3. Inspect Expiry Time and Pre-Expiry Warnings

Once your workload is admitted, inspect its static expiry timestamp (`status.expiresAt`):

```bash
kubectl get workload -n team-ml-research -o custom-columns=NAME:.metadata.name,EXPIRES_AT:.status.expiresAt
```

When the remaining execution time drops to the policy's `duration.warningLeadTimeSeconds`, Kueue emits a `WalltimeExpiringSoon` Warning Event on both the `Workload` and your job/Pod/Notebook:

```bash
kubectl get events -n team-ml-research --field-selector reason=WalltimeExpiringSoon
```

When walltime expires, Kueue evicts the workload (`MaximumExecutionTimeExceeded`) and Kubernetes delivers `SIGTERM` to your containers, giving your application `terminationGracePeriodSeconds` to flush checkpoints or save notebook state cleanly.
