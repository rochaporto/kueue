---
title: "Setup RBAC"
date: 2022-02-14
weight: 1
description: >
  Setup role-based access control (RBAC) in your cluster to control the types of users that can view and create Kueue objects.
---

This page shows you how to setup role-based access control (RBAC) in your cluster
to control the types of users that can view and create Kueue objects.

The page is intended for a [batch administrator](/docs/tasks#batch-administrator).

## Before you begin

Make sure the following conditions are met:

- A Kubernetes cluster is running.
- The kubectl command-line tool has communication with your cluster.
- [Kueue is installed](/docs/installation).

This page assumes you are already familiar with [RBAC in kubernetes](https://kubernetes.io/docs/reference/access-authn-authz/rbac/).

## ClusterRoles included in the installation

When you install Kueue, the following set of ClusterRoles are created for the
two main personas that we assume will interact with Kueue:

- `kueue-batch-admin-role` includes the permissions to manage ClusterQueues,
  Queues, Workloads, and ResourceFlavors.
- `kueue-batch-user-role` includes the permissions to manage [Jobs](https://kubernetes.io/docs/concepts/workloads/controllers/job/)
  and to view Queues and Workloads.

## Giving permissions to a batch administrator

A batch administrator typically requires the `kueue-batch-admin-role` ClusterRole
for all the namespaces.

To bind the `kueue-batch-admin-role` role to a batch administrator, represented
by the user `admin@example.com`, create a ClusterRoleBinding with a manifest
similar to the following:

```yaml
# batch-admin-role-binding.yaml
apiVersion: rbac.authorization.k8s.io/v1
kind: ClusterRoleBinding
metadata:
  name: read-pods
subjects:
- kind: User
  name: admin@example.com
  apiGroup: rbac.authorization.k8s.io
roleRef:
  kind: ClusterRole
  name: kueue-batch-admin-role
  apiGroup: rbac.authorization.k8s.io
```

To create the ClusterRoleBinding, save the preceding manifest and run the
following command:

```shell
kubectl apply -f batch-admin-role-binding.yaml
```

## Giving permissions to a batch user

A batch user typically requires permissions to:

- Create and view Jobs in their namespace.
- View the queues available in their namespace.
- View the status of their [Workloads](/docs/concepts/workload) in their namespace.

To give these permissions to a group of users `team-a@example.com` for the
namespace `team-a`, create a RoleBinding with a manifest similar to the
following:

```yaml
# team-a-batch-user-role-binding.yaml
apiVersion: rbac.authorization.k8s.io/v1
kind: RoleBinding
metadata:
  name: read-pods
  namespace: team-a
subjects:
- kind: Group
  name: team-a@example.com
  apiGroup: rbac.authorization.k8s.io
roleRef:
  kind: ClusterRole
  name: kueue-batch-user-role
  apiGroup: rbac.authorization.k8s.io
```

To create the RoleBinding, save the preceding manifest and run the
following command:

```shell
kubectl apply -f team-a-batch-user-role-binding.yaml
```

## Giving permissions for WalltimePolicies

[WalltimePolicy](/docs/reference/kueue-alpha.v1alpha1/#kueue-x-k8s-io-v1alpha1-WalltimePolicy) (`Alpha`, enabled via the `WalltimePolicy` feature gate) is a **cluster-scoped** resource in the `kueue.x-k8s.io` API group (`walltimepolicies` and `walltimepolicies/status`). Because it is not yet bundled into the default `kueue-batch-admin-role` or `kueue-batch-user-role` aggregated ClusterRoles, create explicit least-privilege ClusterRoles as needed.

{{% alert title="Warning" color="warning" %}}
Grant write verbs (`create`, `update`, `patch`, `delete`) on `walltimepolicies` strictly to trusted cluster or batch administrators. A user with write access to `WalltimePolicy` can switch policies to `Audit` mode or configure `duration.overridePartitionMax: Allow` on a `WorkloadPriorityClass` policy.
{{% /alert %}}

### Managing WalltimePolicies (batch administrator)

To grant batch administrators permissions to create, update, delete, and inspect `WalltimePolicy` objects and their status, create a `ClusterRole` (adding the `rbac.kueue.x-k8s.io/batch-admin: "true"` label automatically aggregates it into `kueue-batch-admin-role`, or you can bind it directly with a `ClusterRoleBinding`):

```yaml
# walltimepolicy-editor-role.yaml
apiVersion: rbac.authorization.k8s.io/v1
kind: ClusterRole
metadata:
  name: kueue-walltimepolicy-editor-role
  labels:
    rbac.kueue.x-k8s.io/batch-admin: "true"
rules:
- apiGroups:
  - kueue.x-k8s.io
  resources:
  - walltimepolicies
  verbs:
  - create
  - delete
  - get
  - list
  - patch
  - update
  - watch
- apiGroups:
  - kueue.x-k8s.io
  resources:
  - walltimepolicies/status
  verbs:
  - get
```

To create the ClusterRole, save the preceding manifest and run the
following command:

```shell
kubectl apply -f walltimepolicy-editor-role.yaml
```

### Viewing WalltimePolicies (batch user)

Optionally, you can grant batch users read-only access to `walltimepolicies` and `walltimepolicies/status` so they can inspect effective walltime defaults, maximums, and conflict status without modifying policies. Because `WalltimePolicy` is cluster-scoped, bind this `ClusterRole` with a `ClusterRoleBinding`:

```yaml
# walltimepolicy-viewer-role.yaml
apiVersion: rbac.authorization.k8s.io/v1
kind: ClusterRole
metadata:
  name: kueue-walltimepolicy-viewer-role
rules:
- apiGroups:
  - kueue.x-k8s.io
  resources:
  - walltimepolicies
  verbs:
  - get
  - list
  - watch
- apiGroups:
  - kueue.x-k8s.io
  resources:
  - walltimepolicies/status
  verbs:
  - get
---
apiVersion: rbac.authorization.k8s.io/v1
kind: ClusterRoleBinding
metadata:
  name: team-a-walltimepolicy-viewer-binding
subjects:
- kind: Group
  name: team-a@example.com
  apiGroup: rbac.authorization.k8s.io
roleRef:
  kind: ClusterRole
  name: kueue-walltimepolicy-viewer-role
  apiGroup: rbac.authorization.k8s.io
```

To create the ClusterRole and ClusterRoleBinding, save the preceding manifest and run the
following command:

```shell
kubectl apply -f walltimepolicy-viewer-role.yaml
```

For instructions on rolling out `WalltimePolicy` objects, see [Setup Walltime Policies](/docs/tasks/manage/setup_walltime_policy/).
