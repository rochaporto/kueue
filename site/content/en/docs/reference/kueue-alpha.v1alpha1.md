---
title: Kueue Alpha API
content_type: tool-reference
package: kueue.x-k8s.io/v1alpha1
auto_generated: true
description: Generated API reference documentation for kueue.x-k8s.io/v1alpha1.
---


## Resource Types 


- [Topology](#kueue-x-k8s-io-v1alpha1-Topology)
- [WalltimePolicy](#kueue-x-k8s-io-v1alpha1-WalltimePolicy)
  

## `Topology`     {#kueue-x-k8s-io-v1alpha1-Topology}
    

**Appears in:**



<p>Topology is the Schema for the topology API</p>


<table class="table">
<thead><tr><th width="30%">Field</th><th>Description</th></tr></thead>
<tbody>
    
<tr><td><code>apiVersion</code><br/>string</td><td><code>kueue.x-k8s.io/v1alpha1</code></td></tr>
<tr><td><code>kind</code><br/>string</td><td><code>Topology</code></td></tr>
    
  
<tr><td><code>spec</code> <B>[Required]</B><br/>
<a href="#kueue-x-k8s-io-v1alpha1-TopologySpec"><code>TopologySpec</code></a>
</td>
<td>
   <span class="text-muted">No description provided.</span></td>
</tr>
</tbody>
</table>

## `WalltimePolicy`     {#kueue-x-k8s-io-v1alpha1-WalltimePolicy}
    

**Appears in:**



<p>WalltimePolicy is the Schema for the walltimepolicies API.</p>


<table class="table">
<thead><tr><th width="30%">Field</th><th>Description</th></tr></thead>
<tbody>
    
<tr><td><code>apiVersion</code><br/>string</td><td><code>kueue.x-k8s.io/v1alpha1</code></td></tr>
<tr><td><code>kind</code><br/>string</td><td><code>WalltimePolicy</code></td></tr>
    
  
<tr><td><code>spec</code> <B>[Required]</B><br/>
<a href="#kueue-x-k8s-io-v1alpha1-WalltimePolicySpec"><code>WalltimePolicySpec</code></a>
</td>
<td>
   <span class="text-muted">No description provided.</span></td>
</tr>
<tr><td><code>status</code> <B>[Required]</B><br/>
<a href="#kueue-x-k8s-io-v1alpha1-WalltimePolicyStatus"><code>WalltimePolicyStatus</code></a>
</td>
<td>
   <span class="text-muted">No description provided.</span></td>
</tr>
</tbody>
</table>

## `Cohort`     {#kueue-x-k8s-io-v1alpha1-Cohort}
    

**Appears in:**



<p>Cohort is the Schema for the cohorts API. Using Hierarchical
Cohorts (any Cohort which has a parent) with Fair Sharing
results in undefined behavior in 0.9</p>


<table class="table">
<thead><tr><th width="30%">Field</th><th>Description</th></tr></thead>
<tbody>
    
  
<tr><td><code>spec</code> <B>[Required]</B><br/>
<a href="#kueue-x-k8s-io-v1alpha1-CohortSpec"><code>CohortSpec</code></a>
</td>
<td>
   <span class="text-muted">No description provided.</span></td>
</tr>
</tbody>
</table>

## `CohortSpec`     {#kueue-x-k8s-io-v1alpha1-CohortSpec}
    

**Appears in:**

- [Cohort](#kueue-x-k8s-io-v1alpha1-Cohort)


<p>CohortSpec defines the desired state of Cohort</p>


<table class="table">
<thead><tr><th width="30%">Field</th><th>Description</th></tr></thead>
<tbody>
    
  
<tr><td><code>parent</code> <B>[Required]</B><br/>
<code>string</code>
</td>
<td>
   <p>Parent references the name of the Cohort's parent, if
any. It satisfies one of three cases:</p>
<ol>
<li>Unset. This Cohort is the root of its Cohort tree.</li>
<li>References a non-existent Cohort. We use default Cohort (no borrowing/lending limits).</li>
<li>References an existent Cohort.</li>
</ol>
<p>If a cycle is created, we disable all members of the
Cohort, including ClusterQueues, until the cycle is
removed.  We prevent further admission while the cycle
exists.</p>
</td>
</tr>
<tr><td><code>resourceGroups</code> <B>[Required]</B><br/>
<a href="#kueue-x-k8s-io-v1beta1-ResourceGroup"><code>[]ResourceGroup</code></a>
</td>
<td>
   <p>ResourceGroups describes groupings of Resources and
Flavors.  Each ResourceGroup defines a list of Resources
and a list of Flavors which provide quotas for these
Resources. Each Resource and each Flavor may only form part
of one ResourceGroup.  There may be up to 16 ResourceGroups
within a Cohort.</p>
<p>BorrowingLimit limits how much members of this Cohort
subtree can borrow from the parent subtree.</p>
<p>LendingLimit limits how much members of this Cohort subtree
can lend to the parent subtree.</p>
<p>Borrowing and Lending limits must only be set when the
Cohort has a parent.  Otherwise, the Cohort create/update
will be rejected by the webhook.</p>
</td>
</tr>
</tbody>
</table>

## `DurationLimits`     {#kueue-x-k8s-io-v1alpha1-DurationLimits}
    

**Appears in:**

- [WalltimePolicySpec](#kueue-x-k8s-io-v1alpha1-WalltimePolicySpec)


<p>DurationLimits defines execution time defaults, ceilings, grace period validation,
pre-expiry warning lead times, and partition-max override semantics.</p>


<table class="table">
<thead><tr><th width="30%">Field</th><th>Description</th></tr></thead>
<tbody>
    
  
<tr><td><code>defaultSeconds</code><br/>
<code>int32</code>
</td>
<td>
   <p>defaultSeconds is the execution time in seconds injected when a workload omits walltime
(Slurm DefaultTime). Emits a Kubernetes AdmissionResponse warning when applied
(skipped in Audit mode).</p>
</td>
</tr>
<tr><td><code>maxSeconds</code><br/>
<code>int32</code>
</td>
<td>
   <p>maxSeconds is the maximum allowed execution time in seconds (Slurm MaxTime / MaxWall).</p>
</td>
</tr>
<tr><td><code>gracePeriodSeconds</code><br/>
<code>int32</code>
</td>
<td>
   <p>gracePeriodSeconds is a validating ceiling in seconds on PodSpec.terminationGracePeriodSeconds
(never mutates user PodSpecs; Slurm OverTimeLimit).</p>
</td>
</tr>
<tr><td><code>warningLeadTimeSeconds</code><br/>
<code>int32</code>
</td>
<td>
   <p>warningLeadTimeSeconds triggers pre-expiry Kubernetes Warning Events (WalltimeExpiringSoon)
this many seconds before expiry (paired with Prometheus kueue_workload_walltime_remaining_seconds).</p>
</td>
</tr>
<tr><td><code>overridePartitionMax</code><br/>
<a href="#kueue-x-k8s-io-v1alpha1-PartitionMaxOverridePolicy"><code>PartitionMaxOverridePolicy</code></a>
</td>
<td>
   <p>overridePartitionMax controls whether a WorkloadPriorityClass-scoped policy may override
the ClusterQueue's duration.maxSeconds (Slurm OverPartQOS). &quot;Allow&quot; is only valid for
WorkloadPriorityClass.</p>
</td>
</tr>
</tbody>
</table>

## `EnforcementMode`     {#kueue-x-k8s-io-v1alpha1-EnforcementMode}
    
(Alias of `string`)

**Appears in:**

- [WalltimePolicySpec](#kueue-x-k8s-io-v1alpha1-WalltimePolicySpec)


<p>EnforcementMode controls whether a WalltimePolicy enforces limits or only audits them.</p>




## `PartitionMaxOverridePolicy`     {#kueue-x-k8s-io-v1alpha1-PartitionMaxOverridePolicy}
    
(Alias of `string`)

**Appears in:**

- [DurationLimits](#kueue-x-k8s-io-v1alpha1-DurationLimits)


<p>PartitionMaxOverridePolicy controls whether a WorkloadPriorityClass-scoped
WalltimePolicy may override a ClusterQueue's duration.maxSeconds ceiling.</p>




## `PolicyTargetKind`     {#kueue-x-k8s-io-v1alpha1-PolicyTargetKind}
    
(Alias of `string`)

**Appears in:**

- [PolicyTargetReference](#kueue-x-k8s-io-v1alpha1-PolicyTargetReference)

- [PolicyTargetSelector](#kueue-x-k8s-io-v1alpha1-PolicyTargetSelector)


<p>PolicyTargetKind identifies the Kueue API kind targeted by a WalltimePolicy.</p>




## `PolicyTargetReference`     {#kueue-x-k8s-io-v1alpha1-PolicyTargetReference}
    

**Appears in:**

- [WalltimePolicySpec](#kueue-x-k8s-io-v1alpha1-WalltimePolicySpec)


<p>PolicyTargetReference explicitly identifies a single target object for a WalltimePolicy.</p>


<table class="table">
<thead><tr><th width="30%">Field</th><th>Description</th></tr></thead>
<tbody>
    
  
<tr><td><code>kind</code> <B>[Required]</B><br/>
<a href="#kueue-x-k8s-io-v1alpha1-PolicyTargetKind"><code>PolicyTargetKind</code></a>
</td>
<td>
   <p>kind is the Kueue API kind of the target resource.</p>
</td>
</tr>
<tr><td><code>name</code> <B>[Required]</B><br/>
<code>string</code>
</td>
<td>
   <p>name is the name of the target resource.</p>
</td>
</tr>
<tr><td><code>namespace</code><br/>
<code>string</code>
</td>
<td>
   <p>namespace is required when kind is LocalQueue; must be omitted for cluster-scoped kinds.</p>
</td>
</tr>
</tbody>
</table>

## `PolicyTargetSelector`     {#kueue-x-k8s-io-v1alpha1-PolicyTargetSelector}
    

**Appears in:**

- [WalltimePolicySpec](#kueue-x-k8s-io-v1alpha1-WalltimePolicySpec)


<p>PolicyTargetSelector selects one or more target resources of a given kind by label selector.</p>


<table class="table">
<thead><tr><th width="30%">Field</th><th>Description</th></tr></thead>
<tbody>
    
  
<tr><td><code>kind</code> <B>[Required]</B><br/>
<a href="#kueue-x-k8s-io-v1alpha1-PolicyTargetKind"><code>PolicyTargetKind</code></a>
</td>
<td>
   <p>kind is the Kueue API kind of the target resources to select.</p>
</td>
</tr>
<tr><td><code>labelSelector</code> <B>[Required]</B><br/>
<a href="https://kubernetes.io/docs/reference/generated/kubernetes-api/v1.28/#labelselector-v1-meta"><code>k8s.io/apimachinery/pkg/apis/meta/v1.LabelSelector</code></a>
</td>
<td>
   <p>labelSelector selects target resources of the specified kind.</p>
</td>
</tr>
</tbody>
</table>

## `ResourceTimeLimit`     {#kueue-x-k8s-io-v1alpha1-ResourceTimeLimit}
    

**Appears in:**

- [WalltimePolicySpec](#kueue-x-k8s-io-v1alpha1-WalltimePolicySpec)


<p>ResourceTimeLimit pairs a resource name with a resource-time ceiling in resource-seconds.</p>


<table class="table">
<thead><tr><th width="30%">Field</th><th>Description</th></tr></thead>
<tbody>
    
  
<tr><td><code>name</code> <B>[Required]</B><br/>
<a href="https://kubernetes.io/docs/reference/generated/kubernetes-api/v1.28/#resourcename-v1-core"><code>k8s.io/api/core/v1.ResourceName</code></a>
</td>
<td>
   <p>name is the Kubernetes resource name (e.g., nvidia.com/gpu, cpu).</p>
</td>
</tr>
<tr><td><code>limitSeconds</code> <B>[Required]</B><br/>
<code>int64</code>
</td>
<td>
   <p>limitSeconds is the resource-time ceiling in resource-seconds (e.g., 1382400 for 384 GPU-hours).</p>
</td>
</tr>
</tbody>
</table>

## `TopologyLevel`     {#kueue-x-k8s-io-v1alpha1-TopologyLevel}
    

**Appears in:**

- [TopologySpec](#kueue-x-k8s-io-v1alpha1-TopologySpec)


<p>TopologyLevel defines the desired state of TopologyLevel</p>


<table class="table">
<thead><tr><th width="30%">Field</th><th>Description</th></tr></thead>
<tbody>
    
  
<tr><td><code>nodeLabel</code> <B>[Required]</B><br/>
<code>string</code>
</td>
<td>
   <p>nodeLabel indicates the name of the node label for a specific topology
level.</p>
<p>Examples:</p>
<ul>
<li>cloud.provider.com/topology-block</li>
<li>cloud.provider.com/topology-rack</li>
</ul>
</td>
</tr>
</tbody>
</table>

## `TopologySpec`     {#kueue-x-k8s-io-v1alpha1-TopologySpec}
    

**Appears in:**

- [Topology](#kueue-x-k8s-io-v1alpha1-Topology)


<p>TopologySpec defines the desired state of Topology</p>


<table class="table">
<thead><tr><th width="30%">Field</th><th>Description</th></tr></thead>
<tbody>
    
  
<tr><td><code>levels</code> <B>[Required]</B><br/>
<a href="#kueue-x-k8s-io-v1alpha1-TopologyLevel"><code>[]TopologyLevel</code></a>
</td>
<td>
   <p>levels define the levels of topology.</p>
</td>
</tr>
</tbody>
</table>

## `WalltimePolicySpec`     {#kueue-x-k8s-io-v1alpha1-WalltimePolicySpec}
    

**Appears in:**

- [WalltimePolicy](#kueue-x-k8s-io-v1alpha1-WalltimePolicy)


<p>WalltimePolicySpec defines the desired state of WalltimePolicy.</p>


<table class="table">
<thead><tr><th width="30%">Field</th><th>Description</th></tr></thead>
<tbody>
    
  
<tr><td><code>enforcementMode</code><br/>
<a href="#kueue-x-k8s-io-v1alpha1-EnforcementMode"><code>EnforcementMode</code></a>
</td>
<td>
   <p>enforcementMode controls whether this policy enforces limits or runs in non-destructive Audit mode.</p>
</td>
</tr>
<tr><td><code>targetRef</code><br/>
<a href="#kueue-x-k8s-io-v1alpha1-PolicyTargetReference"><code>PolicyTargetReference</code></a>
</td>
<td>
   <p>targetRef explicitly targets a single Cohort, ClusterQueue, LocalQueue, or WorkloadPriorityClass.
Mutually exclusive with targetSelector.</p>
</td>
</tr>
<tr><td><code>targetSelector</code><br/>
<a href="#kueue-x-k8s-io-v1alpha1-PolicyTargetSelector"><code>PolicyTargetSelector</code></a>
</td>
<td>
   <p>targetSelector targets Cohort, ClusterQueue, LocalQueue, or WorkloadPriorityClass resources
matching the labelSelector. Mutually exclusive with targetRef.</p>
</td>
</tr>
<tr><td><code>duration</code><br/>
<a href="#kueue-x-k8s-io-v1alpha1-DurationLimits"><code>DurationLimits</code></a>
</td>
<td>
   <p>duration configures walltime defaults, maximums, grace period ceilings, warning lead times,
and partition-max overrides.</p>
</td>
</tr>
<tr><td><code>maxPerJob</code><br/>
<a href="#kueue-x-k8s-io-v1alpha1-ResourceTimeLimit"><code>[]ResourceTimeLimit</code></a>
</td>
<td>
   <p>maxPerJob caps the product of requested resource quantity and requested walltime for a single
workload (Slurm MaxTRESMinsPerJob).</p>
</td>
</tr>
<tr><td><code>inFlightLimit</code><br/>
<a href="#kueue-x-k8s-io-v1alpha1-ResourceTimeLimit"><code>[]ResourceTimeLimit</code></a>
</td>
<td>
   <p>inFlightLimit caps the sum of (requested_TRES * remaining_walltime) across all
currently Admitted workloads in each matched target scope (Slurm GrpTRESRunMins).
Evaluated in Kueue's core admission loop before QuotaReserved; non-preempting in v1.
The WalltimePolicy validating webhook requires duration.defaultSeconds when set.</p>
</td>
</tr>
</tbody>
</table>

## `WalltimePolicyStatus`     {#kueue-x-k8s-io-v1alpha1-WalltimePolicyStatus}
    

**Appears in:**

- [WalltimePolicy](#kueue-x-k8s-io-v1alpha1-WalltimePolicy)


<p>WalltimePolicyStatus defines the observed state of WalltimePolicy.</p>


<table class="table">
<thead><tr><th width="30%">Field</th><th>Description</th></tr></thead>
<tbody>
    
  
<tr><td><code>conditions</code><br/>
<a href="https://kubernetes.io/docs/reference/generated/kubernetes-api/v1.28/#condition-v1-meta"><code>[]k8s.io/apimachinery/pkg/apis/meta/v1.Condition</code></a>
</td>
<td>
   <p>conditions hold the latest available observations of the WalltimePolicy's current state.</p>
</td>
</tr>
<tr><td><code>matchedTargets</code><br/>
<code>int32</code>
</td>
<td>
   <p>matchedTargets is the number of target objects currently matched by this policy.</p>
</td>
</tr>
<tr><td><code>conflictingTargets</code><br/>
<code>[]string</code>
</td>
<td>
   <p>conflictingTargets lists target object keys (e.g., &quot;<!-- raw HTML omitted -->&quot; or &quot;<!-- raw HTML omitted -->/<!-- raw HTML omitted -->&quot;)
matched by both this policy and at least one other WalltimePolicy.</p>
</td>
</tr>
</tbody>
</table>
  