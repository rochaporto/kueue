#!/usr/bin/env bash

# Copyright 2026 The Kubernetes Authors.
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname -- "${BASH_SOURCE[0]}")" && pwd -P)"
ROOT_DIR="${CERN_NGT_ROOT_DIR:-$(cd "${SCRIPT_DIR}/.." && pwd -P)}"
RECIPE_DOCS_DIR="${CERN_NGT_RECIPE_DOCS_DIR:-${ROOT_DIR}/site/content/en/docs/tasks/manage/recipes}"
RECIPE_PRIMARY_DOC="${CERN_NGT_RECIPE_PRIMARY_DOC:-${RECIPE_DOCS_DIR}/cern_ngt_walltime.md}"
STATIC_DIR="${CERN_NGT_STATIC_DIR:-${ROOT_DIR}/site/static}"
MANIFESTS_REL_DIR="${CERN_NGT_MANIFESTS_REL_DIR:-examples/walltime/cern-ngt}"
MANIFESTS_DIR="${STATIC_DIR}/${MANIFESTS_REL_DIR}"
GO_TEST_PKG="${CERN_NGT_GO_TEST_PKG:-./test/recipes/...}"

RUN_OFFLINE="true"
RUN_CLUSTER="false"
KIND_MODE="false"
KIND_CLUSTER=""
KUBECONFIG_PATH=""
KUBE_CONTEXT=""
WORKLOAD_WAIT_TIMEOUT="${CERN_NGT_WAIT_TIMEOUT_SECONDS:-60}"

HUGO_TMP_DIR=""
CLUSTER_RESOURCES_APPLIED="false"

usage() {
  cat <<'EOF'
Usage: hack/verify-cern-ngt-recipe.sh [OPTIONS]

Verifies cross-artifact integrity for the CERN NGT walltime recipe across
site/content/, site/static/, and test/recipes/. Runs fully offline by default.

Options:
  --cluster               Also run live cluster walkthrough verification using
                          the active kubectl context (or --kubeconfig/--context).
  --kind                  Also run live cluster walkthrough verification against
                          a Kind cluster.
  --kind-cluster <name>   Kind cluster name to target with --kind (implies --kind).
  --kubeconfig <path>     Path to kubeconfig file for --cluster/--kind mode.
  --context <name>        Kubeconfig context name for --cluster/--kind mode.
  --skip-offline          Skip offline verification checks (valid only with
                          --cluster or --kind).
  -h, --help              Show this help text and exit.

Environment overrides (primarily for testing):
  CERN_NGT_ROOT_DIR             Repository root path.
  CERN_NGT_RECIPE_DOCS_DIR      Recipe markdown directory.
  CERN_NGT_RECIPE_PRIMARY_DOC   Primary recipe markdown file.
  CERN_NGT_STATIC_DIR           Hugo static root directory.
  CERN_NGT_MANIFESTS_REL_DIR    Relative manifest path under static dir.
  CERN_NGT_GO_TEST_PKG          Go test package pattern (default: ./test/recipes/...).
  CERN_NGT_WAIT_TIMEOUT_SECONDS Cluster workload poll timeout in seconds (default: 60).
EOF
}

log_info() {
  printf '[INFO] %s\n' "$*"
}

log_pass() {
  printf '[PASS] %s\n' "$*"
}

log_skip() {
  printf '[SKIP] %s\n' "$*"
}

log_fail() {
  printf '[FAIL] %s\n' "$*" >&2
}

kubectl_cmd() {
  local args=()
  if [[ -n "${KUBECONFIG_PATH}" ]]; then
    args+=(--kubeconfig "${KUBECONFIG_PATH}")
  fi
  if [[ -n "${KUBE_CONTEXT}" ]]; then
    args+=(--context "${KUBE_CONTEXT}")
  fi
  kubectl "${args[@]}" "$@"
}

cleanup() {
  local exit_code=$?

  if [[ "${CLUSTER_RESOURCES_APPLIED}" == "true" ]]; then
    log_info "Cleaning up CERN NGT cluster verification resources..."
    local manifests_to_delete=(
      "job-over-cap-rejected.yaml"
      "job-deadline-exception.yaml"
      "job-explicit-walltime.yaml"
      "job-default-walltime.yaml"
      "pod-containerssh.yaml"
      "notebook-statefulset-propagated.yaml"
      "walltime-policies-enforce.yaml"
      "walltime-policies-audit.yaml"
      "exception-qos-guard.yaml"
      "queue-topology.yaml"
    )
    local manifest
    for manifest in "${manifests_to_delete[@]}"; do
      if [[ -f "${MANIFESTS_DIR}/${manifest}" ]]; then
        kubectl_cmd delete -f "${MANIFESTS_DIR}/${manifest}" --ignore-not-found=true --wait=false >/dev/null 2>&1 || true
      fi
    done
    kubectl_cmd delete namespace ngt-alice --ignore-not-found=true --wait=false >/dev/null 2>&1 || true
  fi

  if [[ -n "${HUGO_TMP_DIR}" && -d "${HUGO_TMP_DIR}" ]]; then
    rm -rf "${HUGO_TMP_DIR}"
  fi

  return "${exit_code}"
}

trap cleanup EXIT

parse_args() {
  while [[ $# -gt 0 ]]; do
    case "$1" in
      --cluster)
        RUN_CLUSTER="true"
        shift
        ;;
      --kind)
        RUN_CLUSTER="true"
        KIND_MODE="true"
        shift
        ;;
      --kind-cluster)
        if [[ $# -lt 2 || -z "$2" ]]; then
          log_fail "--kind-cluster requires a non-empty cluster name"
          exit 2
        fi
        RUN_CLUSTER="true"
        KIND_MODE="true"
        KIND_CLUSTER="$2"
        shift 2
        ;;
      --kubeconfig)
        if [[ $# -lt 2 || -z "$2" ]]; then
          log_fail "--kubeconfig requires a file path"
          exit 2
        fi
        KUBECONFIG_PATH="$2"
        shift 2
        ;;
      --context)
        if [[ $# -lt 2 || -z "$2" ]]; then
          log_fail "--context requires a context name"
          exit 2
        fi
        KUBE_CONTEXT="$2"
        shift 2
        ;;
      --skip-offline)
        RUN_OFFLINE="false"
        shift
        ;;
      -h|--help)
        usage
        exit 0
        ;;
      *)
        log_fail "Unknown option: $1 (use --help for usage)"
        exit 2
        ;;
    esac
  done

  if [[ "${RUN_OFFLINE}" == "false" && "${RUN_CLUSTER}" == "false" ]]; then
    log_fail "--skip-offline requires --cluster or --kind"
    exit 2
  fi
}

list_doc_files() {
  if [[ ! -d "${RECIPE_DOCS_DIR}" ]]; then
    log_fail "Recipe docs directory not found: ${RECIPE_DOCS_DIR}"
    return 1
  fi
  if [[ ! -f "${RECIPE_PRIMARY_DOC}" ]]; then
    log_fail "Primary CERN NGT recipe page not found: ${RECIPE_PRIMARY_DOC}"
    return 1
  fi

  local files=()
  mapfile -t files < <(find "${RECIPE_DOCS_DIR}" -maxdepth 2 -type f -name '*.md' | LC_ALL=C sort)

  if [[ "${#files[@]}" -eq 0 ]]; then
    log_fail "No markdown files found under ${RECIPE_DOCS_DIR}"
    return 1
  fi

  printf '%s\n' "${files[@]}"
}

list_manifest_files() {
  if [[ ! -d "${MANIFESTS_DIR}" ]]; then
    log_fail "Static manifests directory not found: ${MANIFESTS_DIR}"
    return 1
  fi

  local files=()
  mapfile -t files < <(find "${MANIFESTS_DIR}" -maxdepth 1 -type f \( -name '*.yaml' -o -name '*.yml' \) | LC_ALL=C sort)

  if [[ "${#files[@]}" -eq 0 ]]; then
    log_fail "No YAML manifest files found under ${MANIFESTS_DIR}"
    return 1
  fi

  printf '%s\n' "${files[@]}"
}

list_include_paths() {
  local raw_matches=""
  local rc=0
  raw_matches="$(grep -hoE -e '\{\{<[[:space:]]*include[[:space:]]+(file=)?"[^"]+"' -- "$@")" || rc=$?
  if (( rc > 1 )); then
    log_fail "Failed to scan markdown files for include shortcodes (grep exit ${rc})"
    return 1
  fi
  if [[ -z "${raw_matches}" ]]; then
    return 0
  fi

  printf '%s\n' "${raw_matches}" | sed -E 's/^[^"]*"([^"]+)".*/\1/; s|^/||'
}

verify_shortcode_manifest_sync() {
  log_info "Checking shortcode-to-manifest cross-references..."

  local doc_output manifest_output include_output
  local doc_files=()
  local manifest_files=()
  local include_paths=()
  doc_output="$(list_doc_files)"
  mapfile -t doc_files <<< "${doc_output}"
  manifest_output="$(list_manifest_files)"
  mapfile -t manifest_files <<< "${manifest_output}"
  include_output="$(list_include_paths "${doc_files[@]}")"
  if [[ -n "${include_output}" ]]; then
    mapfile -t include_paths <<< "${include_output}"
  fi

  if [[ "${#include_paths[@]}" -eq 0 ]]; then
    log_fail "No {{< include \"...\" >}} shortcodes found under ${RECIPE_DOCS_DIR}"
    return 1
  fi

  local -A referenced_map=()
  local missing_targets=()
  local rel_path target_file

  for rel_path in "${include_paths[@]}"; do
    referenced_map["${rel_path}"]=1
    target_file="${STATIC_DIR}/${rel_path}"
    if [[ ! -f "${target_file}" || ! -s "${target_file}" ]]; then
      missing_targets+=("${rel_path}")
    fi
  done

  if [[ "${#missing_targets[@]}" -gt 0 ]]; then
    log_fail "Broken {{< include >}} shortcode target(s) missing or empty under ${STATIC_DIR}:"
    printf '  - %s\n' "${missing_targets[@]}" >&2
    return 1
  fi

  local orphaned_manifests=()
  local manifest_file base_name expected_rel
  for manifest_file in "${manifest_files[@]}"; do
    base_name="$(basename "${manifest_file}")"
    expected_rel="${MANIFESTS_REL_DIR}/${base_name}"
    if [[ -z "${referenced_map[${expected_rel}]+x}" ]]; then
      orphaned_manifests+=("${expected_rel}")
    fi
  done

  if [[ "${#orphaned_manifests[@]}" -gt 0 ]]; then
    log_fail "Orphaned static manifest(s) in ${MANIFESTS_DIR} not referenced by any {{< include >}} shortcode:"
    printf '  - %s\n' "${orphaned_manifests[@]}" >&2
    return 1
  fi

  log_pass "Shortcode-to-manifest sync verified (${#include_paths[@]} includes resolved; ${#manifest_files[@]}/${#manifest_files[@]} manifests referenced)."
}

verify_no_leaked_internals_or_secrets() {
  log_info "Checking recipe docs and manifests for internal URLs, corp links, secrets, and unshipped KEP fields..."

  local doc_output manifest_output
  local doc_files=()
  local manifest_files=()
  doc_output="$(list_doc_files)"
  mapfile -t doc_files <<< "${doc_output}"
  manifest_output="$(list_manifest_files)"
  mapfile -t manifest_files <<< "${manifest_output}"

  local all_files=("${doc_files[@]}" "${manifest_files[@]}")
  local failures=0

  local -a check_names=(
    "CERN-internal URL"
    "CERN-internal service hostname"
    "CERN email address"
    "Internal corp/Google document link"
    "Slack webhook secret URL"
    "Private key material"
    "Hardcoded credential key/value"
    "Hardcoded API/bearer token"
    "Unshipped KEP 1B/KEP 2 field"
  )
  local -a check_patterns=(
    'https?://[^[:space:]'\''"]*cern\.ch'
    '(^|[^[:alnum:]._-])(registry|gitlab|smtp|web|mattermost|auth|sso|openshift|webhook|hooks|alertmanager|prometheus|grafana|indico|eos|lxplus)\.cern\.ch([^[:alnum:]._-]|$)'
    '[a-z0-9._%+-]+@[a-z0-9.-]*cern\.ch([^[:alnum:]._-]|$)'
    '([a-z0-9.-]+\.corp\.google\.com|[a-z0-9.-]+\.corp\.goog|https?://go/[a-z0-9._/-]+|https?://docs\.google\.com/document/)'
    'https?://hooks\.slack\.com/services/'
    '-----BEGIN [A-Z0-9 ]*PRIVATE KEY-----'
    '^[[:space:]]*(api_key|api_url|auth_password|bearer_token|client_secret|password|secret_key|webhook_secret)[[:space:]]*:[[:space:]]*[^[:space:]#]+'
    '(ghp_[A-Za-z0-9]{20,}|xox[baprs]-[A-Za-z0-9-]+|AKIA[0-9A-Z]{16}|Bearer[[:space:]]+[A-Za-z0-9._-]{16,})'
    '(^|[^[:alnum:]_])(inFlightLimit|GrpTRESRunMins|hardBudget|GrpTRESMins|walltime-budget-check)([^[:alnum:]_]|$)'
  )

  local idx matches rc
  for idx in "${!check_names[@]}"; do
    matches=""
    rc=0
    matches="$(grep -nEi -e "${check_patterns[${idx}]}" -- "${all_files[@]}")" || rc=$?
    if (( rc > 1 )); then
      log_fail "Sanitization grep failed for '${check_names[${idx}]}' (exit ${rc})"
      return 1
    fi
    if [[ -n "${matches}" ]]; then
      log_fail "Disallowed pattern detected (${check_names[${idx}]}):"
      printf '%s\n' "${matches}" >&2
      failures=$((failures + 1))
    fi
  done

  matches=""
  rc=0
  matches="$(grep -nE -e '^[[:space:]]*kind[[:space:]]*:[[:space:]]*Secret[[:space:]]*$' -- "${manifest_files[@]}")" || rc=$?
  if (( rc > 1 )); then
    log_fail "Sanitization grep failed for Kubernetes Secret check (exit ${rc})"
    return 1
  fi
  if [[ -n "${matches}" ]]; then
    log_fail "Disallowed Kubernetes Secret manifest committed in recipe static examples:"
    printf '%s\n' "${matches}" >&2
    failures=$((failures + 1))
  fi

  if [[ "${failures}" -gt 0 ]]; then
    return 1
  fi

  log_pass "Sanitization checks passed across ${#all_files[@]} files (zero internal URLs, corp links, secrets, or unshipped KEP fields)."
}

verify_required_sections_and_tokens() {
  log_info "Checking required recipe sections and verification tokens..."

  local required_headings=(
    '^## Overview'
    '^## Before you begin'
    '^## Step 1:'
    '^## Step 2:'
    '^## Step 3:'
    '^## Step 4:'
    '^## Step 5:'
    '^## Step 6:'
    '^## Honest v1 limitations'
    "^## What's next"
  )

  local failures=0
  local heading
  for heading in "${required_headings[@]}"; do
    if ! grep -qE -e "${heading}" -- "${RECIPE_PRIMARY_DOC}"; then
      log_fail "Required section heading matching '${heading}' missing from ${RECIPE_PRIMARY_DOC}"
      failures=$((failures + 1))
    fi
  done

  local include_output
  local include_paths=()
  include_output="$(list_include_paths "${RECIPE_PRIMARY_DOC}")"
  if [[ -n "${include_output}" ]]; then
    mapfile -t include_paths <<< "${include_output}"
  fi
  local rendered_files=("${RECIPE_PRIMARY_DOC}")
  local rel_path
  for rel_path in "${include_paths[@]}"; do
    if [[ -f "${STATIC_DIR}/${rel_path}" ]]; then
      rendered_files+=("${STATIC_DIR}/${rel_path}")
    fi
  done

  local required_tokens=(
    "managedJobsNamespaceSelector"
    "LocalQueueDefaulting"
    "WalltimePolicy"
    "enforcementMode: Audit"
    "enforcementMode: Enforce"
    "qos-deadline-exception"
    "overridePartitionMax"
    "kueue_workload_walltime_remaining_seconds"
    "kueue_walltime_policy_decisions_total"
    "WalltimeExpiringSoon"
    "MaximumExecutionTimeExceeded"
    "Workload.status.expiresAt"
  )

  local token
  for token in "${required_tokens[@]}"; do
    if ! grep -Fq -- "${token}" "${rendered_files[@]}"; then
      log_fail "Required verification token '${token}' missing from recipe page and included manifests"
      failures=$((failures + 1))
    fi
  done

  if [[ "${failures}" -gt 0 ]]; then
    return 1
  fi

  log_pass "Required recipe sections (${#required_headings[@]}) and verification tokens (${#required_tokens[@]}) verified."
}

verify_go_manifest_tests() {
  log_info "Running Go manifest validation test suite (${GO_TEST_PKG})..."

  if ! command -v go >/dev/null 2>&1; then
    log_fail "'go' binary not found in PATH; cannot run ${GO_TEST_PKG}"
    return 1
  fi

  (
    cd "${ROOT_DIR}"
    go test -v -count=1 "${GO_TEST_PKG}"
  )

  log_pass "Go manifest validation test suite passed (${GO_TEST_PKG})."
}

verify_hugo_build() {
  local hugo_bin=""
  if command -v hugo >/dev/null 2>&1; then
    hugo_bin="$(command -v hugo)"
  elif [[ -x "${ROOT_DIR}/bin/hugo" ]]; then
    hugo_bin="${ROOT_DIR}/bin/hugo"
  fi

  if [[ -z "${hugo_bin}" ]]; then
    log_skip "hugo binary not found in PATH or ${ROOT_DIR}/bin/hugo; skipping Hugo site build check (run 'make hugo' or install hugo to enable)."
    return 0
  fi

  log_info "Running Hugo site build check using ${hugo_bin}..."
  HUGO_TMP_DIR="$(mktemp -d)"

  "${hugo_bin}" --source "${ROOT_DIR}/site" --destination "${HUGO_TMP_DIR}"

  local rendered_page="${HUGO_TMP_DIR}/docs/tasks/manage/recipes/cern_ngt_walltime/index.html"
  if [[ ! -s "${rendered_page}" ]]; then
    log_fail "Hugo build succeeded but expected recipe page was not rendered at ${rendered_page}"
    return 1
  fi

  log_pass "Hugo site build check passed and rendered CERN NGT recipe page cleanly."
}

run_offline_verification() {
  verify_shortcode_manifest_sync
  verify_no_leaked_internals_or_secrets
  verify_required_sections_and_tokens
  verify_go_manifest_tests
  verify_hugo_build
}

resolve_cluster_context() {
  if ! command -v kubectl >/dev/null 2>&1; then
    log_fail "'kubectl' binary not found in PATH; required for --cluster/--kind mode"
    return 1
  fi

  if [[ "${KIND_MODE}" == "true" ]]; then
    if [[ -n "${KIND_CLUSTER}" ]]; then
      if command -v kind >/dev/null 2>&1; then
        local clusters
        clusters="$(kind get clusters 2>/dev/null || true)"
        if ! printf '%s\n' "${clusters}" | grep -Fxq -- "${KIND_CLUSTER}"; then
          log_fail "Kind cluster '${KIND_CLUSTER}' not found. Create it first (e.g. 'kind create cluster --name ${KIND_CLUSTER} --config hack/kind-cluster.yaml') and install Kueue with WalltimePolicy=true,LocalQueueDefaulting=true."
          return 1
        fi
      fi
      if [[ -z "${KUBE_CONTEXT}" ]]; then
        KUBE_CONTEXT="kind-${KIND_CLUSTER}"
      fi
    elif [[ -z "${KUBE_CONTEXT}" ]]; then
      local current_ctx
      current_ctx="$(kubectl_cmd config current-context 2>/dev/null || true)"
      if [[ -z "${current_ctx}" || "${current_ctx}" != kind-* ]]; then
        log_fail "--kind mode requires an active kind-* kubeconfig context or --kind-cluster <name> (current context: '${current_ctx:-<none>}')"
        return 1
      fi
    fi
  fi

  if ! kubectl_cmd get --raw=/readyz >/dev/null 2>&1; then
    log_fail "Unable to reach Kubernetes API server for cluster verification (check kubeconfig/context)."
    return 1
  fi

  local required_crds=(
    "walltimepolicies.kueue.x-k8s.io"
    "cohorts.kueue.x-k8s.io"
    "clusterqueues.kueue.x-k8s.io"
    "localqueues.kueue.x-k8s.io"
    "workloadpriorityclasses.kueue.x-k8s.io"
    "workloads.kueue.x-k8s.io"
  )
  local crd
  for crd in "${required_crds[@]}"; do
    if ! kubectl_cmd get crd "${crd}" >/dev/null 2>&1; then
      log_fail "Required Kueue CRD '${crd}' not installed in target cluster."
      return 1
    fi
  done

  log_pass "Cluster connectivity and required Kueue CRDs verified."
}

verify_cluster_safety_preflight() {
  log_info "Running cluster safety pre-flight check (kube-system must NOT match ngt-managed=true)..."

  local protected_ns=(
    "kube-system"
    "kueue-system"
    "kubeflow"
    "kubeflow-system"
    "istio-system"
    "cert-manager"
  )
  local selected_ns
  selected_ns="$(kubectl_cmd get namespaces -l ngt-managed=true -o jsonpath='{range .items[*]}{.metadata.name}{"\n"}{end}')"

  local ns
  for ns in "${protected_ns[@]}"; do
    if printf '%s\n' "${selected_ns}" | grep -Fxq -- "${ns}"; then
      log_fail "Safety pre-flight failed: protected namespace '${ns}' matches ngt-managed=true"
      return 1
    fi
  done

  local kube_sys_label
  kube_sys_label="$(kubectl_cmd get namespace kube-system -o jsonpath='{.metadata.labels.ngt-managed}' 2>/dev/null || true)"
  if [[ "${kube_sys_label}" == "true" ]]; then
    log_fail "Safety pre-flight failed: kube-system has label ngt-managed=true"
    return 1
  fi

  log_pass "Safety pre-flight passed: kube-system and control-plane namespaces are not selected by ngt-managed=true."
}

assert_policy_modes() {
  local expected_mode="$1"
  local policies=(
    "ngt-global-defaults"
    "ngt-t4-tier-cap"
    "ngt-b300-tier-cap"
    "ngt-deadline-exception-qos"
  )
  local policy actual_mode
  for policy in "${policies[@]}"; do
    actual_mode="$(kubectl_cmd get walltimepolicy "${policy}" -o jsonpath='{.spec.enforcementMode}')"
    if [[ "${actual_mode}" != "${expected_mode}" ]]; then
      log_fail "WalltimePolicy '${policy}' has enforcementMode='${actual_mode}', expected '${expected_mode}'"
      return 1
    fi
  done
}

wait_for_workload_max_exec() {
  local namespace="$1"
  local prefix="$2"
  local expected_seconds="$3"
  local deadline=$((SECONDS + WORKLOAD_WAIT_TIMEOUT))

  while (( SECONDS <= deadline )); do
    local wl_name wl_max
    while IFS=$'\t' read -r wl_name wl_max; do
      if [[ "${wl_name}" == "${prefix}"* && "${wl_max}" == "${expected_seconds}" ]]; then
        log_pass "Verified Workload '${wl_name}' has maximumExecutionTimeSeconds=${wl_max}."
        return 0
      fi
    done < <(kubectl_cmd -n "${namespace}" get workloads -o jsonpath='{range .items[*]}{.metadata.name}{"\t"}{.spec.maximumExecutionTimeSeconds}{"\n"}{end}' 2>/dev/null || true)
    sleep 2
  done

  log_fail "Timed out waiting for Workload with prefix '${prefix}' in namespace '${namespace}' to report maximumExecutionTimeSeconds=${expected_seconds}"
  kubectl_cmd -n "${namespace}" get workloads -o custom-columns=NAME:.metadata.name,QUEUE:.spec.queueName,MAX_SEC:.spec.maximumExecutionTimeSeconds,EXPIRES_AT:.status.expiresAt >&2 || true
  return 1
}

run_cluster_verification() {
  resolve_cluster_context
  verify_cluster_safety_preflight

  CLUSTER_RESOURCES_APPLIED="true"

  log_info "Step 2: Applying hardware-tier topology and exception QoS guard..."
  kubectl_cmd apply -f "${MANIFESTS_DIR}/queue-topology.yaml"
  kubectl_cmd apply -f "${MANIFESTS_DIR}/exception-qos-guard.yaml"

  log_info "Step 3 (Phase 1-2): Applying Audit-mode WalltimePolicies and verifying dry-run warning..."
  kubectl_cmd apply -f "${MANIFESTS_DIR}/walltime-policies-audit.yaml"
  assert_policy_modes "Audit"

  local audit_out
  audit_out="$(kubectl_cmd apply -f "${MANIFESTS_DIR}/job-default-walltime.yaml" 2>&1)"
  printf '%s\n' "${audit_out}"
  if ! printf '%s\n' "${audit_out}" | grep -Fq '[Audit]'; then
    log_fail "Expected [Audit] admission warning when submitting job-default-walltime.yaml in Audit mode"
    return 1
  fi
  kubectl_cmd delete -f "${MANIFESTS_DIR}/job-default-walltime.yaml" --ignore-not-found=true --wait=true
  log_pass "Audit-mode dry-run warning verified."

  log_info "Step 3 (Phase 3): Cutting over WalltimePolicies to Enforce mode..."
  kubectl_cmd apply -f "${MANIFESTS_DIR}/walltime-policies-enforce.yaml"
  assert_policy_modes "Enforce"
  log_pass "Enforce-mode policies active."

  log_info "Step 4: Running enforced workload walkthrough..."
  local default_out
  default_out="$(kubectl_cmd apply -f "${MANIFESTS_DIR}/job-default-walltime.yaml" 2>&1)"
  printf '%s\n' "${default_out}"
  if ! printf '%s\n' "${default_out}" | grep -Fq '86400s'; then
    log_fail "Expected default walltime warning mentioning 86400s in Enforce mode"
    return 1
  fi
  wait_for_workload_max_exec "ngt-alice" "job-analysis-default-walltime-01-" "86400"

  kubectl_cmd apply -f "${MANIFESTS_DIR}/job-explicit-walltime.yaml"
  wait_for_workload_max_exec "ngt-alice" "job-hlt-model-train-01-" "36000"

  log_info "Verifying synchronous rejection of over-cap job (job-over-cap-rejected.yaml)..."
  local over_cap_out
  if over_cap_out="$(kubectl_cmd apply -f "${MANIFESTS_DIR}/job-over-cap-rejected.yaml" 2>&1)"; then
    log_fail "Expected job-over-cap-rejected.yaml to be rejected in Enforce mode, but it was accepted: ${over_cap_out}"
    return 1
  fi
  log_pass "Over-cap job rejected synchronously at admission."

  log_info "Verifying ValidatingAdmissionPolicy denies unapproved qos-deadline-exception..."
  local unapproved_out
  if unapproved_out="$(kubectl_cmd apply -f "${MANIFESTS_DIR}/job-deadline-exception.yaml" 2>&1)"; then
    log_fail "Expected job-deadline-exception.yaml to be denied without namespace approval, but it was accepted: ${unapproved_out}"
    return 1
  fi
  if ! printf '%s\n' "${unapproved_out}" | grep -Fq 'ngt-guard-deadline-exception-qos'; then
    log_fail "Expected denial from ValidatingAdmissionPolicy 'ngt-guard-deadline-exception-qos', got: ${unapproved_out}"
    return 1
  fi
  log_pass "Unapproved qos-deadline-exception submission blocked by ValidatingAdmissionPolicy."

  log_info "Authorizing namespace for 14d deadline exception run and verifying admission..."
  kubectl_cmd label namespace ngt-alice ngt.cern.ch/deadline-exception-allowed=true --overwrite
  kubectl_cmd patch walltimepolicy ngt-global-defaults --type=merge -p '{"spec":{"duration":{"maxSeconds":1209600}}}'
  kubectl_cmd apply -f "${MANIFESTS_DIR}/job-deadline-exception.yaml"
  wait_for_workload_max_exec "ngt-alice" "job-hlt-deadline-run-14d-" "1209600"
  kubectl_cmd label namespace ngt-alice ngt.cern.ch/deadline-exception-allowed-
  kubectl_cmd apply -f "${MANIFESTS_DIR}/walltime-policies-enforce.yaml"

  log_info "Verifying ContainerSSH Pod and propagated Notebook StatefulSet..."
  kubectl_cmd apply -f "${MANIFESTS_DIR}/pod-containerssh.yaml"
  wait_for_workload_max_exec "ngt-alice" "pod-containerssh-alice-gpu-01-" "36000"

  kubectl_cmd apply -f "${MANIFESTS_DIR}/notebook-statefulset-propagated.yaml"
  wait_for_workload_max_exec "ngt-alice" "statefulset-alice-analysis-notebook-" "259200"

  if kubectl_cmd get crd prometheusrules.monitoring.coreos.com >/dev/null 2>&1; then
    kubectl_cmd apply --dry-run=server -f "${MANIFESTS_DIR}/prometheus-rule.yaml"
    log_pass "PrometheusRule server-side dry-run verified."
  else
    log_skip "PrometheusRule CRD not installed; skipping server-side dry-run of prometheus-rule.yaml."
  fi

  log_info "Verifying non-destructive rollback from Enforce back to Audit mode..."
  kubectl_cmd apply -f "${MANIFESTS_DIR}/walltime-policies-audit.yaml"
  assert_policy_modes "Audit"
  log_pass "Rollback to Audit mode verified."
}

main() {
  parse_args "$@"

  if [[ "${RUN_OFFLINE}" == "true" ]]; then
    run_offline_verification
  fi

  if [[ "${RUN_CLUSTER}" == "true" ]]; then
    run_cluster_verification
  fi

  log_pass "CERN NGT walltime recipe verification completed successfully."
}

main "$@"
