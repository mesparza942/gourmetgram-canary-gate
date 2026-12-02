#!/usr/bin/env bash
set -euo pipefail

if [[ $# -lt 5 || $# -gt 6 ]]; then
  echo "Usage: $0 WORKLOAD_KEY BASELINE_DIGEST CANARY_DIGEST BASELINE_VERSION CANARY_VERSION [pilot|final]" >&2
  exit 2
fi

workload_key=$1
baseline_digest=$2
canary_digest=$3
baseline_version=$4
canary_version=$5
phase=${6:-pilot}
if [[ ! $workload_key =~ ^gourmetgram-gate/workloads/[a-zA-Z0-9._-]+$ ||
      ! $baseline_digest =~ ^sha256:[0-9a-f]{64}$ || ! $canary_digest =~ ^sha256:[0-9a-f]{64}$ ||
      ! $baseline_version =~ ^[a-zA-Z0-9._-]+$ || ! $canary_version =~ ^[a-zA-Z0-9._-]+$ ||
      ( $phase != pilot && $phase != final ) ]]; then
  echo "Use a staged workload key, pinned SHA-256 digests, model versions, and the pilot or final phase." >&2
  exit 2
fi

cd "$(dirname "$0")/../.."
code_files=(collect.py collect_locust.py gate.py requirements-locust.txt deploy/argo/collect_pair.py deploy/argo/log_mlflow.py)
template=gourmetgram-gate-evaluate
rollback_parameter=""
if [[ -n ${GATE_ROLLBACK_REVISION:-} ]]; then
  if [[ ! $GATE_ROLLBACK_REVISION =~ ^[0-9a-f]{40}$ ]]; then
    echo "GATE_ROLLBACK_REVISION must be the full Git commit for the stable Argo CD application." >&2
    exit 2
  fi
  template=gourmetgram-gate-admit
  code_files+=(deploy/argo/argocd_api.py deploy/argo/release_action.py deploy/argo/promote_release.py)
  rollback_parameter=$(printf '      - name: rollback-revision\n        value: "%s"' "$GATE_ROLLBACK_REVISION")
fi
fingerprint=$(cat "${code_files[@]}" | shasum -a 256 | cut -c 1-16)
configmap="gourmetgram-gate-code-$fingerprint"
code_args=()
for file in "${code_files[@]}"; do code_args+=( "--from-file=$file" ); done

if ! kubectl -n argo get configmap "$configmap" >/dev/null 2>&1; then
  kubectl -n argo create configmap "$configmap" "${code_args[@]}"
  kubectl -n argo patch configmap "$configmap" --type=merge -p '{"immutable":true}'
fi

kubectl create -f - -o name <<YAML
apiVersion: argoproj.io/v1alpha1
kind: Workflow
metadata:
  generateName: gourmetgram-gate-$phase-
  namespace: argo
spec:
  workflowTemplateRef:
    name: "$template"
  arguments:
    parameters:
      - name: code-configmap
        value: "$configmap"
      - name: workload-key
        value: "$workload_key"
      - name: phase
        value: "$phase"
      - name: baseline-digest
        value: "$baseline_digest"
      - name: canary-digest
        value: "$canary_digest"
      - name: baseline-version
        value: "$baseline_version"
      - name: canary-version
        value: "$canary_version"
$rollback_parameter
YAML
