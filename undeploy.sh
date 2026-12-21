#!/usr/bin/env bash
set -euo pipefail

here="$(cd "$(dirname "$0")" && pwd)"

if kubectl get crd workerpools.project.sad.upv.es >/dev/null 2>&1; then
  if ! kubectl delete wp --all --all-namespaces --ignore-not-found=true --wait=true --timeout=60s; then
    while read -r namespace name; do
      [ -n "$namespace" ] && [ -n "$name" ] || continue
      kubectl patch wp "$name" -n "$namespace" --type=json \
        -p='[{"op":"remove","path":"/metadata/finalizers"}]' >/dev/null 2>&1 || true
    done < <(
      kubectl get wp --all-namespaces \
        -o jsonpath='{range .items[*]}{.metadata.namespace}{" "}{.metadata.name}{"\n"}{end}' \
        2>/dev/null || true
    )

    kubectl delete wp --all --all-namespaces --ignore-not-found=true --wait=true --timeout=60s
  fi
fi

kubectl delete -f "$here/operator/ts/deployment.yaml" --ignore-not-found=true
kubectl delete -f "$here/operator/ts/rbac.yaml" --ignore-not-found=true
kubectl delete -f "$here/operator/ts/namespace.yaml" --ignore-not-found=true

kubectl delete -f "$here/config/validatingAdmissionPolicy.yaml" \
  --ignore-not-found=true
kubectl delete -f "$here/config/crd/" --ignore-not-found=true