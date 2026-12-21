#!/usr/bin/env bash
set -euo pipefail

IMAGE="sad/workerpool-operator:1.0"
CLUSTER_NAME="${KIND_CLUSTER_NAME:-termproject}"

here="$(cd "$(dirname "$0")" && pwd)"

docker build -t "$IMAGE" "$here/operator/ts"


if command -v kind >/dev/null 2>&1 &&
   kind get clusters 2>/dev/null | grep -qx "$CLUSTER_NAME"; then
  kind load docker-image "$IMAGE" --name "$CLUSTER_NAME"
fi
kubectl apply -f "$here/config/crd/"
kubectl apply -f "$here/config/validatingAdmissionPolicy.yaml"
kubectl apply -f "$here/operator/ts/namespace.yaml"
kubectl apply -f "$here/operator/ts/rbac.yaml"
kubectl apply -f "$here/operator/ts/deployment.yaml"

kubectl -n workerpool-system rollout restart deployment/workerpool-operator
kubectl -n workerpool-system rollout status deployment/workerpool-operator --timeout=90s