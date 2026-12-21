#!/usr/bin/env bash
set -euo pipefail

here="$(cd "$(dirname "$0")" && pwd)"
cluster="${CLUSTER:-termproject}"

cleanup() {
  set +e
  "$here/undeploy.sh" >/dev/null 2>&1
  kind delete cluster --name "$cluster" >/dev/null 2>&1
}
trap cleanup EXIT

CLUSTER="$cluster" KIND_CLUSTER_NAME="$cluster" "$here/cluster/setup.sh"
"$here/worker/build.sh"
"$here/deploy.sh"

output="$("$here/grading/tests.sh")"
printf '%s\n' "$output"
grep -Eq '^TOTAL[[:space:]]+50 / 50$' <<<"$output"
