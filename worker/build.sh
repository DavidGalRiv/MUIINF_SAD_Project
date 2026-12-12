#!/usr/bin/env bash
# Builds the worker image (and sad/idle:1.0, which the tests use) and loads both into the
# kind cluster, so no registry is needed.
set -euo pipefail
here="$(cd "$(dirname "$0")" && pwd)"
cluster="${CLUSTER:-termproject}"
docker build -q -t sad/worker:1.0 "$here" >/dev/null
docker build -q -t sad/idle:1.0 "$here/idle" >/dev/null
kind load docker-image sad/worker:1.0 sad/idle:1.0 --name "$cluster" >/dev/null
echo "loaded sad/worker:1.0 and sad/idle:1.0 into $cluster"
