#!/usr/bin/env bash
# Publishes N messages to a subject:   tools/load.sh jobs.thumbnails 400
set -euo pipefail
subject="${1:?usage: load.sh <subject> <count>}"; count="${2:?usage: load.sh <subject> <count>}"
ctx="kind-${CLUSTER:-termproject}"
kubectl --context "$ctx" -n nats exec deploy/nats-box -- \
  nats pub "$subject" --count "$count" --quiet 'job {{Count}}'
echo "published $count messages to $subject"
