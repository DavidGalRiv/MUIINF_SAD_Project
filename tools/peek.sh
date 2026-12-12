#!/usr/bin/env bash
# Shows a consumer's backlog:   tools/peek.sh default-thumbnails
# backlog = num_pending (not yet delivered) + num_ack_pending (delivered, not yet acked)
set -euo pipefail
name="${1:?usage: peek.sh <consumer-durable-name>}"
ctx="kind-${CLUSTER:-termproject}"
kubectl --context "$ctx" -n nats exec deploy/nats-box -- \
  nats consumer info JOBS "$name" --json |
  python3 -c 'import json,sys; c=json.load(sys.stdin); print("num_pending=%d num_ack_pending=%d backlog=%d filter=%s" % (c["num_pending"], c["num_ack_pending"], c["num_pending"]+c["num_ack_pending"], c["config"].get("filter_subject","")))'
