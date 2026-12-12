#!/usr/bin/env bash
# Creates the term-project cluster, starts NATS with JetStream and creates the stream JOBS.
# JOBS is a WORK-QUEUE stream: a message is removed once acked, so a consumer that is
# deleted and recreated sees only unfinished work (and two pools cannot share a subject).
# Safe to re-run: it deletes only the cluster it created (named $CLUSTER, default termproject).
set -euo pipefail
here="$(cd "$(dirname "$0")" && pwd)"
cluster="${CLUSTER:-termproject}"
image="${NODE_IMAGE:-kindest/node:v1.37.0}"
ctx="kind-$cluster"

kind delete cluster --name "$cluster" 2>/dev/null || true
kind create cluster --name "$cluster" --config "$here/kind-config.yaml" --image "$image" --wait 180s

# Preload the NATS images when the local Docker cache has them (faster, works offline).
# Best effort: kind cannot load some multi-platform images ("content digest ... not found");
# the nodes then pull them from Docker Hub themselves.
for img in nats:2.14.5-alpine natsio/nats-box:latest; do
  if docker image inspect "$img" >/dev/null 2>&1; then
    kind load docker-image "$img" --name "$cluster" >/dev/null 2>&1 ||
      echo "note: could not preload $img; the nodes will pull it"
  fi
done

kubectl --context "$ctx" apply -f "$here/nats.yaml"
kubectl --context "$ctx" -n nats rollout status statefulset/nats --timeout=180s
kubectl --context "$ctx" -n nats rollout status deploy/nats-box --timeout=120s

kubectl --context "$ctx" -n nats exec deploy/nats-box -- \
  nats stream add JOBS --subjects 'jobs.>' --storage file --retention work \
  --discard old --max-msgs=-1 --max-bytes=-1 --max-age=24h --dupe-window=2m \
  --replicas 1 --defaults >/dev/null
echo "--- cluster $cluster ready; stream JOBS takes subjects jobs.> ---"
kubectl --context "$ctx" -n nats exec deploy/nats-box -- nats stream ls
