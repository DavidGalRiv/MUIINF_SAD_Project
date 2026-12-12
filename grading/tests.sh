#!/usr/bin/env bash
# Acceptance tests T1–T9 for the WorkerPool operator (50 points).
#
# Runs against the CURRENT kubectl context, which must be a cluster made by cluster/setup.sh
# with your operator installed by ./deploy.sh and the images from worker/build.sh loaded.
#
#   grading/tests.sh                 all tests, default names
#   ONLY="T1 T2" grading/tests.sh    a subset
#
# Grading runs this same script with other names, values and timings (the variables below),
# so do not hard-code "default", "thumbnails" or "jobs.thumbnails" anywhere in your operator.
set -uo pipefail

NS="${NS:-default}"                    # namespace the test pools live in
POOL="${POOL:-thumbnails}"             # pool name prefix
SUBJ="${SUBJ:-jobs.thumbnails}"        # subject prefix (must be under jobs.>)
DELAY="${DELAY:-40}"                   # scaleDownDelaySeconds used by T4 and T7
ONLY="${ONLY:-T1 T2 T3 T4 T5 T6 T7 T8 T9}"
OPNS=workerpool-system
IDLE=sad/idle:1.0                      # consumes nothing: only the test moves the backlog
WORKER=sad/worker:1.0

K() { kubectl "$@"; }
natsbox() { K -n nats exec deploy/nats-box -- "$@"; }
now() { date +%s; }
log() { printf '      %s\n' "$*"; }

# ---------------------------------------------------------------- scoring
declare -a ROWS=()
TOTAL=0; MAX=0; T_GOT=0; T_MAX=0; T_NAME=""
begin() { T_NAME="$1"; T_GOT=0; T_MAX=0; echo; echo "== $1"; }
check() { # check <points> <description> <command...>
  local pts="$1" desc="$2"; shift 2
  T_MAX=$((T_MAX + pts))
  if "$@" >/dev/null 2>&1; then T_GOT=$((T_GOT + pts)); echo "   PASS (+$pts) $desc"
  else echo "   FAIL ( 0/$pts) $desc"; fi
}
end() { ROWS+=("$(printf '%-32s %2d / %2d' "$T_NAME" "$T_GOT" "$T_MAX")"); TOTAL=$((TOTAL + T_GOT)); MAX=$((MAX + T_MAX)); }
want() { [[ " $ONLY " == *" $1 "* ]]; }

# wait_for <seconds> <command...>: true as soon as the command succeeds, false on timeout
wait_for() { local t=$(( $(now) + $1 )); shift; until "$@" >/dev/null 2>&1; do [ "$(now)" -ge "$t" ] && return 1; sleep 1; done; }

# ---------------------------------------------------------------- helpers
pool() { # pool <name> <subject> <image> <min> <max> <target> <delay>
  cat <<EOF | K apply -f - >/dev/null
apiVersion: project.sad.upv.es/v1alpha1
kind: WorkerPool
metadata: { name: $1, namespace: $NS }
spec: { image: "$3", stream: JOBS, filterSubject: "$2", minReplicas: $4, maxReplicas: $5, targetPendingPerReplica: $6, scaleDownDelaySeconds: $7 }
EOF
}
st()      { K -n "$NS" get wp "$1" -o jsonpath="{.status.$2}" 2>/dev/null; }
cond()    { K -n "$NS" get wp "$1" -o jsonpath="{.status.conditions[?(@.type==\"$2\")].status}" 2>/dev/null; }
dep_r()   { K -n "$NS" get deploy "$1-workers" -o jsonpath='{.spec.replicas}' 2>/dev/null; }
replicas_are() { [ "$(st "$1" replicas)" = "$2" ] && [ "$(dep_r "$1")" = "$2" ]; }
cons()    { natsbox nats consumer info JOBS "$NS-$1" --json 2>/dev/null; }
cons_exists() { cons "$1" | grep -q '"durable_name"'; }
cons_gone()   { ! cons_exists "$1"; }
cons_filter() { cons "$1" | grep -q "\"filter_subject\": *\"$2\""; }
publish() { natsbox nats pub "$1" --count "$2" --quiet 'job {{Count}}' >/dev/null; }
purge()   { natsbox nats stream purge JOBS --subject "$1" -f >/dev/null; }
rejects() { ! printf '%s\n' "$1" | K apply --dry-run=server -f - >/dev/null 2>&1; }
cleanup() { K -n "$NS" delete wp "$1" --timeout=60s >/dev/null 2>&1 || true; }
q() { "$@" >/dev/null 2>&1; }

K get ns "$NS" >/dev/null 2>&1 || K create ns "$NS" >/dev/null
echo "Testing in namespace $NS (pools $POOL-*, subjects $SUBJ.*, delay ${DELAY}s)"

# ---------------------------------------------------------------- T1
if want T1; then
  begin "T1 CRD & validation"
  head="apiVersion: project.sad.upv.es/v1alpha1
kind: WorkerPool
metadata: { name: $POOL-v, namespace: $NS }
spec:"
  ok="image: i, stream: JOBS, filterSubject: $SUBJ.v"
  defaults=$(printf '%s { %s }\n' "$head" "$ok" | K apply --dry-run=server -o jsonpath='{.spec.minReplicas}/{.spec.maxReplicas}/{.spec.targetPendingPerReplica}/{.spec.scaleDownDelaySeconds}' -f - 2>/dev/null)
  check 1 "CRD established, defaults 0/5/50/60 applied (got ${defaults:-none})" \
    [ "$defaults" = "0/5/50/60" ]
  check 1 "rejects a pool without image" rejects "$head { stream: JOBS, filterSubject: $SUBJ.v }"
  check 1 "rejects maxReplicas: 51"       rejects "$head { $ok, maxReplicas: 51 }"
  check 1 "rejects minReplicas > maxReplicas" rejects "$head { $ok, minReplicas: 4, maxReplicas: 3 }"
  check 1 "rejects targetPendingPerReplica: 0" rejects "$head { $ok, targetPendingPerReplica: 0 }"
  pool "$POOL-v" "$SUBJ.v" "$IDLE" 0 2 50 5
  check 1 "rejects a change of spec.stream" \
    bash -c "! kubectl -n $NS patch wp $POOL-v --type=merge -p '{\"spec\":{\"stream\":\"OTHER\"}}'"
  cleanup "$POOL-v"
  end
fi

# ---------------------------------------------------------------- T2
if want T2; then
  begin "T2 Create"
  p="$POOL-c"; pool "$p" "$SUBJ.c" "$WORKER" 2 4 50 30
  check 1 "Deployment $p-workers appears within 20 s" wait_for 20 K -n "$NS" get deploy "$p-workers"
  owner=$(K -n "$NS" get deploy "$p-workers" -o jsonpath='{.metadata.ownerReferences[?(@.controller==true)].kind}/{.metadata.ownerReferences[?(@.controller==true)].name}' 2>/dev/null)
  check 1 "it is controlled by WorkerPool/$p (got ${owner:-none})" [ "$owner" = "WorkerPool/$p" ]
  env=$(K -n "$NS" get deploy "$p-workers" -o jsonpath='{range .spec.template.spec.containers[0].env[*]}{.name}={.value};{end}' 2>/dev/null)
  check 1 "worker env has STREAM=JOBS and CONSUMER=$NS-$p" \
    bash -c "[[ '$env' == *'STREAM=JOBS;'* && '$env' == *'CONSUMER=$NS-$p;'* && '$env' == *'NATS_URL=nats://'* ]]"
  check 1 "starts at minReplicas (2)" wait_for 20 replicas_are "$p" 2
  check 1 "consumer $NS-$p exists" wait_for 20 cons_exists "$p"
  check 1 "consumer filters $SUBJ.c" cons_filter "$p" "$SUBJ.c"
  cleanup "$p"
  end
fi

# ---------------------------------------------------------------- T3
if want T3; then
  begin "T3 Scale up"
  p="$POOL-u"; pool "$p" "$SUBJ.u" "$IDLE" 0 8 50 60
  wait_for 20 cons_exists "$p"; wait_for 20 replicas_are "$p" 0
  publish "$SUBJ.u" 400
  t0=$(now)
  check 3 "400 pending, target 50 → 8 replicas within 30 s" wait_for 30 replicas_are "$p" 8
  log "reached 8 after $(( $(now) - t0 )) s"
  check 1 "status.pending reports the backlog (400)" wait_for 10 bash -c "[ \"\$(kubectl -n $NS get wp $p -o jsonpath='{.status.pending}')\" = 400 ]"
  publish "$SUBJ.u" 1000
  sleep 12
  check 1 "1400 pending → still clamped to maxReplicas 8" replicas_are "$p" 8
  check 1 "an Event about the pool was recorded" \
    bash -c "kubectl -n $NS get events --field-selector involvedObject.name=$p -o name | grep -q ."
  purge "$SUBJ.u"; cleanup "$p"
  end
fi

# ---------------------------------------------------------------- T4
if want T4; then
  begin "T4 Scale down after the delay"
  p="$POOL-d"; pool "$p" "$SUBJ.d" "$IDLE" 1 8 50 "$DELAY"
  wait_for 20 cons_exists "$p"
  publish "$SUBJ.d" 300
  wait_for 30 replicas_are "$p" 6
  sleep 3; purge "$SUBJ.d"; tp=$(now)
  log "backlog purged; delay is ${DELAY}s"
  sleep $(( DELAY - 8 ))
  check 3 "still 6 replicas $(( DELAY - 8 )) s after the backlog vanished" replicas_are "$p" 6
  check 3 "down to minReplicas (1) by delay + 20 s" wait_for 28 replicas_are "$p" 1
  log "reached 1 after $(( $(now) - tp )) s"
  cleanup "$p"
  end
fi

# ---------------------------------------------------------------- T5
if want T5; then
  begin "T5 Drift repair"
  p="$POOL-r"; pool "$p" "$SUBJ.r" "$IDLE" 2 5 50 60
  wait_for 20 replicas_are "$p" 2; wait_for 20 cons_exists "$p"
  K -n "$NS" scale deploy "$p-workers" --replicas=5 >/dev/null
  check 2 "Deployment scaled by hand to 5 → back to 2 within 20 s" wait_for 20 bash -c "[ \"\$(kubectl -n $NS get deploy $p-workers -o jsonpath='{.spec.replicas}')\" = 2 ]"
  uid=$(K -n "$NS" get deploy "$p-workers" -o jsonpath='{.metadata.uid}')
  K -n "$NS" delete deploy "$p-workers" --wait=false >/dev/null
  check 2 "Deployment deleted → recreated within 20 s" wait_for 20 bash -c "u=\$(kubectl -n $NS get deploy $p-workers -o jsonpath='{.metadata.uid}') && [ -n \"\$u\" ] && [ \"\$u\" != $uid ]"
  natsbox nats consumer rm JOBS "$NS-$p" -f >/dev/null 2>&1
  check 2 "consumer deleted in NATS → recreated within 20 s" wait_for 20 cons_exists "$p"
  cleanup "$p"
  end
fi

# ---------------------------------------------------------------- T6
if want T6; then
  begin "T6 Delete"
  p="$POOL-x"; pool "$p" "$SUBJ.x" "$IDLE" 1 3 50 60
  wait_for 20 replicas_are "$p" 1; wait_for 20 cons_exists "$p"
  fin=$(K -n "$NS" get wp "$p" -o jsonpath='{.metadata.finalizers}')
  K -n "$NS" delete wp "$p" --wait=false >/dev/null
  check 2 "WorkerPool is gone within 30 s (not stuck Terminating)" wait_for 30 bash -c "! kubectl -n $NS get wp $p"
  check 2 "its consumer was deleted (finalizer: ${fin:-none})" cons_gone "$p"
  check 2 "its Deployment is garbage-collected within 30 s" wait_for 30 bash -c "! kubectl -n $NS get deploy $p-workers"
  end
fi

# ---------------------------------------------------------------- T7
if want T7; then
  begin "T7 Operator restart mid-delay"
  p="$POOL-k"; pool "$p" "$SUBJ.k" "$IDLE" 0 8 50 "$DELAY"
  wait_for 20 cons_exists "$p"
  publish "$SUBJ.k" 200
  wait_for 30 replicas_are "$p" 4
  sleep 3; purge "$SUBJ.k"; tp=$(now)
  sleep $(( DELAY / 2 ))
  log "killing every operator Pod $(( DELAY / 2 )) s into the delay"
  K -n "$OPNS" delete pod --all --grace-period=0 --force >/dev/null 2>&1
  check 2 "converges to minReplicas (0) after the restart" wait_for $(( DELAY + 60 )) replicas_are "$p" 0
  took=$(( $(now) - tp )); log "scaled down $took s after the purge"
  check 2 "the delay was not restarted: down by delay + 20 s (took $took s)" [ "$took" -le $(( DELAY + 20 )) ]
  n=$(natsbox nats consumer ls JOBS -n 2>/dev/null | grep -c "^$NS-$p$")
  check 1 "exactly one consumer for the pool (found $n)" [ "$n" = 1 ]
  cleanup "$p"
  end
fi

# ---------------------------------------------------------------- T8
if want T8; then
  begin "T8 NATS outage"
  p="$POOL-o"; pool "$p" "$SUBJ.o" "$IDLE" 1 3 50 60
  wait_for 30 bash -c "[ \"\$(kubectl -n $NS get wp $p -o jsonpath='{.status.conditions[?(@.type==\"Ready\")].status}')\" = True ]"
  restarts() { K -n "$OPNS" get pods -o jsonpath='{range .items[*]}{.status.containerStatuses[0].restartCount}{" "}{end}'; }
  r0=$(restarts)
  K -n nats scale sts/nats --replicas=0 >/dev/null
  check 2 "Degraded=True within 60 s of NATS going away" wait_for 60 bash -c "[ \"\$(kubectl -n $NS get wp $p -o jsonpath='{.status.conditions[?(@.type==\"Degraded\")].status}')\" = True ]"
  check 1 "Ready=False meanwhile, replicas kept at 1" bash -c "[ \"\$(kubectl -n $NS get wp $p -o jsonpath='{.status.conditions[?(@.type==\"Ready\")].status}')\" = False ] && [ \"\$(kubectl -n $NS get deploy $p-workers -o jsonpath='{.spec.replicas}')\" = 1 ]"
  K -n nats scale sts/nats --replicas=1 >/dev/null
  K -n nats rollout status sts/nats --timeout=120s >/dev/null 2>&1
  check 1 "recovers within 60 s: Degraded=False, Ready=True" wait_for 60 bash -c "[ \"\$(kubectl -n $NS get wp $p -o jsonpath='{.status.conditions[?(@.type==\"Degraded\")].status}')\" = False ] && [ \"\$(kubectl -n $NS get wp $p -o jsonpath='{.status.conditions[?(@.type==\"Ready\")].status}')\" = True ]"
  r1=$(restarts)
  check 1 "without the operator restarting (restarts: '$r0' → '$r1')" [ "$r0" = "$r1" ]
  cleanup "$p"
  end
fi

# ---------------------------------------------------------------- T9
if want T9; then
  begin "T9 Status & API hygiene"
  p="$POOL-s"; pool "$p" "$SUBJ.s" "$IDLE" 1 3 50 60
  wait_for 30 bash -c "[ \"\$(kubectl -n $NS get wp $p -o jsonpath='{.status.conditions[?(@.type==\"Ready\")].status}')\" = True ]"
  K -n "$NS" patch wp "$p" --type=merge -p '{"spec":{"maxReplicas":4}}' >/dev/null
  check 1 "status.observedGeneration catches up with a spec change" wait_for 15 bash -c "[ \"\$(kubectl -n $NS get wp $p -o jsonpath='{.metadata.generation}')\" = \"\$(kubectl -n $NS get wp $p -o jsonpath='{.status.observedGeneration}')\" ]"
  hdr=$(K -n "$NS" get wp "$p" 2>/dev/null | head -1)
  check 1 "kubectl get wp shows REPLICAS, PENDING and READY columns" \
    bash -c "[[ '$hdr' == *REPLICAS* && '$hdr' == *PENDING* && '$hdr' == *READY* ]]"
  sleep 5
  rv0=$(K -n "$NS" get wp "$p" -o jsonpath='{.metadata.resourceVersion}')
  dv0=$(K -n "$NS" get deploy "$p-workers" -o jsonpath='{.metadata.resourceVersion}')
  log "idle for 60 s, watching resourceVersions"
  sleep 60
  check 1 "no WorkerPool writes while idle" [ "$rv0" = "$(K -n "$NS" get wp "$p" -o jsonpath='{.metadata.resourceVersion}')" ]
  check 1 "no Deployment writes while idle" [ "$dv0" = "$(K -n "$NS" get deploy "$p-workers" -o jsonpath='{.metadata.resourceVersion}')" ]
  cleanup "$p"
  end
fi

# ---------------------------------------------------------------- summary
echo; echo "================ RESULT"
for r in "${ROWS[@]}"; do echo "$r"; done
printf '%-32s %2d / %2d\n' "TOTAL" "$TOTAL" "$MAX"
