# The WorkerPool API contract

The grading tests (`grading/tests.sh`) run the same way against every group's operator, so
the items below are **fixed**. Everything else is your design: how you validate (OpenAPI
keywords or CEL), the descriptions, any extra printer columns, how your code is organised,
what you log.

The tests run with other namespaces, pool names, subjects and delays than the defaults in
`tests.sh`. Do not hard-code any of them.

## Resource

| | |
|---|---|
| Group / version | `project.sad.upv.es` / `v1alpha1` |
| Kind / plural / short name | `WorkerPool` / `workerpools` / `wp` |
| Scope | Namespaced |
| Subresources | `status` |

## `spec`

| Field | Type | Required | Default | Valid values |
|---|---|---|---|---|
| `image` | string | yes | | non-empty |
| `stream` | string | yes | | a JetStream stream name; **immutable** after creation |
| `filterSubject` | string | yes | | non-empty |
| `minReplicas` | integer | no | 0 | ≥ 0 |
| `maxReplicas` | integer | no | 5 | 1 … 50 |
| `targetPendingPerReplica` | integer | no | 50 | ≥ 1 |
| `scaleDownDelaySeconds` | integer | no | 60 | 0 … 3600 |

Cross-field rule: `minReplicas <= maxReplicas`.

The API server must reject invalid objects. Checking them in your operator is too late:
by then the object is stored.

## `status`

| Field | Meaning |
|---|---|
| `replicas` | the pool size the operator decided on; the Deployment is kept at this value |
| `pending` | the consumer backlog at the last poll: `num_pending + num_ack_pending` |
| `lastScaleTime` | when `replicas` last changed |
| `observedGeneration` | the `metadata.generation` this status describes |
| `conditions[]` | standard `metav1.Condition`s with these types: |

| Condition | `True` means |
|---|---|
| `ConsumerReady` | the JetStream consumer exists with the right filter |
| `Degraded` | something outside the operator's control prevents normal work (NATS unreachable, stream missing, consumer rejected); `reason` says which |
| `Ready` | the consumer is ready and the Deployment has `status.replicas` available workers |

You may add status fields, for example to remember when demand dropped.

## Printer columns

`kubectl get wp` must show at least `REPLICAS`, `PENDING` and `READY`. The last is the
`Ready` condition's status.

## What the operator creates

| Object | Name | Notes |
|---|---|---|
| Deployment | `<pool>-workers`, in the pool's namespace | controller ownerReference to the pool; container env `NATS_URL`, `STREAM`, `CONSUMER` |
| JetStream consumer | `<namespace>-<pool>`, durable, pull, explicit ack, in `spec.stream` | `filter_subject` = `spec.filterSubject` |
| Finalizer on the pool | `project.sad.upv.es/consumer` | removed only once the consumer is gone |

## Autoscaling rule

```
desired = clamp( ceil(pending / targetPendingPerReplica), minReplicas, maxReplicas )
```

- If `desired > replicas`, scale up at once.
- If `desired < replicas`, scale down only once demand has stayed below `replicas` for
  `scaleDownDelaySeconds`. That must still hold after the operator restarts.
- If `minReplicas` or `maxReplicas` changes, obey the new bounds at once.
- Poll the backlog at least every 5 seconds.

## Installation

- `./deploy.sh` from the repo root installs the CRD, RBAC and operator into the **current
  kubectl context**. It may build and `kind load` an image, and must be idempotent.
- The operator runs in namespace `workerpool-system`, with its own ServiceAccount.
- NATS is at `nats://nats.nats:4222`, and the stream `JOBS` (subjects `jobs.>`) is a
  **work-queue** stream. A message disappears once acked, and two consumers may not
  share a subject: JetStream rejects the second.
