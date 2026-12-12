import * as k8s from "@kubernetes/client-node";
import type { Result } from "./workqueue.js";
import { GROUP, VERSION, PLURAL, type WorkerPool } from "./types.js";

export interface Deps {
  custom: k8s.CustomObjectsApi;
  apps: k8s.AppsV1Api;
  events: k8s.EventsV1Api;
  natsUrl: string;
}

/**
 * Called with "namespace/name" of ONE WorkerPool whenever something about it may have
 * changed, or because you asked to be called again ({ requeueAfterMs }). It must make the
 * world match spec from scratch every time: you are not told WHAT changed, and you must not
 * need to know. Throwing an error retries the key with exponential backoff.
 */
export async function reconcile(d: Deps, key: string): Promise<Result> {
  const [namespace, name] = key.split("/");
  let wp: WorkerPool;
  try {
    wp = (await d.custom.getNamespacedCustomObject({ group: GROUP, version: VERSION, plural: PLURAL, namespace, name })) as WorkerPool;
  } catch (e) {
    if (e instanceof k8s.ApiException && e.code === 404) return; // deleted: nothing to do
    throw e;
  }
  console.log(`reconcile ${key} generation=${wp.metadata?.generation}`);

  // TODO(finalizer): the JetStream consumer lives outside Kubernetes, so the garbage
  // collector cannot delete it. What must happen before the pool may disappear, and what if
  // NATS is down at that moment?

  // TODO(consumer): make the durable consumer exist and read its backlog.

  // TODO(scaling): decide the pool size as a function of (spec, previous status, backlog,
  // now) only — then it survives restarts and is easy to unit-test.

  // TODO(deployment): make the <pool>-workers Deployment match, owned by the pool. Writes
  // must carry the resourceVersion you read; a 409 means someone wrote first.

  // TODO(status): conditions, observedGeneration — and write status only when it changed.

  return; // TODO(polling): the backlog changes without any Kubernetes event
}
