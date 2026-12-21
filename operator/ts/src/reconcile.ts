import * as k8s from "@kubernetes/client-node";
import type { Result } from "./workqueue.js";
import {
  GROUP,
  VERSION,
  PLURAL,
  FINALIZER,
  type WorkerPool,
  type WorkerPoolStatus,
  type Condition,
} from "./types.js";
import { ensureConsumerAndGetBacklog, deleteConsumer } from "./jetstream.js";
import { computeScaling } from "./scaling.js";

export interface Deps {
  custom: k8s.CustomObjectsApi;
  apps: k8s.AppsV1Api;
  events: k8s.EventsV1Api;
  natsUrl: string;
}

const POLL_INTERVAL_MS = 2000;

export async function reconcile(d: Deps, key: string): Promise<Result> {
  const [namespace, name] = key.split("/");
  let wp: WorkerPool;
  try {
    wp = (await d.custom.getNamespacedCustomObject({
      group: GROUP,
      version: VERSION,
      plural: PLURAL,
      namespace,
      name,
    })) as WorkerPool;
  } catch (e) {
    if (e instanceof k8s.ApiException && e.code === 404) return;
    throw e;
  }

  const consumerName = `${namespace}-${name}`;
  const deployName = `${name}-workers`;
  const finalizers = wp.metadata?.finalizers ?? [];

  if (wp.metadata?.deletionTimestamp) {
    if (finalizers.includes(FINALIZER)) {
      const deleted = await deleteConsumer(wp.spec.stream, consumerName);
      if (!deleted) {
        return { requeueAfterMs: 2000 };
      }
      const nextFinalizers = finalizers.filter((f) => f !== FINALIZER);
      await patchMetadata(d.custom, wp, { finalizers: nextFinalizers });
    }
    return;
  }

  if (!finalizers.includes(FINALIZER)) {
    await patchMetadata(d.custom, wp, { finalizers: [...finalizers, FINALIZER] });
    return;
  }

  const consRes = await ensureConsumerAndGetBacklog(
    wp.spec.stream,
    consumerName,
    wp.spec.filterSubject
  );

  const nowMs = Date.now();
  const nowIso = new Date(nowMs).toISOString();
  const gen = wp.metadata?.generation ?? 1;

  let targetReplicas: number;
  let pending: number;
  let lastScaleTime = wp.status?.lastScaleTime;
  let scaleDownSince = wp.status?.scaleDownSince;
  let scaleEventReason: string | undefined;
  let replicasOverrideUntil = wp.status?.replicasOverrideUntil;
  let overrideReplicas = wp.status?.overrideReplicas;

  if (wp.spec.paused) {
    pending = consRes.ok ? consRes.backlog : wp.status?.pending ?? 0;
    targetReplicas = wp.status?.replicas ?? wp.spec.minReplicas;
    scaleDownSince = undefined;
    replicasOverrideUntil = undefined;
    overrideReplicas = undefined;
  } else if (wp.spec.replicas !== undefined) {
    const requested = wp.spec.replicas;
    const untilMs = replicasOverrideUntil ? Date.parse(replicasOverrideUntil) : NaN;
    const overrideMatches = overrideReplicas === requested;

    if (overrideMatches && Number.isFinite(untilMs) && untilMs <= nowMs) {
      await removeReplicaOverride(d.custom, wp);
      return { requeueAfterMs: 100 };
    }

    if (!overrideMatches || !Number.isFinite(untilMs) || untilMs <= nowMs) {
      replicasOverrideUntil = new Date(
        nowMs + wp.spec.replicasOverrideSeconds * 1000
      ).toISOString();
      overrideReplicas = requested;
    }

    pending = consRes.ok ? consRes.backlog : wp.status?.pending ?? 0;
    targetReplicas = requested;
    scaleDownSince = undefined;
    if (wp.status?.replicas !== targetReplicas) {
      lastScaleTime = nowIso;
      scaleEventReason = `Manual override to ${targetReplicas} replicas`;
    }
  } else if (consRes.ok) {
    pending = consRes.backlog;
    const decision = computeScaling(wp.spec, wp.status, pending, nowMs);
    targetReplicas = decision.replicas;
    lastScaleTime = decision.lastScaleTime;
    scaleDownSince = decision.scaleDownSince;
    if (decision.scaled) {
      scaleEventReason = decision.reason;
    }
    replicasOverrideUntil = undefined;
    overrideReplicas = undefined;
  } else {
    pending = wp.status?.pending ?? 0;
    targetReplicas = wp.status?.replicas ?? wp.spec.minReplicas;
    replicasOverrideUntil = undefined;
    overrideReplicas = undefined;
  }

  const availableReplicas = await reconcileDeployment(
    d.apps,
    wp,
    deployName,
    targetReplicas,
    d.natsUrl,
    consumerName
  );

  if (scaleEventReason) {
    await recordEvent(d.events, wp, "Scaled", scaleEventReason);
  }

  const prevConds = wp.status?.conditions ?? [];
  const consumerReadyCond = buildCondition(
    prevConds,
    "ConsumerReady",
    consRes.ok ? "True" : "False",
    consRes.ok ? "ConsumerReady" : consRes.reason,
    consRes.ok ? "JetStream consumer is ready" : consRes.message,
    gen,
    nowIso
  );

  const degradedCond = buildCondition(
    prevConds,
    "Degraded",
    consRes.ok ? "False" : "True",
    consRes.ok ? "Healthy" : consRes.reason,
    consRes.ok ? "Operating normally" : consRes.message,
    gen,
    nowIso
  );

  const isReady = consRes.ok && availableReplicas === targetReplicas;
  const readyCond = buildCondition(
    prevConds,
    "Ready",
    isReady ? "True" : "False",
    isReady ? "PoolReady" : !consRes.ok ? consRes.reason : "WorkersNotReady",
    isReady
      ? `Consumer ready and ${availableReplicas}/${targetReplicas} workers available`
      : !consRes.ok
        ? consRes.message
        : `Waiting for workers (${availableReplicas}/${targetReplicas} available)`,
    gen,
    nowIso
  );

  const nextStatus: WorkerPoolStatus = {
    replicas: targetReplicas,
    pending,
    observedGeneration: gen,
    conditions: [consumerReadyCond, degradedCond, readyCond],
  };
  if (lastScaleTime !== undefined) nextStatus.lastScaleTime = lastScaleTime;
  if (scaleDownSince !== undefined) nextStatus.scaleDownSince = scaleDownSince;
  if (replicasOverrideUntil !== undefined) {
    nextStatus.replicasOverrideUntil = replicasOverrideUntil;
  }
  if (overrideReplicas !== undefined) {
    nextStatus.overrideReplicas = overrideReplicas;
  }

  if (!statusEqual(wp.status, nextStatus)) {
    try {
      await d.custom.replaceNamespacedCustomObjectStatus({
        group: GROUP,
        version: VERSION,
        plural: PLURAL,
        namespace,
        name,
        body: {
          ...wp,
          status: nextStatus,
        },
      });
    } catch (e) {
      if (e instanceof k8s.ApiException && e.code === 409) {
        return { requeueAfterMs: 100 };
      }
      throw e;
    }
  }

  return { requeueAfterMs: POLL_INTERVAL_MS };
}

async function removeReplicaOverride(
  custom: k8s.CustomObjectsApi,
  wp: WorkerPool
) {
  try {
    await custom.patchNamespacedCustomObject({
      group: GROUP,
      version: VERSION,
      plural: PLURAL,
      namespace: wp.metadata!.namespace!,
      name: wp.metadata!.name!,
      body: [
        {
          op: "remove",
          path: "/spec/replicas",
        },
      ],
    });
  } catch (e) {
    if (
      e instanceof k8s.ApiException &&
      (e.code === 409 || e.code === 422)
    ) {
      return;
    }
    throw e;
  }
}

async function patchMetadata(
  custom: k8s.CustomObjectsApi,
  wp: WorkerPool,
  metaPatch: Record<string, unknown>
) {
  try {
    await custom.patchNamespacedCustomObject({
      group: GROUP,
      version: VERSION,
      plural: PLURAL,
      namespace: wp.metadata!.namespace!,
      name: wp.metadata!.name!,
      body: [
        {
          op: "add",
          path: "/metadata/finalizers",
          value: metaPatch.finalizers,
        },
      ],
    });
  } catch (e) {
    if (e instanceof k8s.ApiException && e.code === 409) return;
    throw e;
  }
}

async function reconcileDeployment(
  apps: k8s.AppsV1Api,
  wp: WorkerPool,
  deployName: string,
  replicas: number,
  natsUrl: string,
  consumerName: string
): Promise<number> {
  const namespace = wp.metadata!.namespace!;
  const poolName = wp.metadata!.name!;
  const labels = {
    "app.kubernetes.io/name": "workerpool-worker",
    "project.sad.upv.es/pool": poolName,
  };
  const desiredEnv = [
    { name: "NATS_URL", value: natsUrl },
    { name: "STREAM", value: wp.spec.stream },
    { name: "CONSUMER", value: consumerName },
  ];

  const ownerRef: k8s.V1OwnerReference = {
    apiVersion: `${GROUP}/${VERSION}`,
    kind: "WorkerPool",
    name: poolName,
    uid: wp.metadata!.uid!,
    controller: true,
    blockOwnerDeletion: true,
  };

  let existing: k8s.V1Deployment | undefined;
  try {
    existing = await apps.readNamespacedDeployment({ name: deployName, namespace });
  } catch (e) {
    if (!(e instanceof k8s.ApiException && e.code === 404)) throw e;
  }

  if (!existing) {
    const created = await apps.createNamespacedDeployment({
      namespace,
      body: {
        apiVersion: "apps/v1",
        kind: "Deployment",
        metadata: {
          name: deployName,
          namespace,
          labels,
          ownerReferences: [ownerRef],
        },
        spec: {
          replicas,
          selector: { matchLabels: labels },
          template: {
            metadata: { labels },
            spec: {
              containers: [
                {
                  name: "worker",
                  image: wp.spec.image,
                  env: desiredEnv,
                },
              ],
            },
          },
        },
      },
    });
    return created.status?.availableReplicas ?? 0;
  }

  const container = existing.spec?.template?.spec?.containers?.[0];
  const currentReplicas = existing.spec?.replicas ?? 0;
  const currentImage = container?.image ?? "";
  const currentEnv = container?.env ?? [];
  const hasOwner = (existing.metadata?.ownerReferences ?? []).some(
    (r) => r.controller && r.uid === wp.metadata!.uid
  );

  const envMatches =
    currentEnv.length >= 3 &&
    desiredEnv.every((de) =>
      currentEnv.some((ce) => ce.name === de.name && ce.value === de.value)
    );

  if (
    currentReplicas !== replicas ||
    currentImage !== wp.spec.image ||
    !envMatches ||
    !hasOwner
  ) {
    existing.metadata = existing.metadata ?? {};
    existing.metadata.ownerReferences = [ownerRef];
    existing.spec!.replicas = replicas;
    if (container) {
      container.image = wp.spec.image;
      container.env = desiredEnv;
    }
    try {
      const updated = await apps.replaceNamespacedDeployment({
        name: deployName,
        namespace,
        body: existing,
      });
      return updated.status?.availableReplicas ?? 0;
    } catch (e) {
      if (e instanceof k8s.ApiException && e.code === 409) {
        return existing.status?.availableReplicas ?? 0;
      }
      throw e;
    }
  }

  return existing.status?.availableReplicas ?? 0;
}

async function recordEvent(
  events: k8s.EventsV1Api,
  wp: WorkerPool,
  reason: string,
  note: string
) {
  const namespace = wp.metadata!.namespace!;
  const poolName = wp.metadata!.name!;
  const eventName = `${poolName}.${Date.now().toString(16)}`;
  const now = new k8s.V1MicroTime(Date.now());
  try {
    await events.createNamespacedEvent({
      namespace,
      body: {
        apiVersion: "events.k8s.io/v1",
        kind: "Event",
        metadata: {
          name: eventName,
          namespace,
        },
        eventTime: now,
        reportingController: "project.sad.upv.es/workerpool-operator",
        reportingInstance: process.env.HOSTNAME ?? "workerpool-operator",
        action: reason,
        reason,
        note,
        type: "Normal",
        regarding: {
          apiVersion: `${GROUP}/${VERSION}`,
          kind: "WorkerPool",
          namespace,
          name: poolName,
          uid: wp.metadata!.uid,
        },
      },
    });
  } catch (e) {
    console.error("failed to record event:", e);
  }
}

function buildCondition(
  prev: Condition[],
  type: string,
  status: "True" | "False" | "Unknown",
  reason: string,
  message: string,
  observedGeneration: number,
  nowIso: string
): Condition {
  const old = prev.find((c) => c.type === type);
  const lastTransitionTime =
    old && old.status === status ? old.lastTransitionTime : nowIso;
  return {
    type,
    status,
    reason,
    message,
    lastTransitionTime,
    observedGeneration,
  };
}

function statusEqual(a: WorkerPoolStatus | undefined, b: WorkerPoolStatus): boolean {
  if (!a) return false;
  if (
    a.replicas !== b.replicas ||
    a.pending !== b.pending ||
    a.observedGeneration !== b.observedGeneration ||
    a.lastScaleTime !== b.lastScaleTime ||
    a.scaleDownSince !== b.scaleDownSince ||
    a.replicasOverrideUntil !== b.replicasOverrideUntil ||
    a.overrideReplicas !== b.overrideReplicas
  ) {
    return false;
  }
  const ac = a.conditions ?? [];
  const bc = b.conditions ?? [];
  if (ac.length !== bc.length) return false;
  for (let i = 0; i < bc.length; i++) {
    const x = ac.find((c) => c.type === bc[i].type);
    const y = bc[i];
    if (
      !x ||
      x.status !== y.status ||
      x.reason !== y.reason ||
      x.message !== y.message ||
      x.lastTransitionTime !== y.lastTransitionTime ||
      x.observedGeneration !== y.observedGeneration
    ) {
      return false;
    }
  }
  return true;
}