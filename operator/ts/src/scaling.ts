import type { WorkerPoolSpec, WorkerPoolStatus } from "./types.js";

export interface ScalingDecision {
  replicas: number;
  lastScaleTime?: string;
  scaleDownSince?: string;
  scaled: boolean;
  reason?: string;
}

export function computeScaling(
  spec: WorkerPoolSpec,
  prevStatus: WorkerPoolStatus | undefined,
  backlog: number,
  nowMs: number
): ScalingDecision {
  const nowIso = new Date(nowMs).toISOString();
  const rawDesired = Math.ceil(backlog / spec.targetPendingPerReplica);
  const desired = Math.max(spec.minReplicas, Math.min(spec.maxReplicas, rawDesired));

  if (prevStatus?.replicas === undefined) {
    return {
      replicas: desired,
      lastScaleTime: nowIso,
      scaleDownSince: undefined,
      scaled: true,
      reason: `Initial scale to ${desired} replicas (backlog=${backlog})`,
    };
  }

  const current = prevStatus.replicas;

  if (current < spec.minReplicas) {
    return {
      replicas: Math.max(desired, spec.minReplicas),
      lastScaleTime: nowIso,
      scaleDownSince: undefined,
      scaled: true,
      reason: `Clamped up to new minReplicas=${spec.minReplicas}`,
    };
  }
  if (current > spec.maxReplicas) {
    return {
      replicas: Math.min(desired, spec.maxReplicas),
      lastScaleTime: nowIso,
      scaleDownSince: undefined,
      scaled: true,
      reason: `Clamped down to new maxReplicas=${spec.maxReplicas}`,
    };
  }

  if (desired > current) {
    return {
      replicas: desired,
      lastScaleTime: nowIso,
      scaleDownSince: undefined,
      scaled: true,
      reason: `Scaled up from ${current} to ${desired} (backlog=${backlog})`,
    };
  }

  if (desired < current) {
    const sinceIso = prevStatus.scaleDownSince ?? nowIso;
    const sinceMs = Date.parse(sinceIso);
    const elapsedSeconds = (nowMs - sinceMs) / 1000;

    if (elapsedSeconds >= spec.scaleDownDelaySeconds) {
      return {
        replicas: desired,
        lastScaleTime: nowIso,
        scaleDownSince: undefined,
        scaled: true,
        reason: `Scaled down from ${current} to ${desired} after ${Math.floor(elapsedSeconds)}s (backlog=${backlog})`,
      };
    }

    return {
      replicas: current,
      lastScaleTime: prevStatus.lastScaleTime,
      scaleDownSince: sinceIso,
      scaled: false,
    };
  }

  return {
    replicas: current,
    lastScaleTime: prevStatus.lastScaleTime,
    scaleDownSince: undefined,
    scaled: false,
  };
}