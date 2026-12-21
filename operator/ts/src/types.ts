import type { KubernetesObject } from "@kubernetes/client-node";

export const GROUP = "project.sad.upv.es";
export const VERSION = "v1alpha1";
export const PLURAL = "workerpools";
export const FINALIZER = "project.sad.upv.es/consumer";

export interface WorkerPoolSpec {
  image: string;
  stream: string;
  filterSubject: string;
  minReplicas: number;
  maxReplicas: number;
  targetPendingPerReplica: number;
  scaleDownDelaySeconds: number;
  paused: boolean;
  replicas?: number;
  replicasOverrideSeconds: number;
}

export interface Condition {
  type: string;
  status: "True" | "False" | "Unknown";
  reason: string;
  message: string;
  lastTransitionTime: string;
  observedGeneration?: number;
}

export interface WorkerPoolStatus {
  replicas?: number;
  pending?: number;
  lastScaleTime?: string;
  scaleDownSince?: string;
  replicasOverrideUntil?: string;
  overrideReplicas?: number;
  observedGeneration?: number;
  conditions?: Condition[];
}

export interface WorkerPool extends KubernetesObject {
  spec: WorkerPoolSpec;
  status?: WorkerPoolStatus;
}