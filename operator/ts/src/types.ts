// The WorkerPool API (project.sad.upv.es/v1alpha1) as TypeScript types.
// The schema the API server enforces is YOUR config/crd/workerpools.yaml, written by hand.
import type { KubernetesObject } from "@kubernetes/client-node";

export const GROUP = "project.sad.upv.es";
export const VERSION = "v1alpha1";
export const PLURAL = "workerpools";
export const FINALIZER = "project.sad.upv.es/consumer";

// TODO(API): the fields of api/CONTRACT.md. Fields with a default in the CRD are always
// present on objects you read: the API server fills them in before storing.
export interface WorkerPoolSpec {
  image: string;
  stream: string;
  filterSubject: string;
  minReplicas: number;
  maxReplicas: number;
  targetPendingPerReplica: number;
  scaleDownDelaySeconds: number;
}

export interface Condition {
  type: string;
  status: "True" | "False" | "Unknown";
  reason: string;
  message: string;
  lastTransitionTime: string;
  observedGeneration?: number;
}

// TODO(API): what must the operator REMEMBER between passes to apply the scale-down delay
// correctly — and why can it not keep that in a variable?
export interface WorkerPoolStatus {
replicas?: number;
  pending?: number;
  lastScaleTime?: string;
  scaleDownSince?: string;
  observedGeneration?: number;
  conditions?: Condition[];
}

export interface WorkerPool extends KubernetesObject {
  spec: WorkerPoolSpec;
  status?: WorkerPoolStatus;
}
