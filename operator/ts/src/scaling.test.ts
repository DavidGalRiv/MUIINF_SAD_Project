import { describe, it } from "node:test";
import assert from "node:assert/strict";
import { computeScaling } from "./scaling.js";
import type { WorkerPoolSpec } from "./types.js";

const baseSpec: WorkerPoolSpec = {
  image: "sad/idle:1.0",
  stream: "JOBS",
  filterSubject: "jobs.test",
  minReplicas: 1,
  maxReplicas: 8,
  targetPendingPerReplica: 50,
  scaleDownDelaySeconds: 60,
  paused: false,
  replicasOverrideSeconds: 300,
};

describe("computeScaling", () => {
  it("starts at minReplicas when backlog is 0", () => {
    const res = computeScaling(baseSpec, undefined, 0, 1000);
    assert.equal(res.replicas, 1);
    assert.equal(res.scaled, true);
  });

  it("scales up immediately and clamps to maxReplicas", () => {
    const res = computeScaling(baseSpec, { replicas: 1 }, 500, 2000);
    assert.equal(res.replicas, 8);
    assert.equal(res.scaled, true);
  });

  it("waits scaleDownDelaySeconds before scaling down", () => {
    // Demand drops at t=10_000ms
    const d1 = computeScaling(baseSpec, { replicas: 6 }, 0, 10_000);
    assert.equal(d1.replicas, 6);
    assert.equal(d1.scaled, false);
    assert.equal(d1.scaleDownSince, new Date(10_000).toISOString());

    // 30s later (still < 60s): holds replicas
    const d2 = computeScaling(
      baseSpec,
      { replicas: 6, scaleDownSince: d1.scaleDownSince },
      0,
      40_000
    );
    assert.equal(d2.replicas, 6);
    assert.equal(d2.scaled, false);

    // 61s later (>= 60s): scales down to minReplicas
    const d3 = computeScaling(
      baseSpec,
      { replicas: 6, scaleDownSince: d1.scaleDownSince },
      0,
      71_000
    );
    assert.equal(d3.replicas, 1);
    assert.equal(d3.scaled, true);
    assert.equal(d3.scaleDownSince, undefined);
  });
});