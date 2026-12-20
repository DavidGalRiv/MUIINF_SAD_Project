import * as k8s from "@kubernetes/client-node";
import http from "node:http";
import { startNats } from "./jetstream.js";
import { WorkQueue } from "./workqueue.js";
import { reconcile } from "./reconcile.js";
import { GROUP, VERSION, PLURAL, type WorkerPool } from "./types.js";

const natsUrl = process.env.NATS_URL ?? "nats://nats.nats:4222";

const kc = new k8s.KubeConfig();
kc.loadFromDefault();
const custom = kc.makeApiClient(k8s.CustomObjectsApi);
const apps = kc.makeApiClient(k8s.AppsV1Api);
const events = kc.makeApiClient(k8s.EventsV1Api);

startNats(natsUrl);
const wq = new WorkQueue();
const keyOf = (o: k8s.KubernetesObject) => `${o.metadata!.namespace}/${o.metadata!.name}`;

const pools = k8s.makeInformer<WorkerPool>(
  kc,
  `/apis/${GROUP}/${VERSION}/${PLURAL}`,
  () => custom.listClusterCustomObject({ group: GROUP, version: VERSION, plural: PLURAL }) as never
);
pools.on("add", (o) => wq.add(keyOf(o)));
pools.on("update", (o) => wq.add(keyOf(o)));
pools.on("delete", (o) => wq.add(keyOf(o)));
pools.on("error", (err: unknown) => {
  console.error("informer workerpools:", (err as Error)?.message ?? err, "- restarting in 5 s");
  setTimeout(() => pools.start().catch(() => {}), 5000);
});

const deploys = k8s.makeInformer<k8s.V1Deployment>(
  kc,
  `/apis/apps/v1/deployments`,
  () => apps.listDeploymentForAllNamespaces() as never
);
const enqueueOwnerPool = (dep: k8s.V1Deployment) => {
  const owner = dep.metadata?.ownerReferences?.find(
    (r) => r.controller && r.apiVersion === `${GROUP}/${VERSION}` && r.kind === "WorkerPool"
  );
  if (owner && dep.metadata?.namespace) {
    wq.add(`${dep.metadata.namespace}/${owner.name}`);
  }
};
deploys.on("add", enqueueOwnerPool);
deploys.on("update", enqueueOwnerPool);
deploys.on("delete", enqueueOwnerPool);
deploys.on("error", (err: unknown) => {
  console.error("informer deployments:", (err as Error)?.message ?? err, "- restarting in 5 s");
  setTimeout(() => deploys.start().catch(() => {}), 5000);
});

let ready = false;
http
  .createServer((req, res) => {
    const ok = req.url === "/healthz" || (req.url === "/readyz" && ready);
    res.writeHead(ok ? 200 : 503).end(ok ? "ok" : "not ready");
  })
  .listen(8081);

await pools.start();
await deploys.start();
ready = true;
console.log(`workerpool-operator (ts) started; nats=${natsUrl}`);
process.on("SIGTERM", () => process.exit(0));
process.on("SIGINT", () => process.exit(0));
await wq.run((key) => reconcile({ custom, apps, events, natsUrl }, key));