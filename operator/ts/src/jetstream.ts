import { connect, type NatsConnection } from "@nats-io/transport-node";
import { jetstreamManager, type JetStreamManager } from "@nats-io/jetstream";

export let jsm: JetStreamManager | undefined;
export let nc: NatsConnection | undefined;

export function startNats(url: string) {
  connect({
    servers: url,
    name: "workerpool-operator",
    waitOnFirstConnect: true,
    maxReconnectAttempts: -1,
    reconnectTimeWait: 1000,
  })
    .then(async (c) => {
      nc = c;
      jsm = await jetstreamManager(c, { timeout: 3000 });
      console.log(`nats: connected to ${c.getServer()}`);
    })
    .catch((e) => console.error("nats: connect failed", e));
}

export type ConsumerResult = { ok: true; backlog: number } | { ok: false; kind: "unreachable" | "rejected"; reason: string; message: string };

export async function ensureConsumerAndGetBacklog(
  stream: string,
  consumerName: string,
  _filterSubject: string
): Promise<ConsumerResult> {
  if (!jsm || !nc || nc.isClosed()) {
    return {
      ok: false,
      kind: "unreachable",
      reason: "NatsUnreachable",
      message: "NATS connection not established",
    };
  }

  try {
    const info = await jsm.consumers.info(stream, consumerName);
    const backlog = (info.num_pending ?? 0) + (info.num_ack_pending ?? 0);
    return { ok: true, backlog };
  } catch (e: unknown) {
    return {
      ok: false,
      kind: "unreachable",
      reason: "ReadFailed",
      message: e instanceof Error ? e.message : String(e),
    };
  }
}

