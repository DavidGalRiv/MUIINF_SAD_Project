import { connect, type NatsConnection } from "@nats-io/transport-node";
import {
  jetstreamManager,
  type JetStreamManager,
  AckPolicy,
  DeliverPolicy,
  ReplayPolicy,
  JetStreamApiError,
} from "@nats-io/jetstream";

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

export type ConsumerResult =
  | { ok: true; backlog: number }
  | { ok: false; kind: "unreachable" | "rejected"; reason: string; message: string };

export async function ensureConsumerAndGetBacklog(
  stream: string,
  consumerName: string,
  filterSubject: string
): Promise<ConsumerResult> {
  if (!jsm || !nc || nc.isClosed()) {
    return {
      ok: false,
      kind: "unreachable",
      reason: "NatsUnreachable",
      message: "NATS connection is not established",
    };
  }

  try {
    const info = await jsm.consumers.info(stream, consumerName);
    const backlog = (info.num_pending ?? 0) + (info.num_ack_pending ?? 0);
    return { ok: true, backlog };
  } catch (e: unknown) {
    if (e instanceof JetStreamApiError && (e.code === 404 || e.apiError().err_code === 10014)) {
      try {
        const created = await jsm.consumers.add(stream, {
          durable_name: consumerName,
          ack_policy: AckPolicy.Explicit,
          deliver_policy: DeliverPolicy.All,
          replay_policy: ReplayPolicy.Instant,
          filter_subject: filterSubject,
        });
        const backlog = (created.num_pending ?? 0) + (created.num_ack_pending ?? 0);
        return { ok: true, backlog };
      } catch (addErr: unknown) {
        return {
          ok: false,
          kind: "unreachable",
          reason: "NatsUnreachable",
          message: addErr instanceof Error ? addErr.message : String(addErr),
        };
      }
    }

    return {
      ok: false,
      kind: "unreachable",
      reason: "NatsUnreachable",
      message: e instanceof Error ? e.message : String(e),
    };
  }
}
