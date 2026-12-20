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
    await jsm.streams.info(stream);
  } catch (e: unknown) {
    if (e instanceof JetStreamApiError) {
      return {
        ok: false,
        kind: "rejected",
        reason: "StreamMissing",
        message: e.message,
      };
    }
    return {
      ok: false,
      kind: "unreachable",
      reason: "NatsUnreachable",
      message: e instanceof Error ? e.message : String(e),
    };
  }

  try {
    const info = await jsm.consumers.info(stream, consumerName);
    if (info.config.filter_subject !== filterSubject) {
      await jsm.consumers.delete(stream, consumerName);
      throw new JetStreamApiError({ code: 404, err_code: 10014, description: "consumer not found" });
    }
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
        if (addErr instanceof JetStreamApiError) {
          return {
            ok: false,
            kind: "rejected",
            reason: "ConsumerRejected",
            message: addErr.message,
          };
        }
        return {
          ok: false,
          kind: "unreachable",
          reason: "NatsUnreachable",
          message: addErr instanceof Error ? addErr.message : String(addErr),
        };
      }
    }

    if (e instanceof JetStreamApiError) {
      return {
        ok: false,
        kind: "rejected",
        reason: "ConsumerRejected",
        message: e.message,
      };
    }
    return {
      ok: false,
      kind: "unreachable",
      reason: "NatsUnreachable",
      message: e instanceof Error ? e.message : String(e),
    };
  }
}

export async function deleteConsumer(stream: string, consumerName: string): Promise<boolean> {
  if (!jsm || !nc || nc.isClosed()) {
    return false;
  }
  try {
    await jsm.consumers.delete(stream, consumerName);
    return true;
  } catch (e: unknown) {
    if (e instanceof JetStreamApiError) {
      const errCode = e.apiError().err_code;
      if (e.code === 404 || errCode === 10014 || errCode === 10059) {
        return true;
      }
    }
    return false;
  }
}