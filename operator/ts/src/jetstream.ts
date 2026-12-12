// The NATS side. Connected and reconnecting; what you do with it is up to you.
import { connect, type NatsConnection } from "@nats-io/transport-node";
import { jetstreamManager, type JetStreamManager } from "@nats-io/jetstream";

export let jsm: JetStreamManager | undefined; // undefined until the first connection
export let nc: NatsConnection | undefined;

/** Connects in the background and keeps reconnecting, so a NATS outage never crashes us. */
export function startNats(url: string) {
  connect({ servers: url, name: "workerpool-operator", waitOnFirstConnect: true,
    maxReconnectAttempts: -1, reconnectTimeWait: 1000 })
    .then(async (c) => {
      nc = c;
      jsm = await jetstreamManager(c, { timeout: 3000 }); // a request NATS cannot answer fails after 3 s
      console.log(`nats: connected to ${c.getServer()}`);
    })
    .catch((e) => console.error("nats: connect failed", e));
}

// TODO(consumer): ensure the durable consumer of api/CONTRACT.md exists and return its
// backlog; delete it. Look at JetStreamApiError and JetStreamApiCodes in @nats-io/jetstream
// to tell "NATS said no" apart from "NATS did not answer".
