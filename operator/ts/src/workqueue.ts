// A minimal work queue with the three properties controller-runtime's has:
//  - a key is queued at most once, however many events arrive for it (deduplication);
//  - a key is never processed by two workers at once (we run one worker);
//  - failures back off exponentially per key; addAfter() schedules a later visit.
export type Result = { requeueAfterMs?: number } | void;

export class WorkQueue {
  private queue: string[] = [];
  private queued = new Set<string>();
  private timers = new Map<string, { at: number; t: NodeJS.Timeout }>();
  private failures = new Map<string, number>();
  private wake?: () => void;

  add(key: string) {
    if (this.queued.has(key)) return;
    this.queued.add(key);
    this.queue.push(key);
    this.wake?.();
  }

  /** Visit key after ms, unless an earlier visit is already scheduled. */
  addAfter(key: string, ms: number) {
    const at = Date.now() + ms;
    const existing = this.timers.get(key);
    if (existing && existing.at <= at) return;
    if (existing) clearTimeout(existing.t);
    this.timers.set(key, { at, t: setTimeout(() => { this.timers.delete(key); this.add(key); }, ms) });
  }

  async run(reconcile: (key: string) => Promise<Result>): Promise<never> {
    for (;;) {
      while (this.queue.length === 0) await new Promise<void>((r) => (this.wake = r));
      const key = this.queue.shift()!;
      this.queued.delete(key);
      try {
        const res = await reconcile(key);
        this.failures.delete(key);
        if (res && res.requeueAfterMs !== undefined) this.addAfter(key, res.requeueAfterMs);
      } catch (e) {
        const n = (this.failures.get(key) ?? 0) + 1;
        this.failures.set(key, n);
        const backoff = Math.min(100 * 2 ** n, 30_000);
        console.error(`reconcile ${key} failed (attempt ${n}, retry in ${backoff} ms):`, errText(e));
        this.addAfter(key, backoff);
      }
    }
  }
}

export function errText(e: unknown): string {
  const body = (e as { body?: unknown }).body;
  if (body) return typeof body === "string" ? body : JSON.stringify(body);
  return e instanceof Error ? e.message : String(e);
}
