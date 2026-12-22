import { KarizError } from "./errors.js";
import { Queue } from "./queue.js";
import type { Worker } from "./consumer.js";
import { DEFAULT_URL, Transport } from "./transport.js";

export interface KarizOptions {
  /** Defaults to the KARIZ_API_KEY environment variable. */
  apiKey?: string;
  /** Only for testing against another server. Defaults to KARIZ_QUEUE_URL, then the KARIZ service. */
  url?: string;
}

export class Kariz {
  private readonly transport: Transport;
  private readonly workers = new Set<Worker>();

  constructor(options: KarizOptions = {}) {
    const apiKey = options.apiKey ?? process.env.KARIZ_API_KEY;
    if (!apiKey) {
      throw new KarizError("unauthenticated", "apiKey is missing: pass it or set KARIZ_API_KEY");
    }
    this.transport = new Transport(options.url ?? process.env.KARIZ_QUEUE_URL ?? DEFAULT_URL, apiKey);
  }

  queue(name: string): Queue {
    return new Queue(this.transport, name, (worker) => {
      this.workers.add(worker);
      void worker.closed.then(() => this.workers.delete(worker));
    });
  }

  /** Stops all workers of this client, waits for their running handlers, then closes the connection. */
  async close(options: { timeoutMs?: number } = {}): Promise<void> {
    await Promise.all([...this.workers].map((worker) => worker.close(options)));
    this.transport.close();
  }
}
