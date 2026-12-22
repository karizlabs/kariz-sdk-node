import { KarizError } from "./errors.js";
import { Queue } from "./services/queue/queue.js";
import { listQueues, type ListOptions, type QueueInfo } from "./services/queue/management.js";
import type { Worker } from "./services/queue/consumer.js";
import { QueueTransport } from "./services/queue/transport.js";
import { DEFAULT_URL, RpcTransport } from "./transport.js";

export interface KarizOptions {
  /** Defaults to the KARIZ_API_KEY environment variable. */
  apiKey?: string;
  /** Shared gRPC endpoint. Defaults to KARIZ_URL, then KARIZ_QUEUE_URL, then the KARIZ service. */
  url?: string;
}

export class Kariz {
  private readonly apiKey: string;
  private readonly url: string;
  private readonly transport: QueueTransport;
  private readonly transports = new Set<RpcTransport>();
  private readonly workers = new Set<Worker>();

  constructor(options: KarizOptions = {}) {
    const apiKey = options.apiKey ?? process.env.KARIZ_API_KEY;
    if (!apiKey) {
      throw new KarizError("unauthenticated", "apiKey is missing: pass it or set KARIZ_API_KEY");
    }
    this.apiKey = apiKey;
    this.url = options.url ?? process.env.KARIZ_URL ?? process.env.KARIZ_QUEUE_URL ?? DEFAULT_URL;
    this.transport = this.registerTransport(new QueueTransport(this.url, this.apiKey));
  }

  private registerTransport<T extends RpcTransport>(transport: T): T {
    this.transports.add(transport);
    return transport;
  }

  queue(name: string): Queue {
    return new Queue(this.transport, name, (worker) => {
      this.workers.add(worker);
      void worker.closed.then(() => this.workers.delete(worker));
    });
  }

  /** Lists all queues of the project. Needs queue:manage. */
  queues(options?: ListOptions): AsyncGenerator<QueueInfo> {
    return listQueues(this.transport, options);
  }

  /** Stops all workers of this client, waits for their running handlers, then closes the connection. */
  async close(options: { timeoutMs?: number } = {}): Promise<void> {
    await Promise.all([...this.workers].map((worker) => worker.close(options)));
    for (const transport of this.transports) transport.close();
  }
}
