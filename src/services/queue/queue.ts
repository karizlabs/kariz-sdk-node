import { randomUUID } from "node:crypto";
import { encode } from "./codec.js";
import { ConsumerWorker, type ConsumeOptions, type Handler, type Worker } from "./consumer.js";
import { KarizError } from "../../errors.js";
import type { QueueTransport } from "./transport.js";
import { jitter, sleep } from "../../util.js";

export interface SendOptions {
  /** Makes retries safe: sending the same ID with the same content again is a no-op. A random one is used when omitted. */
  messageId?: string;
  /** Messages with the same group are delivered one at a time, in order. */
  groupId?: string;
  delaySeconds?: number;
  scheduledAt?: Date;
  maxAttempts?: number;
  headers?: Record<string, string>;
}

export interface SendResult {
  messageId: string;
  /** True when this message ID was already sent before. */
  duplicate: boolean;
}

const QUEUE_NAME = /^[A-Za-z0-9._-]{1,80}$/;
// A key created a moment ago may not have reached Queue yet, and Queue answers permission_denied for unknown keys.
const RETRYABLE = new Set(["unavailable", "permission_denied"]);

export class Queue {
  constructor(
    private readonly transport: QueueTransport,
    readonly name: string,
    private readonly track: (worker: Worker) => void,
  ) {
    if (!QUEUE_NAME.test(name)) {
      throw new KarizError("invalid_argument", "queue name must be 1 to 80 characters: letters, digits, dot, underscore, hyphen");
    }
  }

  async send(data: unknown, options: SendOptions = {}): Promise<SendResult> {
    if (options.delaySeconds !== undefined && options.scheduledAt) {
      throw new KarizError("invalid_argument", "use delaySeconds or scheduledAt, not both");
    }
    const { payload, contentType } = encode(data);
    const request: Record<string, unknown> = {
      queue: this.name,
      payload,
      contentType,
      headers: options.headers ?? {},
      messageId: options.messageId ?? randomUUID(),
      groupId: options.groupId ?? "",
      delaySeconds: options.delaySeconds ?? 0,
    };
    if (options.maxAttempts !== undefined) request.maxAttempts = options.maxAttempts;
    if (options.scheduledAt) {
      const ms = options.scheduledAt.getTime();
      request.scheduledAt = { seconds: Math.floor(ms / 1000), nanos: (ms % 1000) * 1_000_000 };
    }

    for (let attempt = 1; ; attempt++) {
      try {
        const response = await this.transport.unary<{ messageId: string; duplicate: boolean }>("publish", request);
        return { messageId: response.messageId, duplicate: response.duplicate };
      } catch (error) {
        if (!(error instanceof KarizError) || !RETRYABLE.has(error.code) || attempt >= 4) throw error;
        await sleep(jitter(200 * 2 ** (attempt - 1)));
      }
    }
  }

  consume<T = any>(handler: Handler<T>, options: ConsumeOptions = {}): Worker {
    const worker = new ConsumerWorker(this.transport, this.name, handler as Handler<unknown>, options);
    this.track(worker);
    worker.start();
    return worker;
  }
}
