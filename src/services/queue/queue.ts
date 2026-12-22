import { randomUUID } from "node:crypto";
import { encode } from "./codec.js";
import { ConsumerWorker, type ConsumeOptions, type Handler, type Worker } from "./consumer.js";
import { KarizError } from "../../errors.js";
import type { QueueTransport } from "./transport.js";
import { jitter, sleep } from "../../util.js";
import {
  ackMessage,
  createQueue,
  deleteQueue,
  extendMessageLease,
  getDeadLetter,
  getQueue,
  listDeadLetters,
  nackMessage,
  redrive,
  updateQueue,
  type DeadLetter,
  type DeadLetterWithData,
  type LeaseResult,
  type ListOptions,
  type NackOptions,
  type QueueInfo,
  type QueueStats,
  type RedriveOptions,
  type UpdateQueueOptions,
} from "./management.js";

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

  /** Creates the queue explicitly. Fails with already_exists when the name is taken. Needs queue:create. */
  create(): Promise<void> {
    return createQueue(this.transport, this.name);
  }

  /** Needs queue:manage. */
  info(): Promise<QueueStats> {
    return getQueue(this.transport, this.name);
  }

  update(options: UpdateQueueOptions): Promise<QueueInfo> {
    return updateQueue(this.transport, this.name, options);
  }

  /** While paused, nothing is delivered and sending fails. Messages stay in the queue. */
  async pause(): Promise<void> {
    await updateQueue(this.transport, this.name, { status: "paused" });
  }

  async resume(): Promise<void> {
    await updateQueue(this.transport, this.name, { status: "active" });
  }

  /** Starts the deletion of the queue and all its messages; it finishes in the background. */
  delete(): Promise<void> {
    return deleteQueue(this.transport, this.name);
  }

  deadLetters(options?: ListOptions): AsyncGenerator<DeadLetter> {
    return listDeadLetters(this.transport, this.name, options);
  }

  deadLetter<T = any>(messageId: string): Promise<DeadLetterWithData<T>> {
    return getDeadLetter<T>(this.transport, this.name, messageId);
  }

  /** Gives dead-lettered messages a new set of attempts. Returns how many were redriven. */
  redrive(options: RedriveOptions): Promise<number> {
    return redrive(this.transport, this.name, options);
  }

  /** Acknowledges a message by its ID, from any process. Needs queue:consume. */
  ack(messageId: string): Promise<"acked" | "already_acked"> {
    return ackMessage(this.transport, this.name, messageId);
  }

  /** Returns false when the message is not in flight. */
  nack(messageId: string, options?: NackOptions): Promise<boolean> {
    return nackMessage(this.transport, this.name, messageId, options);
  }

  extendLease(messageId: string): Promise<LeaseResult> {
    return extendMessageLease(this.transport, this.name, messageId);
  }
}
