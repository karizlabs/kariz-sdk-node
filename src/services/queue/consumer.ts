import type { ClientDuplexStream } from "@grpc/grpc-js";
import { decode } from "./codec.js";
import { KarizError, NonRetryableError, fromGrpc } from "../../errors.js";
import type { NackOptions } from "./management.js";
import type { QueueTransport } from "./transport.js";
import { jitter, sleep } from "../../util.js";

export interface Message<T = any> {
  id: string;
  /** JSON is parsed, text is a string, anything else is a Buffer. */
  data: T;
  body: Buffer;
  contentType: string;
  headers: Record<string, string>;
  /** 1 on the first delivery. */
  attempt: number;
  groupId: string;
  /** Acknowledges the message. Calling it again is a no-op. Throws if the message was already given back. */
  ack(): Promise<void>;
  /** Gives the message back: it is retried, or with retryable: false it goes straight to the dead letters. */
  nack(options?: NackOptions): Promise<void>;
  /** Adds the queue's visibility timeout to the lease once. Throws if the message is no longer in flight. */
  extendLease(): Promise<void>;
}

/**
 * With autoAck (the default): return normally to acknowledge the message, throw to retry it
 * (or throw NonRetryableError to give up). Without autoAck you settle the message yourself.
 */
export type Handler<T = any> = (message: Message<T>) => void | Promise<void>;

export interface ConsumeOptions {
  /** How many messages are handled at the same time, 1 to 100. Default 1. */
  prefetch?: number;
  /** The visibility timeout of the queue, used to renew leases of long-running handlers. Default 60. */
  visibilityTimeoutSeconds?: number;
  /**
   * true (default): returning acknowledges the message and throwing gives it back.
   * false: the SDK never settles for you. Call message.ack() or message.nack() when you are done, in the
   * handler or later, or queue.ack(id) from any process. A message left open keeps its slot in prefetch
   * and returns to the queue if the worker stops renewing its lease.
   */
  autoAck?: boolean;
  /** Renews the lease of a message until it is settled. Default true. Turn it off to manage leases yourself. */
  autoExtendLease?: boolean;
  /** Connection problems and settlement warnings. Defaults to console.error. */
  onError?: (error: Error) => void;
}

export interface Worker {
  /** Finishes running handlers (up to timeoutMs, default 30000), then disconnects. */
  close(options?: { timeoutMs?: number }): Promise<void>;
  /** Resolves when the worker has stopped. */
  readonly closed: Promise<void>;
}

type Stream = ClientDuplexStream<any, any>;

const ROUTINE_SESSION_MS = 10_000;

/** A connection that worked for a while and then dropped (idle timeout, proxy or server restart) is reopened without a report. */
export function isRoutineDisconnect(code: string, livedMs: number): boolean {
  return livedMs >= ROUTINE_SESSION_MS && (code === "unavailable" || code === "unknown" || code === "timeout");
}

// A key created a moment ago may not have reached Queue yet, and Queue answers permission_denied for unknown keys.
const RETRYABLE = new Set(["unavailable", "permission_denied"]);

interface DeliveryState {
  status: "open" | "acked" | "nacked";
  pending?: Promise<void>;
  keeper?: LeaseKeeper;
  handlerRunning: boolean;
}

class LeaseKeeper {
  private timer?: NodeJS.Timeout;
  private stopped = false;
  private expiresAt: number;

  constructor(
    private readonly extend: () => Promise<{ accepted: boolean }>,
    private readonly leaseMs: number,
    private readonly onError: (error: Error) => void,
    private readonly onLost: () => void,
  ) {
    this.expiresAt = Date.now() + leaseMs;
    this.schedule();
  }

  private schedule(): void {
    const wait = Math.max(500, this.expiresAt - this.leaseMs / 3 - Date.now());
    this.timer = setTimeout(() => void this.tick(), wait);
  }

  private async tick(): Promise<void> {
    if (this.stopped) return;
    try {
      const result = await this.extend();
      if (this.stopped) return;
      if (!result.accepted) {
        this.onLost();
        return;
      }
      this.expiresAt += this.leaseMs;
    } catch (error) {
      if (this.stopped) return;
      this.onError(fromGrpc(error));
    }
    this.schedule();
  }

  stop(): void {
    this.stopped = true;
    clearTimeout(this.timer);
  }
}

export class ConsumerWorker implements Worker {
  readonly closed: Promise<void>;
  private resolveClosed!: () => void;
  private closing = false;
  private closePromise?: Promise<void>;
  private readonly abort = new AbortController();
  private stream?: Stream;
  private loop?: Promise<void>;
  private inflight = 0;
  private idle?: () => void;
  private readonly keepers = new Set<LeaseKeeper>();
  private readonly prefetch: number;
  private readonly autoAck: boolean;
  private readonly autoExtendLease: boolean;
  private readonly leaseMs: number;
  private readonly onError: (error: Error) => void;

  constructor(
    private readonly transport: QueueTransport,
    private readonly queue: string,
    private readonly handler: Handler<unknown>,
    options: ConsumeOptions,
  ) {
    this.prefetch = options.prefetch ?? 1;
    if (!Number.isInteger(this.prefetch) || this.prefetch < 1 || this.prefetch > 100) {
      throw new KarizError("invalid_argument", "prefetch must be an integer from 1 to 100");
    }
    this.autoAck = options.autoAck ?? true;
    this.autoExtendLease = options.autoExtendLease ?? true;
    const visibility = options.visibilityTimeoutSeconds ?? 60;
    if (!(visibility >= 1)) throw new KarizError("invalid_argument", "visibilityTimeoutSeconds must be at least 1");
    this.leaseMs = visibility * 1000;
    this.onError = options.onError ?? ((error) => console.error(`[kariz] ${error.message}`));
    this.closed = new Promise((resolve) => (this.resolveClosed = resolve));
  }

  start(): void {
    this.loop = this.run().finally(() => {
      if (!this.closePromise) this.resolveClosed();
    });
  }

  close(options: { timeoutMs?: number } = {}): Promise<void> {
    this.closePromise ??= this.shutdown(options.timeoutMs ?? 30_000).finally(() => this.resolveClosed());
    return this.closePromise;
  }

  private async shutdown(timeoutMs: number): Promise<void> {
    this.closing = true;
    if (this.inflight > 0) {
      await Promise.race([new Promise<void>((resolve) => (this.idle = resolve)), sleep(timeoutMs)]);
    }
    for (const keeper of this.keepers) keeper.stop();
    this.abort.abort();
    this.stream?.end();
    await Promise.race([this.loop, sleep(2000)]);
    this.stream?.cancel();
    await this.loop;
  }

  private report(error: unknown): void {
    if (this.closing && error instanceof KarizError && error.code === "unknown") return;
    try {
      this.onError(error instanceof Error ? error : new Error(String(error)));
    } catch {
      /* a failing error handler must not stop the worker */
    }
  }

  private async run(): Promise<void> {
    let delay = 500;
    while (!this.closing) {
      const startedAt = Date.now();
      let received = false;
      try {
        received = await this.session();
      } catch (error) {
        const failure = fromGrpc(error);
        if (!isRoutineDisconnect(failure.code, Date.now() - startedAt)) this.report(failure);
        if (failure.code === "invalid_argument") {
          this.closing = true;
          break;
        }
      }
      if (this.closing) break;
      if (received || Date.now() - startedAt > ROUTINE_SESSION_MS) delay = 500;
      await sleep(jitter(delay), this.abort.signal);
      delay = Math.min(delay * 2, 15_000);
    }
  }

  private session(): Promise<boolean> {
    return new Promise<boolean>((resolve, reject) => {
      const stream = this.transport.consume();
      this.stream = stream;
      let received = false;
      stream.on("data", (event: any) => {
        received = true;
        this.onEvent(stream, event);
      });
      stream.on("error", (error: unknown) => {
        if (this.stream === stream) this.stream = undefined;
        if (this.closing) resolve(received);
        else reject(error);
      });
      stream.on("end", () => {
        if (this.stream === stream) this.stream = undefined;
        resolve(received);
      });
      stream.write({ subscribe: { queue: this.queue, prefetch: this.prefetch } });
    });
  }

  private onEvent(stream: Stream, event: any): void {
    switch (event.event) {
      case "delivery":
        this.onDelivery(stream, event.delivery);
        break;
      case "ackResult":
      case "nackResult": {
        const result = event[event.event];
        if (!result.accepted) {
          this.report(new KarizError("failed_precondition", "the server did not accept the settlement: the message lease had expired"));
        }
        break;
      }
    }
  }

  private onDelivery(stream: Stream, delivery: any): void {
    if (this.closing) {
      void this.nack(stream, delivery, true, "worker_closing", "worker is shutting down");
      return;
    }
    this.inflight++;
    void this.process(stream, delivery).finally(() => {
      this.inflight--;
      if (this.inflight === 0) this.idle?.();
    });
  }

  private async process(stream: Stream, delivery: any): Promise<void> {
    const state: DeliveryState = { status: "open", handlerRunning: true };
    if (this.autoExtendLease) {
      const keeper = new LeaseKeeper(
        () => this.transport.unary("extendMessageLease", { queue: this.queue, messageId: delivery.messageId }),
        this.leaseMs,
        (error) => this.report(error),
        () => {
          if (state.handlerRunning) {
            this.report(new KarizError("failed_precondition", "lease was lost; the message may be processed again"));
          }
          this.stopKeeper(state);
        },
      );
      state.keeper = keeper;
      this.keepers.add(keeper);
    }
    let failure: unknown;
    let succeeded = false;
    try {
      await this.handler(this.toMessage(delivery, state));
      succeeded = true;
    } catch (error) {
      failure = error;
    }
    state.handlerRunning = false;
    await state.pending?.catch(() => {});

    if (!this.autoAck) {
      if (!succeeded) {
        this.stopKeeper(state);
        const text = failure instanceof Error ? failure.message : String(failure);
        this.report(new Error(`handler for message ${delivery.messageId} failed and autoAck is off, so the message stays open: ${text}`, { cause: failure }));
      }
      return;
    }

    this.stopKeeper(state);
    if (state.status !== "open") {
      if (!succeeded) this.report(failure instanceof Error ? failure : new Error(String(failure)));
      return;
    }
    if (succeeded) {
      await this.ack(stream, delivery);
      return;
    }
    const retryable = !(failure instanceof NonRetryableError);
    const name = failure instanceof Error ? failure.name : "Error";
    const text = failure instanceof Error ? failure.message : String(failure);
    await this.nack(stream, delivery, retryable, name.slice(0, 200), text.slice(0, 1000));
  }

  private stopKeeper(state: DeliveryState): void {
    if (!state.keeper) return;
    state.keeper.stop();
    this.keepers.delete(state.keeper);
    state.keeper = undefined;
  }

  private settle(state: DeliveryState, target: "acked" | "nacked", run: () => Promise<void>): Promise<void> {
    if (state.status === target) return state.pending ?? Promise.resolve();
    if (state.status !== "open") {
      return Promise.reject(new KarizError("failed_precondition", `the message was already ${state.status}`));
    }
    state.status = target;
    this.stopKeeper(state);
    state.pending = run().catch((error) => {
      state.status = "open";
      state.pending = undefined;
      throw fromGrpc(error);
    });
    return state.pending;
  }

  private toMessage(delivery: any, state: DeliveryState): Message {
    const body = Buffer.from(delivery.payload);
    let data: unknown;
    try {
      data = decode(body, delivery.contentType);
    } catch (error) {
      throw new NonRetryableError("payload is not valid for its content type", { cause: error });
    }
    const request = { queue: this.queue, messageId: delivery.messageId };
    return {
      id: delivery.messageId,
      data,
      body,
      contentType: delivery.contentType,
      headers: delivery.headers ?? {},
      attempt: delivery.attempt,
      groupId: delivery.groupId,
      ack: () => this.settle(state, "acked", async () => void (await this.unaryWithRetry("ackMessage", request))),
      nack: (options: NackOptions = {}) =>
        this.settle(state, "nacked", async () => {
          const response = await this.unaryWithRetry("nackMessage", {
            ...request,
            retryable: options.retryable ?? true,
            errorCode: (options.errorCode ?? "").slice(0, 200),
            errorMessage: (options.errorMessage ?? "").slice(0, 1000),
          });
          if (!response.accepted) throw new KarizError("failed_precondition", "the message is not in flight");
        }),
      extendLease: async () => {
        if (state.status !== "open") throw new KarizError("failed_precondition", `the message was already ${state.status}`);
        const response = await this.unaryWithRetry("extendMessageLease", request);
        if (!response.accepted) throw new KarizError("failed_precondition", "the message is not in flight or its lease has expired");
      },
    };
  }

  private async writeOnStream(stream: Stream, command: object): Promise<boolean> {
    if (this.stream !== stream || !stream.writable) return false;
    return new Promise<boolean>((resolve) => {
      try {
        stream.write(command, (error?: Error | null) => resolve(!error));
      } catch {
        resolve(false);
      }
    });
  }

  private async unaryWithRetry(method: string, request: object): Promise<any> {
    for (let attempt = 1; ; attempt++) {
      try {
        return await this.transport.unary(method, request);
      } catch (error) {
        if (!(error instanceof KarizError) || !RETRYABLE.has(error.code) || attempt >= 5) throw error;
        await sleep(jitter(300 * 2 ** (attempt - 1)));
      }
    }
  }

  private async ack(stream: Stream, delivery: any): Promise<void> {
    if (await this.writeOnStream(stream, { ack: { deliveryToken: delivery.deliveryToken } })) return;
    try {
      await this.unaryWithRetry("ackMessage", { queue: this.queue, messageId: delivery.messageId });
    } catch (error) {
      this.report(fromGrpc(error));
    }
  }

  private async nack(stream: Stream, delivery: any, retryable: boolean, errorCode: string, errorMessage: string): Promise<void> {
    if (await this.writeOnStream(stream, { nack: { deliveryToken: delivery.deliveryToken, retryable, errorCode, errorMessage } })) return;
    try {
      await this.unaryWithRetry("nackMessage", { queue: this.queue, messageId: delivery.messageId, retryable, errorCode, errorMessage });
    } catch (error) {
      this.report(fromGrpc(error));
    }
  }
}
