import { KarizError } from "../../errors.js";
import { jitter, sleep } from "../../util.js";
import { decode } from "./codec.js";
import type { QueueTransport } from "./transport.js";

export type QueueStatus = "active" | "paused" | "deleting";

export interface QueueInfo {
  name: string;
  status: QueueStatus;
  maxAttempts: number;
  visibilityTimeoutSeconds: number;
  createdAt: Date;
}

export interface QueueStats extends QueueInfo {
  /** Ready to be delivered now. */
  ready: number;
  /** Waiting for a delay, a retry backoff or an earlier message of the same group. */
  delayed: number;
  inFlight: number;
  deadLettered: number;
}

export interface UpdateQueueOptions {
  status?: "active" | "paused";
  /** 1 to 50. Applies to messages sent after the change. */
  maxAttempts?: number;
  /** 1 to 43200. Applies to deliveries after the change. */
  visibilityTimeoutSeconds?: number;
}

export interface ListOptions {
  /** How many items one request fetches. The iteration continues through all pages. */
  pageSize?: number;
}

export interface DeadLetter {
  messageId: string;
  groupId: string;
  contentType: string;
  payloadSize: number;
  headers: Record<string, string>;
  attemptCount: number;
  redriveCount: number;
  lastErrorCode: string;
  lastErrorMessage: string;
  deadLetteredAt: Date;
  createdAt: Date;
}

export interface DeadLetterWithData<T = any> extends DeadLetter {
  /** Decoded like Message.data. */
  data: T;
  body: Buffer;
}

export type RedriveOptions = { messageIds: string[] } | { all: true };

export interface NackOptions {
  /** false sends the message straight to the dead letters. Default true. */
  retryable?: boolean;
  errorCode?: string;
  errorMessage?: string;
}

export interface LeaseResult {
  accepted: boolean;
  leaseUntil: Date;
}

const RETRYABLE = new Set(["unavailable", "permission_denied"]);
const REDRIVE_CHUNK = 100;

export function call<T = any>(transport: QueueTransport, method: string, request: object): Promise<T> {
  return retrying(() => transport.unary<T>(method, request));
}

async function retrying<T>(run: () => Promise<T>): Promise<T> {
  for (let attempt = 1; ; attempt++) {
    try {
      return await run();
    } catch (error) {
      if (!(error instanceof KarizError) || !RETRYABLE.has(error.code) || attempt >= 4) throw error;
      await sleep(jitter(200 * 2 ** (attempt - 1)));
    }
  }
}

function invalid(message: string): never {
  throw new KarizError("invalid_argument", message);
}

function requireMessageId(messageId: string): void {
  if (typeof messageId !== "string" || messageId.length < 1 || messageId.length > 255) {
    invalid("messageId must be 1 to 255 characters");
  }
}

export function toInfo(raw: any): QueueInfo {
  return {
    name: raw.name,
    status: raw.status,
    maxAttempts: raw.maxAttempts,
    visibilityTimeoutSeconds: raw.visibilityTimeoutSeconds,
    createdAt: new Date(raw.createdAtUnixMs),
  };
}

function toDeadLetter(raw: any): DeadLetter {
  return {
    messageId: raw.messageId,
    groupId: raw.groupId,
    contentType: raw.contentType,
    payloadSize: raw.payloadSize,
    headers: raw.headers ?? {},
    attemptCount: raw.attemptCount,
    redriveCount: raw.redriveCount,
    lastErrorCode: raw.lastErrorCode,
    lastErrorMessage: raw.lastErrorMessage,
    deadLetteredAt: new Date(raw.deadLetteredAtUnixMs),
    createdAt: new Date(raw.createdAtUnixMs),
  };
}

function pageSize(options: ListOptions, max: number): number {
  const size = options.pageSize ?? 0;
  if (!Number.isInteger(size) || size < 0 || size > max) invalid(`pageSize must be an integer from 1 to ${max}`);
  return size;
}

export async function createQueue(transport: QueueTransport, name: string): Promise<void> {
  await call(transport, "createQueue", { name });
}

export async function getQueue(transport: QueueTransport, name: string): Promise<QueueStats> {
  const response = await call(transport, "getQueue", { queue: name });
  return {
    ...toInfo(response.queue),
    ready: response.ready,
    delayed: response.delayed,
    inFlight: response.inFlight,
    deadLettered: response.deadLettered,
  };
}

export async function updateQueue(transport: QueueTransport, name: string, options: UpdateQueueOptions): Promise<QueueInfo> {
  const request: Record<string, unknown> = { queue: name };
  if (options.status !== undefined) {
    if (options.status !== "active" && options.status !== "paused") invalid('status must be "active" or "paused"');
    request.status = options.status;
  }
  if (options.maxAttempts !== undefined) {
    if (!Number.isInteger(options.maxAttempts) || options.maxAttempts < 1 || options.maxAttempts > 50) {
      invalid("maxAttempts must be an integer from 1 to 50");
    }
    request.maxAttempts = options.maxAttempts;
  }
  if (options.visibilityTimeoutSeconds !== undefined) {
    const seconds = options.visibilityTimeoutSeconds;
    if (!Number.isInteger(seconds) || seconds < 1 || seconds > 43_200) {
      invalid("visibilityTimeoutSeconds must be an integer from 1 to 43200");
    }
    request.visibilityTimeoutSeconds = seconds;
  }
  if (Object.keys(request).length === 1) invalid("update needs at least one option");
  return toInfo(await call(transport, "updateQueue", request));
}

export async function deleteQueue(transport: QueueTransport, name: string): Promise<void> {
  await call(transport, "deleteQueue", { queue: name });
}

export async function* listQueues(transport: QueueTransport, options: ListOptions = {}): AsyncGenerator<QueueInfo> {
  const size = pageSize(options, 100);
  let pageToken = "";
  do {
    const response = await call(transport, "listQueues", { pageSize: size, pageToken });
    for (const queue of response.queues) yield toInfo(queue);
    pageToken = response.nextPageToken;
  } while (pageToken);
}

export async function* listDeadLetters(transport: QueueTransport, name: string, options: ListOptions = {}): AsyncGenerator<DeadLetter> {
  const size = pageSize(options, 100);
  let pageToken = "";
  do {
    const response = await call(transport, "listDeadLetters", { queue: name, pageSize: size, pageToken });
    for (const message of response.messages) yield toDeadLetter(message);
    pageToken = response.nextPageToken;
  } while (pageToken);
}

export async function getDeadLetter<T = any>(transport: QueueTransport, name: string, messageId: string): Promise<DeadLetterWithData<T>> {
  requireMessageId(messageId);
  const response = await call(transport, "getDeadLetter", { queue: name, messageId });
  const letter = toDeadLetter(response.message);
  const body = Buffer.from(response.payload);
  let data: unknown;
  try {
    data = decode(body, letter.contentType);
  } catch {
    data = body;
  }
  return { ...letter, data: data as T, body };
}

/** Returns how many messages were redriven. */
export async function redrive(transport: QueueTransport, name: string, options: RedriveOptions): Promise<number> {
  let total = 0;
  if ("all" in options) {
    if (options.all !== true) invalid("redrive needs messageIds or all: true");
    for (;;) {
      const response = await call(transport, "redriveDeadLetters", { queue: name, all: true });
      total += response.redriven;
      if (!response.hasMore || response.redriven === 0) return total;
    }
  }
  if (!Array.isArray(options.messageIds) || options.messageIds.length === 0) invalid("redrive needs at least one message ID");
  options.messageIds.forEach(requireMessageId);
  for (let i = 0; i < options.messageIds.length; i += REDRIVE_CHUNK) {
    const messageIds = options.messageIds.slice(i, i + REDRIVE_CHUNK);
    total += (await call(transport, "redriveDeadLetters", { queue: name, messageIds })).redriven;
  }
  return total;
}

/** Returns "already_acked" when the message was acknowledged before. */
export async function ackMessage(transport: QueueTransport, name: string, messageId: string): Promise<"acked" | "already_acked"> {
  requireMessageId(messageId);
  return (await call(transport, "ackMessage", { queue: name, messageId })).state;
}

/** Returns false when the message is not in flight. */
export async function nackMessage(transport: QueueTransport, name: string, messageId: string, options: NackOptions = {}): Promise<boolean> {
  requireMessageId(messageId);
  const response = await call(transport, "nackMessage", {
    queue: name,
    messageId,
    retryable: options.retryable ?? true,
    errorCode: options.errorCode ?? "",
    errorMessage: options.errorMessage ?? "",
  });
  return response.accepted;
}

export async function extendMessageLease(transport: QueueTransport, name: string, messageId: string): Promise<LeaseResult> {
  requireMessageId(messageId);
  const response = await call(transport, "extendMessageLease", { queue: name, messageId });
  return { accepted: response.accepted, leaseUntil: new Date(response.leaseUntilUnixMs) };
}
