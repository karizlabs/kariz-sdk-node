import { status } from "@grpc/grpc-js";

export type KarizErrorCode =
  | "unauthenticated"
  | "permission_denied"
  | "invalid_argument"
  | "not_found"
  | "already_exists"
  | "failed_precondition"
  | "resource_exhausted"
  | "unavailable"
  | "timeout"
  | "payload_too_large"
  | "closed"
  | "unknown";

export class KarizError extends Error {
  readonly code: KarizErrorCode;

  constructor(code: KarizErrorCode, message: string, options?: { cause?: unknown }) {
    super(message, options);
    this.name = "KarizError";
    this.code = code;
  }
}

/** Throw this from a handler to send the message to the dead-letter state without retries. */
export class NonRetryableError extends Error {
  constructor(message: string, options?: { cause?: unknown }) {
    super(message, options);
    this.name = "NonRetryableError";
  }
}

const codes: Partial<Record<number, KarizErrorCode>> = {
  [status.UNAUTHENTICATED]: "unauthenticated",
  [status.PERMISSION_DENIED]: "permission_denied",
  [status.INVALID_ARGUMENT]: "invalid_argument",
  [status.NOT_FOUND]: "not_found",
  [status.ALREADY_EXISTS]: "already_exists",
  [status.FAILED_PRECONDITION]: "failed_precondition",
  [status.RESOURCE_EXHAUSTED]: "resource_exhausted",
  [status.UNAVAILABLE]: "unavailable",
  [status.DEADLINE_EXCEEDED]: "timeout",
};

export function fromGrpc(error: unknown): KarizError {
  if (error instanceof KarizError) return error;
  const e = error as { code?: number; details?: string; message?: string };
  const code = (typeof e.code === "number" && codes[e.code]) || "unknown";
  return new KarizError(code, e.details || e.message || "request failed", { cause: error });
}
