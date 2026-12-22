import { KarizError } from "../../errors.js";

export const MAX_PAYLOAD_BYTES = 5_000_000;

export interface Encoded {
  payload: Buffer;
  contentType: string;
}

export function encode(data: unknown): Encoded {
  let encoded: Encoded;
  if (typeof data === "string") {
    encoded = { payload: Buffer.from(data, "utf8"), contentType: "text/plain; charset=utf-8" };
  } else if (Buffer.isBuffer(data)) {
    encoded = { payload: data, contentType: "application/octet-stream" };
  } else if (data instanceof Uint8Array) {
    encoded = { payload: Buffer.from(data.buffer, data.byteOffset, data.byteLength), contentType: "application/octet-stream" };
  } else {
    let json: string | undefined;
    try {
      json = JSON.stringify(data);
    } catch (error) {
      throw new KarizError("invalid_argument", "data cannot be converted to JSON", { cause: error });
    }
    if (json === undefined) throw new KarizError("invalid_argument", "data cannot be converted to JSON");
    encoded = { payload: Buffer.from(json, "utf8"), contentType: "application/json" };
  }
  if (encoded.payload.length > MAX_PAYLOAD_BYTES) {
    throw new KarizError("payload_too_large", `payload is ${encoded.payload.length} bytes, the limit is ${MAX_PAYLOAD_BYTES}`);
  }
  return encoded;
}

export function decode(payload: Buffer, contentType: string): unknown {
  const type = contentType.split(";")[0]?.trim().toLowerCase() ?? "";
  if (type === "application/json" || type.endsWith("+json")) return JSON.parse(payload.toString("utf8"));
  if (type.startsWith("text/")) return payload.toString("utf8");
  return payload;
}
