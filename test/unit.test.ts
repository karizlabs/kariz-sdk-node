import { describe, expect, it } from "vitest";
import { decode, encode } from "../src/services/queue/codec.js";
import { isRoutineDisconnect } from "../src/services/queue/consumer.js";
import { Kariz, KarizError } from "../src";
import { parseTarget } from "../src/transport.js";

describe("codec", () => {
  it("round-trips JSON, text and bytes", () => {
    const json = encode({ to: "a@b.c" });
    expect(json.contentType).toBe("application/json");
    expect(decode(json.payload, json.contentType)).toEqual({ to: "a@b.c" });

    const text = encode("hello");
    expect(decode(text.payload, text.contentType)).toBe("hello");

    const bytes = encode(new Uint8Array([1, 2, 3]));
    expect(decode(bytes.payload, bytes.contentType)).toEqual(Buffer.from([1, 2, 3]));
  });

  it("rejects data that is not JSON-serializable or too large", () => {
    expect(() => encode(undefined)).toThrow(KarizError);
    const circular: Record<string, unknown> = {};
    circular.self = circular;
    expect(() => encode(circular)).toThrow(KarizError);
    expect(() => encode(Buffer.alloc(5_000_001))).toThrow(/payload/);
  });
});

describe("parseTarget", () => {
  it("uses TLS except for local addresses", () => {
    expect(parseTarget("kariz.net:443")).toEqual({ target: "kariz.net:443", secure: true });
    expect(parseTarget("kariz.net")).toEqual({ target: "kariz.net:443", secure: true });
    expect(parseTarget("localhost:3002")).toEqual({ target: "localhost:3002", secure: false });
    expect(parseTarget("https://localhost:3002/")).toEqual({ target: "localhost:3002", secure: true });
    expect(parseTarget("http://example.com")).toEqual({ target: "example.com:80", secure: false });
  });
});

describe("Kariz", () => {
  it("requires an API key and a valid queue name", () => {
    const saved = process.env.KARIZ_API_KEY;
    delete process.env.KARIZ_API_KEY;
    expect(() => new Kariz()).toThrow(/apiKey/);
    const kariz = new Kariz({ apiKey: "krz_test", url: "localhost:1" });
    expect(() => kariz.queue("bad name")).toThrow(KarizError);
    expect(() => kariz.queue("welcome-emails")).not.toThrow();
    if (saved) process.env.KARIZ_API_KEY = saved;
  });
});

describe("isRoutineDisconnect", () => {
  it("is quiet only for a connection that lived a while and dropped", () => {
    expect(isRoutineDisconnect("unavailable", 3_600_000)).toBe(true);
    expect(isRoutineDisconnect("unknown", 20_000)).toBe(true);
    expect(isRoutineDisconnect("unavailable", 500)).toBe(false);
    expect(isRoutineDisconnect("permission_denied", 3_600_000)).toBe(false);
    expect(isRoutineDisconnect("invalid_argument", 3_600_000)).toBe(false);
  });
});

describe("queue management validation", () => {
  const queue = new Kariz({ apiKey: "krz_test", url: "localhost:1" }).queue("checks");

  it("rejects bad arguments before any request is made", async () => {
    await expect(queue.update({})).rejects.toMatchObject({ code: "invalid_argument" });
    await expect(queue.update({ maxAttempts: 0 })).rejects.toMatchObject({ code: "invalid_argument" });
    await expect(queue.update({ visibilityTimeoutSeconds: 43_201 })).rejects.toMatchObject({ code: "invalid_argument" });
    await expect(queue.update({ status: "deleting" as never })).rejects.toMatchObject({ code: "invalid_argument" });
    await expect(queue.redrive({ messageIds: [] })).rejects.toMatchObject({ code: "invalid_argument" });
    await expect(queue.ack("")).rejects.toMatchObject({ code: "invalid_argument" });
    await expect(queue.deadLetter("x".repeat(256))).rejects.toMatchObject({ code: "invalid_argument" });
    await expect(queue.deadLetters({ pageSize: 101 }).next()).rejects.toMatchObject({ code: "invalid_argument" });
  });
});
