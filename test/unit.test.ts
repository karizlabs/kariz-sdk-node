import { describe, expect, it } from "vitest";
import { decode, encode } from "../src/codec.js";
import { KarizError } from "../src/errors.js";
import { Kariz } from "../src/index.js";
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
