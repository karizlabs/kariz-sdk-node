import { randomUUID } from "node:crypto";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { Kariz, KarizError, NonRetryableError, type Message } from "../src";
import { QueueTransport as Transport } from "../src/services/queue/transport.js";

const url = process.env.KARIZ_TEST_URL;
const key = process.env.KARIZ_TEST_KEY;
const run = url && key ? describe : describe.skip;

run("against a real Queue", () => {
  let kariz: Kariz;
  let admin: Transport;
  const name = () => `sdk-${randomUUID().slice(0, 8)}`;
  const quiet = { onError: () => {} };

  beforeAll(() => {
    kariz = new Kariz({ apiKey: key!, url: url! });
    admin = new Transport(url!, key!);
  });

  afterAll(async () => {
    await kariz.close({ timeoutMs: 2000 });
    admin.close();
  });

  function waitFor<T>(check: () => T | undefined, ms = 15_000): Promise<T> {
    return new Promise((resolve, reject) => {
      const started = Date.now();
      const timer = setInterval(() => {
        const value = check();
        if (value !== undefined) {
          clearInterval(timer);
          resolve(value);
        } else if (Date.now() - started > ms) {
          clearInterval(timer);
          reject(new Error("timed out"));
        }
      }, 50);
    });
  }

  it("sends JSON and delivers it to a handler, then acknowledges", async () => {
    const queue = kariz.queue(name());
    const seen: Message[] = [];
    const worker = queue.consume((message) => void seen.push(message), quiet);
    const sent = await queue.send({ to: "user@example.com" }, { headers: { source: "test" } });
    expect(sent.duplicate).toBe(false);
    const message = await waitFor(() => seen[0]);
    expect(message.data).toEqual({ to: "user@example.com" });
    expect(message.id).toBe(sent.messageId);
    expect(message.attempt).toBe(1);
    expect(message.headers.source).toBe("test");
    await worker.close();
    const info = await admin.unary("getQueue", { queue: queue.name });
    expect(info.ready + info.inFlight + info.delayed + info.deadLettered).toBe(0);
  });

  it("treats the same messageId as a duplicate", async () => {
    const queue = kariz.queue(name());
    const first = await queue.send("a", { messageId: "order-42" });
    const again = await queue.send("a", { messageId: "order-42" });
    expect(first.duplicate).toBe(false);
    expect(again).toEqual({ messageId: "order-42", duplicate: true });
    await expect(queue.send("different", { messageId: "order-42" })).rejects.toMatchObject({ code: "already_exists" });
  });

  it("retries a message when the handler throws", async () => {
    const queue = kariz.queue(name());
    await admin.unary("createQueue", { name: queue.name });
    const attempts: number[] = [];
    const worker = queue.consume((message) => {
      attempts.push(message.attempt);
      if (message.attempt === 1) throw new Error("boom");
    }, quiet);
    await queue.send({ n: 1 });
    await waitFor(() => (attempts.length >= 2 ? attempts : undefined), 30_000);
    expect(attempts.slice(0, 2)).toEqual([1, 2]);
    await worker.close();
  }, 40_000);

  it("sends a NonRetryableError straight to the dead letters", async () => {
    const queue = kariz.queue(name());
    let calls = 0;
    const worker = queue.consume(() => {
      calls++;
      throw new NonRetryableError("bad input");
    }, quiet);
    const { messageId } = await queue.send({ n: 1 });
    await waitFor(() => (calls > 0 ? true : undefined));
    await new Promise((resolve) => setTimeout(resolve, 500));
    const dead = await admin.unary("getDeadLetter", { queue: queue.name, messageId });
    expect(dead.message.lastErrorCode).toBe("NonRetryableError");
    expect(dead.message.lastErrorMessage).toBe("bad input");
    expect(calls).toBe(1);
    await worker.close();
  });

  it("keeps the lease of a handler that runs longer than the visibility timeout", async () => {
    const queue = kariz.queue(name());
    await admin.unary("createQueue", { name: queue.name });
    await admin.unary("updateQueue", { queue: queue.name, visibilityTimeoutSeconds: 3 });
    let calls = 0;
    let done = false;
    const worker = queue.consume(
      async () => {
        calls++;
        await new Promise((resolve) => setTimeout(resolve, 9000));
        done = true;
      },
      { visibilityTimeoutSeconds: 3, ...quiet },
    );
    await queue.send({ slow: true });
    await waitFor(() => (done ? true : undefined), 20_000);
    await new Promise((resolve) => setTimeout(resolve, 4000));
    expect(calls).toBe(1);
    await worker.close();
  }, 40_000);

  it("settles by message ID and reconnects after the stream is lost", async () => {
    const queue = kariz.queue(name());
    const handled: string[] = [];
    let release!: () => void;
    const gate = new Promise<void>((resolve) => (release = resolve));
    const worker = queue.consume(async (message) => {
      handled.push(message.data.id);
      if (message.data.id === "first") await gate;
    }, quiet) as unknown as { stream?: { cancel(): void }; close(): Promise<void> };
    await queue.send({ id: "first" });
    await waitFor(() => (handled.length === 1 ? true : undefined));
    worker.stream!.cancel();
    await new Promise((resolve) => setTimeout(resolve, 300));
    release();
    await queue.send({ id: "second" });
    await waitFor(() => (handled.includes("second") ? true : undefined), 20_000);
    expect(handled).toEqual(["first", "second"]);
    await worker.close();
    const info = await admin.unary("getQueue", { queue: queue.name });
    expect(info.ready + info.inFlight + info.delayed + info.deadLettered).toBe(0);
  }, 40_000);

  it("close() waits for running handlers", async () => {
    const queue = kariz.queue(name());
    let finished = false;
    let started = false;
    const worker = queue.consume(async () => {
      started = true;
      await new Promise((resolve) => setTimeout(resolve, 1000));
      finished = true;
    }, quiet);
    await queue.send({ n: 1 });
    await waitFor(() => (started ? true : undefined));
    await worker.close();
    expect(finished).toBe(true);
    const info = await admin.unary("getQueue", { queue: queue.name });
    expect(info.ready + info.inFlight).toBe(0);
  });

  it("reports a wrong API key", async () => {
    const wrong = new Kariz({ apiKey: "krz_test_wrong", url: url! });
    await expect(wrong.queue(name()).send("x")).rejects.toSatisfy((e: unknown) => e instanceof KarizError && e.code === "permission_denied");
    await wrong.close();
  }, 15_000);
});
