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
      { visibilityTimeoutSeconds: 3, autoExtendLease: true, ...quiet },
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

  describe("management", () => {
    const settled = async (queue: ReturnType<Kariz["queue"]>) => {
      const info = await queue.info();
      return info.ready + info.inFlight + info.delayed + info.deadLettered;
    };

    it("creates, inspects, updates, pauses and resumes a queue", async () => {
      const queue = kariz.queue(name());
      await queue.create();
      await expect(queue.create()).rejects.toMatchObject({ code: "already_exists" });

      const info = await queue.info();
      expect(info).toMatchObject({ name: queue.name, status: "active", ready: 0, inFlight: 0 });
      expect(info.createdAt.getTime()).toBeGreaterThan(Date.now() - 60_000);

      const updated = await queue.update({ maxAttempts: 5, visibilityTimeoutSeconds: 120 });
      expect(updated).toMatchObject({ maxAttempts: 5, visibilityTimeoutSeconds: 120 });

      await queue.pause();
      expect((await queue.info()).status).toBe("paused");
      await expect(queue.send("x")).rejects.toMatchObject({ code: "failed_precondition" });
      await queue.resume();
      expect((await queue.info()).status).toBe("active");
      await queue.send("x");
      expect((await queue.info()).ready).toBe(1);

      await expect(queue.update({})).rejects.toMatchObject({ code: "invalid_argument" });
      await expect(queue.update({ maxAttempts: 99 })).rejects.toMatchObject({ code: "invalid_argument" });
    });

    it("lists queues across pages", async () => {
      const prefix = name();
      for (const suffix of ["a", "b", "c"]) await kariz.queue(`${prefix}-${suffix}`).create();
      const found: string[] = [];
      for await (const queue of kariz.queues({ pageSize: 2 })) {
        if (queue.name.startsWith(prefix)) found.push(queue.name);
      }
      expect(found.sort()).toEqual([`${prefix}-a`, `${prefix}-b`, `${prefix}-c`]);
    });

    it("lists, reads and redrives dead letters", async () => {
      const queue = kariz.queue(name());
      let failing = true;
      const handled: string[] = [];
      const worker = queue.consume(
        (message) => {
          handled.push(message.id);
          if (failing) throw new NonRetryableError("cannot handle this");
        },
        quiet,
      );
      await queue.send({ order: 1 }, { messageId: "order-1" });
      await queue.send("plain text", { messageId: "order-2" });
      await waitFor(() => (handled.length === 2 ? true : undefined));
      await new Promise((resolve) => setTimeout(resolve, 500));

      const letters: string[] = [];
      for await (const letter of queue.deadLetters({ pageSize: 1 })) letters.push(letter.messageId);
      expect(letters.sort()).toEqual(["order-1", "order-2"]);

      const one = await queue.deadLetter("order-1");
      expect(one).toMatchObject({ data: { order: 1 }, lastErrorCode: "NonRetryableError", lastErrorMessage: "cannot handle this", attemptCount: 1 });
      expect((await queue.deadLetter("order-2")).data).toBe("plain text");
      await expect(queue.deadLetter("missing")).rejects.toMatchObject({ code: "not_found" });

      failing = false;
      expect(await queue.redrive({ messageIds: ["order-1"] })).toBe(1);
      expect(await queue.redrive({ all: true })).toBe(1);
      await waitFor(() => (handled.length === 4 ? true : undefined));
      await new Promise((resolve) => setTimeout(resolve, 500));
      expect(await settled(queue)).toBe(0);
      await worker.close();
    }, 30_000);

    it("settles a message by its ID from outside the worker", async () => {
      const queue = kariz.queue(name());
      let release!: () => void;
      let releaseSecond!: () => void;
      const gates = [new Promise<void>((resolve) => (release = resolve)), new Promise<void>((resolve) => (releaseSecond = resolve))];
      let started = 0;
      const worker = queue.consume(async () => {
        await gates[started++];
      }, quiet);
      await queue.send("a", { messageId: "m-ack" });
      await waitFor(() => (started === 1 ? true : undefined));

      const lease = await queue.extendLease("m-ack");
      expect(lease.accepted).toBe(true);
      expect(lease.leaseUntil.getTime()).toBeGreaterThan(Date.now());
      expect(await queue.ack("m-ack")).toBe("acked");
      expect(await queue.ack("m-ack")).toBe("already_acked");
      expect(await queue.nack("m-ack")).toBe(false);
      release();

      await queue.send("b", { messageId: "m-nack" });
      await waitFor(() => (started === 2 ? true : undefined));
      expect(await queue.nack("m-nack", { retryable: false, errorCode: "manual", errorMessage: "stopped by hand" })).toBe(true);
      expect((await queue.deadLetter("m-nack")).lastErrorCode).toBe("manual");
      releaseSecond();
      await expect(queue.ack("missing")).rejects.toMatchObject({ code: "not_found" });
      await worker.close();
    });

    it("deletes a queue", async () => {
      const queue = kariz.queue(name());
      await queue.create();
      await queue.delete();
      const gone = await new Promise<boolean>((resolve) => {
        const started = Date.now();
        const poll = async () => {
          try {
            const info = await queue.info();
            if (info.status !== "deleting" && Date.now() - started > 15_000) return resolve(false);
          } catch (error) {
            if (error instanceof KarizError && error.code === "not_found") return resolve(true);
          }
          if (Date.now() - started > 15_000) return resolve(false);
          setTimeout(poll, 300);
        };
        void poll();
      });
      expect(gone).toBe(true);
    }, 30_000);
  });

  describe("manual control", () => {
    const stats = async (queue: ReturnType<Kariz["queue"]>) => admin.unary("getQueue", { queue: queue.name });
    const shortLease = async (queue: ReturnType<Kariz["queue"]>) => {
      await queue.create();
      await queue.update({ visibilityTimeoutSeconds: 2 });
    };

    it("keeps a message open after the handler returns, and acknowledges it from outside", async () => {
      const queue = kariz.queue(name());
      await shortLease(queue);
      const seen: string[] = [];
      const worker = queue.consume((message) => void seen.push(message.id), {
        autoAck: false,
        autoExtendLease: true,
        visibilityTimeoutSeconds: 2,
        ...quiet,
      });
      await queue.send("one", { messageId: "first" });
      await waitFor(() => (seen.length === 1 ? true : undefined));

      await new Promise((resolve) => setTimeout(resolve, 5500));
      expect(seen).toEqual(["first"]);
      expect((await stats(queue)).inFlight).toBe(1);

      expect(await queue.ack("first")).toBe("acked");
      await queue.send("two", { messageId: "second" });
      await waitFor(() => (seen.length === 2 ? true : undefined));
      expect(seen).toEqual(["first", "second"]);
      await queue.ack("second");
      await worker.close();
      expect((await stats(queue)).inFlight).toBe(0);
    }, 30_000);

    it("lets the handler keep the message and settle it later with message.ack()", async () => {
      const queue = kariz.queue(name());
      const kept: Message[] = [];
      const worker = queue.consume((message) => void kept.push(message), { autoAck: false, ...quiet });
      await queue.send("a");
      const message = await waitFor(() => kept[0]);
      await message.extendLease();
      await message.ack();
      await message.ack();
      await expect(message.nack()).rejects.toMatchObject({ code: "failed_precondition" });
      await new Promise((resolve) => setTimeout(resolve, 300));
      const info = await stats(queue);
      expect(info.ready + info.inFlight + info.deadLettered).toBe(0);
      await worker.close();
    });

    it("does not settle a message when the handler throws and autoAck is off", async () => {
      const queue = kariz.queue(name());
      await shortLease(queue);
      const attempts: number[] = [];
      const errors: string[] = [];
      const worker = queue.consume(
        (message) => {
          attempts.push(message.attempt);
          if (message.attempt === 1) throw new Error("boom");
          return message.ack();
        },
        { autoAck: false, visibilityTimeoutSeconds: 2, prefetch: 2, onError: (error) => void errors.push(error.message) },
      );
      await queue.send("a");
      await waitFor(() => (attempts.length === 1 ? true : undefined));
      expect((await stats(queue)).inFlight).toBe(1);
      expect(errors.some((text) => text.includes("stays open"))).toBe(true);
      await waitFor(() => (attempts.length === 2 ? true : undefined), 20_000);
      expect(attempts).toEqual([1, 2]);
      await worker.close();
    }, 30_000);

    it("honours message.nack() and message.ack() inside an automatic handler", async () => {
      const queue = kariz.queue(name());
      const errors: string[] = [];
      let calls = 0;
      const worker = queue.consume(
        async (message) => {
          calls++;
          if (message.data === "reject") await message.nack({ retryable: false, errorCode: "mine" });
          else {
            await message.ack();
            throw new Error("late failure");
          }
        },
        { onError: (error) => void errors.push(error.message) },
      );
      await queue.send("reject", { messageId: "r" });
      await queue.send("accept", { messageId: "a" });
      await waitFor(() => (calls === 2 ? true : undefined));
      await new Promise((resolve) => setTimeout(resolve, 600));
      expect((await queue.deadLetter("r")).lastErrorCode).toBe("mine");
      const info = await stats(queue);
      expect(info.deadLettered).toBe(1);
      expect(info.ready + info.inFlight).toBe(0);
      expect(calls).toBe(2);
      expect(errors).toContain("late failure");
      await worker.close();
    });

    it("does not renew the lease by default", async () => {
      const queue = kariz.queue(name());
      await shortLease(queue);
      const attempts: number[] = [];
      const worker = queue.consume(
        (message) => {
          attempts.push(message.attempt);
          if (message.attempt > 1) return message.ack();
        },
        { autoAck: false, visibilityTimeoutSeconds: 2, prefetch: 2, ...quiet },
      );
      await queue.send("a");
      await waitFor(() => (attempts.length === 2 ? true : undefined), 20_000);
      expect(attempts).toEqual([1, 2]);
      await worker.close();
    }, 30_000);
  });
});
