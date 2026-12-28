import { createConnection, createServer, type Socket } from "node:net";
import { expect, it } from "vitest";
import { Kariz } from "../src/index";

const url = process.env.KARIZ_TEST_URL;
const key = process.env.KARIZ_TEST_KEY;
const sleep = (ms: number) => new Promise((done) => setTimeout(done, ms));

it.skipIf(!url?.startsWith("localhost") || !key)("keeps the ack when the connection drops", async () => {
  const [host, port] = url!.split(":") as [string, string];
  let sockets: Socket[] = [];
  const proxy = createServer((client) => {
    const upstream = createConnection({ host, port: Number(port) });
    for (const socket of [client, upstream]) socket.on("error", () => {});
    client.pipe(upstream).pipe(client);
    sockets.push(client, upstream);
  });
  await new Promise<void>((done) => proxy.listen(0, done));
  const kariz = new Kariz({ apiKey: key!, url: `localhost:${(proxy.address() as { port: number }).port}` });
  const queue = kariz.queue(`node-drop-${Date.now()}`);
  await queue.create();
  await queue.send(1);
  const seen: string[] = [];
  queue.consume(async (message) => {
    seen.push(message.id);
    if (seen.length === 1) {
      for (const socket of sockets) socket.destroy();
      sockets = [];
    }
  });
  await sleep(5000);
  await queue.send(2);
  await sleep(3000);
  const info = await queue.info();
  expect(info.inFlight).toBe(0);
  expect(info.ready).toBe(0);
  expect(new Set(seen).size).toBe(2);
  await kariz.close();
  proxy.close();
}, 30000);
