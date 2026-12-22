# @kariz/sdk

KARIZ SDK for Node.js 18+. Today it covers **Queue**.

```sh
npm install @kariz/sdk
```

## Send

```ts
import { Kariz } from "@kariz/sdk";

const kariz = new Kariz({ apiKey: process.env.KARIZ_API_KEY });

await kariz.queue("welcome-emails").send({
  to: "user@example.com",
  template: "welcome",
});
```

The API key can also come from the `KARIZ_API_KEY` environment variable. It needs `queue:publish` to send, `queue:consume` to receive, and `queue:create` if the queue does not exist yet.

`send` accepts JSON, a string, or a `Buffer` (up to 5 MB) and takes options:

```ts
await queue.send(data, {
  messageId: "order-42",      // sending it again is a no-op
  groupId: "customer-7",      // same group: one at a time, in order
  delaySeconds: 60,           // or scheduledAt: new Date(...)
  maxAttempts: 5,
  headers: { source: "web" },
});
```

Every send gets a random `messageId` when you do not pass one, so a retry after a network error never creates a duplicate.

## Receive

```ts
const worker = kariz.queue("welcome-emails").consume(async (message) => {
  await sendEmail(message.data);
}, { prefetch: 10 });

process.on("SIGTERM", () => worker.close());
```

- Return normally and the message is acknowledged. Throw and it is retried; after its maximum attempts it goes to the dead letters.
- Throw `NonRetryableError` to skip the retries.
- `prefetch` (default 1) is how many messages are handled at the same time.
- Delivery is **at least once**: a message can arrive twice, so make handlers safe to repeat. `message.id` and `message.attempt` help.
- Lease renewal is off by default. Set `autoExtendLease: true` for handlers that can run longer than the queue's visibility timeout; if that timeout is not 60 seconds, pass it as `leaseDurationSeconds` to `consume`.
- A lost connection is reopened automatically, and an idle connection that a proxy closed is reopened silently. `onError` receives real problems (a refused key, a server that cannot be reached); it defaults to `console.error`.
- `worker.close()` waits for running handlers (30 seconds by default), then disconnects. `kariz.close()` does this for all workers.

### Settle messages yourself

By default the SDK acknowledges on return and gives the message back on a throw. To take over, turn `autoAck` off:

```ts
queue.consume(async (message) => {
  await message.extendLease();      // one more visibility timeout
  await doWork(message.data);
  await message.ack();
  // or: await message.nack({ retryable: false, errorCode: "bad_input", errorMessage: "..." });
}, { autoAck: false });
```

- With `autoAck: false` the SDK never acknowledges or gives a message back for you, not even when the handler throws (the error goes to `onError`). The message methods work in the default mode too, and calling `ack()` twice is harmless.
- You do not have to settle inside the handler. Keep the `message` and call `message.ack()` later, or settle from any process with just the ID: `queue.ack(message.id)`.
- Lease renewal is off by default. Set `autoExtendLease: true` to keep renewing an open message until it is settled; otherwise it returns to the queue when its lease expires. If the handler throws with `autoAck: false`, or the worker stops, renewals stop and the message returns after its lease runs out.
- An open message uses one of the `prefetch` slots. The slot is freed when the message is settled, also from another process.
- `worker.close()` does not wait for messages you left open.
- Settling by ID acknowledges the message even if its lease already ran out and someone else has it, so make handlers safe to repeat.

`message.data` is parsed JSON, a string for text, or a `Buffer`. `message.body` is always the raw `Buffer`.

## Manage queues

These need an API key with `queue:manage` (`ack`, `nack` and `extendLease` need `queue:consume`).

```ts
const queue = kariz.queue("welcome-emails");

await queue.create();                 // fails with already_exists if the name is taken
const info = await queue.info();      // status plus ready, delayed, inFlight, deadLettered
await queue.update({ maxAttempts: 5, visibilityTimeoutSeconds: 120 });
await queue.pause();                  // nothing is delivered and send() fails; messages stay
await queue.resume();
await queue.delete();                 // finishes in the background

for await (const q of kariz.queues()) console.log(q.name, q.status);
```

`maxAttempts` (1 to 50) is the number of tries before a message goes to the dead letters, and `visibilityTimeoutSeconds` (1 to 43200) is how long a delivered message is hidden from others. Each applies to messages and deliveries made after the change. If you change the visibility timeout and enable automatic lease renewal, pass the same value as `leaseDurationSeconds` to `consume`.

### Dead letters

```ts
for await (const dead of queue.deadLetters()) {
  console.log(dead.messageId, dead.lastErrorMessage);
}
const one = await queue.deadLetter("order-42");        // includes data
await queue.redrive({ messageIds: ["order-42"] });     // or { all: true }; returns the count
```

### Settle by message ID

From any process, with no open consumer:

```ts
await queue.ack("order-42");                           // "acked" or "already_acked"
await queue.nack("order-42", { retryable: false });    // false if it is not in flight
await queue.extendLease("order-42");
```

## Errors

Failures are `KarizError` with a `code`: `permission_denied` (also for a wrong or revoked key), `invalid_argument`, `already_exists` (same `messageId`, different content), `payload_too_large`, `unavailable`, `timeout`, and others.

## Testing locally

```sh
KARIZ_URL=localhost:3002 KARIZ_API_KEY=krz_test_... node app.js
```

Local addresses use plain gRPC; everything else uses TLS. `KARIZ_QUEUE_URL` remains supported as a legacy fallback.

## Development

Development tooling follows Vitest's Node.js engine requirement (currently Node 20, 22, or 24+). The published SDK supports Node.js 18 or newer.

```sh
npm install
npm test                      # unit tests
KARIZ_TEST_URL=localhost:3002 KARIZ_TEST_KEY=krz_test_... npm test   # plus tests against a running Queue
npm run generate              # after changing proto/queue/v1/queue.proto (copy it from kariz-queue first)
```

### Adding a service

Shared gRPC setup, authentication metadata, deadlines, and error mapping live in `src/transport.ts`. Keep each service's implementation and generated protocol descriptor under its own `src/services/<service>` and `proto/<service>/v1` directories; `src/services/queue` is the current example. Service-specific transports reuse the shared `RpcTransport`, and the service API is exposed through `Kariz`.
