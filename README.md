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
- While a handler runs, its lease is renewed automatically. If you changed the queue's visibility timeout from the default 60 seconds, pass `visibilityTimeoutSeconds` too.
- A lost connection is reopened automatically, and an idle connection that a proxy closed is reopened silently. `onError` receives real problems (a refused key, a server that cannot be reached); it defaults to `console.error`.
- `worker.close()` waits for running handlers (30 seconds by default), then disconnects. `kariz.close()` does this for all workers.

`message.data` is parsed JSON, a string for text, or a `Buffer`. `message.body` is always the raw `Buffer`.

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
