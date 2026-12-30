# kariz-sdk-node

The official KARIZ Queue client for Node.js. Publish messages, run workers, manage queues, and inspect or redrive dead letters.

- **Node.js:** 18 or newer
- **Transport:** gRPC with TLS; local endpoints use insecure gRPC
- **Delivery:** at least once, with retries and dead-letter support

## Install

```sh
npm install @kariz/sdk
```

## Quick start

Create a queue in KARIZ or with `queue.create()` (requires the `queue:create` scope), then publish and consume:

```ts
import { Kariz } from "@kariz/sdk";

const kariz = new Kariz({ apiKey: "YOUR_KARIZ_API_KEY" });
const queue = kariz.queue("welcome-emails");

await queue.send({
  to: "user@example.com",
  template: "welcome",
});

const worker = queue.consume(async (message) => {
  await sendEmail(message.data);
}, { prefetch: 10 });

// During shutdown:
await worker.close();
await kariz.close();
```

Replace the placeholder with your API key; never commit a real key to source control. `sendEmail` represents your application code. The queue must exist before publishing or consuming.

## Authentication

Create an API key and configure its permissions in the KARIZ platform, then pass that key to the SDK constructor. The SDK does not create API keys or configure permissions. Assign the scopes your application needs:

| Operation | Scope |
| --- | --- |
| Publish messages | `queue:publish` |
| Consume messages and settle by ID | `queue:consume` |
| Create a queue | `queue:create` |
| Manage queues and dead letters | `queue:manage` |

## Publishing messages

`send` accepts JSON values, strings, or `Buffer`s:

```ts
const result = await queue.send(
  { orderId: "order-42" },
  {
    messageId: "order-42", // Stable ID makes application-level retries idempotent
    groupId: "customer-7", // Messages in a group are delivered one at a time, in order
    delaySeconds: 60, // Or use scheduledAt: new Date(...)
    maxAttempts: 5,
    headers: { source: "web" },
  },
);

console.log(result.messageId, result.duplicate);
```

If omitted, `messageId` is generated automatically. The SDK also retries transient publish failures using the same ID.

## Consuming messages

Returning from a handler acknowledges the message. Throwing retries it; after the queue's maximum attempts, it moves to dead letters. Throw `NonRetryableError` to skip retries:

```ts
import { NonRetryableError } from "@kariz/sdk";

const worker = queue.consume(async (message) => {
  if (!message.data.email) {
    throw new NonRetryableError("email is required");
  }

  await sendEmail(message.data);
}, {
  prefetch: 10,
  onError: (error) => console.error(error),
});
```

Delivery is **at least once**: a message can be delivered more than once, so make handlers safe to repeat. Use `message.id` and `message.attempt` to help identify deliveries.

### Lease renewal

Automatic lease renewal is **off by default**. Enable it for handlers that can run longer than the queue's configured visibility timeout:

```ts
const worker = queue.consume(async (message) => {
  await sendEmail(message.data);
}, {
  autoExtendLease: true,
  leaseDurationSeconds: 60,
});
```

`leaseDurationSeconds` tells the consumer when to schedule renewals; it should match the queue's `visibilityTimeoutSeconds`. Set it to the queue's actual value when that value is not 60 seconds. Without renewal, a long-running handler may still be running when its message is delivered again.

### Manual acknowledgement

Set `autoAck: false` to settle messages yourself. A successful or failed handler is not automatically acknowledged or rejected:

```ts
const worker = queue.consume(async (message) => {
  await doWork(message.data);
  await message.ack();
  // Or: await message.nack({ retryable: false, errorCode: "bad_input" });
}, { autoAck: false });
```

Use `message.extendLease()` to extend a message's lease once. To renew it automatically until settlement, also set `autoExtendLease: true`. An unsettled message uses a `prefetch` slot; if its lease expires, it can be delivered again. `worker.close()` does not wait for messages left open.

The message methods are also available with the default `autoAck` behavior. Calling `ack()` twice is harmless. If settlement is performed from another process, use the message ID:

```ts
await queue.ack(messageId);
await queue.nack(messageId, { retryable: false, errorCode: "invalid_message" });
await queue.extendLease(messageId);
```

Acknowledging by ID can settle a message even after its lease expires and it is delivered elsewhere. Make processing idempotent to avoid unwanted effects.

## Queue management

Queue information, updates, pause/resume, deletion, and dead-letter operations require `queue:manage`. Creating a queue requires `queue:create`.

```ts
const queue = kariz.queue("welcome-emails");

await queue.create(); // Fails with already_exists if the queue exists
const stats = await queue.info();
await queue.update({ maxAttempts: 5, visibilityTimeoutSeconds: 120 });
await queue.pause();
await queue.resume();
await queue.delete(); // Deletion completes in the background

for await (const item of kariz.queues()) {
  console.log(item.name, item.status);
}
```

`maxAttempts` (1–50) is the number of delivery attempts before a message moves to dead letters. `visibilityTimeoutSeconds` (1–43200) is how long a delivered message is hidden from other workers. Queue updates apply to messages and deliveries made after the change.

### Dead letters

Inspect dead-lettered messages and redrive them for another set of attempts:

```ts
for await (const dead of queue.deadLetters()) {
  console.log(dead.messageId, dead.lastErrorMessage);
}

const dead = await queue.deadLetter("order-42"); // Includes the message data
await queue.redrive({ messageIds: ["order-42"] }); // Or { all: true }
```

## Errors

Errors are `KarizError` instances with a `code`, such as `permission_denied`, `invalid_argument`, `already_exists`, `payload_too_large`, `unavailable`, or `timeout`.

## License

This package is licensed under the [Apache License, Version 2.0](./LICENSE).

## Links

- [KARIZ](https://kariz.net)
- [NPM package](https://www.npmjs.com/package/@kariz/sdk)
- [Source code](https://github.com/karizlabs/kariz-sdk-node)
