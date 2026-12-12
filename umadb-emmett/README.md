# @umadb/emmett

[UmaDB](https://umadb.io/) `EventStore` adapter and live event consumer for [Emmett](https://event-driven-io.github.io/emmett/) (`@event-driven-io/emmett`), with native support for Dynamic Consistency Boundaries (DCB).

Requires Node.js >= 20.

## Features

- **Drop-in Emmett `EventStore`:** Full support for `readStream`, `aggregateStream`, `appendToStream`, `streamExists`, `CommandHandler`, and all Emmett optimistic concurrency modes (`STREAM_DOES_NOT_EXIST`, `STREAM_EXISTS`, `NO_CONCURRENCY_CHECK`, and exact `bigint` versions).
- **Subscriptions, Projectors & Atomic Policies:** Direct `eventStore.subscribe()` returning deserialized Emmett `ReadEvent`s, plus `umaDbEventStoreConsumer` with `projector()`, `policy()`, and custom `processor()` support—enabling both read-model projections and atomic exactly-once upstream-to-downstream event processing via UmaDB `TrackingInfo`.
- **Native DCB Extensions:** Graduate from single-stream aggregates to multi-entity Dynamic Consistency Boundaries on the same store using `extractTags`, `aggregateBoundary()`, and `appendToBoundary()`.
- **Zero-Docker Testing:** `@umadb/emmett/testing` provides `withUmaDbEventStore()` backed by UmaDB's embedded Rust server for fast, isolated integration tests.

## Installation

Install `@umadb/emmett` alongside its peer dependencies `@event-driven-io/emmett` and `umadb`:

```bash
npm install @umadb/emmett @event-driven-io/emmett umadb
```

Or with `pnpm` / `yarn`:

```bash
pnpm add @umadb/emmett @event-driven-io/emmett umadb
yarn add @umadb/emmett @event-driven-io/emmett umadb
```

## Quick Start

Start a local UmaDB server (included with the `umadb` package):

```bash
npx umadb
```

Connect the Emmett event store and use it with Emmett's `CommandHandler`:

```typescript
import { CommandHandler, type Event } from '@event-driven-io/emmett';
import { connectUmaDbEventStore } from '@umadb/emmett';

type ShoppingCartEvent =
    | Event<'ProductItemAdded', { productId: string; quantity: number }>
    | Event<'ShoppingCartConfirmed', { confirmedAt: string }>;

type ShoppingCartState = {
    items: Record<string, number>;
    confirmed: boolean;
};

const initialState = (): ShoppingCartState => ({ items: {}, confirmed: false });

const evolve = (state: ShoppingCartState, event: ShoppingCartEvent): ShoppingCartState => {
    switch (event.type) {
        case 'ProductItemAdded':
            return {
                ...state,
                items: {
                    ...state.items,
                    [event.data.productId]:
                        (state.items[event.data.productId] ?? 0) + event.data.quantity,
                },
            };
        case 'ShoppingCartConfirmed':
            return { ...state, confirmed: true };
    }
};

const handle = CommandHandler({ evolve, initialState });

const eventStore = await connectUmaDbEventStore('http://localhost:50051');

await handle(eventStore, 'cart-123', () => ({
    type: 'ProductItemAdded',
    data: { productId: 'shoes', quantity: 2 },
}));

const { state, currentStreamVersion } = await eventStore.aggregateStream('cart-123', {
    evolve,
    initialState,
});

console.log(state, currentStreamVersion);
eventStore.close();
```

If you already manage an UmaDB `Client` instance, pass it directly to `getUmaDbEventStore(client, options)`.

## How Emmett Streams Map to UmaDB

- **Stream names → tags:** Each Emmett `streamName` (e.g. `'cart-123'`) is stored as an UmaDB tag (`stream:cart-123` by default, configurable via `streamTagPrefix`).
- **Stream versions → global positions (`bigint`):** Each event's `streamPosition` and `globalPosition` use UmaDB's 64-bit sequence position (`bigint`), with `0n` (`UMA_DB_EMPTY_STREAM_VERSION`) representing an empty stream.
- **Optimistic concurrency:** `appendToStream` enforces Emmett's `expectedStreamVersion` using UmaDB's atomic `AppendCondition` and translates `IntegrityError` into Emmett's `ExpectedVersionConflictError`.

### Store Options (`UmaDbEventStoreOptions`)

| Option | Type | Default | Description |
|---|---|---|---|
| `streamTagPrefix` | `string` | `'stream:'` | Prefix used when mapping `streamName` to an UmaDB tag. |
| `extractTags` | `(event, streamName) => string[]` | `undefined` | Optional hook to attach additional DCB tags to events written via `appendToStream`. |
| `strictVersionCheck` | `boolean` | `true` | Verifies exact stream version equality before appending (catches caller-supplied versions ahead of the stream head). Set to `false` for single-RPC appends when versions always come from `readStream` / `aggregateStream`. |

## Subscriptions & Consumers

### Direct Subscriptions

Use `eventStore.subscribe()` to stream live deserialized Emmett `ReadEvent`s directly (each carrying `metadata.globalPosition` and `metadata.streamName`):

```typescript
await using sub = await eventStore.subscribe<ShoppingCartEvent>({
  query: { items: [{ types: ['ProductItemAdded'] }] },
});

for await (const event of sub) {
  console.log(event.metadata.globalPosition, event.metadata.streamName, event.data);
  break;
}
```

### Consumer, Projectors & Atomic Policies

Following Emmett's **Consumer / Processor** separation, `umaDbEventStoreConsumer` handles event delivery from an upstream `UmaDbEventStore`, while each processor owns its own checkpointing:

- **`projector()` (`umaDbProjector`)** — for read models or side effects. Optionally stores checkpoints in `checkpointStore` (defaults to the upstream `eventStore`), or set `storeCheckpoints: false` if your read model manages its own checkpoints.
- **`policy()` (`umaDbPolicy`)** — for UmaDB's **atomic exactly-once** event processing. Reads its checkpoint from `downstream.client.getTrackingInfo(source)` and atomically appends newly generated events *alongside* `trackingInfo` into `downstream` (which can be a separate UmaDB instance or the same one).
- **`processor()`** — register any custom `UmaDbEventProcessor` implementing `start()` and `handle()`.

```typescript
import { umaDbEventStoreConsumer } from '@umadb/emmett';

const consumer = umaDbEventStoreConsumer({ eventStore: upstream });

// 1. Read-model projection
consumer.projector<ShoppingCartEvent>({
    processorId: 'cart-totals',
    query: { items: [{ types: ['ProductItemAdded'] }] },
    eachMessage: async (event) => {
        console.log(
            `[${event.metadata.globalPosition}] ${event.metadata.streamName}:`,
            event.data,
        );
    },
});

// 2. Atomic exactly-once policy (upstream UmaDB -> downstream UmaDB)
consumer.policy<ShoppingCartEvent, BillingEvent>({
    processorId: 'billing-policy',
    source: 'carts-upstream',
    downstream,
    handle: (event) => {
        if (event.type === 'ShoppingCartConfirmed') {
            return {
                streamName: `invoice-${event.metadata.streamName}`,
                events: [{ type: 'InvoiceIssued', data: { cartId: event.metadata.streamName } }],
            };
        }
    },
});

// Start processing in the background
const running = consumer.start();

// Later, shut down gracefully (or use `await using consumer = ...`)
await consumer.stop();
await running;
```

You can also pass `trackingInfo` directly to `appendToStream()` or `appendToBoundary()` when sinking events from any external upstream source into UmaDB.

### Projector Options (`UmaDbProjectorOptions`)

| Option | Type | Default | Description |
|---|---|---|---|
| `processorId` | `string` | *(required)* | Unique processor ID, also used as the UmaDB `TrackingInfo.source` checkpoint key. |
| `query` | `Query` | `undefined` | Optional UmaDB query to filter events by types and/or tags. |
| `startFrom` | `'start' \| 'end' \| bigint` | `'start'` | Starting position when no checkpoint exists yet. |
| `storeCheckpoints` | `boolean` | `true` | Load and save checkpoints automatically via UmaDB `TrackingInfo`. |
| `checkpointStore` | `UmaDbEventStore` | upstream `eventStore` | UmaDB store used to read/write checkpoints when `storeCheckpoints` is `true`. |
| `eachMessage` | `(event, ctx) => Promise<void> \| void` | `undefined` | Handle one event at a time. |
| `eachBatch` | `(events, ctx) => Promise<void> \| void` | `undefined` | Handle a batch of events. |

### Policy Options (`UmaDbPolicyOptions`)

| Option | Type | Default | Description |
|---|---|---|---|
| `processorId` | `string` | *(required)* | Unique processor ID. |
| `source` | `string` | `processorId` | Upstream source name recorded in UmaDB `TrackingInfo.source`. |
| `query` | `Query` | `undefined` | Optional UmaDB query to filter upstream events by types and/or tags. |
| `startFrom` | `'start' \| 'end' \| bigint` | `'start'` | Starting position when no checkpoint exists yet. |
| `downstream` | `UmaDbEventStore` | upstream `eventStore` | Downstream UmaDB store where generated events and `TrackingInfo` are committed atomically. |
| `handle` | `(event, ctx) => PolicyOutput \| Promise<PolicyOutput>` | *(required)* | Returns `{ streamName, events }` or `{ events, tags, boundary, after }` to append atomically (or `void`/`null` to advance the checkpoint without writing events). |


## Dynamic Consistency Boundaries (DCB)

Use `extractTags` alongside `aggregateBoundary()` and `appendToBoundary()` to enforce invariants across multiple entities without being limited to a single stream:

```typescript
const boundary = { items: [{ tags: ['course:101'] }] };

const { state, lastKnownPosition } = await eventStore.aggregateBoundary(boundary, {
  initialState: () => ({ capacity: 0, enrolled: 0 }),
  evolve: (s, ev) => {
    if (ev.type === 'CourseCreated') return { ...s, capacity: ev.data.capacity };
    return { ...s, enrolled: s.enrolled + 1 };
  },
});

if (state.enrolled < state.capacity) {
  await eventStore.appendToBoundary(
    [{ type: 'StudentEnrolled', data: { courseId: '101', studentId: 's-1' } }],
    {
      tags: ['course:101', 'student:s-1'],
      boundary,
      after: lastKnownPosition,
    },
  );
}
```

## Testing

Import `withUmaDbEventStore` from `@umadb/emmett/testing` to run isolated tests against a temporary embedded UmaDB server (no Docker or external server needed):

```typescript
import { describe, expect, it } from 'vitest';
import { withUmaDbEventStore } from '@umadb/emmett/testing';

describe('ShoppingCart', () => {
  it('appends and reads events', async () => {
    await withUmaDbEventStore(async (eventStore) => {
      await eventStore.appendToStream('cart-1', [
        { type: 'ProductItemAdded', data: { productId: 'shoes', quantity: 1 } },
      ]);

      const { events } = await eventStore.readStream('cart-1');
      expect(events).toHaveLength(1);
    });
  });
});
```

## License

Licensed under either of:

- Apache License, Version 2.0 ([LICENSE-APACHE](../LICENSE-APACHE))
- MIT license ([LICENSE-MIT](../LICENSE-MIT))

at your option.
