# @umadb/emmett

[UmaDB](https://umadb.io/) `EventStore` adapter and live event consumer for [Emmett](https://event-driven-io.github.io/emmett/) (`@event-driven-io/emmett`), with native support for Dynamic Consistency Boundaries (DCB).

Requires Node.js >= 20.

## Features

- **Drop-in Emmett `EventStore`:** Full support for `readStream`, `aggregateStream`, `appendToStream`, `streamExists`, `CommandHandler`, and all Emmett optimistic concurrency modes (`STREAM_DOES_NOT_EXIST`, `STREAM_EXISTS`, `NO_CONCURRENCY_CHECK`, and exact `bigint` versions).
- **Live Consumers & Projections:** `umaDbEventStoreConsumer` with `projector()`, `reactor()`, and `processor()` helpers, DCB query filtering, and automatic server-side checkpointing via UmaDB `TrackingInfo`—no separate checkpoint database required.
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

`umaDbEventStoreConsumer` subscribes to live events from UmaDB and persists each processor's checkpoint atomically in UmaDB using `TrackingInfo` (keyed by `processorId`), so restarts resume cleanly without reprocessing.

```typescript
import { umaDbEventStoreConsumer } from '@umadb/emmett';

const consumer = umaDbEventStoreConsumer({ eventStore });

consumer.projector<ShoppingCartEvent>({
  processorId: 'cart-totals',
  // Optional: filter server-side with an UmaDB DCB query
  query: { items: [{ types: ['ProductItemAdded'] }] },
  eachMessage: async (event) => {
    console.log(
      `[${event.metadata.globalPosition}] ${event.metadata.streamName}:`,
      event.data,
    );
  },
});

// Start processing in the background
const running = consumer.start();

// Later, shut down gracefully (or use `await using consumer = ...`)
await consumer.stop();
await running;
```

### Processor Options (`UmaDbEventProcessorOptions`)

| Option | Type | Default | Description |
|---|---|---|---|
| `processorId` | `string` | *(required)* | Unique processor ID, also used as the UmaDB `TrackingInfo.source` checkpoint key. |
| `query` | `Query` | `undefined` | Optional UmaDB query to filter events by types and/or tags. |
| `startFrom` | `'start' \| 'end' \| bigint` | `'start'` | Starting position when no checkpoint exists yet. |
| `storeCheckpoints` | `boolean` | `true` | Load and save checkpoints automatically via UmaDB `TrackingInfo`. |
| `eachMessage` | `(event, ctx) => Promise<void> \| void` | `undefined` | Handle one event at a time. |
| `eachBatch` | `(events, ctx) => Promise<void> \| void` | `undefined` | Handle a batch of events. |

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
