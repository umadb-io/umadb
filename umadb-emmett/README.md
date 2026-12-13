# @umadb/emmett

[UmaDB](https://umadb.io/) `EventStore` adapter and live event consumer for [Emmett](https://event-driven-io.github.io/emmett/) (`@event-driven-io/emmett`), with native support for Dynamic Consistency Boundaries (DCB) and atomic exactly-once downstream event processing.

Requires Node.js >= 20.

## Features

- **Drop-in Emmett v1 `EventStore`:** Full support for `readStream`, `aggregateStream`, `appendToStream`, `streamExists`, `consumer()`, `CommandHandler`, and all Emmett optimistic concurrency modes (`STREAM_DOES_NOT_EXIST`, `STREAM_EXISTS`, `NO_CONCURRENCY_CHECK`, and exact `bigint` versions).
- **Emmett v1 `consumer()` & Atomic Downstream Reactors:** Native `eventStore.consumer()` (`whenStarted`, `whenCaughtUp`, `startFrom: 'END'`) plus `umaDbAtomicReactor`, `umaDbProcessingScope`, and `umaDbCheckpointer`—enabling atomic downstream UmaDB appends + `TrackingInfo` checkpointing from *any* Emmett v1 upstream consumer.
- **DCB-Filtered Subscriptions, Projectors & Policies:** Direct `eventStore.subscribe()` returning deserialized Emmett `ReadEvent`s, plus `umaDbEventStoreConsumer` with server-side DCB `query` filtering for `projector()`, `policy()`, and custom `processor()` pipelines.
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
- **Stream versions → global positions (`bigint`):** Each event's `streamPosition` and `globalPosition` use UmaDB's 64-bit sequence position (`bigint`), with `0n` (`UMA_DB_EMPTY_STREAM_VERSION`) representing an empty stream. Every deserialized event also carries `metadata.checkpoint` formatted via Emmett's `bigIntProcessorCheckpoint`.
- **Optimistic concurrency:** `appendToStream` enforces Emmett's `expectedStreamVersion` using UmaDB's atomic `AppendCondition` and translates `IntegrityError` into Emmett's `ExpectedVersionConflictError`.

### Store Options (`UmaDbEventStoreOptions`)

| Option | Type | Default | Description |
|---|---|---|---|
| `streamTagPrefix` | `string` | `'stream:'` | Prefix used when mapping `streamName` to an UmaDB tag. |
| `extractTags` | `(event, streamName) => string[]` | `undefined` | Optional hook to attach additional DCB tags to events written via `appendToStream`. |
| `strictVersionCheck` | `boolean` | `true` | Verifies exact stream version equality before appending (catches caller-supplied versions ahead of the stream head). Set to `false` for single-RPC appends when versions always come from `readStream` / `aggregateStream`. |

## Event Processing with Emmett v1 `consumer()`

`@umadb/emmett` integrates natively with Emmett v1's `MessageConsumer` architecture, supporting three core event-processing topologies:

### Scenario 1: Upstream UmaDB → External Read Models or Side Effects

Call `eventStore.consumer()` to run standard Emmett `reactor` and `projector` instances with full lifecycle coordination (`whenStarted()`, `whenCaughtUp()`, `startFrom: 'END'`). Use `inMemoryCheckpointer()` for ephemeral processors, an external database checkpointer (e.g. SQL) for transactional projections, or `umaDbCheckpointer({ downstream: eventStore })` to store checkpoints in UmaDB's `TrackingInfo`:

```typescript
import { reactor } from '@event-driven-io/emmett';
import { umaDbCheckpointer } from '@umadb/emmett';

const consumer = eventStore.consumer<ShoppingCartEvent>();

consumer.reactor(
    reactor<ShoppingCartEvent>({
        processorId: 'cart-notifications',
        checkpoints: umaDbCheckpointer({ downstream: eventStore }),
        eachMessage: async (event) => {
            if (event.type === 'ShoppingCartConfirmed') {
                await notifyCustomer(event.metadata.streamName, event.data.confirmedAt);
            }
        },
    }),
);

const running = consumer.start();
await consumer.whenStarted();
await consumer.whenCaughtUp({ timeout: 5000 });

await consumer.stop();
await running;
```

### Scenario 2: Any Emmett Upstream → Atomic Downstream UmaDB

Use `umaDbAtomicReactor` with **any** Emmett v1 `consumer()` (such as an SQL event store, `getInMemoryEventStore()`, or a custom `MessageSource` carrying bigint-compatible checkpoints/positions).

For each upstream message, `umaDbAtomicReactor` provides a buffered `session` (`UmaDbAtomicSession`) on `context.session`. All events buffered via `session.appendToStream(...)` or `session.appendToBoundary(...)` are flushed together with the upstream message's `TrackingInfo` position in a **single atomic UmaDB `append` RPC** (and skipped/no-op messages still advance `TrackingInfo` atomically):

```typescript
import { getInMemoryEventStore, STREAM_DOES_NOT_EXIST, type Event } from '@event-driven-io/emmett';
import { umaDbAtomicReactor } from '@umadb/emmett';

type BillingEvent = Event<'InvoiceIssued', { cartId: string; confirmedAt: string }>;

const upstream = getInMemoryEventStore();
const consumer = upstream.consumer<ShoppingCartEvent>();

consumer.reactor(
    umaDbAtomicReactor<ShoppingCartEvent>({
        processorId: 'inmem-to-umadb-billing',
        source: 'carts-upstream',
        downstream: downstreamUmaDbStore,
        eachMessage: async (event, { session }) => {
            if (event.type === 'ShoppingCartConfirmed') {
                const cartId = String(event.metadata.streamName);
                await session.appendToStream<BillingEvent>(
                    `invoice-${cartId}`,
                    [{ type: 'InvoiceIssued', data: { cartId, confirmedAt: event.data.confirmedAt } }],
                    { expectedStreamVersion: STREAM_DOES_NOT_EXIST },
                );
            }
        },
    }),
);
```

### Scenario 3: Upstream UmaDB → Atomic Downstream UmaDB

Combine `upstream.consumer()` with `umaDbAtomicReactor({ downstream, ... })` (where `downstream` can be a separate UmaDB instance or the same store). On restart, `umaDbCheckpointer` automatically reads `downstream.client.getTrackingInfo(source)` so processing resumes strictly after the last atomically committed upstream event:

```typescript
import { STREAM_DOES_NOT_EXIST } from '@event-driven-io/emmett';
import { umaDbAtomicReactor } from '@umadb/emmett';

const consumer = upstream.consumer<ShoppingCartEvent>();

consumer.reactor(
    umaDbAtomicReactor<ShoppingCartEvent>({
        processorId: 'umadb-to-umadb-billing',
        source: 'carts-v1',
        downstream,
        eachMessage: async (event, { session }) => {
            if (event.type === 'ShoppingCartConfirmed') {
                const cartId = event.metadata.streamName;
                await session.appendToStream<BillingEvent>(
                    `invoice-${cartId}`,
                    [{ type: 'InvoiceIssued', data: { cartId, confirmedAt: event.data.confirmedAt } }],
                    { expectedStreamVersion: STREAM_DOES_NOT_EXIST },
                );
            }
        },
    }),
);
```

> **Atomic Session Safeguards:**
> - **1:1 per-message scope (`eachMessage` only):** `umaDbAtomicReactor` enforces `eachMessage` (disallowing `eachBatch`) so every atomic UmaDB commit corresponds unambiguously to a single upstream checkpoint position.
> - **Single `AppendCondition` per commit:** UmaDB supports at most one `AppendCondition` (`expectedStreamVersion` or DCB `boundary`) per atomic `append`. Unconditional writes in the same scope merge into the same atomic commit; attaching a second concurrency condition throws an `IllegalStateError` immediately.
> - **Guaranteed flush check:** `umaDbProcessingScope` verifies that buffered events were committed by `umaDbCheckpointer` before returning, preventing silent data loss if checkpoints are disabled.

### Atomic Reactor Options (`UmaDbAtomicReactorOptions`)

| Option | Type | Default | Description |
|---|---|---|---|
| `processorId` | `string` | *(required)* | Unique Emmett processor ID. |
| `downstream` | `UmaDbEventStore` | *(required)* | Target downstream UmaDB store where buffered events and `TrackingInfo` commit atomically. |
| `source` | `string` | `processorId` | Upstream source identifier stored in UmaDB `TrackingInfo.source`. |
| `startFrom` | `'BEGINNING' \| 'END' \| { lastCheckpoint: string }` | `'BEGINNING'` | Fallback starting position when no `TrackingInfo` exists on `downstream` yet. |
| `eachMessage` | `(event, context) => Promise<...>` | *(required)* | Per-message handler receiving `{ session }` (`UmaDbAtomicSession` with `downstream`, `appendToStream`, and `appendToBoundary`). |
| `stopAfter` | `(event) => boolean` | `undefined` | Optional Emmett predicate to stop the processor once a matching message is processed. |

Low-level building blocks `umaDbProcessingScope(downstream)` and `umaDbCheckpointer({ downstream, source })` are also exported if you are wiring custom Emmett processors directly.

## Direct Subscriptions & Standalone UmaDB Consumer

### Direct Subscriptions

Use `eventStore.subscribe()` to stream live deserialized Emmett `ReadEvent`s directly (with server-side UmaDB DCB `query` filtering):

```typescript
await using sub = await eventStore.subscribe<ShoppingCartEvent>({
    query: { items: [{ types: ['ProductItemAdded'] }] },
});

for await (const event of sub) {
    console.log(event.metadata.globalPosition, event.metadata.streamName, event.data);
    break;
}
```

### Standalone DCB-Filtered Consumer (`umaDbEventStoreConsumer`)

When you want per-processor server-side DCB `query` filtering on upstream UmaDB subscriptions, `umaDbEventStoreConsumer` provides a lightweight UmaDB-native runner with `projector()`, `policy()`, and custom `processor()` registration:

- **`projector()` (`umaDbProjector`)** — for read models or side effects, with automatic `TrackingInfo` checkpointing on `checkpointStore` (defaults to upstream `eventStore`).
- **`policy()` (`umaDbPolicy`)** — declarative atomic exactly-once upstream-to-downstream event policy returning `{ streamName, events }` or `{ events, tags, boundary, after }`.
- **`processor()`** — register any custom `UmaDbEventProcessor` implementing `start()` and `handle()`.

```typescript
import { umaDbEventStoreConsumer } from '@umadb/emmett';

const consumer = umaDbEventStoreConsumer({ eventStore: upstream });

// 1. Server-filtered read-model projection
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
    query: { items: [{ types: ['ShoppingCartConfirmed'] }] },
    downstream,
    handle: (event) => {
        if (event.type === 'ShoppingCartConfirmed') {
            return {
                streamName: `invoice-${event.metadata.streamName}`,
                events: [
                    {
                        type: 'InvoiceIssued',
                        data: {
                            cartId: event.metadata.streamName,
                            confirmedAt: event.data.confirmedAt,
                        },
                    },
                ],
            };
        }
    },
});

const running = consumer.start();

// Later, shut down gracefully (or use `await using consumer = ...`)
await consumer.stop();
await running;
```

You can also pass `trackingInfo` directly to `eventStore.appendToStream()` or `eventStore.appendToBoundary()` when writing custom ingestion pipelines.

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