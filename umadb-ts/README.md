# UmaDB in TypeScript / Node.js

The npm package `umadb` provides a Rust-powered [UmaDB](https://umadb.io/) server, and an asynchronous Rust-powered
TypeScript/Node.js client for reading and appending events via the [gRPC API](https://umadb.io/grpc-api.html).

Requires Node.js >= 20.

## Package Installation

Install with `npm`:

```bash
npm install umadb
```

Or with `pnpm`:

```bash
pnpm add umadb
```

Or with `yarn`:

```bash
yarn add umadb
```

## Running the UmaDB Server

This package installs a CLI binary named `umadb` that starts the UmaDB server.

```bash
npx umadb
```

If installed globally (`npm install -g umadb`) or inside an npm script:

```bash
umadb
```

### Server options

The server supports the following command-line options:

- `--listen`
- `--db-path`
- `--tls-cert`
- `--tls-key`
- `--api-key`
- `--read-method`
- `--page-cache-max-pages`
- `--page-cache-max-mb`
- `--zero-fill-pages`
- `--pipelined-writer`
- `--max-blocking-threads`

### Environment variables

If command-line options are not provided, the CLI reads these environment variables:

- `UMADB_LISTEN`
- `UMADB_DB_PATH`
- `UMADB_TLS_CERT`
- `UMADB_TLS_KEY`
- `UMADB_API_KEY`
- `UMADB_READ_METHOD`
- `UMADB_PAGE_CACHE_MAX_PAGES`
- `UMADB_PAGE_CACHE_MAX_MB`
- `UMADB_ZERO_FILL_PAGES`
- `UMADB_PIPELINED_WRITER`
- `UMADB_MAX_BLOCKING_THREADS`

Boolean environment variable values accepted for `UMADB_ZERO_FILL_PAGES` and `UMADB_PIPELINED_WRITER` are `true` and `false`.

Option precedence is:

1. Explicit command-line argument
2. Environment variable
3. Built-in default

### Example

```bash
UMADB_LISTEN=0.0.0.0:50051 UMADB_DB_PATH=./uma.db npx umadb
```

## Testing

The `umadb/testing` subpath export includes helpers for running isolated tests against a temporary UmaDB server. Each helper starts a fresh server on an ephemeral port using a temporary database directory and shuts it down automatically when the test finishes.

* **`withUmaDbClient(fn)`** — starts a temporary server, connects a `Client`, runs `fn(client, url)`, and cleans up automatically.
* **`EmbeddedServer.start(config)`** — starts an embedded server directly (supports `await using` via `AsyncDisposable`).

### Example (Vitest / Jest / `node:test`)

```typescript
import { describe, expect, it } from 'vitest';
import { withUmaDbClient } from 'umadb/testing';

const enc = new TextEncoder();

describe('UmaDB', () => {
    it('appends and reads events', async () => {
        await withUmaDbClient(async (client) => {
            const position = await client.append([
                {
                    eventType: 'UserCreated',
                    data: enc.encode('user data'),
                    tags: ['user:123'],
                },
            ]);

            const { events } = await client.readWithHead();
            expect(events).toHaveLength(1);
            expect(events[0].position).toBe(position);
        });
    });
});
```

## Connecting to UmaDB

Use `Client.connect()` as the main entry point for connecting to an UmaDB server.

```typescript
Client.connect(url: string, options?: ClientOptions): Promise<Client>
```

### Parameters

| Name                | Type     | Description                                                                                                                                             |
|---------------------|----------|---------------------------------------------------------------------------------------------------------------------------------------------------------|
| `url`               | `string` | Required connection string. If the argument starts with `https` or `grpcs`, a secure TLS channel is created; otherwise an insecure channel is used.     |
| `options.caPath`    | `string` | Optional path to a PEM-encoded root/CA certificate for TLS connections (useful for self-signed servers).                                                |
| `options.tlsDomain` | `string` | Optional override of the domain name used for TLS certificate verification and SNI.                                                                     |
| `options.apiKey`    | `string` | Optional API key used for authenticating with the server.                                                                                               |
| `options.batchSize` | `number` | Optional hint for how many events to buffer per batch when reading. The server may cap this; a sensible default is used if unset.                       |

### Connection Examples

```typescript
import { Client } from 'umadb';

// Insecure (no TLS)
const client = await Client.connect('http://localhost:50051');

// Secure with TLS (system CAs)
const tlsClient = await Client.connect('[https://example.com:50051](https://example.com:50051)');

// Secure with TLS using self-signed CA
const selfSignedClient = await Client.connect('https://localhost:50051', {
    caPath: 'server.pem',
});

// TLS + API key + batch size hint
const authedClient = await Client.connect('[https://example.com:50051](https://example.com:50051)', {
    caPath: 'server.pem',
    apiKey: 'umadb:example-api-key-4f7c2b1d9e5f4a038c1a',
    batchSize: 1000,
});
```

Call `client.close()` when you are done with the client.

## Appending Events

The `client.append()` method writes new events to an UmaDB server atomically, with an optional append condition and optional tracking information. Events are written in order.

```typescript
append(
    events: EventInput[],
    options?: {
        condition?: AppendCondition;
        trackingInfo?: TrackingInfoInput;
    },
): Promise<bigint>
```

Conditional appends with event UUIDs are idempotent. The server does not enforce uniqueness of event IDs.

### Parameters

| Name                   | Type                | Description                                                                        |
|------------------------|---------------------|------------------------------------------------------------------------------------|
| `events`               | `EventInput[]`      | The list of events to append. Each includes an event type, tags, and data payload. |
| `options.condition`    | `AppendCondition`   | Optional append condition to ensure no conflicting writes occur.                   |
| `options.trackingInfo` | `TrackingInfoInput` | Optional tracking information – for event-processing components only.              |

### Return Value

Returns the sequence number (`bigint`) of the last successfully appended event from this operation.

### Example

```typescript
import { randomUUID } from 'node:crypto';
import { Client, IntegrityError } from 'umadb';

const enc = new TextEncoder();
const client = await Client.connect('http://localhost:50051');

// Define a consistency boundary (same query you use while reading)
const cb = { items: [{ types: ['example'], tags: ['tag1', 'tag2'] }] };

// Read to build decision model
const readResp = await client.read({ query: cb });
for await (const r of readResp) {
    console.log(`Existing event at ${r.position}:`, r.event);
}
const lastKnown = await readResp.head();
console.log('Last known position:', lastKnown);

// Produce a new event with a UUID (for idempotent retries) and metadata
const ev = {
    eventType: 'example',
    tags: ['tag1', 'tag2'],
    data: enc.encode('Hello, world!'),
    uuid: randomUUID(),
    metadata: { source: 'readme', correlation_id: randomUUID() },
};

// Append with an optimistic condition: fail if conflicting events exist after lastKnown
const condition = { failIfEventsMatch: cb, after: lastKnown ?? undefined };
const position1 = await client.append([ev], { condition });
console.log('Appended at:', position1);

// Conflicting append throws IntegrityError
try {
    await client.append(
        [
            {
                eventType: 'example',
                tags: ['tag1', 'tag2'],
                data: enc.encode('Hello, world!'),
                uuid: randomUUID(),
            },
        ],
        { condition },
    );
} catch (err) {
    if (err instanceof IntegrityError) {
        console.log('Conflicting event was rejected:', err.message);
    }
}

// Idempotent retry with same event UUID and condition returns same commit position
const position2 = await client.append([ev], { condition });
console.assert(position1 === position2);
console.log('Idempotent retry returned position:', position2);
```

## Reading Events

The `client.read()` method returns recorded events from an UmaDB server.

```typescript
read(options?: ReadOptions): Promise<ReadResponse>
```

### Parameters

| Name                | Type                | Description                                                               |
|---------------------|---------------------|---------------------------------------------------------------------------|
| `options.query`     | `Query`             | Optional structured query to filter events (by tags, event types, etc).   |
| `options.backwards` | `boolean`           | If `true`, events will be read backwards.                                 |
| `options.after`     | `bigint \| number`  | Read events after this sequence number, or before if `backwards` is `true`.|
| `options.limit`     | `number`            | Optional cap on the number of events to retrieve.                         |

### Return Value

Returns a `ReadResponse` (`AsyncIterable<SequencedEvent>` & `AsyncDisposable`) with `collect()`, `nextBatch()`, `nextBatchTimeout(timeoutMs)`, `head()`, and `cancel()`.

The response's `await resp.head()` method returns a sequence number (`bigint | null`) that is safe for use as an `after` value in append conditions:

* Read everything: `head()` returns the position of the last recorded event in the database.
* Read forwards using an `after` value: `head()` returns `null`.
* Read forwards with a `limit`: `head()` returns the position of the last recorded event received from the server.
* Read backwards with a `limit`: `head()` returns `null`.
* Read backwards using an `after` value: `head()` returns the position before the given value.

You can also use `await client.readWithHead(options)` to collect all matching events and the head position in a single call.

### Example

```typescript
import { Client } from 'umadb';

const client = await Client.connect('http://localhost:50051');

const q = { items: [{ types: ['example'], tags: ['tag1', 'tag2'] }] };

await using resp = await client.read({ query: q, backwards: false });
for await (const item of resp) {
  console.log(`Got event at position ${item.position}:`, item.event);
}

const lastKnown = await resp.head();
console.log('Last known position:', lastKnown);
```

## Subscriptions

The `client.subscribe()` method returns recorded events from an UmaDB server, keeping the stream open to deliver future events as they arrive.

```typescript
subscribe(options?: SubscribeOptions): Promise<Subscription>
```

### Parameters

| Name            | Type               | Description                                                                                           |
|-----------------|--------------------|-------------------------------------------------------------------------------------------------------|
| `options.query` | `Query`            | Optional structured query to filter events (by tags, event types, etc).                               |
| `options.after` | `bigint \| number` | Read events *after* this sequence number. Only events with a larger sequence number will be returned. |

### Return Value

Returns a `Subscription` (`AsyncIterable<SequencedEvent>` & `AsyncDisposable`) with `nextBatch()`, `nextBatchTimeout(timeoutMs)`, and `cancel()`.

### Example

```typescript
import { Client } from 'umadb';

const client = await Client.connect('http://localhost:50051');

await using sub = await client.subscribe();
for await (const se of sub) {
  console.log('New event:', se.position, se.event);
  // Break for demo purposes (automatically cancels stream)
  break;
}
```

## Getting Head Position

The `client.head()` method returns the position (`bigint`) of the last event recorded in the server, or `null` if no events have been recorded yet.

```typescript
head(): Promise<bigint | null>
```

## Getting Tracking Info

The `client.getTrackingInfo()` method returns the last recorded position (`bigint`) in an upstream sequence of events, or `null` if the source is not found.

```typescript
getTrackingInfo(source: string): Promise<bigint | null>
```

## Getting Server Info

The `client.getServerInfo()` method returns the server's version and protocol version.

```typescript
getServerInfo(): Promise<{ version: string; protocolVersion: number }>
```

## Checking Health

The `client.checkHealth()` method performs a unary health check against the server using the standard gRPC Health Checking protocol.

```typescript
checkHealth(service?: string): Promise<ServingStatus>
```

### Example

```typescript
import { Client, ServingStatus } from 'umadb';

const client = await Client.connect('http://localhost:50051');

// Check overall server health
const status = await client.checkHealth();
console.assert(status === ServingStatus.Serving);

// Check health of a specific service
const dcbStatus = await client.checkHealth('umadb.v1.DCB');
console.log('DCB service health:', dcbStatus);
```

## Watching Health

The `client.watchHealth()` method opens a server-streaming health watch for the given service name.

```typescript
watchHealth(service?: string): Promise<HealthWatch>
```

### Example

```typescript
import { Client, ServingStatus, TransportError } from 'umadb';

const client = await Client.connect('http://localhost:50051');

try {
  await using watch = await client.watchHealth();
  for await (const status of watch) {
    if (status === ServingStatus.Serving) {
      console.log('Server is ready to handle requests');
    } else if (status === ServingStatus.NotServing) {
      console.log('Server is shutting down');
    }
  }
  console.log('Server shut down gracefully');
} catch (err) {
  if (err instanceof TransportError) {
    console.log('Lost connection to the server abruptly!');
  }
}
```

## Data Types

### `EventInput`

| Field       | Type                     | Description                                                   |
|-------------|--------------------------|---------------------------------------------------------------|
| `eventType` | `string`                 | The event's logical type (e.g. `"UserRegistered"`).           |
| `data`      | `Uint8Array \| Buffer`   | Binary payload associated with the event.                     |
| `tags`      | `string[]`               | Optional tags assigned to the event (used for filtering).     |
| `uuid`      | `string`                 | Optional unique event ID (activates idempotent append).       |
| `metadata`  | `Record<string, string>` | Optional string key/value pairs stored alongside the event.   |

`eventType`, each tag in `tags`, and each metadata key/value may be up to 65,535 bytes long; exceeding this throws a `TypeError`.

### `AppendCondition`

| Field               | Type               | Description                   |
|---------------------|--------------------|-------------------------------|
| `failIfEventsMatch` | `Query`            | Query for conflicting events. |
| `after`             | `bigint \| number` | Optional sequence number.     |

### `TrackingInfoInput` / `TrackingInfoOutput`

| Field      | Type                                    | Description               |
|------------|-----------------------------------------|---------------------------|
| `source`   | `string`                                | Upstream sequence name.   |
| `position` | `bigint \| number` (`bigint` on output) | Upstream sequence number. |

### `Query` & `QueryItem`

A `Query` (`{ items: QueryItem[] }`) selects an event if any `QueryItem` matches or `items` is empty (logical OR).

A `QueryItem` (`{ types?: string[]; tags?: string[] }`) matches an event if:
* one of its `types` matches `event.eventType` or `types` is empty/omitted; AND
* all of its `tags` match one of `event.tags` or `tags` is empty/omitted.

### `SequencedEvent`

| Field          | Type                 | Description                          |
|----------------|----------------------|--------------------------------------|
| `position`     | `bigint`             | The sequence number.                 |
| `event`        | `Event`              | The recorded event.                  |
| `trackingInfo` | `TrackingInfoOutput` | Optional upstream tracking metadata. |

### `ServingStatus`

| Value                          | Description                                                        |
|--------------------------------|--------------------------------------------------------------------|
| `ServingStatus.Unknown`        | The serving status is unknown.                                     |
| `ServingStatus.Serving`        | The server is ready to handle requests.                            |
| `ServingStatus.NotServing`     | The server is not ready to handle requests.                        |
| `ServingStatus.ServiceUnknown` | The requested service is not known (used by `watchHealth()` only). |

## Error Handling

All client errors extend `UmaDbError`:

- Integrity/condition failure: `IntegrityError`
- Transport/connection errors: `TransportError`
- Authentication failures: `AuthenticationError`
- Stream cancelled by user: `CancelledByUserError`
- Stream cancelled by server: `CancelledByServerError`
- Stream batch/watch timeout: `TimeoutError`
- Invalid argument errors: `TypeError`
- Other errors: `UmaDbError`

## Example with Tracking

```typescript
import { randomUUID } from 'node:crypto';
import { Client, IntegrityError } from 'umadb';

const enc = new TextEncoder();
const client = await Client.connect('http://localhost:50051');

// Get last processed upstream event position
const lastProcessed = await client.getTrackingInfo('upstream');
const nextUpstreamPosition = 1n + (lastProcessed ?? 0n);
const trackingInfo = { source: 'upstream', position: nextUpstreamPosition };

// Define a consistency boundary and read current state
const cb = { items: [{ types: ['example'], tags: ['tag1', 'tag2'] }] };
const { head: lastKnown } = await client.readWithHead({ query: cb });

const event = {
  eventType: 'example',
  tags: ['tag1', 'tag2'],
  data: enc.encode('Hello, world!'),
  uuid: randomUUID(),
};

const condition = { failIfEventsMatch: cb, after: lastKnown ?? undefined };
const pos1 = await client.append([event], { condition, trackingInfo });

// Idempotent retry returns identical position
const pos2 = await client.append([event], { condition, trackingInfo });
console.assert(pos1 === pos2);
console.assert((await client.getTrackingInfo('upstream')) === trackingInfo.position);

// Conflicting tracking info throws IntegrityError
try {
  await client.append(
    [{ eventType: 'example', tags: ['tag1', 'tag2'], data: enc.encode('Hello'), uuid: randomUUID() }],
    { trackingInfo },
  );
} catch (err) {
  if (err instanceof IntegrityError) {
    console.log('Conflicting tracking info rejected:', err.message);
  }
}

client.close();
```

## Notes

- Event data is binary (`Uint8Array`). Use a consistent serialization (e.g. JSON via `TextEncoder`/`TextDecoder`, protobuf, or msgpack) for your domain.
- API keys must match the server configuration.
- For TLS with self-signed certs, pass `caPath` with your root/CA certificate.

## License

Licensed under either of:

- Apache License, Version 2.0 ([LICENSE-APACHE](../LICENSE-APACHE))
- MIT license ([LICENSE-MIT](../LICENSE-MIT))

at your option.