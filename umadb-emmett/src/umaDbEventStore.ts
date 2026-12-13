import { randomUUID } from 'node:crypto';
import {
    type AggregateStreamOptions,
    type AggregateStreamResult,
    type AnyMessage,
    type AppendToStreamOptions,
    type AppendToStreamResult,
    assertExpectedVersionMatchesCurrent,
    bigIntProcessorCheckpoint,
    consumer as createEmmettConsumer,
    type Event,
    type EventStore,
    type ExpectedStreamVersion,
    ExpectedVersionConflictError,
    inMemoryCheckpointer,
    type Message,
    type MessageConsumer,
    type MessageConsumerOptions,
    NO_CONCURRENCY_CHECK,
    parseBigIntProcessorCheckpoint,
    projector,
    type ProjectorOptions,
    reactor,
    type ReactorOptions,
    type ReadEvent,
    type ReadEventMetadataWithGlobalPosition,
    type ReadStreamOptions,
    type ReadStreamResult,
    STREAM_DOES_NOT_EXIST,
    STREAM_EXISTS,
    subscriptionMessageSource,
    unsupportedWorkflowProcessor,
} from '@event-driven-io/emmett';
import {
    type AppendCondition,
    CancelledByUserError,
    Client,
    type ClientOptions,
    type EventInput,
    IntegrityError,
    type Query,
    type SequencedEvent,
    type SubscribeOptions,
    type TrackingInfoInput,
} from 'umadb';

export type UmaDbStreamVersion = bigint;

export const UMA_DB_EMPTY_STREAM_VERSION: UmaDbStreamVersion = 0n;

export const UMA_DB_INTERNAL = Symbol.for('@umadb/emmett:internal');

export interface UmaDbPreparedAppend {
    inputs: EventInput[];
    condition?: AppendCondition;
    conflictFallback?: () => Promise<never>;
}

export interface UmaDbStoreInternals {
    prepareStreamAppend<EventType extends Event>(
        streamName: string,
        events: EventType[],
        expectedStreamVersion?: ExpectedStreamVersion,
    ): Promise<UmaDbPreparedAppend>;

    prepareBoundaryAppend<EventType extends Event>(
        events: EventType[],
        options: {
            tags?: string[] | ((event: EventType) => string[]);
            boundary?: Query;
            after?: UmaDbStreamVersion | null;
        },
    ): UmaDbPreparedAppend;
}

const enc = new TextEncoder();
const dec = new TextDecoder();

const INTERNAL_META_KEY = '__emmett_meta';
const INTERNAL_STREAM_KEY = '__emmett_stream';

export interface UmaDbEventStoreOptions {
    /**
     * Prefix used when mapping an Emmett `streamName` to an UmaDB tag.
     * Defaults to `"stream:"` (e.g. stream `"cart-123"` -> tag `"stream:cart-123"`).
     */
    streamTagPrefix?: string;

    /**
     * Optional hook to derive additional DCB tags from an event when appending to a stream.
     * Lets standard `appendToStream` writes also participate in multi-entity DCB queries!
     */
    extractTags?: (event: Event, streamName: string) => string[];

    /**
     * When `true` (default), verifies exact version equality (catching caller-supplied
     * versions that are ahead of the stream's actual head) in addition to UmaDB's atomic
     * optimistic concurrency check. Set to `false` for single-RPC appends when callers
     * always pass versions obtained from `readStream` / `aggregateStream`.
     */
    strictVersionCheck?: boolean;
}

export type UmaDbReadEventMetadata = ReadEventMetadataWithGlobalPosition;

export type UmaDbAppendToStreamOptions<
    EventType extends Event = Event,
    EventPayloadType extends Event = EventType,
> = AppendToStreamOptions<EventType, EventPayloadType> & {
    /** Optional UmaDB upstream tracking info recorded atomically with the appended events. */
    trackingInfo?: TrackingInfoInput;
};

export interface AggregateBoundaryOptions<State, EventType extends Event> {
    evolve: (currentState: State, event: ReadEvent<EventType, UmaDbReadEventMetadata>) => State;
    initialState: () => State;
}

export interface AggregateBoundaryResult<State> {
    state: State;
    lastKnownPosition: UmaDbStreamVersion | null;
    eventsCount: bigint;
}

export interface UmaDbEventStoreSubscription<EventType extends Event = Event>
    extends AsyncIterable<ReadEvent<EventType, UmaDbReadEventMetadata>>,
        AsyncDisposable {
    nextBatch(): Promise<ReadEvent<EventType, UmaDbReadEventMetadata>[]>;
    nextBatchTimeout(timeoutMs: number): Promise<ReadEvent<EventType, UmaDbReadEventMetadata>[]>;
    cancel(): void;
}

export interface UmaDbEventStore extends EventStore<UmaDbReadEventMetadata> {
    /** @internal */
    readonly [UMA_DB_INTERNAL]: UmaDbStoreInternals;

    /** Underlying UmaDB client instance. */
    readonly client: Client;

    /** Closes the underlying UmaDB client connection. */
    close(): void;

    /** Appends events to a stream, with optional Emmett concurrency check and UmaDB `trackingInfo`. */
    appendToStream<EventType extends Event, EventPayloadType extends Event = EventType>(
        streamName: string,
        events: EventType[],
        options?: UmaDbAppendToStreamOptions<EventType, EventPayloadType>,
    ): Promise<AppendToStreamResult>;

    /** Subscribes to live events from UmaDB, deserializing each into an Emmett `ReadEvent`. */
    subscribe<EventType extends Event = Event>(
        options?: SubscribeOptions,
    ): Promise<UmaDbEventStoreSubscription<EventType>>;

    /** Native DCB extension: folds all events matching an UmaDB `Query` and returns `lastKnownPosition`. */
    aggregateBoundary<State, EventType extends Event = Event>(
        boundary: Query,
        options: AggregateBoundaryOptions<State, EventType>,
    ): Promise<AggregateBoundaryResult<State>>;

    /** Native DCB extension: appends events guarded by a Dynamic Consistency Boundary (`Query` + `after`). */
    appendToBoundary<EventType extends Event = Event>(
        events: EventType[],
        options: {
            tags?: string[] | ((event: EventType) => string[]);
            boundary?: Query;
            after?: UmaDbStreamVersion | null;
            trackingInfo?: TrackingInfoInput;
        },
    ): Promise<{ nextExpectedPosition: UmaDbStreamVersion }>;
}

export function getUmaDbEventStore(
    client: Client,
    options: UmaDbEventStoreOptions = {},
): UmaDbEventStore {
    const streamTagPrefix = options.streamTagPrefix ?? 'stream:';
    const strictVersionCheck = options.strictVersionCheck ?? true;

    const streamTag = (streamName: string): string => `${streamTagPrefix}${streamName}`;

    const streamQuery = (streamName: string): Query => ({
        items: [{ tags: [streamTag(streamName)] }],
    });

    const serializeEvent = <EventType extends Event>(
        event: EventType,
        tags: string[],
        streamName?: string,
    ): EventInput => {
        const metadata: Record<string, string> = {};
        if (streamName !== undefined) {
            metadata[INTERNAL_STREAM_KEY] = streamName;
        }
        if ('metadata' in event && event.metadata !== undefined) {
            metadata[INTERNAL_META_KEY] = JSON.stringify(event.metadata);
        }

        return {
            eventType: event.type,
            data: enc.encode(JSON.stringify(event.data ?? null)),
            tags,
            uuid: randomUUID(),
            metadata,
        };
    };

    const getCurrentStreamState = async (
        streamName: string,
    ): Promise<{ currentVersion: UmaDbStreamVersion; streamExists: boolean }> => {
        const { events } = await client.readWithHead({
            query: streamQuery(streamName),
            backwards: true,
            limit: 1,
        });
        if (events.length === 0) {
            return { currentVersion: UMA_DB_EMPTY_STREAM_VERSION, streamExists: false };
        }
        return { currentVersion: events[0].position, streamExists: true };
    };

    const resolveReadBounds = <EventType extends Event, EventPayloadType extends Event>(
        readOptions?: ReadStreamOptions<EventType, EventPayloadType>,
    ): { after?: bigint; to?: bigint; maxCount?: number } => {
        if (!readOptions) return {};

        let after: bigint | undefined;
        let to: bigint | undefined;
        let maxCount: number | undefined;

        if ('from' in readOptions && readOptions.from !== undefined) {
            after = readOptions.from > 0n ? readOptions.from - 1n : undefined;
        }
        if ('to' in readOptions && readOptions.to !== undefined) {
            to = readOptions.to;
        }
        if ('maxCount' in readOptions && readOptions.maxCount !== undefined) {
            maxCount = Number(readOptions.maxCount);
        }

        return { after, to, maxCount };
    };

    const readStream = async <
        EventType extends Event,
        EventPayloadType extends Event = EventType,
    >(
        streamName: string,
        readOptions?: ReadStreamOptions<EventType, EventPayloadType>,
    ): Promise<ReadStreamResult<EventType, UmaDbReadEventMetadata>> => {
        const expectedStreamVersion = readOptions?.expectedStreamVersion;
        const { after, to, maxCount } = resolveReadBounds(readOptions);
        const isPartialRead = after !== undefined || to !== undefined || maxCount !== undefined;

        const events: ReadEvent<EventType, UmaDbReadEventMetadata>[] = [];
        let lastSeenPosition: UmaDbStreamVersion = UMA_DB_EMPTY_STREAM_VERSION;

            await using resp = await client.read({
                query: streamQuery(streamName),
                after,
                limit: maxCount,
            });

        for await (const seq of resp) {
            if (to !== undefined && seq.position > to) {
                break;
            }
            lastSeenPosition = seq.position;
            events.push(deserializeUmaDbEvent<EventType>(seq, streamName));
        }

        let currentStreamVersion: UmaDbStreamVersion;
        let streamExists: boolean;

        if (!isPartialRead) {
            streamExists = events.length > 0;
            currentStreamVersion = lastSeenPosition;
        } else {
            const state = await getCurrentStreamState(streamName);
            currentStreamVersion = state.currentVersion;
            streamExists = state.streamExists;
        }

        assertExpectedVersionMatchesCurrent(
            currentStreamVersion,
            expectedStreamVersion,
            UMA_DB_EMPTY_STREAM_VERSION,
        );

        return {
            currentStreamVersion,
            events,
            streamExists,
        };
    };

    const aggregateStream = async <
        State,
        EventType extends Event,
        EventPayloadType extends Event = EventType,
    >(
        streamName: string,
        aggregateOptions: AggregateStreamOptions<
            State,
            EventType,
            UmaDbReadEventMetadata,
            EventPayloadType
        >,
    ): Promise<AggregateStreamResult<State>> => {
        const { evolve, initialState, read } = aggregateOptions;
        const readResult = await readStream<EventType, EventPayloadType>(streamName, read);

        let state = initialState();
        for (const event of readResult.events) {
            state = evolve(state, event);
        }

        return {
            currentStreamVersion: readResult.currentStreamVersion,
            state,
            streamExists: readResult.streamExists,
        };
    };

    const buildAppendCondition = async (
        streamName: string,
        expectedStreamVersion: ExpectedStreamVersion | undefined,
    ): Promise<AppendCondition | undefined> => {
        const expected = expectedStreamVersion ?? NO_CONCURRENCY_CHECK;
        const query = streamQuery(streamName);

        if (expected === NO_CONCURRENCY_CHECK) {
            return undefined;
        }

        if (expected === STREAM_DOES_NOT_EXIST) {
            return { failIfEventsMatch: query, after: null };
        }

        if (expected === STREAM_EXISTS) {
            const { currentVersion, streamExists } = await getCurrentStreamState(streamName);
            if (!streamExists) {
                throw new ExpectedVersionConflictError(currentVersion, STREAM_EXISTS);
            }
            return { failIfEventsMatch: query, after: currentVersion };
        }

        if (typeof expected !== 'bigint') {
            return undefined;
        }

        if (strictVersionCheck) {
            const { currentVersion } = await getCurrentStreamState(streamName);
            if (currentVersion !== expected) {
                throw new ExpectedVersionConflictError(currentVersion, expected);
            }
        }

        return {
            failIfEventsMatch: query,
            after: expected === UMA_DB_EMPTY_STREAM_VERSION ? null : expected,
        };
    };

    const prepareStreamAppend = async <EventType extends Event>(
        streamName: string,
        events: EventType[],
        expected?: ExpectedStreamVersion,
    ): Promise<UmaDbPreparedAppend> => {
        const condition = await buildAppendCondition(streamName, expected);
        const baseTag = streamTag(streamName);
        const inputs = events.map((ev) => {
            const extraTags = options.extractTags ? options.extractTags(ev, streamName) : [];
            const uniqueTags = Array.from(new Set([baseTag, ...extraTags]));
            return serializeEvent(ev, uniqueTags, streamName);
        });

        return {
            inputs,
            condition,
            conflictFallback: async () => {
                const { currentVersion } = await getCurrentStreamState(streamName);
                throw new ExpectedVersionConflictError(
                    currentVersion,
                    expected ?? NO_CONCURRENCY_CHECK,
                );
            },
        };
    };

    const prepareBoundaryAppend = <EventType extends Event>(
        events: EventType[],
        boundaryOptions: {
            tags?: string[] | ((event: EventType) => string[]);
            boundary?: Query;
            after?: UmaDbStreamVersion | null;
        },
    ): UmaDbPreparedAppend => {
        const inputs = events.map((ev) => {
            const tags =
                typeof boundaryOptions.tags === 'function'
                    ? boundaryOptions.tags(ev)
                    : (boundaryOptions.tags ?? []);
            return serializeEvent(ev, tags);
        });

        const condition: AppendCondition | undefined = boundaryOptions.boundary
            ? {
                failIfEventsMatch: boundaryOptions.boundary,
                after: boundaryOptions.after ?? null,
            }
            : undefined;

        return {
            inputs,
            condition,
            conflictFallback: async () => {
                const head = await client.head();
                throw new ExpectedVersionConflictError(
                    head ?? UMA_DB_EMPTY_STREAM_VERSION,
                    boundaryOptions.after ?? UMA_DB_EMPTY_STREAM_VERSION,
                );
            },
        };
    };

    const appendToStream = async <
        EventType extends Event,
        EventPayloadType extends Event = EventType,
    >(
        streamName: string,
        events: EventType[],
        appendOptions?: UmaDbAppendToStreamOptions<EventType, EventPayloadType>,
    ): Promise<AppendToStreamResult> => {
        const expected = appendOptions?.expectedStreamVersion;
        const trackingInfo = appendOptions?.trackingInfo;
        const { inputs, condition, conflictFallback } = await prepareStreamAppend(
            streamName,
            events,
            expected,
        );

        if (events.length === 0 && !trackingInfo) {
            const { currentVersion } = await getCurrentStreamState(streamName);
            return {
                nextExpectedStreamVersion: currentVersion,
                createdNewStream: false,
            };
        }

        try {
            const commitPosition = await client.append(inputs, { condition, trackingInfo });
            const createdNewStream =
                events.length > 0 &&
                (expected === STREAM_DOES_NOT_EXIST ||
                    expected === UMA_DB_EMPTY_STREAM_VERSION ||
                    condition?.after === null);

            return {
                nextExpectedStreamVersion: commitPosition,
                createdNewStream,
            };
        } catch (err) {
            if (err instanceof IntegrityError && conflictFallback) {
                return await conflictFallback();
            }
            throw err;
        }
    };

    const subscribe = async <EventType extends Event = Event>(
        subscribeOptions?: SubscribeOptions,
    ): Promise<UmaDbEventStoreSubscription<EventType>> => {
        const sub = await client.subscribe(subscribeOptions);

        return {
            async nextBatch() {
                const batch = await sub.nextBatch();
                return batch.map((seq) => deserializeUmaDbEvent<EventType>(seq));
            },
            async nextBatchTimeout(timeoutMs: number) {
                const batch = await sub.nextBatchTimeout(timeoutMs);
                return batch.map((seq) => deserializeUmaDbEvent<EventType>(seq));
            },
            cancel() {
                sub.cancel();
            },
            async *[Symbol.asyncIterator]() {
                try {
                    for await (const seq of sub) {
                        yield deserializeUmaDbEvent<EventType>(seq);
                    }
                } finally {
                    sub.cancel();
                }
            },
            async [Symbol.asyncDispose]() {
                sub.cancel();
            },
        };
    };

    // --- Native DCB Extensions ---

    const aggregateBoundary = async <State, EventType extends Event = Event>(
        boundary: Query,
        boundaryOptions: AggregateBoundaryOptions<State, EventType>,
    ): Promise<AggregateBoundaryResult<State>> => {
        const { evolve, initialState } = boundaryOptions;
        let state = initialState();
        let eventsCount = 0n;

            await using resp = await client.read({ query: boundary });
        for await (const seq of resp) {
            state = evolve(state, deserializeUmaDbEvent<EventType>(seq));
            eventsCount += 1n;
        }
        const lastKnownPosition = await resp.head();

        return {
            state,
            lastKnownPosition,
            eventsCount,
        };
    };

    const appendToBoundary = async <EventType extends Event = Event>(
        events: EventType[],
        boundaryOptions: {
            tags?: string[] | ((event: EventType) => string[]);
            boundary?: Query;
            after?: UmaDbStreamVersion | null;
            trackingInfo?: TrackingInfoInput;
        },
    ): Promise<{ nextExpectedPosition: UmaDbStreamVersion }> => {
        const { inputs, condition, conflictFallback } = prepareBoundaryAppend(
            events,
            boundaryOptions,
        );

        try {
            const nextExpectedPosition = await client.append(inputs, {
                condition,
                trackingInfo: boundaryOptions.trackingInfo,
            });
            return { nextExpectedPosition };
        } catch (err) {
            if (err instanceof IntegrityError && conflictFallback) {
                return await conflictFallback();
            }
            throw err;
        }
    };

    const streamExists = async (streamName: string): Promise<boolean> => {
        const state = await getCurrentStreamState(streamName);
        return state.streamExists;
    };

    const consumer = <ConsumerMessageType extends Message = AnyMessage>(
        consumerOptions?: MessageConsumerOptions<ConsumerMessageType>,
    ): MessageConsumer<ConsumerMessageType> => {
        const source = subscriptionMessageSource<ConsumerMessageType, UmaDbReadEventMetadata>({
            subscribe: ({ from, signal }) => ({
                async *[Symbol.asyncIterator]() {
                    let after: bigint | null = null;
                    if (from === 'END') {
                        after = await client.head();
                    } else if (typeof from === 'object') {
                        after = parseBigIntProcessorCheckpoint(from.lastCheckpoint);
                    }

                    const sub = await subscribe<ConsumerMessageType & Event>({ after });
                    const onAbort = () => sub.cancel();
                    signal.addEventListener('abort', onAbort, { once: true });

                    try {
                        for await (const ev of sub) {
                            if (signal.aborted) break;
                            yield ev;
                        }
                    } catch (err) {
                        if (!(err instanceof CancelledByUserError && signal.aborted)) {
                            throw err;
                        }
                    } finally {
                        signal.removeEventListener('abort', onAbort);
                        sub.cancel();
                    }
                },
            }),
            readLastMessageCheckpoint: async () => {
                const head = await client.head();
                return head !== null ? bigIntProcessorCheckpoint(head) : null;
            },
        });

        return createEmmettConsumer({
            ...consumerOptions,
            source,
            reactorFactory: (
                opts: ReactorOptions<ConsumerMessageType, UmaDbReadEventMetadata>,
            ) =>
                reactor({
                    checkpoints: inMemoryCheckpointer(),
                    ...opts,
                }),
            projectorFactory: (
                opts: ProjectorOptions<ConsumerMessageType & Event, UmaDbReadEventMetadata>,
            ) =>
                projector({
                    checkpoints: inMemoryCheckpointer(),
                    ...opts,
                }),
            workflowProcessorFactory: unsupportedWorkflowProcessor,
        }) as unknown as MessageConsumer<ConsumerMessageType>;
    };

    return {
        [UMA_DB_INTERNAL]: {
            prepareStreamAppend,
            prepareBoundaryAppend,
        },
        client,
        close: () => client.close(),
        readStream,
        aggregateStream,
        appendToStream,
        streamExists,
        subscribe,
        consumer,
        aggregateBoundary,
        appendToBoundary,
    };
}

/**
 * Convenience helper that connects a new UmaDB `Client` and wraps it in an Emmett `EventStore`.
 */
export async function connectUmaDbEventStore(
    url: string,
    clientOptions?: ClientOptions,
    storeOptions?: UmaDbEventStoreOptions,
): Promise<UmaDbEventStore> {
    const client = await Client.connect(url, clientOptions);
    return getUmaDbEventStore(client, storeOptions);
}

export function deserializeUmaDbEvent<EventType extends Event>(
    seq: SequencedEvent,
    fallbackStreamName = '',
): ReadEvent<EventType, UmaDbReadEventMetadata> {
    const data = JSON.parse(dec.decode(seq.event.data));
    const rawUserMeta = seq.event.metadata[INTERNAL_META_KEY];
    const userMeta = rawUserMeta
        ? (JSON.parse(rawUserMeta) as Record<string, unknown>)
        : undefined;
    const streamName = seq.event.metadata[INTERNAL_STREAM_KEY] ?? fallbackStreamName;

    const systemMeta: UmaDbReadEventMetadata = {
        ...(userMeta ?? {}),
        messageId: seq.event.uuid ?? String(seq.position),
        streamName,
        streamPosition: seq.position,
        globalPosition: seq.position.toString(),
        checkpoint: bigIntProcessorCheckpoint(seq.position),
    };

    return {
        type: seq.event.eventType,
        data,
        metadata: systemMeta,
    } as unknown as ReadEvent<EventType, UmaDbReadEventMetadata>;
}