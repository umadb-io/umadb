import {
    type AnyMessage,
    type AnyReadEventMetadata,
    type BaseMessageProcessorOptions,
    bigIntProcessorCheckpoint,
    type Checkpointer,
    type Event,
    type ExpectedStreamVersion,
    getCheckpoint,
    IllegalStateError,
    type Message,
    type MessageHandlerContext,
    type MessageProcessingScope,
    type MessageProcessor,
    parseBigIntProcessorCheckpoint,
    reactor,
    type ReadEvent,
    type RecordedMessage,
    type SingleRecordedMessageHandlerWithContext,
    ValidationError,
} from '@event-driven-io/emmett';
import {
    type AppendCondition,
    CancelledByUserError,
    type EventInput,
    IntegrityError,
    type Query,
    TimeoutError,
} from 'umadb';
import {
    UMA_DB_INTERNAL,
    type UmaDbEventStore,
    type UmaDbEventStoreSubscription,
    type UmaDbReadEventMetadata,
    type UmaDbStreamVersion,
} from './umaDbEventStore.js';

// ============================================================================
// Emmett v1 consumer() integration: Atomic ProcessingScope, Checkpointer & Reactor
// ============================================================================

const BUFFER_SYMBOL = Symbol.for('@umadb/emmett:atomicBuffer');

interface AtomicUnitOfWorkBuffer {
    events: EventInput[];
    condition?: AppendCondition;
    conflictFallback?: () => Promise<never>;
    committed: boolean;
}

export type UmaDbAtomicSession = {
    /** The target downstream UmaDB EventStore (useful for reads/aggregations before deciding). */
    readonly downstream: UmaDbEventStore;

    /**
     * Buffers events to a stream to be committed atomically with upstream `trackingInfo`
     * when the current `eachMessage` scope completes.
     */
    appendToStream<EventType extends Event = Event>(
        streamName: string,
        events: EventType[],
        options?: { expectedStreamVersion?: ExpectedStreamVersion },
    ): Promise<void>;

    /**
     * Buffers events guarded by a DCB boundary to be committed atomically with upstream
     * `trackingInfo` when the current `eachMessage` scope completes.
     */
    appendToBoundary<EventType extends Event = Event>(
        events: EventType[],
        options: {
            tags?: string[] | ((event: EventType) => string[]);
            boundary?: Query;
            after?: UmaDbStreamVersion | null;
        },
    ): Promise<void>;

    /** @internal */
    readonly [BUFFER_SYMBOL]: AtomicUnitOfWorkBuffer;
}

export type UmaDbAtomicHandlerContext = MessageHandlerContext<
    Record<never, never>,
    UmaDbAtomicSession
>;

function extractUpstreamPosition<
    MessageType extends AnyMessage,
    MessageMetadataType extends AnyReadEventMetadata,
>(message: RecordedMessage<MessageType, MessageMetadataType>): bigint {
    const cp = getCheckpoint(message);
    if (cp !== null) {
        return parseBigIntProcessorCheckpoint(cp);
    }
    const meta = message.metadata as Record<string, unknown>;
    if (typeof meta.globalPosition === 'string' && meta.globalPosition.length > 0) {
        return BigInt(meta.globalPosition);
    }
    if (typeof meta.streamPosition === 'bigint') {
        return meta.streamPosition;
    }
    throw new IllegalStateError(
        'Upstream message does not carry a bigint-compatible checkpoint or globalPosition required for UmaDB TrackingInfo.',
    );
}

/**
 * Creates an Emmett `MessageProcessingScope` that attaches a per-message `UmaDbAtomicSession`
 * buffer to `context.session` and verifies that buffered writes were flushed before returning.
 */
export function umaDbProcessingScope(
    downstream: UmaDbEventStore,
): MessageProcessingScope<UmaDbAtomicHandlerContext> {
    const internals = downstream[UMA_DB_INTERNAL];

    return async (handler, partialContext) => {
        const buffer: AtomicUnitOfWorkBuffer = {
            events: [],
            condition: undefined,
            conflictFallback: undefined,
            committed: false,
        };

        const assertOpen = () => {
            if (buffer.committed) {
                throw new IllegalStateError(
                    'Cannot append to UmaDbAtomicSession after its processingScope has already committed.',
                );
            }
        };

        const attachCondition = (
            condition: AppendCondition | undefined,
            conflictFallback: (() => Promise<never>) | undefined,
        ) => {
            if (!condition) return;
            if (buffer.condition !== undefined) {
                throw new IllegalStateError(
                    'UmaDB atomic tracking supports at most one AppendCondition (expectedStreamVersion or DCB boundary) per upstream message. ' +
                    'Drop concurrency checks on secondary writes or combine them into a single appendToBoundary call.',
                );
            }
            buffer.condition = condition;
            buffer.conflictFallback = conflictFallback;
        };

        const session: UmaDbAtomicSession = {
            downstream,
            [BUFFER_SYMBOL]: buffer,
            async appendToStream(streamName, events, options) {
                assertOpen();
                const prepared = await internals.prepareStreamAppend(
                    streamName,
                    events,
                    options?.expectedStreamVersion,
                );
                attachCondition(prepared.condition, prepared.conflictFallback);
                buffer.events.push(...prepared.inputs);
            },
            async appendToBoundary(events, options) {
                assertOpen();
                const prepared = internals.prepareBoundaryAppend(events, options);
                attachCondition(prepared.condition, prepared.conflictFallback);
                buffer.events.push(...prepared.inputs);
            },
        };

        const fullContext: UmaDbAtomicHandlerContext = {
            ...partialContext,
            session,
        };

        const result = await handler(fullContext);

        // Guard against silent data loss if checkpoints were disabled or overridden
        if (buffer.events.length > 0 && !buffer.committed) {
            throw new IllegalStateError(
                'Buffered downstream events in UmaDbAtomicSession were never flushed. Ensure umaDbCheckpointer is active (do not set checkpoints: "DISABLED").',
            );
        }

        return result;
    };
}

export interface UmaDbCheckpointerOptions {
    downstream: UmaDbEventStore;
    /**
     * Upstream source identifier stored in UmaDB `TrackingInfo.source`.
     * Defaults to the Emmett processor's `processorId`.
     */
    source?: string;
}

/**
 * Emmett `Checkpointer` backed by UmaDB `TrackingInfo`.
 *
 * - Works standalone (e.g. for read-model projectors storing checkpoints in UmaDB via empty appends).
 * - When paired with `umaDbProcessingScope`, flushes all buffered downstream events and
 *   `TrackingInfo` in a single atomic `downstream.client.append(...)` RPC.
 */
export function umaDbCheckpointer<
    MessageType extends AnyMessage = AnyMessage,
    MessageMetadataType extends AnyReadEventMetadata = AnyReadEventMetadata,
    HandlerContext extends Record<string, unknown> = UmaDbAtomicHandlerContext,
>(
    options: UmaDbCheckpointerOptions,
): Checkpointer<MessageType, MessageMetadataType, HandlerContext> {
    const { downstream } = options;

    return {
        async read({ processorId }) {
            const trackingSource = options.source ?? processorId;
            const saved = await downstream.client.getTrackingInfo(trackingSource);
            return {
                lastCheckpoint: saved !== null ? bigIntProcessorCheckpoint(saved) : null,
            };
        },

        async store({ message, processorId }, context) {
            const trackingSource = options.source ?? processorId;
            const position = extractUpstreamPosition(message);
            const newCheckpoint = bigIntProcessorCheckpoint(position);

            const maybeSession = (context as { session?: Partial<UmaDbAtomicSession> } | undefined)
                ?.session;
            const buffer = maybeSession?.[BUFFER_SYMBOL];

            if (buffer?.committed) {
                throw new IllegalStateError(
                    `UmaDB atomic buffer for processor "${processorId}" was already committed.`,
                );
            }

            const eventsToCommit = buffer ? buffer.events : [];
            const condition = buffer?.condition;

            try {
                await downstream.client.append(eventsToCommit, {
                    condition,
                    trackingInfo: {
                        source: trackingSource,
                        position,
                    },
                });
                if (buffer) {
                    buffer.committed = true;
                }
                return {
                    success: true,
                    newCheckpoint,
                };
            } catch (err) {
                if (err instanceof IntegrityError) {
                    const currentTracked = await downstream.client.getTrackingInfo(trackingSource);
                    if (currentTracked !== null && currentTracked >= position) {
                        if (buffer) {
                            buffer.committed = true;
                        }
                        return {
                            success: false,
                            reason: currentTracked > position ? 'CURRENT_AHEAD' : 'IGNORED',
                        };
                    }
                    if (buffer?.conflictFallback) {
                        return await buffer.conflictFallback();
                    }
                }
                throw err;
            }
        },
    };
}

export type UmaDbAtomicReactorOptions<
    MessageType extends AnyMessage = AnyMessage,
    MessageMetadataType extends AnyReadEventMetadata = AnyReadEventMetadata,
> = Omit<
    BaseMessageProcessorOptions<MessageType, MessageMetadataType, UmaDbAtomicHandlerContext>,
    'processingScope' | 'checkpoints'
> & {
    /** Target downstream UmaDB EventStore where output events + TrackingInfo commit atomically. */
    downstream: UmaDbEventStore;
    /** Optional `TrackingInfo.source` override (defaults to `processorId`). */
    source?: string;
    /** Single-message handler; receives `context.session` (`UmaDbAtomicSession`). */
    eachMessage: SingleRecordedMessageHandlerWithContext<
        MessageType,
        MessageMetadataType,
        UmaDbAtomicHandlerContext
    >;
    /** Disallowed: UmaDB atomic downstream commits require 1:1 per-message scopes. */
    eachBatch?: never;
};

/**
 * Creates a standard Emmett v1 `MessageProcessor` pre-wired with `umaDbProcessingScope`
 * and `umaDbCheckpointer` for atomic downstream UmaDB event processing.
 *
 * Works with ANY Emmett v1 `consumer()` (UmaDB upstream, InMemory upstream, SQL upstream, etc.).
 */
export function umaDbAtomicReactor<
    MessageType extends Message = AnyMessage,
    MessageMetadataType extends AnyReadEventMetadata = AnyReadEventMetadata,
>(
    options: UmaDbAtomicReactorOptions<MessageType, MessageMetadataType>,
): MessageProcessor<MessageType, MessageMetadataType, UmaDbAtomicHandlerContext> {
    if ('eachBatch' in options && options.eachBatch !== undefined) {
        throw new ValidationError(
            `umaDbAtomicReactor ("${options.processorId}") supports eachMessage only; eachBatch is not supported for atomic UmaDB TrackingInfo commits.`,
        );
    }

    const { downstream, source, ...reactorOpts } = options;

    return reactor<MessageType, MessageMetadataType, UmaDbAtomicHandlerContext>({
        ...reactorOpts,
        processingScope: umaDbProcessingScope(downstream),
        checkpoints: umaDbCheckpointer({ downstream, source }),
    });
}

// ============================================================================
// Standalone UmaDB Consumer (DCB query filtering + umaDbProjector / umaDbPolicy)
// ============================================================================

export type UmaDbConsumerStartFrom = 'start' | 'end' | UmaDbStreamVersion;

export interface UmaDbProcessorContext {
    processorId: string;
    upstream: UmaDbEventStore;
}

/**
 * Low-level processor contract: owns its own starting position (`start`)
 * and event-handling logic (`handle`). The consumer only handles delivery.
 */
export interface UmaDbEventProcessor<EventType extends Event = Event> {
    readonly id: string;
    readonly query?: Query;
    start(context: UmaDbProcessorContext): Promise<UmaDbConsumerStartFrom | null>;
    handle(
        events: ReadEvent<EventType, UmaDbReadEventMetadata>[],
        context: UmaDbProcessorContext,
    ): Promise<void>;
}

export interface UmaDbProjectorOptions<EventType extends Event = Event> {
    processorId: string;
    query?: Query;
    startFrom?: UmaDbConsumerStartFrom;
    /**
     * When `true` (default), checkpoints are stored via UmaDB `TrackingInfo` on
     * `checkpointStore` (which defaults to the upstream `eventStore`).
     * Set to `false` if your projection manages its own checkpoints.
     */
    storeCheckpoints?: boolean;
    checkpointStore?: UmaDbEventStore;
    eachMessage?: (
        event: ReadEvent<EventType, UmaDbReadEventMetadata>,
        context: UmaDbProcessorContext,
    ) => Promise<void> | void;
    eachBatch?: (
        events: ReadEvent<EventType, UmaDbReadEventMetadata>[],
        context: UmaDbProcessorContext,
    ) => Promise<void> | void;
}

export type UmaDbPolicyOutput<OutEvent extends Event = Event> =
    | {
    streamName: string;
    events: OutEvent[];
    expectedStreamVersion?: UmaDbStreamVersion;
}
    | {
    events: OutEvent[];
    tags?: string[] | ((event: OutEvent) => string[]);
    boundary?: Query;
    after?: UmaDbStreamVersion | null;
}
    | void
    | null;

export interface UmaDbPolicyOptions<
    InEvent extends Event = Event,
    OutEvent extends Event = Event,
> {
    processorId: string;
    /** Upstream source name used as UmaDB `TrackingInfo.source`. Defaults to `processorId`. */
    source?: string;
    query?: Query;
    startFrom?: UmaDbConsumerStartFrom;
    /**
     * Downstream UmaDB event store where resulting events and `TrackingInfo` are
     * recorded atomically. Defaults to the consumer's upstream `eventStore`.
     */
    downstream?: UmaDbEventStore;
    /**
     * Pure/async policy function: receives an upstream event and returns new events
     * to record atomically with its upstream position (or `void`/`null` to skip).
     */
    handle: (
        event: ReadEvent<InEvent, UmaDbReadEventMetadata>,
        context: UmaDbProcessorContext & { downstream: UmaDbEventStore },
    ) => Promise<UmaDbPolicyOutput<OutEvent>> | UmaDbPolicyOutput<OutEvent>;
}

/**
 * Creates a projector/reactor processor for read models or side effects.
 */
export function umaDbProjector<EventType extends Event = Event>(
    options: UmaDbProjectorOptions<EventType>,
): UmaDbEventProcessor<EventType> {
    if (!options.eachMessage && !options.eachBatch) {
        throw new TypeError(
            `Processor "${options.processorId}" must define either eachMessage or eachBatch`,
        );
    }

    const useCheckpoints = options.storeCheckpoints ?? true;

    return {
        id: options.processorId,
        query: options.query,
        async start(context) {
            if (useCheckpoints) {
                const store = options.checkpointStore ?? context.upstream;
                const saved = await store.client.getTrackingInfo(options.processorId);
                if (saved !== null) {
                    return saved;
                }
            }
            return options.startFrom ?? 'start';
        },
        async handle(events, context) {
            if (options.eachBatch) {
                await options.eachBatch(events, context);
            }
            if (options.eachMessage) {
                for (const ev of events) {
                    await options.eachMessage(ev, context);
                }
            }
            if (useCheckpoints && events.length > 0) {
                const store = options.checkpointStore ?? context.upstream;
                const lastPosition = events[events.length - 1].metadata.globalPosition;
                await store.client.append([], {
                    trackingInfo: {
                        source: options.processorId,
                        position: BigInt(lastPosition),
                    },
                });
            }
        },
    };
}

/**
 * Creates an atomic exactly-once policy processor: resumes from `downstream.client.getTrackingInfo(source)`
 * and records generated events + upstream `TrackingInfo` in a single atomic UmaDB append.
 */
export function umaDbPolicy<
    InEvent extends Event = Event,
    OutEvent extends Event = Event,
>(options: UmaDbPolicyOptions<InEvent, OutEvent>): UmaDbEventProcessor<InEvent> {
    const source = options.source ?? options.processorId;

    return {
        id: options.processorId,
        query: options.query,
        async start(context) {
            const downstream = options.downstream ?? context.upstream;
            const saved = await downstream.client.getTrackingInfo(source);
            if (saved !== null) {
                return saved;
            }
            return options.startFrom ?? 'start';
        },
        async handle(events, context) {
            const downstream = options.downstream ?? context.upstream;

            for (const ev of events) {
                const trackingInfo = {
                    source,
                    position: BigInt(ev.metadata.globalPosition),
                };

                const result = await options.handle(ev, { ...context, downstream });

                if (!result || result.events.length === 0) {
                    // Advance checkpoint even when policy emits no new events
                    await downstream.client.append([], { trackingInfo });
                } else if ('streamName' in result) {
                    await downstream.appendToStream(result.streamName, result.events, {
                        expectedStreamVersion: result.expectedStreamVersion,
                        trackingInfo,
                    });
                } else {
                    await downstream.appendToBoundary(result.events, {
                        tags: result.tags,
                        boundary: result.boundary,
                        after: result.after,
                        trackingInfo,
                    });
                }
            }
        },
    };
}

export interface UmaDbEventStoreConsumerOptions {
    eventStore: UmaDbEventStore;
    processors?: UmaDbEventProcessor[];
    /** Poll timeout in ms for `nextBatchTimeout` so `stop()` stays responsive. Defaults to `100`. */
    batchTimeoutMs?: number;
}

export interface UmaDbEventStoreConsumer extends AsyncDisposable {
    readonly isRunning: boolean;
    readonly processors: UmaDbEventProcessor[];

    processor<EventType extends Event = Event>(
        proc: UmaDbEventProcessor<EventType>,
    ): UmaDbEventProcessor<EventType>;

    projector<EventType extends Event = Event>(
        options: UmaDbProjectorOptions<EventType>,
    ): UmaDbEventProcessor<EventType>;

    policy<InEvent extends Event = Event, OutEvent extends Event = Event>(
        options: UmaDbPolicyOptions<InEvent, OutEvent>,
    ): UmaDbEventProcessor<InEvent>;

    start(): Promise<void>;
    stop(): Promise<void>;
    close(): Promise<void>;
}

export function umaDbEventStoreConsumer(
    options: UmaDbEventStoreConsumerOptions,
): UmaDbEventStoreConsumer {
    const { eventStore } = options;
    const batchTimeoutMs = options.batchTimeoutMs ?? 100;

    let isRunning = false;
    let startPromise: Promise<void> | undefined;
    const activeSubscriptions = new Set<UmaDbEventStoreSubscription>();
    const processors: UmaDbEventProcessor[] = [...(options.processors ?? [])];

    const register = <EventType extends Event = Event>(
        proc: UmaDbEventProcessor<EventType>,
    ): UmaDbEventProcessor<EventType> => {
        processors.push(proc as unknown as UmaDbEventProcessor);
        return proc;
    };

    const resolveAfter = async (
        startFrom: UmaDbConsumerStartFrom | null,
    ): Promise<UmaDbStreamVersion | null> => {
        if (startFrom === null || startFrom === 'start') return null;
        if (startFrom === 'end') return await eventStore.client.head();
        return startFrom;
    };

    const runProcessor = async (proc: UmaDbEventProcessor): Promise<void> => {
        const context: UmaDbProcessorContext = {
            processorId: proc.id,
            upstream: eventStore,
        };

        const startFrom = await proc.start(context);
        const after = await resolveAfter(startFrom);
        const sub = await eventStore.subscribe({
            query: proc.query,
            after,
        });
        activeSubscriptions.add(sub);

        try {
            while (isRunning) {
                let batch;
                try {
                    batch = await sub.nextBatchTimeout(batchTimeoutMs);
                } catch (err) {
                    if (err instanceof TimeoutError) {
                        continue;
                    }
                    if (err instanceof CancelledByUserError && !isRunning) {
                        break;
                    }
                    throw err;
                }

                if (batch.length === 0) {
                    break;
                }

                await proc.handle(batch, context);
            }
        } finally {
            activeSubscriptions.delete(sub);
            sub.cancel();
        }
    };

    const start = async (): Promise<void> => {
        if (isRunning && startPromise) {
            return startPromise;
        }
        isRunning = true;
        startPromise = Promise.all(processors.map((p) => runProcessor(p))).then(() => undefined);
        return startPromise;
    };

    const stop = async (): Promise<void> => {
        if (!isRunning) return;
        isRunning = false;
        for (const sub of activeSubscriptions) {
            sub.cancel();
        }
        if (startPromise) {
            await startPromise;
            startPromise = undefined;
        }
    };

    return {
        get isRunning() {
            return isRunning;
        },
        processors,
        processor: register,
        projector: (opts) => register(umaDbProjector(opts)),
        policy: (opts) => register(umaDbPolicy(opts)),
        start,
        stop,
        close: stop,
        async [Symbol.asyncDispose]() {
            await stop();
        },
    };
}