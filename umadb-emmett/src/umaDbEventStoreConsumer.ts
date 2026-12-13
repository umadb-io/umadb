import type { Event, ReadEvent } from '@event-driven-io/emmett';
import { CancelledByUserError, TimeoutError, type Query } from 'umadb';
import type {
    UmaDbEventStore,
    UmaDbEventStoreSubscription,
    UmaDbReadEventMetadata,
    UmaDbStreamVersion,
} from './umaDbEventStore.js';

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