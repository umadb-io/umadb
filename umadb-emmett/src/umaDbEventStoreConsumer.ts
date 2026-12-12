import type { Event, ReadEvent } from '@event-driven-io/emmett';
import {
    CancelledByUserError,
    TimeoutError,
    type Query,
    type Subscription,
} from 'umadb';
import {
    deserializeUmaDbEvent,
    type UmaDbEventStore,
    type UmaDbReadEventMetadata,
    type UmaDbStreamVersion,
} from './umaDbEventStore.js';

export type UmaDbConsumerStartFrom = 'start' | 'end' | UmaDbStreamVersion;

export interface UmaDbProcessorContext {
    processorId: string;
    eventStore: UmaDbEventStore;
}

export interface UmaDbEventProcessorOptions<EventType extends Event = Event> {
    /** Unique processor ID — also used as the UmaDB `TrackingInfo.source` checkpoint key. */
    processorId: string;

    /** Optional UmaDB DCB query to filter which event types/tags this processor receives. */
    query?: Query;

    /** Where to start if no checkpoint exists yet. Defaults to `'start'`. */
    startFrom?: UmaDbConsumerStartFrom;

    /**
     * When `true` (default), loads the last checkpoint from `client.getTrackingInfo(processorId)`
     * on startup and atomically records the latest processed position after each batch.
     */
    storeCheckpoints?: boolean;

    /** Handle one event at a time (convenience alternative to `eachBatch`). */
    eachMessage?: (
        event: ReadEvent<EventType, UmaDbReadEventMetadata>,
        context: UmaDbProcessorContext,
    ) => Promise<void> | void;

    /** Handle a batch of events delivered by UmaDB. */
    eachBatch?: (
        events: ReadEvent<EventType, UmaDbReadEventMetadata>[],
        context: UmaDbProcessorContext,
    ) => Promise<void> | void;
}

export interface UmaDbEventProcessor<EventType extends Event = Event>
    extends UmaDbEventProcessorOptions<EventType> {
    readonly id: string;
}

export interface UmaDbEventStoreConsumerOptions {
    eventStore: UmaDbEventStore;
    processors?: UmaDbEventProcessorOptions[];
    /** Poll timeout in ms for `nextBatchTimeout` so `stop()` stays responsive. Defaults to `100`. */
    batchTimeoutMs?: number;
}

export interface UmaDbEventStoreConsumer extends AsyncDisposable {
    readonly isRunning: boolean;
    readonly processors: UmaDbEventProcessor[];

    processor<EventType extends Event = Event>(
        options: UmaDbEventProcessorOptions<EventType>,
    ): UmaDbEventProcessor<EventType>;

    /** Emmett-style alias for `processor()` for read-model projections. */
    projector<EventType extends Event = Event>(
        options: UmaDbEventProcessorOptions<EventType>,
    ): UmaDbEventProcessor<EventType>;

    /** Emmett-style alias for `processor()` for side-effect reactors. */
    reactor<EventType extends Event = Event>(
        options: UmaDbEventProcessorOptions<EventType>,
    ): UmaDbEventProcessor<EventType>;

    /** Starts all registered processors and resolves once `stop()` has completed. */
    start(): Promise<void>;

    /** Cancels all active subscriptions and waits for in-flight batches to finish. */
    stop(): Promise<void>;

    /** Alias for `stop()`. */
    close(): Promise<void>;
}

export function umaDbEventStoreConsumer(
    options: UmaDbEventStoreConsumerOptions,
): UmaDbEventStoreConsumer {
    const { eventStore } = options;
    const batchTimeoutMs = options.batchTimeoutMs ?? 100;

    let isRunning = false;
    let startPromise: Promise<void> | undefined;
    const activeSubscriptions = new Set<Subscription>();
    const processors: UmaDbEventProcessor[] = [];

    const registerProcessor = <EventType extends Event = Event>(
        procOptions: UmaDbEventProcessorOptions<EventType>,
    ): UmaDbEventProcessor<EventType> => {
        if (!procOptions.eachMessage && !procOptions.eachBatch) {
            throw new TypeError(
                `Processor "${procOptions.processorId}" must define either eachMessage or eachBatch`,
            );
        }
        const proc: UmaDbEventProcessor<EventType> = {
            ...procOptions,
            id: procOptions.processorId,
        };
        processors.push(proc as unknown as UmaDbEventProcessor);
        return proc;
    };

    for (const proc of options.processors ?? []) {
        registerProcessor(proc);
    }

    const resolveStartAfter = async (
        proc: UmaDbEventProcessor,
    ): Promise<UmaDbStreamVersion | null> => {
        const useCheckpoints = proc.storeCheckpoints ?? true;
        if (useCheckpoints) {
            const saved = await eventStore.client.getTrackingInfo(proc.processorId);
            if (saved !== null) {
                return saved;
            }
        }

        const startFrom = proc.startFrom ?? 'start';
        if (startFrom === 'start') return null;
        if (startFrom === 'end') return await eventStore.client.head();
        return startFrom;
    };

    const runProcessor = async (proc: UmaDbEventProcessor): Promise<void> => {
        const useCheckpoints = proc.storeCheckpoints ?? true;
        const after = await resolveStartAfter(proc);
        const sub = await eventStore.client.subscribe({
            query: proc.query,
            after,
        });
        activeSubscriptions.add(sub);

        const context: UmaDbProcessorContext = {
            processorId: proc.processorId,
            eventStore,
        };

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

                const readEvents = batch.map((seq) => deserializeUmaDbEvent(seq));

                if (proc.eachBatch) {
                    await proc.eachBatch(readEvents, context);
                }
                if (proc.eachMessage) {
                    for (const ev of readEvents) {
                        await proc.eachMessage(ev, context);
                    }
                }

                if (useCheckpoints) {
                    const lastPosition = batch[batch.length - 1].position;
                    await eventStore.client.append([], {
                        trackingInfo: {
                            source: proc.processorId,
                            position: lastPosition,
                        },
                    });
                }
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
        processor: registerProcessor,
        projector: registerProcessor,
        reactor: registerProcessor,
        start,
        stop,
        close: stop,
        async [Symbol.asyncDispose]() {
            await stop();
        },
    };
}