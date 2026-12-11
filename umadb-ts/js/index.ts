import {
    NativeClient,
    NativeEmbeddedServer,
    NativeHealthWatch,
    NativeReadStream,
    NativeSubscription,
    type JsClientOptions,
    type JsEvent,
    type JsQuery,
    type JsQueryItem,
    type JsSequencedEvent,
    type JsServerConfig,
    type JsServerInfo,
    type JsServingStatus,
    type JsTrackingInfo,
} from './native.js';
import { rethrowTypedError } from './errors.js';

export * from './errors.js';

export const ServingStatus = {
    Unknown: 'Unknown',
    Serving: 'Serving',
    NotServing: 'NotServing',
    ServiceUnknown: 'ServiceUnknown',
} as const;

export type ServingStatus = JsServingStatus;

export type {
    JsClientOptions as ClientOptions,
    JsQuery as Query,
    JsQueryItem as QueryItem,
    JsServerConfig as ServerConfig,
    JsServerInfo as ServerInfo,
};

export type PositionInput = bigint | number;

function toBigInt(val: PositionInput | null | undefined): bigint | undefined {
    if (val === undefined || val === null) return undefined;
    if (typeof val === 'bigint') {
        if (val < 0n) {
            throw new TypeError(`Position must be a non-negative integer, got ${val}`);
        }
        return val;
    }
    if (!Number.isSafeInteger(val) || val < 0) {
        throw new TypeError(`Position must be a non-negative safe integer, got ${val}`);
    }
    return BigInt(val);
}
export interface EventInput {
    eventType: string;
    data: Uint8Array | Buffer;
    tags?: string[];
    uuid?: string;
    metadata?: Record<string, string>;
}

export interface TrackingInfoOutput {
    source: string;
    position: bigint;
}

export interface SequencedEvent {
    position: bigint;
    event: {
        eventType: string;
        data: Uint8Array;
        tags: string[];
        uuid?: string;
        metadata: Record<string, string>;
    };
    trackingInfo?: TrackingInfoOutput;
}

export interface AppendCondition {
    failIfEventsMatch: JsQuery;
    after?: PositionInput | null;
}

export interface TrackingInfoInput {
    source: string;
    position: PositionInput;
}

export interface ReadOptions {
    query?: JsQuery;
    after?: PositionInput | null;
    backwards?: boolean;
    limit?: number;
}

export interface ReadWithHeadResult {
    events: SequencedEvent[];
    head: bigint | null;
}

export interface SubscribeOptions {
    query?: JsQuery;
    after?: PositionInput | null;
}

function mapTrackingInfo(raw: JsTrackingInfo | null | undefined): TrackingInfoOutput | undefined {
    if (!raw) return undefined;
    return {
        source: raw.source,
        position: raw.position,
    };
}

function mapSequencedEvent(raw: JsSequencedEvent): SequencedEvent {
    return {
        position: raw.position,
        event: {
            eventType: raw.event.eventType,
            data: raw.event.data,
            tags: raw.event.tags ?? [],
            uuid: raw.event.uuid,
            metadata: raw.event.metadata ?? {},
        },
        trackingInfo: mapTrackingInfo(raw.trackingInfo),
    };
}

export class ReadResponse implements AsyncIterable<SequencedEvent>, AsyncDisposable {
    constructor(private readonly native: NativeReadStream) {}

    async nextBatch(): Promise<SequencedEvent[]> {
        try {
            const batch = await this.native.nextBatch();
            return batch.map(mapSequencedEvent);
        } catch (err) {
            rethrowTypedError(err);
        }
    }

    async nextBatchTimeout(timeoutMs: number): Promise<SequencedEvent[]> {
        try {
            const batch = await this.native.nextBatchTimeout(timeoutMs);
            return batch.map(mapSequencedEvent);
        } catch (err) {
            rethrowTypedError(err);
        }
    }

    async head(): Promise<bigint | null> {
        try {
            return await this.native.head();
        } catch (err) {
            rethrowTypedError(err);
        }
    }

    cancel(): void {
        this.native.cancel();
    }

    async collect(): Promise<SequencedEvent[]> {
        const items: SequencedEvent[] = [];
        for await (const item of this) {
            items.push(item);
        }
        return items;
    }

    async *[Symbol.asyncIterator](): AsyncGenerator<SequencedEvent, void, undefined> {
        try {
            while (true) {
                const next = await this.native.next().catch(rethrowTypedError);
                if (next === null) break;
                yield mapSequencedEvent(next);
            }
        } finally {
            this.native.cancel();
        }
    }

    async [Symbol.asyncDispose](): Promise<void> {
        this.cancel();
    }
}

export class Subscription implements AsyncIterable<SequencedEvent>, AsyncDisposable {
    constructor(private readonly native: NativeSubscription) {}

    async nextBatch(): Promise<SequencedEvent[]> {
        try {
            const batch = await this.native.nextBatch();
            return batch.map(mapSequencedEvent);
        } catch (err) {
            rethrowTypedError(err);
        }
    }

    async nextBatchTimeout(timeoutMs: number): Promise<SequencedEvent[]> {
        try {
            const batch = await this.native.nextBatchTimeout(timeoutMs);
            return batch.map(mapSequencedEvent);
        } catch (err) {
            rethrowTypedError(err);
        }
    }

    cancel(): void {
        this.native.cancel();
    }

    async *[Symbol.asyncIterator](): AsyncGenerator<SequencedEvent, void, undefined> {
        try {
            while (true) {
                const next = await this.native.next().catch(rethrowTypedError);
                if (next === null) break;
                yield mapSequencedEvent(next);
            }
        } finally {
            this.native.cancel();
        }
    }

    async [Symbol.asyncDispose](): Promise<void> {
        this.cancel();
    }
}

export class HealthWatch implements AsyncIterable<JsServingStatus>, AsyncDisposable {
    constructor(private readonly native: NativeHealthWatch) {}

    async nextTimeout(timeoutMs: number): Promise<JsServingStatus | null> {
        try {
            return await this.native.nextTimeout(timeoutMs);
        } catch (err) {
            rethrowTypedError(err);
        }
    }

    cancel(): void {
        this.native.cancel();
    }

    async *[Symbol.asyncIterator](): AsyncGenerator<JsServingStatus, void, undefined> {
        try {
            while (true) {
                const next = await this.native.next().catch(rethrowTypedError);
                if (next === null) break;
                yield next;
            }
        } finally {
            this.native.cancel();
        }
    }

    async [Symbol.asyncDispose](): Promise<void> {
        this.cancel();
    }
}

export class Client {
    private constructor(private readonly native: NativeClient) {}

    static async connect(url: string, options?: JsClientOptions): Promise<Client> {
        try {
            const native = await NativeClient.connect(url, options);
            return new Client(native);
        } catch (err) {
            rethrowTypedError(err);
        }
    }

    async url(): Promise<string> {
        return await this.native.url();
    }

    async getServerInfo(): Promise<JsServerInfo> {
        try {
            return await this.native.getServerInfo();
        } catch (err) {
            rethrowTypedError(err);
        }
    }

    close(): void {
        this.native.close();
    }

    async append(
        events: EventInput[],
        options?: {
            condition?: AppendCondition;
            trackingInfo?: TrackingInfoInput;
        },
    ): Promise<bigint> {
        try {
            const jsEvents: JsEvent[] = events.map((e) => ({
                eventType: e.eventType,
                data: e.data instanceof Uint8Array ? e.data : new Uint8Array(e.data),
                tags: e.tags,
                uuid: e.uuid,
                metadata: e.metadata,
            }));

            const cond = options?.condition
                ? {
                    failIfEventsMatch: options.condition.failIfEventsMatch,
                    after: toBigInt(options.condition.after),
                }
                : undefined;

            const tracking = options?.trackingInfo
                ? {
                    source: options.trackingInfo.source,
                    position: toBigInt(options.trackingInfo.position)!,
                }
                : undefined;

            return await this.native.append(jsEvents, cond, tracking);
        } catch (err) {
            rethrowTypedError(err);
        }
    }

    async read(options?: ReadOptions): Promise<ReadResponse> {
        try {
            const stream = await this.native.read(
                options
                    ? {
                        query: options.query,
                        after: toBigInt(options.after),
                        backwards: options.backwards,
                        limit: options.limit,
                    }
                    : undefined,
            );
            return new ReadResponse(stream);
        } catch (err) {
            rethrowTypedError(err);
        }
    }

    async readWithHead(options?: ReadOptions): Promise<ReadWithHeadResult> {
        try {
            const res = await this.native.readWithHead(
                options
                    ? {
                        query: options.query,
                        after: toBigInt(options.after),
                        backwards: options.backwards,
                        limit: options.limit,
                    }
                    : undefined,
            );
            return {
                events: res.events.map(mapSequencedEvent),
                head: res.head ?? null,
            };
        } catch (err) {
            rethrowTypedError(err);
        }
    }

    async subscribe(options?: SubscribeOptions): Promise<Subscription> {
        try {
            const sub = await this.native.subscribe(
                options
                    ? {
                        query: options.query,
                        after: toBigInt(options.after),
                    }
                    : undefined,
            );
            return new Subscription(sub);
        } catch (err) {
            rethrowTypedError(err);
        }
    }

    async head(): Promise<bigint | null> {
        try {
            return await this.native.head();
        } catch (err) {
            rethrowTypedError(err);
        }
    }

    async getTrackingInfo(source: string): Promise<bigint | null> {
        try {
            return await this.native.getTrackingInfo(source);
        } catch (err) {
            rethrowTypedError(err);
        }
    }

    async checkHealth(service = ''): Promise<JsServingStatus> {
        try {
            return await this.native.checkHealth(service);
        } catch (err) {
            rethrowTypedError(err);
        }
    }

    async watchHealth(service = ''): Promise<HealthWatch> {
        try {
            const watch = await this.native.watchHealth(service);
            return new HealthWatch(watch);
        } catch (err) {
            rethrowTypedError(err);
        }
    }
}

export class EmbeddedServer implements AsyncDisposable {
    private constructor(private readonly native: NativeEmbeddedServer) {}

    static async start(config: JsServerConfig): Promise<EmbeddedServer> {
        try {
            const native = await NativeEmbeddedServer.start(config);
            return new EmbeddedServer(native);
        } catch (err) {
            rethrowTypedError(err);
        }
    }

    get url(): string {
        return this.native.url;
    }

    async stop(): Promise<void> {
        try {
            await this.native.stop();
        } catch (err) {
            rethrowTypedError(err);
        }
    }

    async [Symbol.asyncDispose](): Promise<void> {
        await this.stop();
    }
}