import { describe, expect, it } from 'vitest';
import {
    reactor,
    type Event, inMemoryCheckpointer, IllegalStateError, STREAM_DOES_NOT_EXIST, getInMemoryEventStore,
} from '@event-driven-io/emmett';
import { umaDbAtomicReactor, umaDbEventStoreConsumer } from '../dist/index.js';
import { withUmaDbEventStore } from '../dist/testing.js';
type CartEvent =
    | Event<'ItemAdded', { productId: string; quantity: number }>
    | Event<'CartCheckedOut', { cartId: string; total: number }>;

type BillingEvent = Event<'InvoiceIssued', { cartId: string; amount: number }>;

async function waitFor(predicate: () => boolean | Promise<boolean>, timeoutMs = 2000): Promise<void> {
    const deadline = Date.now() + timeoutMs;
    while (!(await predicate())) {
        if (Date.now() > deadline) {
            throw new Error(`Timed out after ${timeoutMs}ms waiting for condition`);
        }
        await new Promise((r) => setTimeout(r, 10));
    }
}

describe('umaDbEventStore.subscribe & umaDbEventStoreConsumer', () => {
    it('subscribes directly via eventStore.subscribe() with deserialized ReadEvents', async () => {
        await withUmaDbEventStore(async (eventStore) => {
            await eventStore.appendToStream<CartEvent>('cart-1', [
                { type: 'ItemAdded', data: { productId: 'shoes', quantity: 2 } },
            ]);

                await using sub = await eventStore.subscribe<CartEvent>();
            for await (const ev of sub) {
                expect(ev.type).toBe('ItemAdded');
                expect(ev.data).toEqual({ productId: 'shoes', quantity: 2 });
                expect(ev.metadata.streamName).toBe('cart-1');
                expect(ev.metadata.globalPosition).toBe('1');
                break;
            }
        });
    });

    it('projects live events across streams and stops cleanly', async () => {
        await withUmaDbEventStore(async (eventStore) => {
            const totals: Record<string, number> = {};

            const consumer = umaDbEventStoreConsumer({
                eventStore,
                batchTimeoutMs: 25,
            });

            consumer.projector<CartEvent>({
                processorId: 'cart-totals',
                eachMessage: (ev) => {
                    if (ev.type === 'ItemAdded') {
                        totals[ev.data.productId] =
                            (totals[ev.data.productId] ?? 0) + ev.data.quantity;
                    }
                },
            });

            const running = consumer.start();

            await eventStore.appendToStream<CartEvent>('cart-1', [
                { type: 'ItemAdded', data: { productId: 'shoes', quantity: 2 } },
            ]);
            await eventStore.appendToStream<CartEvent>('cart-2', [
                { type: 'ItemAdded', data: { productId: 'shoes', quantity: 3 } },
                { type: 'ItemAdded', data: { productId: 'hat', quantity: 1 } },
            ]);

            await waitFor(() => totals.shoes === 5 && totals.hat === 1);

            await consumer.stop();
            await running;

            expect(consumer.isRunning).toBe(false);
            expect(await eventStore.client.getTrackingInfo('cart-totals')).toBe(3n);
        });
    });

    it('runs an atomic exactly-once policy from an upstream UmaDB to a downstream UmaDB', async () => {
        await withUmaDbEventStore(async (upstream) => {
            await withUmaDbEventStore(async (downstream) => {
                // Append 2 events upstream (only the second triggers an invoice)
                await upstream.appendToStream<CartEvent>('cart-1', [
                    { type: 'ItemAdded', data: { productId: 'shoes', quantity: 1 } },
                    { type: 'CartCheckedOut', data: { cartId: 'cart-1', total: 99 } },
                ]);

                const createConsumer = () => {
                    const consumer = umaDbEventStoreConsumer({
                        eventStore: upstream,
                        batchTimeoutMs: 25,
                    });
                    consumer.policy<CartEvent, BillingEvent>({
                        processorId: 'billing-policy',
                        source: 'carts-upstream',
                        downstream,
                        handle: (ev) => {
                            if (ev.type === 'CartCheckedOut') {
                                return {
                                    streamName: `invoice-${ev.data.cartId}`,
                                    events: [
                                        {
                                            type: 'InvoiceIssued',
                                            data: {
                                                cartId: ev.data.cartId,
                                                amount: ev.data.total,
                                            },
                                        },
                                    ],
                                };
                            }
                        },
                    });
                    return consumer;
                };

                // Run 1: processes upstream positions 1n and 2n, atomically writing invoice-cart-1 + trackingInfo
                const consumer1 = createConsumer();
                const run1 = consumer1.start();
                await waitFor(async () => (await downstream.client.getTrackingInfo('carts-upstream')) === 2n);
                await consumer1.stop();
                await run1;

                const inv1 = await downstream.readStream<BillingEvent>('invoice-cart-1');
                expect(inv1.events).toHaveLength(1);
                expect(inv1.events[0].data).toEqual({ cartId: 'cart-1', amount: 99 });

                // Append a 3rd upstream event while offline
                await upstream.appendToStream<CartEvent>('cart-2', [
                    { type: 'CartCheckedOut', data: { cartId: 'cart-2', total: 150 } },
                ]);

                // Run 2: resumes strictly from downstream's checkpoint (2n) -> processes only 3n
                const consumer2 = createConsumer();
                const run2 = consumer2.start();
                await waitFor(async () => (await downstream.client.getTrackingInfo('carts-upstream')) === 3n);
                await consumer2.stop();
                await run2;

                // cart-1 was not reprocessed; cart-2 now has its invoice
                expect((await downstream.readStream<BillingEvent>('invoice-cart-1')).events).toHaveLength(1);
                const inv2 = await downstream.readStream<BillingEvent>('invoice-cart-2');
                expect(inv2.events).toHaveLength(1);
                expect(inv2.events[0].data).toEqual({ cartId: 'cart-2', amount: 150 });
            });
        });
    });

    it('filters subscriptions using UmaDB DCB queries', async () => {
        await withUmaDbEventStore(async (eventStore) => {
            const checkouts: number[] = [];

            await eventStore.appendToStream<CartEvent>('cart-1', [
                { type: 'ItemAdded', data: { productId: 'a', quantity: 1 } },
                { type: 'CartCheckedOut', data: { cartId: 'cart-1', total: 100 } },
                { type: 'ItemAdded', data: { productId: 'b', quantity: 2 } },
                { type: 'CartCheckedOut', data: { cartId: 'cart-1', total: 250 } },
            ]);

            const consumer = umaDbEventStoreConsumer({ eventStore, batchTimeoutMs: 25 });
            consumer.projector<CartEvent>({
                processorId: 'checkout-only',
                query: { items: [{ types: ['CartCheckedOut'] }] },
                eachMessage: (ev) => {
                    if (ev.type === 'CartCheckedOut') {
                        checkouts.push(ev.data.total);
                    }
                },
            });

            const running = consumer.start();
            await waitFor(() => checkouts.length === 2);
            await consumer.stop();
            await running;

            expect(checkouts).toEqual([100, 250]);
        });
    });
});

describe('eventStore.consumer() (Emmett v1 contract)', () => {
    it('processes historical and live events via reactor and whenCaughtUp()', async () => {
        await withUmaDbEventStore(async (eventStore) => {
            const seen: string[] = [];

            await eventStore.appendToStream<CartEvent>('cart-1', [
                { type: 'ItemAdded', data: { productId: 'shoes', quantity: 1 } },
            ]);

            const consumer = eventStore.consumer<CartEvent>();
            consumer.reactor(
                reactor<CartEvent>({
                    processorId: 'cart-reactor',
                    checkpoints: inMemoryCheckpointer(),
                    eachMessage: (ev) => {
                        if (ev.type === 'ItemAdded') {
                            seen.push(ev.data.productId);
                        }
                    },
                }),
            );

            const running = consumer.start();
            try {
                await consumer.whenStarted();

                await eventStore.appendToStream<CartEvent>('cart-2', [
                    { type: 'ItemAdded', data: { productId: 'hat', quantity: 2 } },
                ]);

                await consumer.whenCaughtUp({ timeout: 2000 });
            } finally {
                await consumer.stop();
                await running;
            }

            expect(consumer.isRunning).toBe(false);
            expect(seen).toEqual(['shoes', 'hat']);
        });
    });

    it('supports startFrom: END to skip historical events', async () => {
        await withUmaDbEventStore(async (eventStore) => {
            const seen: string[] = [];

            await eventStore.appendToStream<CartEvent>('cart-1', [
                { type: 'ItemAdded', data: { productId: 'old-item', quantity: 1 } },
            ]);

            const consumer = eventStore.consumer<CartEvent>();
            consumer.reactor(
                reactor<CartEvent>({
                    processorId: 'live-only-reactor',
                    startFrom: 'END',
                    checkpoints: inMemoryCheckpointer(),
                    eachMessage: (ev) => {
                        if (ev.type === 'ItemAdded') {
                            seen.push(ev.data.productId);
                        }
                    },
                }),
            );

            const running = consumer.start();
            try {
                await consumer.whenStarted();

                await eventStore.appendToStream<CartEvent>('cart-2', [
                    { type: 'ItemAdded', data: { productId: 'new-item', quantity: 1 } },
                ]);

                await consumer.whenCaughtUp({ timeout: 2000 });
            } finally {
                await consumer.stop();
                await running;
            }

            expect(seen).toEqual(['new-item']);
        });
    });
});

describe('umaDbAtomicReactor (Emmett v1 consumer integration)', () => {
    it('Scenario 2: consumes from a non-UmaDB upstream (InMemoryEventStore) and commits atomically to downstream UmaDB', async () => {
        const upstream = getInMemoryEventStore();

        await withUmaDbEventStore(async (downstream) => {
            await upstream.appendToStream<CartEvent>('cart-1', [
                { type: 'ItemAdded', data: { productId: 'shoes', quantity: 1 } },
                { type: 'CartCheckedOut', data: { cartId: 'cart-1', total: 120 } },
            ]);

            const consumer = upstream.consumer<CartEvent>();
            consumer.reactor(
                umaDbAtomicReactor<CartEvent>({
                    processorId: 'inmem-to-umadb-billing',
                    source: 'inmem-carts',
                    downstream,
                    eachMessage: async (ev, { session }) => {
                        if (ev.type === 'CartCheckedOut') {
                            await session.appendToStream<BillingEvent>(
                                `invoice-${ev.data.cartId}`,
                                [
                                    {
                                        type: 'InvoiceIssued',
                                        data: { cartId: ev.data.cartId, amount: ev.data.total },
                                    },
                                ],
                                { expectedStreamVersion: STREAM_DOES_NOT_EXIST },
                            );
                        }
                    },
                }),
            );

            const running = consumer.start();
            try {
                await consumer.whenStarted();
                await consumer.whenCaughtUp({ timeout: 2000 });
            } finally {
                await consumer.stop();
                await running;
            }

            // Both the skipped event (1) and checkout event (2) advanced TrackingInfo on downstream UmaDB
            expect(await downstream.client.getTrackingInfo('inmem-carts')).toBe(2n);
            const invoice = await downstream.readStream<BillingEvent>('invoice-cart-1');
            expect(invoice.events).toHaveLength(1);
            expect(invoice.events[0].data).toEqual({ cartId: 'cart-1', amount: 120 });
        });
    });

    it('Scenario 3: consumes from upstream UmaDB into downstream UmaDB and resumes from TrackingInfo on restart', async () => {
        await withUmaDbEventStore(async (upstream) => {
            await withUmaDbEventStore(async (downstream) => {
                await upstream.appendToStream<CartEvent>('cart-1', [
                    { type: 'ItemAdded', data: { productId: 'shoes', quantity: 1 } },
                    { type: 'CartCheckedOut', data: { cartId: 'cart-1', total: 99 } },
                ]);

                const makeProcessorWithDownstreamUmadb = () =>
                    umaDbAtomicReactor<CartEvent>({
                        processorId: 'umadb-to-umadb-billing',
                        source: 'carts-v1',
                        downstream,
                        eachMessage: async (ev, { session }) => {
                            if (ev.type === 'CartCheckedOut') {
                                await session.appendToStream<BillingEvent>(
                                    `invoice-${ev.data.cartId}`,
                                    [
                                        {
                                            type: 'InvoiceIssued',
                                            data: { cartId: ev.data.cartId, amount: ev.data.total },
                                        },
                                    ],
                                    { expectedStreamVersion: STREAM_DOES_NOT_EXIST },
                                );
                            }
                        },
                    });

                // Run 1
                const c1 = upstream.consumer<CartEvent>();
                c1.reactor(makeProcessorWithDownstreamUmadb());
                const r1 = c1.start();
                try {
                    await c1.whenCaughtUp({ timeout: 2000 });
                } finally {
                    await c1.stop();
                    await r1;
                }
                expect(await downstream.client.getTrackingInfo('carts-v1')).toBe(2n);

                // Append while consumer is offline
                await upstream.appendToStream<CartEvent>('cart-2', [
                    { type: 'CartCheckedOut', data: { cartId: 'cart-2', total: 250 } },
                ]);

                // Run 2: resumes from 2n via umaDbCheckpointer.read() — would fail STREAM_DOES_NOT_EXIST if cart-1 re-ran!
                const c2 = upstream.consumer<CartEvent>();
                c2.reactor(makeProcessorWithDownstreamUmadb());
                const r2 = c2.start();
                try {
                    await c2.whenCaughtUp({ timeout: 2000 });
                } finally {
                    await c2.stop();
                    await r2;
                }

                expect(await downstream.client.getTrackingInfo('carts-v1')).toBe(3n);
                expect((await downstream.readStream<BillingEvent>('invoice-cart-2')).events[0].data)
                    .toEqual({ cartId: 'cart-2', amount: 250 });
            });
        });
    });

    it('rejects multiple AppendConditions within a single message scope with IllegalStateError', async () => {
        await withUmaDbEventStore(async (eventStore) => {
            let caughtError: unknown;

            await eventStore.appendToStream<CartEvent>('cart-1', [
                { type: 'CartCheckedOut', data: { cartId: 'cart-1', total: 50 } },
            ]);

            const consumer = eventStore.consumer<CartEvent>();
            consumer.reactor(
                umaDbAtomicReactor<CartEvent>({
                    processorId: 'misbehaving-reactor',
                    downstream: eventStore,
                    eachMessage: async (_ev, { session }) => {
                        try {
                            await session.appendToStream(
                                'stream-a',
                                [{ type: 'InvoiceIssued', data: { cartId: '1', amount: 50 } }],
                                { expectedStreamVersion: STREAM_DOES_NOT_EXIST },
                            );
                            // Second concurrency condition in the same scope must throw immediately
                            await session.appendToStream(
                                'stream-b',
                                [{ type: 'InvoiceIssued', data: { cartId: '1', amount: 50 } }],
                                { expectedStreamVersion: STREAM_DOES_NOT_EXIST },
                            );
                        } catch (err) {
                            caughtError = err;
                            throw err;
                        }
                    },
                }),
            );

            const running = consumer.start();
            try {
                await waitFor(() => caughtError !== undefined);
            } finally {
                await consumer.stop();
                await running.catch(() => undefined);
            }

            expect(caughtError).toBeInstanceOf(IllegalStateError);
        });
    });
});