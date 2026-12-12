import { describe, expect, it } from 'vitest';
import type { Event } from '@event-driven-io/emmett';
import { umaDbEventStoreConsumer } from '../dist/index.js';
import { withUmaDbEventStore } from '../dist/testing.js';

type CartEvent =
    | Event<'ItemAdded', { productId: string; quantity: number }>
    | Event<'CartCheckedOut', { total: number }>;

async function waitFor(predicate: () => boolean, timeoutMs = 2000): Promise<void> {
    const deadline = Date.now() + timeoutMs;
    while (!predicate()) {
        if (Date.now() > deadline) {
            throw new Error(`Timed out after ${timeoutMs}ms waiting for condition`);
        }
        await new Promise((r) => setTimeout(r, 10));
    }
}

describe('umaDbEventStoreConsumer', () => {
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

    it('resumes from UmaDB TrackingInfo checkpoints without reprocessing', async () => {
        await withUmaDbEventStore(async (eventStore) => {
            const seenPositions: bigint[] = [];

            // Append 2 initial events
            await eventStore.appendToStream<CartEvent>('cart-1', [
                { type: 'ItemAdded', data: { productId: 'a', quantity: 1 } },
                { type: 'ItemAdded', data: { productId: 'b', quantity: 1 } },
            ]);

            // First consumer run processes positions 1n and 2n
            const consumer1 = umaDbEventStoreConsumer({ eventStore, batchTimeoutMs: 25 });
            consumer1.reactor<CartEvent>({
                processorId: 'durable-reactor',
                eachMessage: (ev) => {
                    seenPositions.push(ev.metadata.globalPosition);
                },
            });

            const run1 = consumer1.start();
            await waitFor(() => seenPositions.length === 2);
            await consumer1.stop();
            await run1;

            expect(seenPositions).toEqual([1n, 2n]);
            expect(await eventStore.client.getTrackingInfo('durable-reactor')).toBe(2n);

            // Append a 3rd event while consumer is offline
            await eventStore.appendToStream<CartEvent>('cart-1', [
                { type: 'CartCheckedOut', data: { total: 42 } },
            ]);

            // Second consumer run with same processorId resumes strictly from position 3n
            const consumer2 = umaDbEventStoreConsumer({ eventStore, batchTimeoutMs: 25 });
            consumer2.reactor<CartEvent>({
                processorId: 'durable-reactor',
                eachMessage: (ev) => {
                    seenPositions.push(ev.metadata.globalPosition);
                },
            });

            const run2 = consumer2.start();
            await waitFor(() => seenPositions.length === 3);
            await consumer2.stop();
            await run2;

            expect(seenPositions).toEqual([1n, 2n, 3n]);
            expect(await eventStore.client.getTrackingInfo('durable-reactor')).toBe(3n);
        });
    });

    it('filters subscriptions using UmaDB DCB queries', async () => {
        await withUmaDbEventStore(async (eventStore) => {
            const checkouts: number[] = [];

            await eventStore.appendToStream<CartEvent>('cart-1', [
                { type: 'ItemAdded', data: { productId: 'a', quantity: 1 } },
                { type: 'CartCheckedOut', data: { total: 100 } },
                { type: 'ItemAdded', data: { productId: 'b', quantity: 2 } },
                { type: 'CartCheckedOut', data: { total: 250 } },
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