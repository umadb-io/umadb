import { describe, expect, it } from 'vitest';
import {
    CommandHandler,
    ExpectedVersionConflictError,
    STREAM_DOES_NOT_EXIST,
    type Event,
} from '@event-driven-io/emmett';
import { withUmaDbClient } from 'umadb/testing';
import { getUmaDbEventStore } from '../dist/index.js';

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

describe('getUmaDbEventStore with Emmett', () => {
    it('works with Emmett CommandHandler, interleaved streams, and optimistic concurrency', async () => {
        await withUmaDbClient(async (client) => {
            const eventStore = getUmaDbEventStore(client);

            // 1. Append to cart-1 via Emmett's standard CommandHandler
            const res1 = await handle(eventStore, 'cart-1', () => ({
                type: 'ProductItemAdded',
                data: { productId: 'shoes', quantity: 2 },
            }));
            expect(res1.nextExpectedStreamVersion).toBe(1n);

            // 2. Interleave events on cart-2 (causes a gap in global positions for cart-1)
            await handle(eventStore, 'cart-2', () => ({
                type: 'ProductItemAdded',
                data: { productId: 'hat', quantity: 1 },
            }));

            // 3. Append again to cart-1 (global position jumps from 1n -> 3n seamlessly)
            const res3 = await handle(eventStore, 'cart-1', (state) => {
                expect(state.items.shoes).toBe(2);
                return {
                    type: 'ProductItemAdded',
                    data: { productId: 'socks', quantity: 3 },
                };
            });
            expect(res3.nextExpectedStreamVersion).toBe(3n);

            // 4. Stale expectedStreamVersion (1n instead of 3n) throws ExpectedVersionConflictError
            await expect(
                eventStore.appendToStream(
                    'cart-1',
                    [{ type: 'ShoppingCartConfirmed', data: { confirmedAt: '2026-12-12' } }],
                    { expectedStreamVersion: 1n },
                ),
            ).rejects.toThrow(ExpectedVersionConflictError);

            // 5. STREAM_DOES_NOT_EXIST fails on existing stream
            await expect(
                eventStore.appendToStream(
                    'cart-1',
                    [{ type: 'ProductItemAdded', data: { productId: 'belt', quantity: 1 } }],
                    { expectedStreamVersion: STREAM_DOES_NOT_EXIST },
                ),
            ).rejects.toThrow(ExpectedVersionConflictError);

            // 6. Aggregate final state of cart-1
            const { state, currentStreamVersion, streamExists } =
                await eventStore.aggregateStream('cart-1', { evolve, initialState });
            expect(streamExists).toBe(true);
            expect(currentStreamVersion).toBe(3n);
            expect(state).toEqual({
                items: { shoes: 2, socks: 3 },
                confirmed: false,
            });
        });
    });
});