import { describe, expect, it } from 'vitest';
import {
    CommandHandler,
    ExpectedVersionConflictError,
    NO_CONCURRENCY_CHECK,
    STREAM_DOES_NOT_EXIST,
    STREAM_EXISTS,
    type Event,
} from '@event-driven-io/emmett';
import { UMA_DB_EMPTY_STREAM_VERSION } from '../dist/index.js';
import { withUmaDbEventStore } from '../dist/testing.js';

type ShoppingCartEvent =
    | Event<'ProductItemAdded', { productId: string; quantity: number }, { userId?: string }>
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

describe('UmaDbEventStore (Emmett contract)', () => {
    it('reports streamExists accurately and isolates streams', async () => {
        await withUmaDbEventStore(async (eventStore) => {
            expect(await eventStore.streamExists('cart-1')).toBe(false);
            expect(await eventStore.streamExists('cart-2')).toBe(false);

            await eventStore.appendToStream('cart-1', [
                { type: 'ProductItemAdded', data: { productId: 'shoes', quantity: 1 } },
            ]);

            expect(await eventStore.streamExists('cart-1')).toBe(true);
            expect(await eventStore.streamExists('cart-2')).toBe(false);
        });
    });

    it('reads non-existent streams, full streams, and bounded slices (from, to, maxCount)', async () => {
        await withUmaDbEventStore(async (eventStore) => {
            // Non-existent stream
            const empty = await eventStore.readStream<ShoppingCartEvent>('missing-cart');
            expect(empty.streamExists).toBe(false);
            expect(empty.currentStreamVersion).toBe(UMA_DB_EMPTY_STREAM_VERSION);
            expect(empty.events).toHaveLength(0);

            // Append 3 events to cart-1 (interleaving cart-2 in between)
            const r1 = await eventStore.appendToStream('cart-1', [
                { type: 'ProductItemAdded', data: { productId: 'a', quantity: 1 } },
            ]);
            await eventStore.appendToStream('cart-2', [
                { type: 'ProductItemAdded', data: { productId: 'other', quantity: 9 } },
            ]);
            const r2 = await eventStore.appendToStream('cart-1', [
                { type: 'ProductItemAdded', data: { productId: 'b', quantity: 2 } },
                { type: 'ProductItemAdded', data: { productId: 'c', quantity: 3 } },
            ]);

            // Positions: cart-1 has 1n, 3n, 4n; cart-2 has 2n
            expect(r1.nextExpectedStreamVersion).toBe(1n);
            expect(r2.nextExpectedStreamVersion).toBe(4n);

            // from (inclusive)
            const fromRes = await eventStore.readStream<ShoppingCartEvent>('cart-1', {
                from: 3n,
            });
            expect(fromRes.streamExists).toBe(true);
            expect(fromRes.currentStreamVersion).toBe(4n);
            expect(fromRes.events.map((e) => e.data)).toEqual([
                { productId: 'b', quantity: 2 },
                { productId: 'c', quantity: 3 },
            ]);

            // to (inclusive)
            const toRes = await eventStore.readStream<ShoppingCartEvent>('cart-1', {
                to: 3n,
            });
            expect(toRes.currentStreamVersion).toBe(4n);
            expect(toRes.events.map((e) => e.data)).toEqual([
                { productId: 'a', quantity: 1 },
                { productId: 'b', quantity: 2 },
            ]);

            // maxCount
            const maxRes = await eventStore.readStream<ShoppingCartEvent>('cart-1', {
                maxCount: 1n,
            });
            expect(maxRes.currentStreamVersion).toBe(4n);
            expect(maxRes.events).toHaveLength(1);
            expect(maxRes.events[0].data).toEqual({ productId: 'a', quantity: 1 });
        });
    });

    it('enforces expectedStreamVersion on readStream', async () => {
        await withUmaDbEventStore(async (eventStore) => {
            // Missing stream matches STREAM_DOES_NOT_EXIST, fails STREAM_EXISTS
            await expect(
                eventStore.readStream('cart-1', { expectedStreamVersion: STREAM_DOES_NOT_EXIST }),
            ).resolves.toMatchObject({ streamExists: false, currentStreamVersion: 0n });

            await expect(
                eventStore.readStream('cart-1', { expectedStreamVersion: STREAM_EXISTS }),
            ).rejects.toThrow(ExpectedVersionConflictError);

            const { nextExpectedStreamVersion } = await eventStore.appendToStream('cart-1', [
                { type: 'ProductItemAdded', data: { productId: 'shoes', quantity: 1 } },
            ]);

            // Existing stream matches STREAM_EXISTS and exact version
            await expect(
                eventStore.readStream('cart-1', { expectedStreamVersion: STREAM_EXISTS }),
            ).resolves.toMatchObject({ streamExists: true });

            await expect(
                eventStore.readStream('cart-1', {
                    expectedStreamVersion: nextExpectedStreamVersion,
                }),
            ).resolves.toMatchObject({ currentStreamVersion: nextExpectedStreamVersion });

            // Mismatched version throws
            await expect(
                eventStore.readStream('cart-1', {
                    expectedStreamVersion: nextExpectedStreamVersion + 1n,
                }),
            ).rejects.toThrow(ExpectedVersionConflictError);
        });
    });

    it('enforces all appendToStream concurrency modes and handles empty appends', async () => {
        await withUmaDbEventStore(async (eventStore) => {
            // Empty append on non-existent stream is a no-op
            const emptyRes = await eventStore.appendToStream('cart-1', []);
            expect(emptyRes).toEqual({
                nextExpectedStreamVersion: 0n,
                createdNewStream: false,
            });

            // STREAM_EXISTS fails on missing stream
            await expect(
                eventStore.appendToStream(
                    'cart-1',
                    [{ type: 'ProductItemAdded', data: { productId: 'a', quantity: 1 } }],
                    { expectedStreamVersion: STREAM_EXISTS },
                ),
            ).rejects.toThrow(ExpectedVersionConflictError);

            // STREAM_DOES_NOT_EXIST succeeds on new stream
            const created = await eventStore.appendToStream(
                'cart-1',
                [{ type: 'ProductItemAdded', data: { productId: 'a', quantity: 1 } }],
                { expectedStreamVersion: STREAM_DOES_NOT_EXIST },
            );
            expect(created.createdNewStream).toBe(true);
            expect(created.nextExpectedStreamVersion).toBe(1n);

            // STREAM_DOES_NOT_EXIST fails on existing stream
            await expect(
                eventStore.appendToStream(
                    'cart-1',
                    [{ type: 'ProductItemAdded', data: { productId: 'b', quantity: 1 } }],
                    { expectedStreamVersion: STREAM_DOES_NOT_EXIST },
                ),
            ).rejects.toThrow(ExpectedVersionConflictError);

            // STREAM_EXISTS succeeds on existing stream
            const updated = await eventStore.appendToStream(
                'cart-1',
                [{ type: 'ProductItemAdded', data: { productId: 'b', quantity: 2 } }],
                { expectedStreamVersion: STREAM_EXISTS },
            );
            expect(updated.createdNewStream).toBe(false);
            expect(updated.nextExpectedStreamVersion).toBe(2n);

            // Fabricated future version throws under default strictVersionCheck
            await expect(
                eventStore.appendToStream(
                    'cart-1',
                    [{ type: 'ProductItemAdded', data: { productId: 'c', quantity: 1 } }],
                    { expectedStreamVersion: 99n },
                ),
            ).rejects.toThrow(ExpectedVersionConflictError);

            // NO_CONCURRENCY_CHECK always succeeds
            const unconditional = await eventStore.appendToStream(
                'cart-1',
                [{ type: 'ProductItemAdded', data: { productId: 'c', quantity: 3 } }],
                { expectedStreamVersion: NO_CONCURRENCY_CHECK },
            );
            expect(unconditional.nextExpectedStreamVersion).toBe(3n);
        });
    });

    it('round-trips event metadata and populates Emmett system metadata', async () => {
        await withUmaDbEventStore(async (eventStore) => {
            await eventStore.appendToStream<ShoppingCartEvent>('cart-42', [
                {
                    type: 'ProductItemAdded',
                    data: { productId: 'book', quantity: 1 },
                    metadata: { userId: 'user-7' },
                },
            ]);

            const { events } = await eventStore.readStream<ShoppingCartEvent>('cart-42');
            expect(events).toHaveLength(1);
            expect(events[0].metadata.userId).toBe('user-7');
            expect(events[0].metadata.streamName).toBe('cart-42');
            expect(events[0].metadata.streamPosition).toBe(1n);
            expect(events[0].metadata.globalPosition).toBe('1');
            expect(events[0].metadata.messageId).toBeTruthy();
        });
    });

    it('works with Emmett CommandHandler and interleaved streams', async () => {
        await withUmaDbEventStore(async (eventStore) => {
            const res1 = await handle(eventStore, 'cart-1', () => ({
                type: 'ProductItemAdded',
                data: { productId: 'shoes', quantity: 2 },
                metadata: {},
            }));
            expect(res1.nextExpectedStreamVersion).toBe(1n);

            // Interleave events on cart-2 (causes a gap in global positions for cart-1)
            await handle(eventStore, 'cart-2', () => ({
                type: 'ProductItemAdded',
                data: { productId: 'hat', quantity: 1 },
                metadata: {},
            }));

            const res3 = await handle(eventStore, 'cart-1', (state) => {
                expect(state.items.shoes).toBe(2);
                return {
                    type: 'ProductItemAdded',
                    data: { productId: 'socks', quantity: 3 },
                    metadata: {},
                };
            });
            expect(res3.nextExpectedStreamVersion).toBe(3n);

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

    it('supports native DCB boundaries via extractTags, aggregateBoundary, and appendToBoundary', async () => {
        type EnrollmentEvent =
            | Event<'CourseCreated', { courseId: string; capacity: number }>
            | Event<'StudentEnrolled', { courseId: string; studentId: string }>;

        await withUmaDbEventStore(
            async (eventStore) => {
                // Write via standard Emmett stream API; extractTags adds DCB tags
                await eventStore.appendToStream<EnrollmentEvent>('course-101', [
                    { type: 'CourseCreated', data: { courseId: '101', capacity: 1 } },
                ]);

                const boundary = {
                    items: [{ tags: ['course:101'] }],
                };

                const { state, lastKnownPosition, eventsCount } =
                    await eventStore.aggregateBoundary<
                        { capacity: number; enrolled: number },
                        EnrollmentEvent
                    >(boundary, {
                        initialState: () => ({ capacity: 0, enrolled: 0 }),
                        evolve: (s, ev) => {
                            if (ev.type === 'CourseCreated') {
                                return { ...s, capacity: ev.data.capacity };
                            }
                            return { ...s, enrolled: s.enrolled + 1 };
                        },
                    });

                expect(eventsCount).toBe(1n);
                expect(state).toEqual({ capacity: 1, enrolled: 0 });

                // First enrollment succeeds against boundary
                await eventStore.appendToBoundary<EnrollmentEvent>(
                    [{ type: 'StudentEnrolled', data: { courseId: '101', studentId: 's-1' } }],
                    {
                        tags: ['course:101', 'student:s-1'],
                        boundary,
                        after: lastKnownPosition,
                    },
                );

                // Concurrent enrollment using stale lastKnownPosition fails with ExpectedVersionConflictError
                await expect(
                    eventStore.appendToBoundary<EnrollmentEvent>(
                        [{ type: 'StudentEnrolled', data: { courseId: '101', studentId: 's-2' } }],
                        {
                            tags: ['course:101', 'student:s-2'],
                            boundary,
                            after: lastKnownPosition,
                        },
                    ),
                ).rejects.toThrow(ExpectedVersionConflictError);
            },
            {
                extractTags: (ev) => {
                    const data = ev.data as { courseId?: string };
                    return data?.courseId ? [`course:${data.courseId}`] : [];
                },
            },
        );
    });
});