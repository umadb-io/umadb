import { randomUUID } from 'node:crypto';
import { describe, expect, it } from 'vitest';
import { IntegrityError, ServingStatus, TimeoutError } from '../dist/index.js';
import { withUmaDbClient } from '../dist/testing.js';

const enc = new TextEncoder();
const dec = new TextDecoder();

describe('umadb TypeScript client + embedded server', () => {
    it('checks health, appends, reads, enforces DCB conditions, and subscribes', async () => {
        await withUmaDbClient(async (client, url) => {
            expect(await client.url()).toBe(url);
            expect(await client.checkHealth()).toBe(ServingStatus.Serving);
            expect(await client.head()).toBeNull();

            const info = await client.getServerInfo();
            expect(info.version).toBeTruthy();
            expect(info.protocolVersion).toBeGreaterThanOrEqual(1);

            const boundary = {
                items: [{ types: ['CourseCreated', 'StudentEnrolled'], tags: ['course:101'] }],
            };

            const readResp = await client.read({ query: boundary });
            const initialEvents = await readResp.collect();
            expect(initialEvents).toHaveLength(0);
            const lastKnown = await readResp.head();

            const eventId = randomUUID();
            const pos1 = await client.append(
                [
                    {
                        eventType: 'CourseCreated',
                        data: enc.encode(JSON.stringify({ title: 'DCB 101' })),
                        tags: ['course:101'],
                        uuid: eventId,
                        metadata: { source: 'vitest' },
                    },
                ],
                {
                    condition: {
                        failIfEventsMatch: boundary,
                        after: lastKnown ?? undefined,
                    },
                },
            );
            expect(pos1).toBe(1n);

            // Idempotent retry with same UUID + condition returns identical commit position
            const posRetry = await client.append(
                [
                    {
                        eventType: 'CourseCreated',
                        data: enc.encode(JSON.stringify({ title: 'DCB 101' })),
                        tags: ['course:101'],
                        uuid: eventId,
                        metadata: { source: 'vitest' },
                    },
                ],
                {
                    condition: {
                        failIfEventsMatch: boundary,
                        after: lastKnown ?? undefined,
                    },
                },
            );
            expect(posRetry).toBe(pos1);

            // Conflicting append with different UUID throws IntegrityError
            await expect(
                client.append(
                    [
                        {
                            eventType: 'StudentEnrolled',
                            data: enc.encode('{}'),
                            tags: ['course:101'],
                            uuid: randomUUID(),
                        },
                    ],
                    {
                        condition: {
                            failIfEventsMatch: boundary,
                            after: lastKnown ?? undefined,
                        },
                    },
                ),
            ).rejects.toThrow(IntegrityError);

            // Live subscription receives recorded event and cancels cleanly on break
            const sub = await client.subscribe({ query: boundary });
            for await (const seq of sub) {
                expect(seq.position).toBe(1n);
                expect(seq.event.eventType).toBe('CourseCreated');
                expect(JSON.parse(dec.decode(seq.event.data))).toEqual({ title: 'DCB 101' });
                expect(seq.event.metadata.source).toBe('vitest');
                break;
            }
        });
    });

    it('supports tracking info, readWithHead, backwards/limit reads, and nextBatch', async () => {
        await withUmaDbClient(async (client) => {
            expect(await client.getTrackingInfo('upstream-a')).toBeNull();

            const pos1 = await client.append(
                [
                    { eventType: 'ItemAdded', data: enc.encode('1'), tags: ['cart:1'] },
                    { eventType: 'ItemAdded', data: enc.encode('2'), tags: ['cart:1'] },
                ],
                {
                    trackingInfo: { source: 'upstream-a', position: 42n },
                },
            );
            expect(pos1).toBe(2n);
            expect(await client.getTrackingInfo('upstream-a')).toBe(42n);

            // readWithHead returns both events and head in a single call
            const { events, head } = await client.readWithHead();
            expect(head).toBe(2n);
            expect(events).toHaveLength(2);
            expect(events[0].position).toBe(1n);
            expect(events[1].position).toBe(2n);

            // Backwards read with limit
            const backwardsRes = await client.readWithHead({ backwards: true, limit: 1 });
            expect(backwardsRes.events).toHaveLength(1);
            expect(backwardsRes.events[0].position).toBe(2n);

            // Batched read via nextBatch()
                await using stream = await client.read();
            const batch = await stream.nextBatch();
            expect(batch).toHaveLength(2);
            expect(await stream.nextBatch()).toHaveLength(0);
        });
    });

    it('supports subscription timeouts and health watch streams', async () => {
        await withUmaDbClient(async (client) => {
            // Idle subscription times out with TimeoutError
                await using sub = await client.subscribe();
            await expect(sub.nextBatchTimeout(50)).rejects.toThrow(TimeoutError);

            // Health watch emits initial Serving status and times out when unchanged
                await using watch = await client.watchHealth();
            expect(await watch.nextTimeout(500)).toBe(ServingStatus.Serving);
            await expect(watch.nextTimeout(50)).rejects.toThrow(TimeoutError);
        });
    });
});