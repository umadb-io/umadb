import { randomUUID } from 'node:crypto';
import { describe, expect, it } from 'vitest';
import { IntegrityError, ServingStatus } from '../dist/index.js';
import { withUmaDbClient } from '../dist/testing.js';

const enc = new TextEncoder();
const dec = new TextDecoder();

describe('umadb TypeScript client + embedded server', () => {
    it('checks health, appends, reads, enforces DCB conditions, and subscribes', async () => {
        await withUmaDbClient(async (client) => {
            expect(await client.checkHealth()).toBe(ServingStatus.Serving);
            expect(await client.head()).toBeNull();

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
});