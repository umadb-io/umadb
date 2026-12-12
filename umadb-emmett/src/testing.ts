// umadb-emmett/src/testing.ts
import { withUmaDbClient } from 'umadb/testing';
import {
    getUmaDbEventStore,
    type UmaDbEventStore,
    type UmaDbEventStoreOptions,
} from './umaDbEventStore.js';

export async function withUmaDbEventStore<T>(
    fn: (eventStore: UmaDbEventStore, url: string) => Promise<T>,
    options?: UmaDbEventStoreOptions,
): Promise<T> {
    return await withUmaDbClient(async (client, url) => {
        const store = getUmaDbEventStore(client, options);
        return await fn(store, url);
    });
}