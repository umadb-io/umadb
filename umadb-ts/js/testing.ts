import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { Client, EmbeddedServer, type ServerConfig } from './index.js';

export interface TempServerFixture extends AsyncDisposable {
    url: string;
    stop(): Promise<void>;
}

export async function startTempUmaDbServer(
    overrides?: Omit<Partial<ServerConfig>, 'dbPath'>,
): Promise<TempServerFixture> {
    const tempDir = await mkdtemp(join(tmpdir(), 'umadb-ts-'));
    const server = await EmbeddedServer.start({
        dbPath: join(tempDir, 'uma.db'),
        listen: '127.0.0.1:0',
        ...overrides,
    });

    let stopped = false;
    const cleanup = async () => {
        if (stopped) return;
        stopped = true;
        await server.stop();
        await rm(tempDir, { recursive: true, force: true });
    };

    return {
        url: server.url,
        stop: cleanup,
        async [Symbol.asyncDispose]() {
            await cleanup();
        },
    };
}

export async function withUmaDbServerUrl<T>(
    fn: (url: string) => Promise<T>,
): Promise<T> {
        await using srv = await startTempUmaDbServer();
    return await fn(srv.url);
}

export async function withUmaDbClient<T>(
    fn: (client: Client, url: string) => Promise<T>,
): Promise<T> {
        await using srv = await startTempUmaDbServer();
    const client = await Client.connect(srv.url);
    try {
        return await fn(client, srv.url);
    } finally {
        client.close();
    }
}