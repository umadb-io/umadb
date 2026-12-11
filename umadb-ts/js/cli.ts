#!/usr/bin/env node
import { NativeEmbeddedServer, parseCliArgs } from './native.js';

const config = parseCliArgs(['umadb', ...process.argv.slice(2)]);
const server = await NativeEmbeddedServer.start(config);

// Keep Node's libuv event loop active while the Rust Tokio server is running
const keepAlive = setInterval(() => {}, 1 << 30);

let shuttingDown = false;
async function shutdown() {
    if (shuttingDown) {
        // Second Ctrl+C force-exits immediately
        process.exit(130);
    }
    shuttingDown = true;
    clearInterval(keepAlive);

    try {
        await server.stop();
        process.exit(0);
    } catch (err) {
        console.error(err);
        process.exit(1);
    }
}

process.on('SIGINT', shutdown);
process.on('SIGTERM', shutdown);