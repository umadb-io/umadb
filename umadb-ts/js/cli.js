#!/usr/bin/env node
import { runCli } from './native.js';

await runCli(['umadb', ...process.argv.slice(2)]);