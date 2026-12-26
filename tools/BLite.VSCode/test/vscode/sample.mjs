// Makes a database to try the extension with: node test/vscode/sample.mjs <file.db>
import { spawn } from 'node:child_process';
import { once } from 'node:events';
import { rmSync, writeFileSync } from 'node:fs';
import * as path from 'node:path';
import * as readline from 'node:readline';
import { fileURLToPath } from 'node:url';

const host = fileURLToPath(new URL('../../server/BLite.VSCode.Host.dll', import.meta.url));

export async function createSample(file) {
    const child = spawn('dotnet', [host], { stdio: ['pipe', 'pipe', 'inherit'] });
    const pending = new Map();
    readline.createInterface({ input: child.stdout }).on('line', line => {
        const message = JSON.parse(line);
        if (message.progress !== undefined) return;
        const { resolve, reject } = pending.get(message.id);
        if (message.error) reject(new Error(message.error.message));
        else resolve(message.result);
    });
    let id = 0;
    const send = (method, params = {}) => new Promise((resolve, reject) => {
        pending.set(++id, { resolve, reject });
        child.stdin.write(JSON.stringify({ id, method, params: { path: file, ...params } }) + '\n');
    });

    const names = ['Ada Lovelace', 'Alan Turing', 'Grace Hopper', 'Edsger Dijkstra', 'Barbara Liskov', 'Donald Knuth', 'Katherine Johnson'];
    const cities = ['London', 'Rome', 'Milan', 'Paris', 'Berlin'];
    const people = Array.from({ length: 2500 }, (_, i) => ({
        name: `${names[i % names.length]}${i < names.length ? '' : ` ${i}`}`,
        age: 20 + i * 7 % 60,
        balance: { $decimal: (i * 13.37 % 5000).toFixed(2) },
        active: i % 3 !== 0,
        born: { $date: new Date(Date.UTC(1940 + i % 60, i % 12, 1 + i % 28)).toISOString() },
        address: { city: cities[i % cities.length], zip: String(10000 + i) },
        tags: i % 2 ? ['admin', 'beta'] : [],
        ...(i % 4 ? {} : { note: i === 0 ? 'First line\nSecond line' : 'A longer note, to see how the grid shortens text that does not fit in the width of its column' }),
        manager: i % 5 ? null : 'Ada',
    }));
    const orders = Array.from({ length: 40 }, (_, i) => ({ number: i + 1, total: { $double: i * 9.5 }, shipped: i % 2 === 0 }));

    await send('create');
    const temporary = `${file}.json`;
    for (const [collection, documents] of [['people', people], ['orders', orders]]) {
        writeFileSync(temporary, JSON.stringify(documents));
        await send('createCollection', { collection });
        await send('import', { collection, file: temporary });
    }
    rmSync(temporary);
    await send('createCollection', { collection: 'drafts' });
    await send('createIndex', { collection: 'people', field: 'age', type: 'BTree' });
    await send('createIndex', { collection: 'people', field: 'name', type: 'FullText' });
    await send('createIndex', { collection: 'orders', field: 'number', type: 'BTree', unique: true });
    child.stdin.end();
    await once(child, 'exit');
}

if (process.argv[1] === fileURLToPath(import.meta.url)) await createSample(path.resolve(process.argv[2]));
