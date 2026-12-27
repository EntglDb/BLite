// Runs suite.cjs inside an installed VS Code, with a profile of its own.
// Set VSCODE_PATH if VS Code is not in the usual place, or BLITE_TEST_DOWNLOAD=1 to download it.
import { spawn } from 'node:child_process';
import { once } from 'node:events';
import { existsSync, mkdtempSync, readFileSync, rmSync } from 'node:fs';
import * as os from 'node:os';
import * as path from 'node:path';
import { fileURLToPath } from 'node:url';
import { downloadAndUnzipVSCode } from '@vscode/test-electron';
import { createSample } from './sample.mjs';

const extension = fileURLToPath(new URL('../..', import.meta.url));
const code = process.env.BLITE_TEST_DOWNLOAD ? await downloadAndUnzipVSCode('stable') : [
    process.env.VSCODE_PATH,
    '/Applications/Visual Studio Code.app/Contents/MacOS/Code',
    path.join(process.env.LOCALAPPDATA ?? '', 'Programs/Microsoft VS Code/Code.exe'),
    '/usr/share/code/code',
].find(file => file && existsSync(file));
if (!code) throw new Error('VS Code was not found. Set VSCODE_PATH to its executable.');

// A short path: on macOS the profile holds a socket, whose path is limited to 103 characters.
const folder = mkdtempSync(path.join(os.platform() === 'darwin' ? '/tmp' : os.tmpdir(), 'blite-'));
try {
    const database = path.join(folder, 'sample.db');
    await createSample(database);
    const results = path.join(folder, 'results.txt');
    const { ELECTRON_RUN_AS_NODE, ...environment } = process.env;
    for (const name of Object.keys(environment)) if (name.startsWith('VSCODE_') && name !== 'VSCODE_PATH') delete environment[name];
    const child = spawn(code, [
        `--extensionDevelopmentPath=${extension}`, `--extensionTestsPath=${path.join(extension, 'test/vscode/suite.cjs')}`,
        `--user-data-dir=${path.join(folder, 'profile')}`, `--extensions-dir=${path.join(folder, 'extensions')}`,
        '--disable-workspace-trust', '--use-inmemory-secretstorage', '--skip-welcome', '--skip-release-notes', '--disable-updates', '--disable-telemetry',
        ...process.argv.slice(2),
    ], { stdio: ['ignore', 'pipe', 'pipe'], env: { ...environment, BLITE_TEST_DATABASE: database, BLITE_TEST_RESULTS: results } });
    // VS Code's own log would bury the results; it is printed only if there are none.
    let log = '';
    for (const output of [child.stdout, child.stderr]) output.setEncoding('utf8').on('data', text => log += text);
    const [status] = await once(child, 'exit');
    console.log(existsSync(results) ? readFileSync(results, 'utf8') : log);
    process.exitCode = status ?? 1;
} finally {
    rmSync(folder, { recursive: true, force: true, maxRetries: 5, retryDelay: 200 });
}
