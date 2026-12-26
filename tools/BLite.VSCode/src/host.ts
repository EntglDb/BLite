import { ChildProcessWithoutNullStreams, spawn } from 'node:child_process';
import { existsSync } from 'node:fs';
import * as os from 'node:os';
import * as path from 'node:path';
import * as readline from 'node:readline';
import * as vscode from 'vscode';
import { HostError } from './protocol';

export interface RequestOptions {
    token?: vscode.CancellationToken;
    onProgress?: (count: number) => void;
}

interface PendingRequest {
    resolve(result: unknown): void;
    reject(error: Error): void;
    onProgress?: (count: number) => void;
}

/** Runs the .NET process that hosts the BLite engine and sends it requests. */
export class Host implements vscode.Disposable {
    private process: ChildProcessWithoutNullStreams | undefined;
    private readonly pending = new Map<number, PendingRequest>();
    private nextId = 1;
    private errorOutput = '';

    constructor(private readonly extensionPath: string, private readonly log: vscode.LogOutputChannel) { }

    request<T>(method: string, params: object, options: RequestOptions = {}): Promise<T> {
        const process = this.process ??= this.start();
        const id = this.nextId++;
        return new Promise<T>((resolve, reject) => {
            const cancellation = options.token?.onCancellationRequested(() => this.send(process, { id, method: 'cancel' }));
            const settle = () => {
                cancellation?.dispose();
                this.pending.delete(id);
            };
            this.pending.set(id, {
                resolve: result => { settle(); resolve(result as T); },
                reject: error => { settle(); reject(error); },
                onProgress: options.onProgress,
            });
            this.log.debug(`#${id} ${method}`);
            this.send(process, { id, method, params });
            if (options.token?.isCancellationRequested) this.send(process, { id, method: 'cancel' });
        });
    }

    dispose(): void {
        // The host closes its databases and exits when its input ends.
        this.process?.stdin.end();
        this.process = undefined;
    }

    private send(process: ChildProcessWithoutNullStreams, message: object): void {
        if (process.stdin.writable) process.stdin.write(JSON.stringify(message) + '\n');
    }

    private start(): ChildProcessWithoutNullStreams {
        const dotnet = findDotnet();
        const library = path.join(this.extensionPath, 'server', 'BLite.VSCode.Host.dll');
        this.log.info(`Starting ${dotnet} ${library}`);
        this.errorOutput = '';
        const child = spawn(dotnet, [library], { windowsHide: true, env: { ...process.env, DOTNET_NOLOGO: '1' } });

        readline.createInterface({ input: child.stdout }).on('line', line => this.receive(line));
        child.stderr.setEncoding('utf8').on('data', (text: string) => {
            this.errorOutput = (this.errorOutput + text).slice(-4000);
            this.log.warn(text.trimEnd());
        });
        child.stdin.on('error', error => this.log.warn(`Host input: ${error.message}`));
        child.on('error', error => this.stopped(child, startError(error as NodeJS.ErrnoException)));
        child.on('exit', code => this.stopped(child, this.exitError(code)));
        return child;
    }

    private receive(line: string): void {
        const message = JSON.parse(line);
        const request = this.pending.get(message.id);
        if (!request) return;
        if (message.progress !== undefined) request.onProgress?.(message.progress);
        else if (message.error) {
            this.log.debug(`#${message.id} ${message.error.code}: ${message.error.message}`);
            request.reject(new HostError(message.error.code, message.error.message));
        } else request.resolve(message.result);
    }

    /** Fails the requests of a process that ended; the next one starts another. */
    private stopped(child: ChildProcessWithoutNullStreams, error: HostError): void {
        if (this.process !== child) return;
        this.process = undefined;
        this.log.error(error.message);
        for (const request of [...this.pending.values()]) request.reject(error);
    }

    private exitError(code: number | null): HostError {
        return /You must install or update \.NET|framework.*was not found/is.test(this.errorOutput)
            ? new HostError('host', 'BLite needs the .NET 10 runtime or a later one.')
            : new HostError('host', `The BLite process stopped unexpectedly (${code ?? 'killed'}). See the log for details.`);
    }
}

function startError(error: NodeJS.ErrnoException): HostError {
    return new HostError('host', error.code === 'ENOENT'
        ? 'BLite needs the .NET 10 runtime or a later one, and `dotnet` was not found.'
        : `The BLite process could not be started: ${error.message}`);
}

function findDotnet(): string {
    const configured = vscode.workspace.getConfiguration('blite').get<string>('dotnetPath')?.trim();
    if (configured) return configured;

    const name = process.platform === 'win32' ? 'dotnet.exe' : 'dotnet';
    const folders = [
        process.env.DOTNET_ROOT,
        ...(process.env.PATH ?? '').split(path.delimiter),
        // Where installers put it, in case VS Code was started without the user's PATH.
        path.join(os.homedir(), '.dotnet'),
        process.platform === 'win32' ? path.join(process.env.ProgramFiles ?? 'C:\\Program Files', 'dotnet') : '/usr/local/share/dotnet',
        '/opt/homebrew/bin', '/usr/share/dotnet', '/usr/lib/dotnet',
    ];
    return folders.filter(folder => !!folder).map(folder => path.join(folder!, name)).find(existsSync) ?? name;
}
