import * as path from 'node:path';
import * as vscode from 'vscode';
import { Host, RequestOptions } from './host';
import { DatabaseInfo, HostError } from './protocol';

interface SavedDatabase {
    path: string;
    readOnly: boolean;
}

/** A database in the list. It connects on first use. */
export class Database {
    /** What the database holds, as of the last {@link refresh}. */
    info: DatabaseInfo | undefined;
    /** Why the last {@link refresh} failed. */
    error: HostError | undefined;
    private connecting: Promise<DatabaseInfo> | undefined;

    constructor(
        readonly path: string, public readOnly: boolean, private readonly host: Host,
        private readonly changed: (database: Database) => void, private passphrase?: string) { }

    get name(): string {
        return path.basename(this.path);
    }

    /** Sends a request about this database, connecting first if needed. */
    async request<T>(method: string, params: object = {}, options?: RequestOptions): Promise<T> {
        if (!this.info) await this.connect(false);
        try {
            return await this.host.request<T>(method, { ...params, path: this.path }, options);
        } catch (error) {
            // The host was restarted and does not know the database any more.
            if (!(error instanceof HostError && error.code === 'not_open')) throw error;
            await this.connect(false);
            return await this.host.request<T>(method, { ...params, path: this.path }, options);
        }
    }

    /** Connects, asking for a passphrase if the database needs one and `ask` allows it. */
    connect(ask: boolean, create = false): Promise<DatabaseInfo> {
        return this.connecting ??= this.open(ask, create).finally(() => this.connecting = undefined);
    }

    /** Reads again what the database holds. A read-only one takes a new copy of the files. */
    async refresh(ask = true): Promise<void> {
        try {
            if (!this.info || this.readOnly) await this.connect(ask);
            else this.info = await this.request<DatabaseInfo>('info');
            this.error = undefined;
        } catch (error) {
            this.error = toHostError(error);
        }
        this.changed(this);
    }

    async setReadOnly(readOnly: boolean): Promise<void> {
        const previous = this.readOnly;
        this.readOnly = readOnly;
        try {
            await this.connect(true);
            this.error = undefined;
        } catch (error) {
            this.readOnly = previous;
            throw error;
        } finally {
            this.changed(this);
        }
    }

    async close(): Promise<void> {
        if (this.info) await this.host.request('close', { path: this.path });
        this.info = undefined;
    }

    private async open(ask: boolean, create: boolean): Promise<DatabaseInfo> {
        let prompt = `${this.name} is encrypted. Enter its passphrase.`;
        for (; ;) {
            try {
                this.info = await this.host.request<DatabaseInfo>(create ? 'create' : 'open',
                    { path: this.path, readOnly: this.readOnly, passphrase: this.passphrase });
                this.error = undefined;
                return this.info;
            } catch (error) {
                if (!ask || !(error instanceof HostError) || !['passphrase_required', 'wrong_passphrase'].includes(error.code)) throw error;
                if (error.code === 'wrong_passphrase') prompt = 'That passphrase does not open the database. Try again.';
                // Kept in memory only, so it is asked for again in the next session.
                const passphrase = await vscode.window.showInputBox({ title: this.name, prompt, password: true, ignoreFocusOut: true });
                if (!passphrase) throw new HostError('passphrase_required', `${this.name} is encrypted.`);
                this.passphrase = passphrase;
            }
        }
    }
}

/** The databases the user opened, remembered for the workspace. */
export class Databases implements vscode.Disposable {
    private static readonly key = 'databases';
    private readonly items = new Map<string, Database>();
    private readonly changeEmitter = new vscode.EventEmitter<Database | undefined>();

    /** Fires when a database's contents or state change, without one when the list does. */
    readonly onDidChange = this.changeEmitter.event;

    constructor(private readonly host: Host, private readonly state: vscode.Memento) {
        for (const saved of state.get<SavedDatabase[]>(Databases.key, [])) this.items.set(keyOf(saved.path), this.create(saved.path, saved.readOnly));
    }

    get all(): Database[] {
        return [...this.items.values()].sort((a, b) => a.name.localeCompare(b.name) || a.path.localeCompare(b.path));
    }

    get(databasePath: string): Database | undefined {
        return this.items.get(keyOf(databasePath));
    }

    /** Adds a database once it opens, so that a file that is not one never enters the list. */
    async open(databasePath: string, readOnly: boolean, create = false, passphrase?: string): Promise<Database> {
        const existing = this.get(databasePath);
        if (existing) {
            if (existing.readOnly !== readOnly) await existing.setReadOnly(readOnly);
            else await existing.connect(true);
            this.save();
            return existing;
        }
        const database = this.create(databasePath, readOnly, passphrase);
        try {
            await database.connect(true, create);
        } catch (error) {
            // In use by the user's application: that is a state to show and recover from.
            if (!(error instanceof HostError && error.code === 'busy')) throw error;
            database.error = error;
        }
        this.items.set(keyOf(databasePath), database);
        this.save();
        return database;
    }

    async remove(database: Database): Promise<void> {
        this.items.delete(keyOf(database.path));
        this.save();
        await database.close();
    }

    save(): void {
        void this.state.update(Databases.key, [...this.items.values()].map(({ path, readOnly }): SavedDatabase => ({ path, readOnly })));
        this.changeEmitter.fire(undefined);
    }

    dispose(): void {
        this.changeEmitter.dispose();
    }

    private create(databasePath: string, readOnly: boolean, passphrase?: string): Database {
        return new Database(databasePath, readOnly, this.host, database => this.changeEmitter.fire(database), passphrase);
    }
}

/** Windows ignores case in paths, and VS Code writes the drive letter in lower case where others do not. */
function keyOf(databasePath: string): string {
    const { fsPath } = vscode.Uri.file(databasePath);
    return process.platform === 'win32' ? fsPath.toLowerCase() : fsPath;
}

export function toHostError(error: unknown): HostError {
    return error instanceof HostError ? error : new HostError('error', error instanceof Error ? error.message : String(error));
}
