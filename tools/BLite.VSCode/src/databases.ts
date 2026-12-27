import * as path from 'node:path';
import * as vscode from 'vscode';
import { Host, RequestOptions } from './host';
import { DatabaseInfo, HostError, HostErrorCode } from './protocol';

interface SavedDatabase {
    path: string;
    readOnly: boolean;
    /** The user does not want to be asked about the keychain. */
    neverRemember?: boolean;
}

/** What opens an encrypted database, for the error that asks for it. */
const secretKinds: Partial<Record<HostErrorCode, { name: string; prompt: string; wrong: boolean }>> = {
    passphrase_required: { name: 'passphrase', prompt: 'Enter its passphrase.', wrong: false },
    wrong_passphrase: { name: 'passphrase', prompt: 'That passphrase does not open the database. Try again.', wrong: true },
    master_key_required: { name: 'master key', prompt: 'Enter its master key, in hexadecimal or Base64.', wrong: false },
    wrong_master_key: { name: 'master key', prompt: 'That key does not open the database. Enter 64 hexadecimal digits, or 44 characters of Base64.', wrong: true },
};

/** Whether a database is locked: it needs a passphrase or a key that the user has not given. */
export function isLocked(error: HostError | undefined): boolean {
    return !!error && !!secretKinds[error.code];
}

/** A database in the list. It connects on first use. */
export class Database {
    /** What the database holds, as of the last {@link refresh}. */
    info: DatabaseInfo | undefined;
    /** Why the last {@link refresh} failed. */
    error: HostError | undefined;
    /** Whether its passphrase or key is in the system's keychain. */
    remembered = false;
    /** The user does not want to be asked about that. */
    neverRemember = false;
    /** The passphrase or, for a database that has one, the master key. */
    private secret: string | undefined;
    private secretName = 'passphrase';
    private connecting: Promise<DatabaseInfo> | undefined;

    constructor(
        readonly path: string, public readOnly: boolean, private readonly host: Host, private readonly keychain: vscode.SecretStorage,
        private readonly changed: (database: Database) => void, secret?: string) {
        this.secret = secret;
    }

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

    /** Keeps the passphrase or key in the system's keychain, so that it is not asked for again. */
    async remember(): Promise<void> {
        if (!this.secret) return;
        await this.keychain.store(this.keychainKey, this.secret);
        this.remembered = true;
        this.neverRemember = false;
        this.changed(this);
        vscode.window.setStatusBarMessage(`Saved the ${this.secretName} of ${this.name} in the system keychain`, 4000);
    }

    async forget(): Promise<void> {
        await this.keychain.delete(this.keychainKey);
        this.remembered = false;
        this.changed(this);
    }

    private get keychainKey(): string {
        return `database:${keyOf(this.path)}`;
    }

    private async offerToRemember(): Promise<void> {
        const remember = 'Remember';
        const never = 'Never for This Database';
        const choice = await vscode.window.showInformationMessage(
            `Remember the ${this.secretName} of ${this.name} in the system keychain?`, remember, never);
        if (choice === remember) await this.remember();
        if (choice === never) {
            this.neverRemember = true;
            this.changed(this);
        }
    }

    private async open(ask: boolean, create: boolean): Promise<DatabaseInfo> {
        // One given for a new database, or typed below, is not in the keychain yet.
        let isNew = create && !!this.secret;
        let triedKeychain = false;
        for (; ;) {
            try {
                this.info = await this.host.request<DatabaseInfo>(create ? 'create' : 'open',
                    { path: this.path, readOnly: this.readOnly, passphrase: this.secret });
                this.error = undefined;
                if (isNew && this.remembered) await this.remember();
                else if (isNew && !this.neverRemember) void this.offerToRemember();
                return this.info;
            } catch (error) {
                const kind = error instanceof HostError ? secretKinds[error.code] : undefined;
                if (!kind) throw error;
                this.secretName = kind.name;
                if (!triedKeychain) {
                    triedKeychain = true;
                    const saved = await this.keychain.get(this.keychainKey);
                    this.remembered = saved !== undefined;
                    if (saved !== undefined && saved !== this.secret) {
                        this.secret = saved;
                        continue;
                    }
                }
                this.secret = undefined;
                if (!ask) throw error;
                const secret = await vscode.window.showInputBox({
                    title: this.name, prompt: kind.wrong ? kind.prompt : `${this.name} is encrypted. ${kind.prompt}`, password: true, ignoreFocusOut: true,
                });
                if (!secret) throw new HostError(kind.name === 'passphrase' ? 'passphrase_required' : 'master_key_required', `${this.name} is encrypted.`);
                this.secret = secret.trim() && kind.name === 'master key' ? secret.trim() : secret;
                isNew = true;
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

    constructor(private readonly host: Host, private readonly state: vscode.Memento, private readonly keychain: vscode.SecretStorage) {
        for (const saved of state.get<SavedDatabase[]>(Databases.key, [])) {
            const database = this.create(saved.path, saved.readOnly);
            database.neverRemember = !!saved.neverRemember;
            this.items.set(keyOf(saved.path), database);
        }
    }

    get all(): Database[] {
        return [...this.items.values()].sort((a, b) => a.name.localeCompare(b.name) || a.path.localeCompare(b.path));
    }

    get(databasePath: string): Database | undefined {
        return this.items.get(keyOf(databasePath));
    }

    /** Adds a database once it opens, so that a file that is not one never enters the list. */
    async open(databasePath: string, readOnly: boolean, create = false, secret?: string): Promise<Database> {
        const existing = this.get(databasePath);
        if (existing) {
            if (existing.readOnly !== readOnly) await existing.setReadOnly(readOnly);
            else await existing.connect(true);
            this.save();
            return existing;
        }
        const database = this.create(databasePath, readOnly, secret);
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
        await database.forget();
        this.items.delete(keyOf(database.path));
        this.save();
        await database.close();
    }

    save(): void {
        this.store();
        this.changeEmitter.fire(undefined);
    }

    private store(): void {
        void this.state.update(Databases.key, [...this.items.values()].map(({ path, readOnly, neverRemember }): SavedDatabase => ({ path, readOnly, neverRemember })));
    }

    dispose(): void {
        this.changeEmitter.dispose();
    }

    private create(databasePath: string, readOnly: boolean, secret?: string): Database {
        return new Database(databasePath, readOnly, this.host, this.keychain, database => {
            this.store();
            this.changeEmitter.fire(database);
        }, secret);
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
