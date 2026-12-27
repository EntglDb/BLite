import * as vscode from 'vscode';
import { Database, Databases, toHostError } from './databases';
import { HostError, KeyValueEntry, StoredDocument } from './protocol';

export const documentScheme = 'blite';

interface Address {
    database: string;
    collection?: string;
    /** The document's id, or the key of a key-value entry. */
    key?: string;
    kind: 'document' | 'new' | 'latest' | 'keyValue';
}

interface LoadedFile {
    content: Uint8Array;
    /** The version of the document the content was read from. */
    version: string;
    modified: number;
    /** How the document reads in the database, if that is not how it was saved. */
    asStored?: Uint8Array;
    /** Where a new document was stored when it was first saved. */
    storedKey?: string;
    /** Whether it shows a value that is not text, which cannot be edited. */
    isBinary?: boolean;
    /** When a key-value entry is dropped, if ever. */
    expiresAt?: string;
}

/** Shows documents as JSON files, so that they are edited and saved like any other file. */
export class DocumentFiles implements vscode.FileSystemProvider, vscode.Disposable {
    private readonly files = new Map<string, LoadedFile>();
    private readonly fileEmitter = new vscode.EventEmitter<vscode.FileChangeEvent[]>();
    private readonly savedEmitter = new vscode.EventEmitter<{ database: Database; collection: string }>();
    private readonly subscriptions: vscode.Disposable[];
    private nextNew = 1;
    readonly onDidChangeFile = this.fileEmitter.event;
    /** Fires after a document was saved from an editor. */
    readonly onDidSave = this.savedEmitter.event;

    constructor(private readonly databases: Databases) {
        this.subscriptions = [
            vscode.workspace.onDidCloseTextDocument(document => {
                if (document.uri.scheme === documentScheme) this.files.delete(document.uri.toString());
            }),
            vscode.workspace.onDidSaveTextDocument(document => this.showAsStored(document)),
        ];
    }

    static uriOf(address: Address, databaseName: string, label: string): vscode.Uri {
        // The path is what the user sees in the tab and the breadcrumbs; the query identifies the document.
        const safe = (text: string) => text.replace(/[\\/:*?"<>|\s]+/g, '_').slice(0, 60) || '_';
        const folder = address.collection ?? 'key-value';
        const extension = address.collection ? '.json' : '';
        return vscode.Uri.from({
            scheme: documentScheme,
            path: `/${safe(databaseName)}/${safe(folder)}/${safe(label)}${extension}`,
            query: JSON.stringify(address),
        });
    }

    static belongsTo(uri: vscode.Uri, database: Database): boolean {
        return uri.scheme === documentScheme && parse(uri).database === database.path;
    }

    async openDocument(database: Database, collection: string, key: string, options: vscode.TextDocumentShowOptions): Promise<void> {
        const uri = DocumentFiles.uriOf({ database: database.path, collection, key, kind: 'document' }, database.name, key.slice(key.indexOf(':') + 1));
        // Drop what an earlier look at the document left, unless it is open: then keep the user's edits.
        if (!vscode.workspace.textDocuments.some(document => document.uri.toString() === uri.toString())) this.files.delete(uri.toString());
        await vscode.window.showTextDocument(uri, options);
    }

    async openKeyValue(database: Database, key: string): Promise<void> {
        const uri = DocumentFiles.uriOf({ database: database.path, key, kind: 'keyValue' }, database.name, key);
        this.files.delete(uri.toString());
        await vscode.window.showTextDocument(uri, { preview: true });
        const expiresAt = this.files.get(uri.toString())?.expiresAt;
        if (expiresAt) vscode.window.setStatusBarMessage(`This value expires on ${new Date(expiresAt).toLocaleString()}. Saving it does not change that.`, 8000);
    }

    /** Opens an editor for a new document, already marked as unsaved so that saving inserts it. */
    async openNew(database: Database, collection: string, content: vscode.SnippetString, column?: vscode.ViewColumn): Promise<void> {
        const uri = DocumentFiles.uriOf({ database: database.path, collection, key: String(this.nextNew++), kind: 'new' }, database.name, 'New document');
        const editor = await vscode.window.showTextDocument(uri, { preview: false, viewColumn: column });
        await editor.insertSnippet(content);
    }

    /** Reloads the open editors of a database after its documents changed elsewhere. */
    invalidate(database: Database, collection?: string): void {
        const changes: vscode.FileChangeEvent[] = [];
        for (const [key, file] of this.files) {
            const uri = vscode.Uri.parse(key, true);
            const address = parse(uri);
            if (address.database !== database.path || (collection && address.collection !== collection)) continue;
            if (address.kind === 'new' && !file.storedKey) continue;
            // Keep the version of an editor with unsaved changes: saving must notice the conflict.
            if (vscode.workspace.textDocuments.some(document => document.isDirty && document.uri.toString() === key)) continue;
            file.version = '';
            changes.push({ type: vscode.FileChangeType.Changed, uri });
        }
        if (changes.length) this.fileEmitter.fire(changes);
    }

    dispose(): void {
        for (const subscription of this.subscriptions) subscription.dispose();
        this.fileEmitter.dispose();
        this.savedEmitter.dispose();
    }

    // ── FileSystemProvider ───────────────────────────────────────────────────

    async stat(uri: vscode.Uri): Promise<vscode.FileStat> {
        const file = await this.load(uri);
        const { kind, database } = parse(uri);
        const readOnly = kind === 'latest' || file.isBinary || this.databases.get(database)?.readOnly;
        return {
            type: vscode.FileType.File, ctime: 0, mtime: file.modified, size: file.content.length,
            permissions: readOnly ? vscode.FilePermission.Readonly : undefined,
        };
    }

    async readFile(uri: vscode.Uri): Promise<Uint8Array> {
        return (await this.load(uri)).content;
    }

    async writeFile(uri: vscode.Uri, content: Uint8Array): Promise<void> {
        const address = parse(uri);
        const file = await this.load(uri);
        const database = this.database(address);
        if (address.kind === 'keyValue') return await this.writeKeyValue(database, uri, address.key!, file, content);
        const collection = address.collection!;
        const key = file.storedKey ?? (address.kind === 'new' ? undefined : address.key);
        const json = Buffer.from(content).toString('utf8');

        let saved: StoredDocument;
        try {
            saved = key === undefined
                ? await database.request<StoredDocument>('insert', { collection, json })
                : await this.replace(database, uri, { collection, key, json, version: file.version });
        } catch (error) {
            throw fileError(error);
        }
        if (address.kind === 'new') file.storedKey = saved.id;
        const stored = Buffer.from(saved.json, 'utf8');
        file.asStored = stored.equals(content) ? undefined : stored;
        file.content = content;
        file.modified = Math.max(Date.now(), file.modified + 1);
        file.version = saved.version;
        this.savedEmitter.fire({ database, collection });
    }

    private async writeKeyValue(database: Database, uri: vscode.Uri, key: string, file: LoadedFile, content: Uint8Array): Promise<void> {
        const params = { key, text: Buffer.from(content).toString('utf8') };
        let saved: KeyValueEntry;
        try {
            saved = await this.overwriting('value', { database: database.path, key, kind: 'latest' }, database, uri,
                force => database.request<KeyValueEntry>('kvSet', { ...params, version: force ? undefined : file.version }));
        } catch (error) {
            throw fileError(error);
        }
        file.content = content;
        file.modified = Math.max(Date.now(), file.modified + 1);
        file.version = saved.version;
    }

    /**
     * Shows a saved document as it is in the database, where it may read differently: a new id,
     * dates, field names in lower case. VS Code only reloads a file that changes after the save.
     */
    private showAsStored(document: vscode.TextDocument): void {
        const file = document.uri.scheme === documentScheme ? this.files.get(document.uri.toString()) : undefined;
        if (!file?.asStored || document.isDirty) return;
        file.content = file.asStored;
        file.asStored = undefined;
        file.modified++;
        this.fileEmitter.fire([{ type: vscode.FileChangeType.Changed, uri: document.uri }]);
    }

    private replace(database: Database, uri: vscode.Uri, params: { collection: string; key: string; json: string; version: string | undefined }): Promise<StoredDocument> {
        const { collection, key } = params;
        return this.overwriting('document', { database: database.path, collection, key, kind: 'latest' }, database, uri,
            force => database.request<StoredDocument>('replace', force ? { ...params, version: undefined } : params));
    }

    /** Saves and, if someone else changed the same thing since, asks what to do. */
    private async overwriting<T>(what: string, latest: Address, database: Database, uri: vscode.Uri, save: (force: boolean) => Promise<T>): Promise<T> {
        try {
            return await save(false);
        } catch (error) {
            if (!(error instanceof HostError && error.code === 'conflict')) throw error;
            const message = `The ${what} changed in the database after you opened it.`;
            const overwrite = 'Overwrite';
            const compare = 'Compare';
            const choice = await vscode.window.showWarningMessage(message,
                { modal: true, detail: 'Overwrite it with your version, or compare the two first.' }, overwrite, compare);
            if (choice === overwrite) return await save(true);
            if (choice === compare) {
                const stored = DocumentFiles.uriOf(latest, database.name, 'latest');
                this.files.delete(stored.toString());
                void vscode.commands.executeCommand('vscode.diff', stored, uri, 'In the database ↔ Yours');
            }
            throw new HostError('conflict', message);
        }
    }

    private async load(uri: vscode.Uri): Promise<LoadedFile> {
        const id = uri.toString();
        const known = this.files.get(id);
        if (known?.version) return known;

        const address = parse(uri);
        if (address.kind === 'new' && !known?.storedKey) {
            const file: LoadedFile = { content: new Uint8Array(), version: 'new', modified: Date.now() };
            this.files.set(id, file);
            return file;
        }
        try {
            const database = this.database(address);
            const file = known ?? { content: new Uint8Array(), version: '', modified: 0 };
            // A key-value entry is the only thing outside a collection.
            if (!address.collection) {
                const entry = await database.request<KeyValueEntry>('kvGet', { key: address.key });
                const text = entry.isBinary ? `Binary value, ${entry.size} bytes, in hexadecimal:\n\n${entry.text.replace(/(.{64})/g, '$1\n')}\n` : entry.text;
                this.store(uri, file, { id: entry.key, version: entry.version, json: text });
                file.isBinary = entry.isBinary;
                file.expiresAt = entry.expiresAt;
            } else {
                this.store(uri, file, await database.request<StoredDocument>('read', { collection: address.collection, key: file.storedKey ?? address.key }));
            }
            return file;
        } catch (error) {
            throw fileError(error, uri);
        }
    }

    private store(uri: vscode.Uri, file: LoadedFile, stored: StoredDocument): void {
        const content = Buffer.from(stored.json, 'utf8');
        // A new time makes VS Code reload the editor, so keep it when nothing changed.
        if (!Buffer.from(file.content).equals(content) || !file.modified) file.modified = Math.max(Date.now(), file.modified + 1);
        file.content = content;
        file.version = stored.version;
        this.files.set(uri.toString(), file);
    }

    private database(address: Address): Database {
        const database = this.databases.get(address.database);
        if (!database) throw new HostError('not_open', 'The database is not in the BLite list any more. Open it again.');
        return database;
    }

    watch(): vscode.Disposable {
        return new vscode.Disposable(() => { });
    }

    readDirectory(): [string, vscode.FileType][] {
        return [];
    }

    createDirectory(uri: vscode.Uri): void {
        throw vscode.FileSystemError.NoPermissions(uri);
    }

    delete(uri: vscode.Uri): void {
        throw vscode.FileSystemError.NoPermissions(uri);
    }

    rename(uri: vscode.Uri): void {
        throw vscode.FileSystemError.NoPermissions(uri);
    }
}

function parse(uri: vscode.Uri): Address {
    try {
        return JSON.parse(uri.query) as Address;
    } catch {
        throw vscode.FileSystemError.FileNotFound(uri);
    }
}

function fileError(error: unknown, uri?: vscode.Uri): Error {
    const { code, message } = toHostError(error);
    return code === 'not_found' && uri ? vscode.FileSystemError.FileNotFound(uri) : new vscode.FileSystemError(message);
}
