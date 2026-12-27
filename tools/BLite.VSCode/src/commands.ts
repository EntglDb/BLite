import * as path from 'node:path';
import * as vscode from 'vscode';
import { Database, Databases } from './databases';
import { DocumentFiles } from './documents';
import { GridActions, Grids, showError } from './grid';
import { Query, Target } from './messages';
import { EditResult, FieldInfo, IndexInfo, Measure, RevertResult, StoredDocument } from './protocol';
import { DatabaseTree, formatSize, Node } from './tree';

type NodeOf<K extends Node['kind']> = Extract<Node, { kind: K }>;

/** What the commands do, apart from those that only concern the grid. */
export class Commands implements GridActions {
    grids!: Grids;
    tree!: DatabaseTree;

    constructor(private readonly databases: Databases, private readonly documents: DocumentFiles) { }

    // ── Databases ────────────────────────────────────────────────────────────

    async openDatabase(readOnly: boolean): Promise<void> {
        const files = await vscode.window.showOpenDialog({
            title: readOnly ? 'Open a BLite Database Read-Only' : 'Open a BLite Database', openLabel: 'Open', canSelectMany: true,
            filters: { 'BLite databases': ['db', 'blite'], 'All files': ['*'] },
        });
        for (const file of files ?? []) await this.openFile(file, readOnly);
    }

    async openFile(file: vscode.Uri, readOnly: boolean): Promise<void> {
        const database = await this.databases.open(file.fsPath, readOnly);
        await this.tree.reveal(database);
    }

    async createDatabase(): Promise<void> {
        const folder = vscode.workspace.workspaceFolders?.[0]?.uri;
        const file = await vscode.window.showSaveDialog({
            title: 'New BLite Database', saveLabel: 'Create', filters: { 'BLite databases': ['db', 'blite'] },
            defaultUri: folder && vscode.Uri.joinPath(folder, 'data.db'),
        });
        if (!file) return;
        const encrypt = await vscode.window.showQuickPick([
            { label: 'Not encrypted', encrypted: false },
            { label: 'Encrypted', description: 'with a passphrase', detail: 'Without the passphrase the data cannot be recovered.', encrypted: true },
        ], { title: `New Database: ${path.basename(file.fsPath)}` });
        if (!encrypt) return;
        let passphrase: string | undefined;
        if (encrypt.encrypted) {
            passphrase = await vscode.window.showInputBox({ title: 'Passphrase', prompt: 'Choose a passphrase.', password: true, ignoreFocusOut: true, validateInput: text => text ? undefined : 'Enter a passphrase.' });
            if (!passphrase) return;
            const repeated = await vscode.window.showInputBox({
                title: 'Passphrase', prompt: 'Enter it again.', password: true, ignoreFocusOut: true,
                validateInput: text => text === passphrase ? undefined : 'The two do not match.',
            });
            if (repeated === undefined) return;
        }
        const database = await this.databases.open(file.fsPath, false, true, passphrase);
        await this.tree.reveal(database);
    }

    /** Reads everything again: one database, or all of them. */
    async refresh(node?: Node): Promise<void> {
        const databases = node ? [node.database] : this.databases.all;
        await Promise.all(databases.map(async database => {
            await database.refresh();
            this.changed(database);
        }));
    }

    async closeDatabase({ database }: NodeOf<'database'>): Promise<void> {
        const name = database.path;
        const unsaved = vscode.workspace.textDocuments.filter(document => document.isDirty && DocumentFiles.belongsTo(document.uri, database));
        if (unsaved.length) {
            await vscode.window.showWarningMessage(`${database.name} has unsaved documents.`, { modal: true, detail: 'Save or discard them first.' });
            return;
        }
        this.grids.close(database);
        await closeTabs(uri => DocumentFiles.belongsTo(uri, database));
        await this.databases.remove(database);
        vscode.window.setStatusBarMessage(`Removed ${path.basename(name)} from the list. The file was not touched.`, 4000);
    }

    async setReadOnly({ database }: NodeOf<'database'>, readOnly: boolean): Promise<void> {
        await database.setReadOnly(readOnly);
        this.databases.save();
        this.changed(database);
    }

    async backup({ database }: NodeOf<'database'>): Promise<void> {
        const { dir, name, ext } = path.parse(database.path);
        const day = new Date().toLocaleDateString('sv');
        const file = await vscode.window.showSaveDialog({
            title: `Back Up ${database.name}`, saveLabel: 'Back Up', defaultUri: vscode.Uri.file(path.join(dir, `${name}-${day}${ext}`)),
        });
        if (!file) return;
        if (this.databases.get(file.fsPath)) throw new Error('That is a database in the list. Choose another file for the backup.');
        await withProgress(`Backing up ${database.name}`, options => database.request('backup', { file: file.fsPath }, options));
        const open = 'Open Backup Read-Only';
        const choice = await vscode.window.showInformationMessage(`Backed up ${database.name} to ${path.basename(file.fsPath)}.`, open);
        if (choice === open) await this.openFile(file, true);
    }

    async vacuum({ database }: NodeOf<'database'>): Promise<void> {
        const before = database.info?.sizeBytes;
        const after = await withProgress(`Compacting ${database.name}`, options => database.request<number>('vacuum', {}, options));
        await database.refresh();
        void vscode.window.showInformationMessage(before !== undefined && after < before
            ? `Compacted ${database.name} from ${formatSize(before)} to ${formatSize(after)}.`
            : `${database.name} was already compact (${formatSize(after)}).`);
    }

    // ── Collections ──────────────────────────────────────────────────────────

    async createCollection({ database }: Node): Promise<void> {
        const collection = await this.askCollectionName(database, '');
        if (!collection) return;
        await database.request('createCollection', { collection });
        await database.refresh();
        this.grids.open(database, collection);
    }

    async dropCollection({ database, collection: { name } }: NodeOf<'collection'>): Promise<void> {
        const count = await database.request<number>('count', { collection: name });
        if (!await confirm(`Delete the collection ${name}?`, `Its ${documentCount(count)} and its indexes are deleted too. This cannot be undone.`, 'Delete Collection')) return;
        await database.request('dropCollection', { collection: name });
        this.grids.close(database, name);
        await database.refresh();
    }

    async truncate({ database, collection: { name } }: NodeOf<'collection'>): Promise<void> {
        const count = await database.request<number>('count', { collection: name });
        if (!count) {
            void vscode.window.showInformationMessage(`${name} has no documents.`);
            return;
        }
        if (!await confirm(`Delete all documents of ${name}?`, `This deletes ${documentCount(count)} and keeps the collection and its indexes. It cannot be undone.`, 'Delete All')) return;
        await withProgress(`Deleting the documents of ${name}`, options => database.request('truncate', { collection: name }, options));
        await database.refresh();
        this.changed(database, name);
    }

    async newDocument(database: Database, collection: string, like?: string): Promise<void> {
        const snippet = new vscode.SnippetString();
        if (like) {
            const stored = await database.request<StoredDocument>('read', { collection, key: like });
            snippet.appendText(withoutId(stored.json));
        } else {
            writeTemplate(snippet, await database.request<FieldInfo[]>('fields', { collection }));
        }
        await this.documents.openNew(database, collection, snippet, vscode.ViewColumn.Beside);
    }

    /** Shows C# classes for the documents, to save or to copy from. */
    async generateClass({ database, collection }: NodeOf<'collection'>): Promise<void> {
        const content = await withProgress(`Reading ${collection.name}`, options =>
            database.request<string>('class', { collection: collection.name }, options));
        await vscode.window.showTextDocument(await vscode.workspace.openTextDocument({ language: 'csharp', content }));
    }

    // ── Documents ────────────────────────────────────────────────────────────

    async deleteDocuments(database: Database, collection: string, target: Target): Promise<void> {
        const { count, canUndo, canRestore } = await measure(database, collection, target);
        if (!count) return;
        const note = canRestore ? undoNote(canUndo) : 'This cannot be undone: only your application can add documents to this collection, because of one of its indexes.';
        const id = 'keys' in target && count === 1 ? `${target.keys[0].slice(target.keys[0].indexOf(':') + 1)}\n\n` : '';
        if (!await confirm(`Delete ${count === 1 ? 'this document' : documentCount(count)} from ${collection}?`, id + note, 'Delete')) return;
        const result = await withProgress(`Deleting from ${collection}`, options =>
            database.request<EditResult>('delete', { collection, ...target }, options));
        this.edited(database, collection, result, count, `Deleted ${documentCount(result.count)} from ${collection}.`);
    }

    async setField(database: Database, collection: string, target: Target, field: string, text?: null): Promise<void> {
        const { count, canUndo } = await measure(database, collection, target);
        if (!count) return;
        const title = `Set ${field} in ${documentCount(count)}`;
        let value: string | null = null;
        if (text === undefined) {
            const type = (await database.request<FieldInfo[]>('fields', { collection })).find(({ name }) => name === field)?.type;
            const typed = await vscode.window.showInputBox({
                title, prompt: `The new value${type && type !== 'null' ? `, of type ${type}` : ''}. ${undoNote(canUndo)}`, ignoreFocusOut: true,
            });
            if (typed === undefined) return;
            value = typed;
        } else if (!await confirm(`${title} to null?`, undoNote(canUndo), 'Set to Null')) {
            return;
        }
        const result = await withProgress(title, options =>
            database.request<EditResult>('setFieldInMany', { collection, ...target, field, text: value }, options));
        const same = count - result.count;
        this.edited(database, collection, result, count, result.count
            ? `Changed ${field} in ${documentCount(result.count)}${same && !result.isCancelled ? `; ${same.toLocaleString()} had the value already` : ''}.`
            : `Every document had that value already.`);
    }

    /** Undoes or redoes a change to the documents of a collection: the given one, or the latest. */
    async revert(database: Database, collection: string, redo: boolean, id?: number): Promise<void> {
        const { count, skipped = 0, effect } = await withProgress(`${redo ? 'Redoing' : 'Undoing'} in ${collection}`, options =>
            database.request<RevertResult>(redo ? 'redo' : 'undo', { collection, id }, options), false);
        if (count === undefined) {
            vscode.window.setStatusBarMessage(`Nothing to ${redo ? 'redo' : 'undo'} in ${collection}`, 4000);
            return;
        }
        this.changed(database, collection);
        const what = `${redo ? 'Redone' : 'Undone'}: ${documentCount(count)} ${effect === 'inserted' ? 'added back' : effect}`;
        if (skipped) void vscode.window.showWarningMessage(`${what}. ${documentCount(skipped)} changed since and ${skipped === 1 ? 'was' : 'were'} left as is.`);
        else vscode.window.setStatusBarMessage(`${what} in ${collection}`, 4000);
    }

    /** Shows what a change to many documents did, and offers to undo it. */
    private edited(database: Database, collection: string, { count, undoId, isCancelled }: EditResult, total: number, message: string): void {
        this.changed(database, collection);
        const undo = 'Undo';
        void vscode.window.showInformationMessage(isCancelled ? `Stopped after ${count.toLocaleString()} of ${documentCount(total)}.` : message,
            ...(undoId === undefined ? [] : [undo])).then(async choice => {
            if (choice !== undo) return;
            try {
                await this.revert(database, collection, false, undoId);
            } catch (error) {
                showError(error);
            }
        });
    }

    // ── Import and export ────────────────────────────────────────────────────

    async import(node: NodeOf<'database'> | NodeOf<'collection'>): Promise<void> {
        await this.importInto(node.database, node.kind === 'collection' ? node.collection.name : undefined);
    }

    async importInto(database: Database, target: string | undefined): Promise<void> {
        const [file] = await vscode.window.showOpenDialog({
            title: target ? `Import into ${target}` : `Import into ${database.name}`, openLabel: 'Import',
            filters: { 'JSON documents': ['json', 'ndjson', 'jsonl'], 'All files': ['*'] },
        }) ?? [];
        if (!file) return;

        const collection = target ?? await this.askCollectionName(database, path.parse(file.fsPath).name.replace(/[^\w-]+/g, '_'), true);
        if (!collection) return;
        const exists = database.info?.collections.some(({ name }) => name === collection);
        let replace = false;
        if (exists && await database.request<number>('count', { collection }) > 0) {
            const choice = await vscode.window.showQuickPick([
                { label: 'Stop at the first one', detail: 'Nothing that is already in the collection changes.', replace: false },
                { label: 'Replace them', detail: 'Documents with the same _id take the content of the file.', replace: true },
            ], { title: `Import into ${collection}`, placeHolder: 'If documents of the file are already in the collection' });
            if (!choice) return;
            replace = choice.replace;
        }

        if (!exists) await database.request('createCollection', { collection });
        try {
            const { inserted, replaced } = await withProgress(`Importing ${path.basename(file.fsPath)}`, options =>
                database.request<{ inserted: number; replaced: number }>('import', { collection, file: file.fsPath, replace }, options));
            void vscode.window.showInformationMessage(
                `Imported ${documentCount(inserted)} into ${collection}${replaced ? ` and replaced ${replaced.toLocaleString()}` : ''}.`);
            this.grids.open(database, collection);
        } finally {
            // An import that failed or was cancelled leaves what it had stored before.
            await database.refresh();
            this.changed(database, collection);
        }
    }

    async export({ database, collection }: NodeOf<'collection'>): Promise<void> {
        await this.exportFrom(database, collection.name, { filter: '', sort: '' });
    }

    async exportFrom(database: Database, collection: string, { filter, sort }: Pick<Query, 'filter' | 'sort'>): Promise<void> {
        const format = await vscode.window.showQuickPick([
            { label: 'JSON', description: 'one array, indented', id: 'json', extension: 'json' },
            { label: 'NDJSON', description: 'one document per line, best for large collections', id: 'ndjson', extension: 'ndjson' },
            { label: 'CSV', description: 'for spreadsheets; does not keep the types', id: 'csv', extension: 'csv' },
        ], { title: filter ? `Export the documents of ${collection} that match the filter` : `Export ${collection}`, placeHolder: 'Format' });
        if (!format) return;
        const file = await vscode.window.showSaveDialog({
            title: `Export ${collection}`, saveLabel: 'Export', filters: { [format.label]: [format.extension] },
            defaultUri: vscode.Uri.file(path.join(path.dirname(database.path), `${collection}.${format.extension}`)),
        });
        if (!file) return;
        if (this.databases.get(file.fsPath)) throw new Error('That is a database in the list. Choose another file for the export.');
        const count = await withProgress(`Exporting ${collection}`, options =>
            database.request<number>('export', { collection, filter, sort, file: file.fsPath, format: format.id }, options));
        const open = 'Open File';
        const choice = await vscode.window.showInformationMessage(`Exported ${documentCount(count)} to ${path.basename(file.fsPath)}.`, open);
        if (choice === open) await vscode.commands.executeCommand('vscode.open', file);
    }

    // ── Indexes ──────────────────────────────────────────────────────────────

    async createIndex({ database, collection }: NodeOf<'collection'>): Promise<void> {
        const title = `New Index on ${collection.name}`;
        const fields = (await database.request<FieldInfo[]>('fields', { collection: collection.name })).filter(field => field.name !== '_id');
        const field = await pickField(title, fields);
        if (!field) return;

        const example = fields.find(({ name }) => name === field);
        const type = await vscode.window.showQuickPick(indexTypes(example, collection.indexes.filter(index => index.field === field)),
            { title, placeHolder: `What to use the index on ${field} for` });
        if (!type) return;

        let dimensions = 0;
        let metric: string | undefined;
        if (type.type === 'Vector') {
            const length = await vscode.window.showInputBox({
                title, prompt: 'How many numbers each vector has', value: example?.vectorLength?.toString(),
                validateInput: text => /^[1-9]\d{0,4}$/.test(text.trim()) ? undefined : 'Enter a whole number, such as 384.',
            });
            if (!length) return;
            dimensions = Number(length);
            metric = (await vscode.window.showQuickPick([
                { label: 'Cosine', detail: 'Compares directions. The usual choice for text embeddings.', id: 'Cosine' },
                { label: 'Euclidean', detail: 'Compares distances.', id: 'L2' },
                { label: 'Dot product', detail: 'For vectors that are already normalized or whose length matters.', id: 'DotProduct' },
            ], { title, placeHolder: 'How to compare vectors' }))?.id;
            if (!metric) return;
        }
        await withProgress(`Indexing ${field}`, options => database.request('createIndex',
            { collection: collection.name, field, type: type.type, unique: type.unique, dimensions, metric }, options), false);
        await database.refresh();
        vscode.window.setStatusBarMessage(`Created the index on ${field}`, 4000);
    }

    async dropIndex({ database, collection, index }: NodeOf<'index'>): Promise<void> {
        const detail = index.isUnique
            ? `Queries on ${index.field} may become slower, and duplicate values will be accepted. No documents are deleted.`
            : `Queries on ${index.field} may become slower. No documents are deleted.`;
        if (!await confirm(`Delete the index ${index.name}?`, detail, 'Delete Index')) return;
        await database.request('dropIndex', { collection: collection.name, name: index.name });
        await database.refresh();
    }

    // ── Key-value store ──────────────────────────────────────────────────────

    async newKey({ database }: Node): Promise<void> {
        const existing = new Set(await database.request<string[]>('kvList'));
        const key = await vscode.window.showInputBox({
            title: 'New Key', prompt: 'Name of the key', validateInput: text =>
                !text ? 'Enter a name.' : existing.has(text) ? 'This key already exists.' : Buffer.byteLength(text) > 255 ? 'A key has at most 255 bytes.' : undefined,
        });
        if (!key) return;
        await database.request('kvCreate', { key, text: '' });
        await database.refresh();
        await this.documents.openKeyValue(database, key);
    }

    async deleteKey({ database, key }: NodeOf<'key'>): Promise<void> {
        if (!await confirm(`Delete the key ${key}?`, 'This cannot be undone.', 'Delete Key')) return;
        await database.request('kvDelete', { key });
        await database.refresh();
    }

    /** Brings the grids and the editors of a database up to date. */
    private changed(database: Database, collection?: string): void {
        this.grids.reload(database, collection);
        this.documents.invalidate(database, collection);
    }

    private askCollectionName(database: Database, value: string, allowExisting = false): Thenable<string | undefined> {
        const names = database.info?.collections.map(({ name }) => name.toLowerCase()) ?? [];
        return vscode.window.showInputBox({
            title: allowExisting ? 'Import into Collection' : 'New Collection', prompt: 'Name of the collection', value,
            validateInput: text => {
                const name = text.trim();
                if (!name) return 'Enter a name.';
                if (!allowExisting && names.includes(name.toLowerCase())) return `${name} already exists.`;
                return undefined;
            },
        }).then(name => name?.trim());
    }
}

async function measure(database: Database, collection: string, target: Target): Promise<Measure> {
    return await database.request<Measure>('measure', { collection, ...target });
}

function undoNote(canUndo: boolean): string {
    return canUndo ? 'You can undo this until you close VS Code.' : 'This is too large to undo.';
}

function documentCount(count: number): string {
    return count === 1 ? '1 document' : `${count.toLocaleString()} documents`;
}

async function confirm(message: string, detail: string, action: string): Promise<boolean> {
    return await vscode.window.showWarningMessage(message, { modal: true, detail }, action) === action;
}

async function closeTabs(matches: (uri: vscode.Uri) => boolean): Promise<void> {
    const tabs = vscode.window.tabGroups.all.flatMap(group => group.tabs).filter(({ input }) =>
        input instanceof vscode.TabInputText ? matches(input.uri) : input instanceof vscode.TabInputTextDiff && matches(input.modified));
    if (tabs.length) await vscode.window.tabGroups.close(tabs);
}

async function withProgress<T>(title: string, run: (options: { token: vscode.CancellationToken; onProgress(count: number): void }) => Promise<T>, cancellable = true): Promise<T> {
    // Shown only for what takes a while: a notification that flashes by is a distraction.
    const cancellation = new vscode.CancellationTokenSource();
    let count = 0;
    let show: ((count: number) => void) | undefined;
    const task = run({
        token: cancellation.token,
        onProgress: value => {
            count = value;
            show?.(value);
        },
    });
    const finished = task.then(() => undefined, () => undefined);
    const timer = setTimeout(() => void vscode.window.withProgress({ location: vscode.ProgressLocation.Notification, title, cancellable }, (progress, token) => {
        token.onCancellationRequested(() => cancellation.cancel());
        show = value => progress.report({ message: documentCount(value) });
        if (count) show(count);
        return finished;
    }), 500);
    try {
        return await task;
    } finally {
        clearTimeout(timer);
        cancellation.dispose();
    }
}

/** Offers the known fields and accepts any other, because fields need not exist yet. */
function pickField(title: string, fields: FieldInfo[]): Promise<string | undefined> {
    return new Promise(resolve => {
        const picker = vscode.window.createQuickPick();
        const known = fields.map(({ name, type, example }): vscode.QuickPickItem => ({ label: name, description: type, detail: example }));
        picker.title = title;
        picker.placeholder = 'Field to index: choose one or type its name';
        picker.items = known;
        picker.onDidChangeValue(value => {
            const text = value.trim();
            picker.items = text && !fields.some(({ name }) => name === text.toLowerCase()) ? [...known, { label: text, description: 'another field' }] : known;
        });
        picker.onDidAccept(() => {
            resolve(picker.selectedItems[0]?.label);
            picker.hide();
        });
        picker.onDidHide(() => {
            resolve(undefined);
            picker.dispose();
        });
        picker.show();
    });
}

interface IndexChoice extends vscode.QuickPickItem {
    type: string;
    unique: boolean;
}

/** The kinds of index, the likeliest for the field's values first. */
function indexTypes(field: FieldInfo | undefined, existing: IndexInfo[]): IndexChoice[] {
    const length = field?.vectorLength;
    const choices: (IndexChoice & { fits: boolean })[] = [
        { label: 'Look up, compare and sort', type: 'BTree', unique: false, fits: field?.type !== 'array' },
        { label: 'Unique values', detail: 'Also rejects a second document with the same value.', type: 'BTree', unique: true, fits: field?.type !== 'array' },
        { label: 'Full-text search', detail: 'Finds words in text.', type: 'FullText', unique: false, fits: field?.type === 'string' },
        { label: 'Similarity search', detail: 'Finds the nearest vectors, such as embeddings.', type: 'Vector', unique: false, fits: length !== undefined && length > 2 },
        { label: 'Location search', detail: 'Finds points nearby or in an area, stored as [latitude, longitude].', type: 'Spatial', unique: false, fits: length === 2 },
    ];
    return choices
        .sort((a, b) => Number(b.fits) - Number(a.fits))
        .map(choice => existing.some(index => index.type === choice.type) ? { ...choice, description: 'the field already has an index of this kind' } : choice);
}

function withoutId(json: string): string {
    // The text rather than the parsed document, whose large numbers JavaScript would round.
    return json.replace(/^(\{\s*)"_id"\s*:\s*(?:"(?:[^"\\]|\\.)*"|\{[^{}]*\}|[^,{}"]+)\s*(?:,\s*)?/, '$1');
}

/** A document with the fields of the others, to fill in by pressing Tab. */
function writeTemplate(snippet: vscode.SnippetString, fields: FieldInfo[]): void {
    if (fields.some(({ name }) => name !== '_id')) {
        writeFields(snippet, fields, '', '  ');
        snippet.appendText('\n');
    } else {
        snippet.appendText('{\n  "').appendPlaceholder('name').appendText('": ').appendPlaceholder('"value"').appendText('\n}\n');
    }
}

/** Writes the fields directly inside `parent`, whose name ends with a dot unless it is the document. */
function writeFields(snippet: vscode.SnippetString, fields: FieldInfo[], parent: string, indent: string): void {
    const own = fields.filter(({ name }) => name !== '_id' && name.startsWith(parent) && !name.slice(parent.length).includes('.'));
    snippet.appendText('{');
    own.forEach(({ name, type }, index) => {
        snippet.appendText(`${index ? ',' : ''}\n${indent}${JSON.stringify(name.slice(parent.length))}: `);
        switch (type) {
            case 'string': snippet.appendText('"').appendTabstop().appendText('"'); break;
            case 'int': case 'long': case 'double': case 'decimal': snippet.appendPlaceholder('0'); break;
            case 'bool': snippet.appendChoice(['false', 'true']); break;
            case 'date': case 'dateOffset': snippet.appendText('"').appendPlaceholder(new Date().toISOString()).appendText('"'); break;
            case 'array': snippet.appendText('[').appendTabstop().appendText(']'); break;
            case 'object':
                if (fields.some(field => field.name.startsWith(`${name}.`))) writeFields(snippet, fields, `${name}.`, `${indent}  `);
                else snippet.appendText('{').appendTabstop().appendText('}');
                break;
            default: snippet.appendPlaceholder('null'); break;
        }
    });
    snippet.appendText(`\n${indent.slice(2)}}`);
}
