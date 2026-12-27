import { randomBytes } from 'node:crypto';
import * as vscode from 'vscode';
import { Database, Databases, toHostError } from './databases';
import { DocumentFiles } from './documents';
import { ColumnCommand, FromWebview, GridState, Query, Target, ToWebview } from './messages';
import { FieldInfo, QueryResult, Row, StoredDocument } from './protocol';

export const gridViewType = 'blite.grid';

export interface GridActions {
    newDocument(database: Database, collection: string, like?: string): Promise<void>;
    importInto(database: Database, collection: string): Promise<void>;
    exportFrom(database: Database, collection: string, query: Pick<Query, 'filter' | 'sort'>): Promise<void>;
    deleteDocuments(database: Database, collection: string, target: Target): Promise<void>;
    setField(database: Database, collection: string, target: Target, field: string, text?: null): Promise<void>;
    revert(database: Database, collection: string, redo: boolean, id?: number): Promise<void>;
}

/** What a grid still knows when it is opened again. */
type Layout = Pick<GridState, 'history' | 'widths' | 'order' | 'hidden' | 'expanded'>;

/** The document grids, one panel per collection. */
export class Grids implements vscode.Disposable, vscode.WebviewPanelSerializer<GridState> {
    private readonly grids = new Map<string, Grid>();
    private readonly subscriptions: vscode.Disposable[];

    constructor(
        private readonly extensionUri: vscode.Uri, private readonly databases: Databases,
        private readonly documents: DocumentFiles, private readonly actions: GridActions, private readonly memory: vscode.Memento) {
        this.subscriptions = [
            vscode.window.registerWebviewPanelSerializer(gridViewType, this),
            documents.onDidSave(({ database, collection }) => this.reload(database, collection)),
            databases.onDidChange(() => {
                for (const grid of this.grids.values()) grid.updateAccess();
            }),
        ];
    }

    open(database: Database, collection: string): void {
        const existing = this.grids.get(gridKey(database.path, collection));
        if (existing) {
            existing.panel.reveal();
            return;
        }
        const panel = vscode.window.createWebviewPanel(gridViewType, collection, vscode.ViewColumn.Active,
            { retainContextWhenHidden: true, enableFindWidget: true });
        const layout = this.memory.get<Layout>(layoutKey(database.path, collection));
        this.attach(panel, { history: [], widths: {}, ...layout, database: database.path, collection, filter: '', skip: 0 });
    }

    async deserializeWebviewPanel(panel: vscode.WebviewPanel, state: GridState | undefined): Promise<void> {
        if (state?.database && this.databases.get(state.database)) this.attach(panel, state);
        else panel.dispose();
    }

    /** Runs a command of the context menu in the grid it was opened in. */
    command(command: Extract<ToWebview, { type: 'command' }>['command'], context: { panel: string; id: string; field: string } | undefined): void {
        if (context) this.byId(context.panel)?.post({ type: 'command', command, id: context.id, field: context.field });
    }

    /** Runs a command of the menu of a column's header. */
    columnCommand(command: ColumnCommand, context: { panel: string; field: string } | undefined): void {
        if (context) this.byId(context.panel)?.post({ type: 'column', command, field: context.field });
    }

    async revert(redo: boolean, context: { panel: string } | undefined): Promise<void> {
        const grid = context ? this.byId(context.panel) : [...this.grids.values()].find(({ panel }) => panel.active);
        if (grid) await this.actions.revert(grid.database, grid.collection, redo);
    }

    private byId(id: string): Grid | undefined {
        return [...this.grids.values()].find(grid => grid.id === id);
    }

    reload(database: Database, collection?: string): void {
        for (const grid of this.grids.values())
            if (grid.database === database && (!collection || grid.collection === collection)) grid.post({ type: 'reload' });
    }

    close(database: Database, collection?: string): void {
        for (const grid of [...this.grids.values()])
            if (grid.database === database && (!collection || grid.collection === collection)) grid.panel.dispose();
    }

    dispose(): void {
        for (const subscription of this.subscriptions) subscription.dispose();
    }

    private attach(panel: vscode.WebviewPanel, state: GridState): void {
        const key = gridKey(state.database, state.collection);
        const grid = new Grid(panel, this.extensionUri, this.databases.get(state.database)!, state, this.documents, this.actions,
            () => this.reload(grid.database, grid.collection));
        this.grids.set(key, grid);
        panel.onDidDispose(() => {
            this.grids.delete(key);
            void this.memory.update(layoutKey(state.database, state.collection), grid.layout);
        });
    }
}

class Grid {
    /** Tells the grids apart in the context of their menus. */
    readonly id = randomBytes(8).toString('hex');
    private running: vscode.CancellationTokenSource | undefined;

    constructor(
        readonly panel: vscode.WebviewPanel, private readonly extensionUri: vscode.Uri, readonly database: Database, private state: GridState,
        private readonly documents: DocumentFiles, private readonly actions: GridActions, private readonly reloadAll: () => void) {
        panel.title = state.collection;
        panel.iconPath = {
            light: vscode.Uri.joinPath(extensionUri, 'media', 'table-light.svg'),
            dark: vscode.Uri.joinPath(extensionUri, 'media', 'table-dark.svg'),
        };
        panel.webview.options = {
            enableScripts: true,
            localResourceRoots: [vscode.Uri.joinPath(extensionUri, 'out', 'webview'), vscode.Uri.joinPath(extensionUri, 'media')],
        };
        panel.webview.onDidReceiveMessage((message: FromWebview) => this.receive(message).catch(error => showError(error)));
        panel.onDidDispose(() => this.running?.cancel());
        panel.webview.html = this.html();
    }

    get collection(): string {
        return this.state.collection;
    }

    get layout(): Layout {
        const { history, widths, order, hidden, expanded } = this.state;
        return { history, widths, order, hidden, expanded };
    }

    post(message: ToWebview): void {
        void this.panel.webview.postMessage(message);
    }

    updateAccess(): void {
        this.post({ type: 'writable', writable: !this.database.readOnly });
    }

    private async receive(message: FromWebview): Promise<void> {
        const { database, collection } = this;
        switch (message.type) {
            case 'ready':
                this.post({
                    type: 'init', state: this.state, writable: !database.readOnly, platform: process.platform,
                    pageSize: vscode.workspace.getConfiguration('blite').get('pageSize', 100),
                });
                break;
            case 'state':
                this.state = message.state;
                break;
            case 'query':
                await this.query(message.request, message.query);
                break;
            case 'setCell':
                try {
                    const row = await database.request<Row>('setField', { collection, key: message.id, field: message.field, text: message.text, version: message.version, expand: this.state.expanded });
                    this.post({ type: 'cellSaved', row });
                    this.documents.invalidate(database, collection);
                } catch (error) {
                    const { code, message: text } = toHostError(error);
                    this.post({ type: 'cellFailed', id: message.id, field: message.field, code, message: text });
                }
                break;
            case 'openDocument':
                await this.documents.openDocument(database, collection, message.id,
                    { viewColumn: vscode.ViewColumn.Beside, preview: true, preserveFocus: message.keepFocus });
                break;
            case 'duplicate':
                await this.actions.newDocument(database, collection, message.id);
                break;
            case 'delete':
                await this.actions.deleteDocuments(database, collection, message.target);
                break;
            case 'setMany':
                await this.actions.setField(database, collection, message.target, message.field, message.text);
                break;
            case 'revert':
                await this.actions.revert(database, collection, message.redo);
                break;
            case 'chooseColumns': {
                const hidden = await chooseColumns(message.columns, message.hidden);
                if (hidden) this.post({ type: 'hidden', hidden });
                break;
            }
            case 'copyDocuments': {
                const documents = await Promise.all(message.ids.map(key => database.request<StoredDocument>('read', { collection, key })));
                const texts = documents.map(document => document.json.trimEnd());
                await vscode.env.clipboard.writeText(texts.length === 1 ? texts[0] : `[\n${texts.join(',\n')}\n]`);
                vscode.window.setStatusBarMessage(texts.length === 1 ? 'Copied the document' : `Copied ${texts.length} documents`, 3000);
                break;
            }
            case 'copyValue': {
                const value = await this.value(message.id, message.field);
                await vscode.env.clipboard.writeText(typeof value === 'string' ? value : JSON.stringify(value, null, 2));
                vscode.window.setStatusBarMessage(`Copied ${message.field}`, 3000);
                break;
            }
            case 'filterBy': {
                const value = await this.value(message.id, message.field);
                this.post({ type: 'filterBy', condition: JSON.stringify({ field: message.field, json: JSON.stringify(value), equal: message.equal }) });
                break;
            }
            case 'export':
                await this.actions.exportFrom(database, collection, message.query);
                break;
            case 'run':
                if (message.command === 'newDocument') await this.actions.newDocument(database, collection);
                else if (message.command === 'import') await this.actions.importInto(database, collection);
                else {
                    await database.connect(true);
                    this.reloadAll();
                }
                break;
        }
    }

    /** Loads a page, then counts the documents, which can take long; a newer query stops both. */
    private async query(request: number, query: Query): Promise<void> {
        this.running?.cancel();
        const cancellation = this.running = new vscode.CancellationTokenSource();
        const options = { token: cancellation.token };
        const { database, collection } = this;
        try {
            const take = vscode.workspace.getConfiguration('blite').get('pageSize', 100);
            this.post({ type: 'result', request, result: await database.request<QueryResult>('query', { collection, ...query, take }, options) });
            this.post({ type: 'fields', fields: await database.request<FieldInfo[]>('fields', { collection }, options) });
            this.post({ type: 'count', request, count: await database.request<number>('count', { collection, filter: query.filter }, options) });
        } catch (error) {
            const { code, message } = toHostError(error);
            if (code !== 'cancelled') this.post({ type: 'failed', request, code, message });
        } finally {
            cancellation.dispose();
            if (this.running === cancellation) this.running = undefined;
        }
    }

    private async value(key: string, field: string): Promise<unknown> {
        const stored = await this.database.request<StoredDocument>('read', { collection: this.collection, key });
        const document = JSON.parse(stored.json) as Record<string, unknown>;
        if (field in document) return document[field];
        // The column of an expanded object.
        return field.split('.').reduce<unknown>((value, name) => (value as Record<string, unknown> | null | undefined)?.[name], document) ?? null;
    }

    private html(): string {
        const { webview } = this.panel;
        const script = webview.asWebviewUri(vscode.Uri.joinPath(this.extensionUri, 'out', 'webview', 'grid.js'));
        const style = webview.asWebviewUri(vscode.Uri.joinPath(this.extensionUri, 'media', 'grid.css'));
        return `<!DOCTYPE html>
<html lang="en">
<head>
<meta charset="utf-8">
<meta http-equiv="Content-Security-Policy" content="default-src 'none'; style-src ${webview.cspSource}; script-src ${webview.cspSource};">
<link rel="stylesheet" href="${style}">
<title>BLite</title>
</head>
<body data-panel="${this.id}">
<header>
  <div class="filter">
    <input id="filter" type="text" spellcheck="false" autocomplete="off" role="combobox" aria-label="Filter" aria-expanded="false" aria-controls="suggestions" aria-describedby="message">
    <button id="clear" class="icon" title="Clear the filter (Escape)" hidden>✕</button>
    <ul id="suggestions" role="listbox" hidden></ul>
  </div>
  <button id="run" title="Run the filter (Enter)">Filter</button>
  <button id="new" class="secondary" hidden>New document</button>
  <button id="export" class="secondary" title="Export the documents that match the filter">Export</button>
  <button id="columns" class="secondary" title="Choose which columns to show">Columns</button>
  <button id="refresh" class="secondary" title="Load the documents again">Refresh</button>
</header>
<div id="progress" role="progressbar" aria-label="Loading" hidden></div>
<div id="message" role="status" hidden></div>
<main id="main">
  <table id="grid" role="grid" aria-multiselectable="true"><colgroup id="cols"></colgroup><thead id="head"></thead><tbody id="body"></tbody></table>
  <div id="empty" hidden></div>
</main>
<footer>
  <span id="status" aria-live="polite"></span>
  <span id="selection"></span>
  <button id="select-all" class="link" hidden></button>
  <span class="gap"></span>
  <button id="previous" class="icon" title="Previous page">‹</button>
  <span id="page"></span>
  <button id="next" class="icon" title="Next page">›</button>
</footer>
<script type="module" src="${script}"></script>
</body>
</html>`;
    }
}

async function chooseColumns(columns: string[], hidden: string[]): Promise<string[] | undefined> {
    const items = columns.map(label => ({ label, picked: !hidden.includes(label) }));
    const shown = await vscode.window.showQuickPick(items, { title: 'Columns', placeHolder: 'Choose the columns to show', canPickMany: true });
    return shown && columns.filter(name => !shown.some(({ label }) => label === name));
}

function layoutKey(database: string, collection: string): string {
    return `layout:${gridKey(database, collection)}`;
}

function gridKey(database: string, collection: string): string {
    return `${database}\n${collection}`;
}

export function showError(error: unknown): void {
    const { code, message } = toHostError(error);
    if (code === 'cancelled') return;
    if (code === 'host') {
        const install = 'Get .NET';
        const log = 'Show Log';
        void vscode.window.showErrorMessage(message, install, log).then(choice => {
            if (choice === install) void vscode.env.openExternal(vscode.Uri.parse('https://dotnet.microsoft.com/download'));
            if (choice === log) void vscode.commands.executeCommand('blite.showLog');
        });
        return;
    }
    void vscode.window.showErrorMessage(message);
}
