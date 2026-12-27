import * as vscode from 'vscode';
import { Database, Databases, isLocked } from './databases';
import { CollectionInfo, IndexInfo } from './protocol';

export type Node =
    | { kind: 'database'; database: Database }
    | { kind: 'collection'; database: Database; collection: CollectionInfo }
    | { kind: 'index'; database: Database; collection: CollectionInfo; index: IndexInfo }
    | { kind: 'keys'; database: Database }
    | { kind: 'key'; database: Database; key: string }
    | { kind: 'problem'; database: Database }
    | { kind: 'empty'; database: Database };

const busyRetryInterval = 3000;

/** The Databases view. */
export class DatabaseTree implements vscode.TreeDataProvider<Node>, vscode.Disposable {
    private readonly changeEmitter = new vscode.EventEmitter<Node | undefined>();
    private readonly databaseNodes = new Map<Database, Node>();
    private readonly subscriptions: vscode.Disposable[] = [];
    readonly onDidChangeTreeData = this.changeEmitter.event;
    readonly view: vscode.TreeView<Node>;

    constructor(private readonly databases: Databases) {
        this.view = vscode.window.createTreeView('blite.databases', { treeDataProvider: this, showCollapseAll: true });
        // A database the user's application was using appears by itself once it is free.
        const timer = setInterval(() => {
            if (!this.view.visible) return;
            for (const database of databases.all) if (database.error?.code === 'busy') void database.refresh(false);
        }, busyRetryInterval);
        this.subscriptions.push(
            this.view, this.changeEmitter, { dispose: () => clearInterval(timer) },
            databases.onDidChange(database => this.changeEmitter.fire(database && this.nodeOf(database))));
    }

    async reveal(database: Database): Promise<void> {
        await this.view.reveal(this.nodeOf(database), { expand: true, focus: true });
    }

    dispose(): void {
        for (const subscription of this.subscriptions) subscription.dispose();
    }

    getParent(node: Node): Node | undefined {
        switch (node.kind) {
            case 'database': return undefined;
            case 'index': return { kind: 'collection', database: node.database, collection: node.collection };
            case 'key': return { kind: 'keys', database: node.database };
            default: return this.nodeOf(node.database);
        }
    }

    async getChildren(node?: Node): Promise<Node[]> {
        if (!node) return this.databases.all.map(database => this.nodeOf(database));
        const { database } = node;
        switch (node.kind) {
            case 'database': {
                if (!database.info && !database.error) {
                    try {
                        await database.connect(true);
                    } catch {
                        await database.refresh(false);
                    }
                }
                if (!database.info) return [{ kind: 'problem', database }];
                const children: Node[] = database.error ? [{ kind: 'problem', database }] : [];
                children.push(...database.info.collections.map((collection): Node => ({ kind: 'collection', database, collection })));
                if (database.info.keyCount > 0) children.push({ kind: 'keys', database });
                return children.length ? children : [{ kind: 'empty', database }];
            }
            case 'collection':
                return node.collection.indexes.map(index => ({ kind: 'index', database, collection: node.collection, index }));
            case 'keys':
                return (await database.request<string[]>('kvList')).map(key => ({ kind: 'key', database, key }));
            default:
                return [];
        }
    }

    getTreeItem(node: Node): vscode.TreeItem {
        const writable = node.database.readOnly ? 'readOnly' : 'writable';
        const { Collapsed, None } = vscode.TreeItemCollapsibleState;
        switch (node.kind) {
            case 'database': {
                const { database } = node;
                const item = new vscode.TreeItem(database.name, Collapsed);
                item.id = `database:${database.path}`;
                const encrypted = database.info?.isEncrypted ? database.remembered ? '.remembered' : '.encrypted' : '';
                item.contextValue = `database.${writable}${encrypted}`;
                const busy = database.error?.code === 'busy';
                item.description = [busy && 'in use', database.readOnly && 'read-only'].filter(Boolean).join(', ');
                item.iconPath = new vscode.ThemeIcon(database.readOnly ? 'lock' : 'database',
                    database.error ? new vscode.ThemeColor('list.warningForeground') : undefined);
                item.tooltip = databaseTooltip(database);
                return item;
            }
            case 'collection': {
                const { collection } = node;
                const item = new vscode.TreeItem(collection.name, collection.indexes.length ? Collapsed : None);
                item.id = `collection:${node.database.path}:${collection.name}`;
                if (collection.error) {
                    item.iconPath = new vscode.ThemeIcon('warning', new vscode.ThemeColor('list.warningForeground'));
                    item.description = 'cannot be opened';
                    item.tooltip = collection.error;
                    return item;
                }
                item.contextValue = `collection.${writable}`;
                item.iconPath = new vscode.ThemeIcon(collection.isTimeSeries ? 'graph-line' : 'table');
                item.description = collection.isTimeSeries ? 'time series' : undefined;
                item.tooltip = `${collection.name}\nid: ${collection.idType ?? 'no documents yet'}\nindexes: ${collection.indexes.length}`;
                item.command = { command: 'blite.openCollection', title: 'Open Collection', arguments: [node] };
                return item;
            }
            case 'index': {
                const { index } = node;
                const item = new vscode.TreeItem(index.name, None);
                item.id = `index:${node.database.path}:${node.collection.name}:${index.name}`;
                item.contextValue = `index.${writable}`;
                item.iconPath = new vscode.ThemeIcon(index.isUnique ? 'key' : index.type === 'BTree' ? 'list-tree' : index.type === 'Spatial' ? 'globe' : index.type === 'Vector' ? 'symbol-array' : 'search');
                item.description = [index.field, indexKind(index)].filter(Boolean).join(' · ');
                return item;
            }
            case 'keys': {
                const item = new vscode.TreeItem('Key-value store', Collapsed);
                item.id = `keys:${node.database.path}`;
                item.contextValue = `keys.${writable}`;
                item.iconPath = new vscode.ThemeIcon('symbol-key');
                return item;
            }
            case 'key': {
                const item = new vscode.TreeItem(node.key, None);
                item.id = `key:${node.database.path}:${node.key}`;
                item.contextValue = `key.${writable}`;
                item.iconPath = new vscode.ThemeIcon('symbol-constant');
                item.command = { command: 'blite.openKey', title: 'Open Value', arguments: [node] };
                return item;
            }
            case 'problem': {
                const { error } = node.database;
                const busy = error?.code === 'busy';
                const locked = isLocked(error);
                const item = new vscode.TreeItem(busy ? 'In use by another process' : locked ? 'Encrypted: click to unlock' : error?.message ?? 'Not connected', None);
                item.description = busy ? 'waiting…' : undefined;
                item.iconPath = new vscode.ThemeIcon(busy ? 'sync' : locked ? 'lock' : 'warning');
                item.tooltip = busy
                    ? 'An application has opened the database for itself only. It appears here as soon as the application closes it.\n\nTo use both at the same time, open the database in the application with AllowMultiProcessAccess = true.'
                    : error?.message;
                item.command = { command: 'blite.refresh', title: 'Try Again', arguments: [node] };
                return item;
            }
            case 'empty': {
                const item = new vscode.TreeItem('No collections yet', None);
                if (!node.database.readOnly) {
                    item.description = 'click to create one';
                    item.command = { command: 'blite.createCollection', title: 'New Collection', arguments: [node] };
                }
                return item;
            }
        }
    }

    /** One object per database, because the view finds the element to refresh by identity. */
    private nodeOf(database: Database): Node {
        let node = this.databaseNodes.get(database);
        if (!node) this.databaseNodes.set(database, node = { kind: 'database', database });
        return node;
    }
}

export function indexKind(index: IndexInfo): string {
    switch (index.type) {
        case 'BTree': return index.isUnique ? 'unique' : '';
        case 'FullText': return 'full text';
        case 'Vector': return `vector, ${index.dimensions} dimensions, ${index.metric}`;
        default: return index.type.toLowerCase();
    }
}

export function formatSize(bytes: number): string {
    const units = ['bytes', 'KB', 'MB', 'GB', 'TB'];
    let unit = 0;
    while (bytes >= 1024 && unit < units.length - 1) {
        bytes /= 1024;
        unit++;
    }
    return `${bytes.toLocaleString(undefined, { maximumFractionDigits: unit ? 1 : 0 })} ${units[unit]}`;
}

function databaseTooltip(database: Database): string {
    const lines = [database.path];
    if (database.info) lines.push(formatSize(database.info.sizeBytes) + (database.info.isEncrypted ? ', encrypted' : ''));
    if (database.readOnly) lines.push('Read-only: shows a copy taken when it was opened or last refreshed.');
    if (database.error) lines.push(database.error.message);
    return lines.join('\n');
}
