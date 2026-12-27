import * as vscode from 'vscode';
import { Commands } from './commands';
import { Databases } from './databases';
import { documentScheme, DocumentFiles } from './documents';
import { Grids, showError } from './grid';
import { Host } from './host';
import { DatabaseTree, Node } from './tree';

/** Returns what the tests in test/vscode need. */
export function activate(context: vscode.ExtensionContext) {
    const log = vscode.window.createOutputChannel('BLite', { log: true });
    const host = new Host(context.extensionPath, log);
    const databases = new Databases(host, context.workspaceState, context.secrets);
    const documents = new DocumentFiles(databases);
    const commands = new Commands(databases, documents);
    const grids = commands.grids = new Grids(context.extensionUri, databases, documents, commands, context.workspaceState);
    const tree = commands.tree = new DatabaseTree(databases);

    const register = (name: string, run: (...args: any[]) => unknown) =>
        vscode.commands.registerCommand(`blite.${name}`, async (...args: unknown[]) => {
            try {
                await run(...args);
            } catch (error) {
                showError(error);
            }
        });

    context.subscriptions.push(
        log, host, databases, documents, grids, tree,
        vscode.workspace.registerFileSystemProvider(documentScheme, documents, { isCaseSensitive: true }),

        register('openDatabase', () => commands.openDatabase(false)),
        register('openReadOnly', () => commands.openDatabase(true)),
        register('openResource', (file: vscode.Uri) => commands.openFile(file, false)),
        register('openResourceReadOnly', (file: vscode.Uri) => commands.openFile(file, true)),
        register('createDatabase', () => commands.createDatabase()),
        register('refresh', (node?: Node) => commands.refresh(node)),
        register('closeDatabase', node => commands.closeDatabase(node)),
        register('makeWritable', node => commands.setReadOnly(node, false)),
        register('makeReadOnly', node => commands.setReadOnly(node, true)),
        register('rememberPassphrase', (node: Node) => node.database.remember()),
        register('forgetPassphrase', (node: Node) => node.database.forget()),
        register('backup', node => commands.backup(node)),
        register('vacuum', node => commands.vacuum(node)),
        register('copyPath', (node: Node) => vscode.env.clipboard.writeText(node.database.path)),
        register('reveal', (node: Node) => vscode.commands.executeCommand('revealFileInOS', vscode.Uri.file(node.database.path))),

        register('openCollection', (node: Extract<Node, { kind: 'collection' }>) => grids.open(node.database, node.collection.name)),
        register('createCollection', node => commands.createCollection(node)),
        register('truncateCollection', node => commands.truncate(node)),
        register('dropCollection', node => commands.dropCollection(node)),
        register('newDocument', (node: Extract<Node, { kind: 'collection' }>) => commands.newDocument(node.database, node.collection.name)),
        register('import', node => commands.import(node)),
        register('export', node => commands.export(node)),
        register('generateClass', node => commands.generateClass(node)),
        register('createIndex', node => commands.createIndex(node)),
        register('dropIndex', node => commands.dropIndex(node)),
        register('openKey', (node: Extract<Node, { kind: 'key' }>) => documents.openKeyValue(node.database, node.key)),
        register('newKey', node => commands.newKey(node)),
        register('deleteKey', node => commands.deleteKey(node)),
        register('showLog', () => log.show()),

        ...(['openDocument', 'editCell', 'setNull', 'setValue', 'filterEqual', 'filterNotEqual', 'findSimilar', 'copyValue', 'copyDocuments', 'duplicate', 'delete'] as const)
            .map(name => register(`grid.${name}`, cell => grids.command(name, cell))),
        ...(['hide', 'expand', 'collapse', 'moveLeft', 'moveRight', 'reset'] as const)
            .map(name => register(`column.${name}`, column => grids.columnCommand(name, column))),
        register('grid.undo', cell => grids.revert(false, cell)),
        register('grid.redo', cell => grids.revert(true, cell)));

    return { databases, documents, grids, tree, commands };
}
