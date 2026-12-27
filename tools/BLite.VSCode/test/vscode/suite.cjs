// Smoke test of the extension in VS Code; run.mjs starts it.
const assert = require('node:assert/strict');
const { appendFileSync } = require('node:fs');
const vscode = require('vscode');

const file = process.env.BLITE_TEST_DATABASE;
const report = line => appendFileSync(process.env.BLITE_TEST_RESULTS, `${line}\n`);

async function waitFor(what, get) {
    for (let i = 0; i < 100; i++) {
        const value = await get();
        if (value) return value;
        await new Promise(resolve => setTimeout(resolve, 100));
    }
    throw new Error(`Timed out waiting for ${what}`);
}

/** Replaces the text of the active editor and saves it. */
async function save(change) {
    const { document } = vscode.window.activeTextEditor;
    const edit = new vscode.WorkspaceEdit();
    edit.replace(document.uri, new vscode.Range(0, 0, document.lineCount, 0), change(document.getText()));
    assert.ok(await vscode.workspace.applyEdit(edit));
    return await document.save();
}

const tests = {
    async 'every command of the manifest is registered'() {
        const { packageJSON } = vscode.extensions.getExtension('EntglDb.blite');
        const registered = await vscode.commands.getCommands(true);
        for (const { command } of packageJSON.contributes.commands) assert.ok(registered.includes(command), command);
    },

    async 'opens a database and lists what it holds'({ databases, tree }) {
        await vscode.commands.executeCommand('blite.openResource', vscode.Uri.file(file));
        const [node] = await tree.getChildren();
        const names = (await tree.getChildren(node)).map(child => tree.getTreeItem(child).label);
        assert.deepEqual(names.sort(), ['drafts', 'orders', 'people']);
        assert.equal(databases.all.length, 1);
    },

    async 'edits a document in an editor'({ databases }) {
        const database = databases.get(file);
        const query = filter => database.request('query', { collection: 'people', filter, skip: 0, take: 1 });
        const { rows } = await query('{"name": "Ada Lovelace"}');
        await this.documents.openDocument(database, 'people', rows[0].id, {});
        assert.equal(vscode.window.activeTextEditor.document.languageId, 'json');
        assert.ok(await save(text => text.replace('Ada Lovelace', 'Ada King')));
        const stored = await query('{"name": "Ada King"}');
        assert.equal(stored.rows[0].id, rows[0].id);
        assert.equal(stored.rows[0].cells.balance.type, 'decimal');
        assert.equal(stored.rows[0].cells.born.type, 'date');
    },

    async 'creates a document from the fields of the others'({ databases, commands }) {
        const database = databases.get(file);
        await commands.newDocument(database, 'orders');
        const editor = vscode.window.activeTextEditor;
        assert.ok(editor.document.isDirty);
        assert.match(editor.document.getText(), /"number": 0,\n {2}"total": 0,\n {2}"shipped": false/);
        assert.ok(await save(text => text.replace('"number": 0', '"number": 1000')));
        await waitFor('the stored document', () => editor.document.getText().includes('_id'));
        assert.equal(await database.request('count', { collection: 'orders', filter: '{"number": 1000}' }), 1);
        // Saving again changes the same document.
        assert.ok(await save(text => text.replace('1000', '1001')));
        assert.equal(await database.request('count', { collection: 'orders' }), 41);
    },

    async 'nests the fields of a new document as in the others'({ databases, commands }) {
        await commands.newDocument(databases.get(file), 'people');
        const document = JSON.parse(vscode.window.activeTextEditor.document.getText());
        assert.deepEqual(document.address, { city: '', zip: '' });
        assert.ok(!('address.city' in document));
        await vscode.commands.executeCommand('workbench.action.revertAndCloseActiveEditor');
    },

    async 'duplicates a document without its id'({ databases, commands }) {
        const database = databases.get(file);
        const { rows } = await database.request('query', { collection: 'orders', filter: '{"number": 7}', skip: 0, take: 1 });
        await commands.newDocument(database, 'orders', rows[0].id);
        const text = vscode.window.activeTextEditor.document.getText();
        assert.ok(!text.includes('_id'), text);
        assert.equal(JSON.parse(text).number, 7);
        await vscode.commands.executeCommand('workbench.action.revertAndCloseActiveEditor');
    },

    async 'shows a collection in the grid'({ databases, grids }) {
        const database = databases.get(file);
        const loaded = new Promise(resolve => {
            const request = database.request;
            database.request = async function (method, params, options) {
                const result = await request.call(this, method, params, options);
                if (method === 'count' && params.collection === 'people') {
                    database.request = request;
                    resolve(result);
                }
                return result;
            };
        });
        grids.open(database, 'people');
        // The page asked for its documents, so its script ran.
        assert.equal(await loaded, 2500);
        assert.equal(vscode.window.tabGroups.activeTabGroup.activeTab.label, 'people');
    },

    async 'refuses changes to a read-only database'({ databases, commands }) {
        const database = databases.get(file);
        await commands.setReadOnly({ kind: 'database', database }, true);
        await assert.rejects(database.request('delete', { collection: 'orders', keys: [] }), { code: 'read_only' });
        await commands.setReadOnly({ kind: 'database', database }, false);
    },
};

exports.run = async () => {
    const extension = await vscode.extensions.getExtension('EntglDb.blite').activate();
    const all = { ...tests, ...require('./flows.cjs').tests };
    let failed = 0;
    for (const [name, test] of Object.entries(all)) {
        try {
            await test.call(extension, extension);
            report(`ok   ${name}`);
        } catch (error) {
            failed++;
            report(`FAIL ${name}\n${error.stack}`);
        }
    }
    // To look at the window, or to drive it with --remote-debugging-port.
    if (process.env.BLITE_TEST_WAIT) {
        await vscode.commands.executeCommand('workbench.action.closeAuxiliaryBar');
        await vscode.commands.executeCommand('workbench.action.closeAllEditors');
        extension.grids.open(extension.databases.get(file), 'people');
        await new Promise(resolve => setTimeout(resolve, Number(process.env.BLITE_TEST_WAIT)));
    }
    if (failed) throw new Error(`${failed} of ${Object.keys(all).length} tests failed`);
};
