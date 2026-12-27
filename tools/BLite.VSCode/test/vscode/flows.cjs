// The commands that ask something, answered as a user would.
const assert = require('node:assert/strict');
const { existsSync, readFileSync, writeFileSync } = require('node:fs');
const path = require('node:path');
const vscode = require('vscode');

const file = process.env.BLITE_TEST_DATABASE;
const beside = name => path.join(path.dirname(file), name);

/**
 * Runs an action while answering, in order, the questions it asks. An answer is
 * [kind, reply]: the label of a button or an item, a text, a file name, or undefined to cancel.
 * Returns the messages shown.
 */
async function answering(answers, action) {
    const { window } = vscode;
    const original = {};
    const messages = [];
    const next = (kind, what) => {
        const [expected, reply] = answers.shift() ?? [];
        assert.equal(kind, expected, `Unexpected question: ${what}`);
        return reply;
    };
    const replace = (name, implementation) => {
        original[name] = window[name];
        window[name] = implementation;
    };
    const message = async (text, ...rest) => {
        const options = typeof rest[0] === 'object' ? rest.shift() : {};
        messages.push([text, options.detail].filter(Boolean).join(' | '));
        // A notification may be ignored; a dialog has to be answered.
        if (!options.modal && answers[0]?.[0] !== 'message') return undefined;
        const reply = next('message', text);
        if (reply !== undefined) assert.ok(rest.includes(reply), `${reply} is not one of ${rest}`);
        return reply;
    };
    for (const name of ['showInformationMessage', 'showWarningMessage', 'showErrorMessage']) replace(name, message);
    replace('showOpenDialog', async ({ title }) => {
        const reply = next('open', title);
        return reply && [vscode.Uri.file(beside(reply))];
    });
    replace('showSaveDialog', async ({ title }) => {
        const reply = next('save', title);
        return reply && vscode.Uri.file(beside(reply));
    });
    replace('showQuickPick', async (items, { title }) => {
        const reply = next('pick', title);
        const item = items.find(({ label }) => label === reply);
        assert.ok(item || reply === undefined, `${reply} is not one of ${items.map(({ label }) => label)}`);
        return item;
    });
    replace('showInputBox', async ({ prompt, validateInput }) => {
        const reply = next('input', prompt);
        if (reply !== undefined) assert.equal(await validateInput?.(reply), undefined);
        return reply;
    });
    try {
        await action();
        assert.deepEqual(answers, [], 'Not every question was asked');
        return messages;
    } finally {
        Object.assign(window, original);
    }
}

const collection = (database, name) => ({ kind: 'collection', database, collection: database.info.collections.find(item => item.name === name) });
const count = (database, name, filter) => database.request('count', { collection: name, filter });

async function waitFor(what, get) {
    for (let i = 0; i < 400; i++) {
        if (await get()) return;
        await new Promise(resolve => setTimeout(resolve, 50));
    }
    throw new Error(`Timed out waiting for ${what}`);
}

exports.tests = {
    async 'exports what matches a filter and imports it again'({ databases, commands }) {
        const database = databases.get(file);
        const query = { filter: '{"age": {"$gt": 70}}', sort: '{"age": 1}', skip: 0 };
        const expected = await count(database, 'people', query.filter);
        assert.ok(expected > 0);

        for (const [format, name] of [['JSON', 'old.json'], ['NDJSON', 'old.ndjson'], ['CSV', 'old.csv']]) {
            const [message] = await answering([['pick', format], ['save', name]], () => commands.exportFrom(database, 'people', query));
            assert.ok(message.startsWith(`Exported ${expected.toLocaleString()} documents`), message);
        }
        assert.equal(JSON.parse(readFileSync(beside('old.json'), 'utf8')).length, expected);

        await answering([['open', 'old.ndjson'], ['input', 'old']], () => commands.import({ kind: 'database', database }));
        assert.equal(await count(database, 'old'), expected);
        // Once more: the same documents replace themselves, or stop the import.
        const [replaced] = await answering([['open', 'old.json'], ['pick', 'Replace them']], () => commands.import(collection(database, 'old')));
        assert.match(replaced, /replaced/);
        await assert.rejects(answering([['open', 'old.json'], ['pick', 'Stop at the first one']], () => commands.import(collection(database, 'old'))));
        assert.equal(await count(database, 'old'), expected);
        assert.ok(vscode.window.tabGroups.activeTabGroup.activeTab.label === 'old');
    },

    async 'does nothing when a question is cancelled'({ databases, commands }) {
        const database = databases.get(file);
        const before = JSON.stringify(database.info);
        await answering([['pick', undefined]], () => commands.export(collection(database, 'people')));
        await answering([['pick', 'JSON'], ['save', undefined]], () => commands.export(collection(database, 'people')));
        await answering([['open', undefined]], () => commands.import(collection(database, 'people')));
        await answering([['save', undefined]], () => commands.createDatabase());
        await answering([['input', undefined]], () => commands.createCollection({ kind: 'database', database }));
        await answering([['message', undefined]], () => commands.truncate(collection(database, 'people')));
        await answering([['message', undefined]], () => commands.dropCollection(collection(database, 'people')));
        await answering([['save', undefined]], () => commands.backup({ kind: 'database', database }));
        assert.equal(await count(database, 'people'), 2500);
        await database.refresh();
        assert.equal(JSON.stringify(database.info), before);
    },

    async 'creates and deletes collections and indexes'({ databases, commands }) {
        const database = databases.get(file);
        await answering([['input', 'places']], () => commands.createCollection({ kind: 'database', database }));
        await database.request('insert', { collection: 'places', json: '{"name": "Rome", "at": [41.9, 12.5]}' });

        let picker;
        const { createQuickPick } = vscode.window;
        vscode.window.createQuickPick = () => {
            picker = createQuickPick();
            // The grid of the new collection may still be loading, and would close the list by taking the focus.
            picker.ignoreFocusOut = true;
            return picker;
        };
        const create = async (field, answers) => {
            picker = undefined;
            const done = answering(answers, () => commands.createIndex(collection(database, 'places')));
            // The list of fields is a real one: choose from it with the keyboard's commands, once it is there.
            await waitFor('the list of fields', () => picker?.activeItems.length);
            for (let i = 0; i < field; i++) await vscode.commands.executeCommand('workbench.action.quickOpenSelectNext');
            await vscode.commands.executeCommand('workbench.action.acceptSelectedQuickOpenItem');
            await done;
        };
        await create(0, [['pick', 'Unique values']]);
        await create(1, [['pick', 'Location search']]);
        vscode.window.createQuickPick = createQuickPick;
        const { indexes } = collection(database, 'places').collection;
        assert.deepEqual(indexes.map(index => [index.field, index.type, index.isUnique]).sort(), [['at', 'Spatial', false], ['name', 'BTree', true]]);

        const node = { kind: 'index', database, ...collection(database, 'places'), index: indexes.find(index => index.isUnique) };
        const [question] = await answering([['message', 'Delete Index']], () => commands.dropIndex(node));
        assert.match(question, /duplicate values will be accepted/);
        assert.equal(collection(database, 'places').collection.indexes.length, 1);

        await answering([['message', 'Delete All']], () => commands.truncate(collection(database, 'places')));
        assert.equal(await count(database, 'places'), 0);
        await answering([['message', 'Delete Collection']], () => commands.dropCollection(collection(database, 'places')));
        assert.ok(!database.info.collections.some(({ name }) => name === 'places'));
    },

    async 'deletes documents from the grid after confirming'({ databases, grids }) {
        const database = databases.get(file);
        const { rows } = await database.request('query', { collection: 'old', skip: 0, take: 2 });
        const before = await count(database, 'old');
        grids.open(database, 'old');
        const grid = [...grids.grids.values()].find(item => item.collection === 'old');
        const remove = answers => answering(answers, async () => {
            grids.command('delete', { panel: grid.id, id: rows[0].id, field: 'name' });
            await waitFor('the question', () => answers.length === 0);
        });
        await waitFor('the grid', () => !grid.running);
        await remove([['message', undefined]]);
        assert.equal(await count(database, 'old'), before);
        const [question, done] = await remove([['message', 'Delete'], ['message', undefined]]);
        assert.match(question, /You can undo this/);
        assert.match(done, /Deleted 1 document from old/);
        assert.equal(await count(database, 'old'), before - 1);
        await grids.revert(false, { panel: grid.id });
        assert.equal(await count(database, 'old'), before);
        await grids.revert(true, { panel: grid.id });
        assert.equal(await count(database, 'old'), before - 1);
        // Nothing more to redo, which is not an error.
        await grids.revert(true, { panel: grid.id });
    },

    async 'changes every document that matches a filter, and undoes it'({ databases, commands }) {
        const database = databases.get(file);
        const filter = '{"address.city": "Rome"}';
        const matching = await count(database, 'people', filter);
        assert.equal(matching, 500);

        await answering([['input', undefined]], () => commands.setField(database, 'people', { filter }, 'address.city'));
        await answering([['message', undefined]], () => commands.setField(database, 'people', { filter }, 'address.city', null));
        await answering([['message', undefined]], () => commands.deleteDocuments(database, 'people', { filter }));
        assert.equal(await count(database, 'people', filter), matching);

        const [changed] = await answering([['input', 'Turin'], ['message', 'Undo']], () => commands.setField(database, 'people', { filter }, 'address.city'));
        assert.equal(changed, 'Changed address.city in 500 documents.');
        await waitFor('the undo', async () => await count(database, 'people', filter) === matching);
        assert.equal(await count(database, 'people', '{"address.city": "Turin"}'), 0);

        const [question] = await answering([['message', 'Delete'], ['message', 'Undo']], () => commands.deleteDocuments(database, 'people', { filter: '' }));
        assert.match(question, /2.?500 documents/);
        await waitFor('the undo', async () => await count(database, 'people') === 2500);
        await assert.rejects(answering([['input', 'old']], () => commands.setField(database, 'people', { filter: '' }, 'age')), /not a valid int/);
    },

    async 'copies and filters by the columns of expanded objects'({ databases, grids }) {
        const grid = [...grids.grids.values()].find(item => item.collection === 'people');
        const { rows: [row] } = await databases.get(file).request('query', { collection: 'people', skip: 0, take: 1, expand: ['address'] });
        assert.equal(await grid.value(row.id, 'address.city'), row.cells['address.city'].text);
        assert.equal(await grid.value(row.id, 'address.nothing.there'), null);
    },

    async 'keeps the layout of a grid that was closed'({ databases, grids }) {
        const find = () => [...grids.grids.values()].find(item => item.collection === 'orders');
        const database = databases.get(file);
        grids.open(database, 'orders');
        await waitFor('the page', () => !find().running && find().state.order === undefined);
        find().state = { ...find().state, filter: 'number > 3', skip: 100, order: ['total', 'number'], hidden: ['shipped'] };
        find().panel.dispose();
        await waitFor('the grid to close', () => !find());
        grids.open(database, 'orders');
        const { order, hidden, filter, skip } = find().state;
        assert.deepEqual({ order, hidden, filter, skip }, { order: ['total', 'number'], hidden: ['shipped'], filter: '', skip: 0 });
        find().panel.dispose();
    },

    async 'finds similar documents from a cell'({ databases, grids }) {
        const database = databases.get(file);
        await database.request('createCollection', { collection: 'notes' });
        for (const [text, vector] of [['a', '[1.0, 0.1, 0.1]'], ['b', '[0.1, 1.5, 0.1]'], ['c', '[0.9, 0.2, 0.1]']])
            await database.request('insert', { collection: 'notes', json: `{"text": "${text}", "vector": ${vector}}` });
        await database.request('createIndex', { collection: 'notes', field: 'vector', type: 'Vector', dimensions: 3, metric: 'Cosine' });
        const { rows } = await database.request('query', { collection: 'notes', filter: '{"text": "a"}', skip: 0, take: 1 });

        grids.open(database, 'notes');
        const grid = [...grids.grids.values()].find(item => item.collection === 'notes');
        await waitFor('the page', () => grid.state.widths && !grid.running);
        const filter = `vector similar to "${rows[0].id}"`;
        let result;
        const { query } = grid;
        grid.query = async function (request, params) {
            await query.call(this, request, params);
            if (this.state.filter === filter) result = await database.request('query', { collection: 'notes', ...params, take: 10 });
        };
        // The page may not listen yet.
        await waitFor('the search', () => {
            if (grid.state.filter !== filter) grids.command('findSimilar', { panel: grid.id, id: rows[0].id, field: 'vector' });
            return result;
        });
        assert.deepEqual(result.rows.map(row => row.cells.text.text), ['a', 'c', 'b']);
    },

    async 'generates a class'({ databases, commands }) {
        await commands.generateClass(collection(databases.get(file), 'people'));
        const { document } = vscode.window.activeTextEditor;
        assert.ok(document.isUntitled);
        assert.match(document.getText(), /public class Person\r?\n\{/);
        await vscode.commands.executeCommand('workbench.action.revertAndCloseActiveEditor');
    },

    async 'backs up and compacts a database'({ databases, commands }) {
        const database = databases.get(file);
        const node = { kind: 'database', database };
        const [saved] = await answering([['save', 'copy.db'], ['message', 'Open Backup Read-Only']], () => commands.backup(node));
        assert.match(saved, /Backed up/);
        const copy = databases.get(beside('copy.db'));
        assert.ok(copy.readOnly);
        assert.equal(await count(copy, 'people'), 2500);
        await assert.rejects(answering([['save', 'copy.db']], () => commands.backup(node)), /in the list/);
        await commands.closeDatabase({ kind: 'database', database: copy });
        assert.ok(existsSync(beside('copy.db')));

        const [compacted] = await answering([], () => commands.vacuum(node));
        assert.match(compacted, /ompact/);
        assert.equal(await count(database, 'people'), 2500);
    },

    async 'creates an encrypted database and asks for its passphrase'({ databases, commands }) {
        await answering([['save', 'secret.db'], ['pick', 'Encrypted'], ['input', 'open sesame'], ['input', 'open sesame']], () => commands.createDatabase());
        let database = databases.get(beside('secret.db'));
        assert.ok(database.info.isEncrypted);
        await database.request('createCollection', { collection: 'notes' });
        await commands.closeDatabase({ kind: 'database', database });
        assert.ok(!databases.get(beside('secret.db')));

        const open = () => commands.openFile(vscode.Uri.file(beside('secret.db')), false);
        await assert.rejects(answering([['input', undefined]], open), { code: 'passphrase_required' });
        const [offer] = await answering([['input', 'wrong'], ['input', 'open sesame'], ['message', 'Remember']], open);
        assert.match(offer, /^Remember the passphrase of secret.db/);
        database = databases.get(beside('secret.db'));
        assert.deepEqual(database.info.collections.map(({ name }) => name), ['notes']);

        // As in a new session, where only the keychain knows it.
        await waitFor('the keychain', () => database.remembered);
        const reconnect = async answers => {
            database.info = undefined;
            database.secret = undefined;
            await answering(answers, () => database.connect(true));
            assert.equal(database.info.collections.length, 1);
        };
        await reconnect([]);
        await vscode.commands.executeCommand('blite.forgetPassphrase', { kind: 'database', database });
        await reconnect([['input', 'open sesame'], ['message', 'Never for This Database']]);
        await waitFor('the choice', () => database.neverRemember);
        await reconnect([['input', 'open sesame']]);
        assert.ok(!database.remembered);
        await commands.closeDatabase({ kind: 'database', database });
    },

    async 'adds, changes and deletes a key-value entry'({ databases, commands, tree }) {
        const database = databases.get(file);
        const read = () => database.request('kvGet', { key: 'greeting' });
        await answering([['input', 'greeting']], () => commands.newKey({ kind: 'database', database }));
        const edit = async text => {
            const { document } = vscode.window.activeTextEditor;
            const change = new vscode.WorkspaceEdit();
            change.replace(document.uri, new vscode.Range(0, 0, document.lineCount, 0), text);
            await vscode.workspace.applyEdit(change);
            return await document.save();
        };
        assert.ok(await edit('hello'));
        assert.equal((await read()).text, 'hello');
        assert.ok(await edit('hello again'));

        await database.request('kvSet', { key: 'greeting', text: 'from someone else' });
        await answering([['message', 'Overwrite']], () => edit('mine'));
        assert.equal((await read()).text, 'mine');
        await vscode.commands.executeCommand('workbench.action.closeActiveEditor');

        const children = await tree.getChildren({ kind: 'database', database });
        const keys = children.find(({ kind }) => kind === 'keys');
        const [key] = await tree.getChildren(keys);
        await answering([['message', 'Delete Key']], () => commands.deleteKey(key));
        assert.equal(database.info.keyCount, 0);
    },

    async 'refuses files that are not databases'({ commands, databases }) {
        writeFileSync(beside('other.db'), 'SQLite format 3\0 and more');
        await assert.rejects(commands.openFile(vscode.Uri.file(beside('other.db')), false), { code: 'not_blite' });
        assert.ok(!databases.get(beside('other.db')));
    },
};
