import assert from 'node:assert/strict';
import { test } from 'node:test';
import { arrange, collapse, move, parentOf } from '../out/webview/columns.js';

test('keeps the order of the documents until a column is moved', () => {
    assert.deepEqual(arrange(['_id', 'b', 'a']), ['_id', 'b', 'a']);
    assert.deepEqual(arrange(['_id', 'b', 'a'], undefined, ['b']), ['_id', 'a']);
    assert.deepEqual(arrange([]), []);
});

test('puts a column that was not there before after the one it follows', () => {
    assert.deepEqual(arrange(['_id', 'a', 'b', 'c'], ['_id', 'c', 'a']), ['_id', 'c', 'a', 'b']);
    assert.deepEqual(arrange(['_id', 'new', 'a', 'b'], ['b', 'a']), ['_id', 'new', 'b', 'a']);
    assert.deepEqual(arrange(['_id', 'name', 'address.city', 'address.zip', 'age'], ['age', 'name', 'address']),
        ['_id', 'age', 'name', 'address.city', 'address.zip']);
});

test('moves columns but not the id', () => {
    assert.deepEqual(move(['_id', 'a', 'b', 'c'], 'c', 'a'), ['_id', 'c', 'a', 'b']);
    assert.deepEqual(move(['_id', 'a', 'b', 'c'], 'a', undefined), ['_id', 'b', 'c', 'a']);
    assert.deepEqual(move(['_id', 'a', 'b'], 'b', '_id'), ['_id', 'b', 'a']);
    assert.deepEqual(move(['_id', 'a', 'b'], 'b', 'b'), ['_id', 'a', 'b']);
});

test('knows which object a column comes from', () => {
    const expanded = ['address', 'address.geo', 'add'];
    assert.equal(parentOf('address.geo.lat', expanded), 'address.geo');
    assert.equal(parentOf('address.city', expanded), 'address');
    assert.equal(parentOf('address', expanded), undefined);
    assert.deepEqual(collapse('address', expanded), ['add']);
});
