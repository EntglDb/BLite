import assert from 'node:assert/strict';
import { test } from 'node:test';
import { addCondition, complete, FilterError, formatCondition, formatSimilar, toBlql } from '../out/webview/filter.js';

const json = filter => JSON.parse(toBlql(filter));

test('translates conditions to BLQL', () => {
    assert.equal(toBlql('  '), '');
    assert.deepEqual(json('age = 30'), { age: 30 });
    assert.deepEqual(json('age>=30'), { age: { $gte: 30 } });
    assert.deepEqual(json('age <> -1.5'), { age: { $ne: -1.5 } });
    assert.deepEqual(json('active = TRUE'), { active: true });
    assert.deepEqual(json("name = 'O\\'Hara'"), { name: "O'Hara" });
    assert.deepEqual(json('name = Ada'), { name: 'Ada' });
    assert.deepEqual(json('at > 2026-01-31'), { at: { $gt: '2026-01-31' } });
    assert.deepEqual(json('name startsWith "A"'), { name: { $regex: '(?i)^A' } });
    assert.deepEqual(json('name contains "1.5 (a)"'), { name: { $regex: '(?i)1\\.5 \\(a\\)' } });
    assert.deepEqual(json('name endsWith "z"'), { name: { $regex: '(?i)z\\z' } });
    assert.deepEqual(json('name matches "^\\d+$"'), { name: { $regex: '^\\d+$' } });
    assert.deepEqual(json('role in (admin, "mod", 3)'), { role: { $in: ['admin', 'mod', 3] } });
    assert.deepEqual(json('role not in (admin)'), { role: { $nin: ['admin'] } });
    assert.deepEqual(json('email is null'), { email: null });
    assert.deepEqual(json('email is not null'), { email: { $exists: true } });
    assert.deepEqual(json('email exists'), { email: { $exists: true } });
    assert.deepEqual(json('`order` = 1'), { order: 1 });
});

test('translates searches', () => {
    assert.deepEqual(json('name search "ada lovelace"'), { name: { $search: 'ada lovelace' } });
    assert.deepEqual(json('at near (41.9, -12.5) within 10 km and n = 1'), { $and: [{ at: { $geoNear: { $center: [-12.5, 41.9], $maxDistance: 10 } } }, { n: 1 }] });
    assert.deepEqual(json('at near (41, 12) within 500m'), { at: { $geoNear: { $center: [12, 41], $maxDistance: 0.5 } } });
    assert.deepEqual(json('at near (41, 12) within 1.5 KM'), { at: { $geoNear: { $center: [12, 41], $maxDistance: 1.5 } } });
    assert.deepEqual(json('v similar to "oid:1" top 5'), { v: { $similarTo: { $document: 'oid:1', $k: 5 } } });
    assert.deepEqual(json(formatSimilar('a.v', 'string:a "b"')), { 'a.v': { $similarTo: { $document: 'string:a "b"' } } });
    for (const [filter, position] of [['at near 41', 8], ['at near (41 12) within 1 km', 12], ['at near (41, 12)', 16], ['at near (41, 12) within 5 miles', 26], ['v similar "x"', 10], ['v similar to "x" top y', 21]])
        assert.throws(() => toBlql(filter), error => error instanceof FilterError && error.position === position, filter);
});

test('combines conditions with the usual precedence', () => {
    assert.deepEqual(json('a = 1 or b = 2 and not c = 3'), { $or: [{ a: 1 }, { $and: [{ b: 2 }, { $not: { c: 3 } }] }] });
    assert.deepEqual(json('(a = 1 or b = 2) and c = 3'), { $and: [{ $or: [{ a: 1 }, { b: 2 }] }, { c: 3 }] });
});

test('keeps numbers JavaScript would round, and BLQL as typed', () => {
    assert.equal(toBlql('n = 9007199254740993'), '{ "n": 9007199254740993 }');
    assert.equal(toBlql(' { "a": 1 } '), '{ "a": 1 }');
});

test('says what is wrong and where', () => {
    for (const [filter, position] of [['age', 3], ['age >', 5], ['= 3', 0], ['a = 1 b = 2', 6], ['(a = 1', 6], ['name = "x', 7], ['a in 3', 5], ['a is 3', 5], ['a ! 3', 2]])
        assert.throws(() => toBlql(filter), error => error instanceof FilterError && error.position === position, filter);
});

test('builds filters from values', () => {
    assert.equal(formatCondition('name', '"a \\"b\\""', true), 'name = "a \\"b\\""');
    assert.deepEqual(json(formatCondition('name', '"a \\"b\\" \\n"', true)), { name: 'a "b" \n' });
    assert.equal(formatCondition('address.city', '"Rome"', true), 'address.city = "Rome"');
    assert.deepEqual(json(formatCondition('in', '1', false)), { in: { $ne: 1 } });
    assert.deepEqual(json(formatCondition('first name', 'null', true)), { 'first name': null });
    assert.deepEqual(json(addCondition('a = 1 or b = 2', 'c = 3')), { $and: [{ $or: [{ a: 1 }, { b: 2 }] }, { c: 3 }] });
    assert.deepEqual(json(addCondition('{ "a": 1 }', 'c = 3')), { $and: [{ a: 1 }, { c: 3 }] });
});

test('completes fields, operators and joining words', () => {
    const fields = [{ name: 'age', type: 'int' }, { name: 'active', type: 'bool' }, { name: 'name', type: 'string' }, { name: 'address.city', type: 'string' }];
    const at = text => complete(text, text.length, fields)?.suggestions ?? [];
    assert.deepEqual(at(''), ['age', 'active', 'name', 'address.city']);
    assert.deepEqual(at('a'), ['age', 'active', 'address.city']);
    assert.deepEqual(at('address.'), ['address.city']);
    assert.ok(at('address.city ').includes('contains'));
    assert.ok(at('age ').includes('>=') && !at('age ').includes('contains'));
    assert.deepEqual(at('name con'), ['contains']);
    const searchable = [{ name: 'text', type: 'string', hasTextIndex: true }, { name: 'at', type: 'array', vectorLength: 2 }];
    assert.equal(complete('text ', 5, searchable).suggestions[0], 'search');
    assert.equal(complete('at ', 3, searchable).suggestions[0], 'near (');
    assert.equal(complete('at near (4', 10, searchable), undefined);
    assert.ok(!at('name ').includes('search'));
    assert.deepEqual(at('active = '), ['true', 'false']);
    assert.deepEqual(at('age > 3 '), ['and', 'or']);
    assert.deepEqual(at('age > 3 and n'), ['name']);
    assert.deepEqual(at('name is '), ['null', 'not null']);
    assert.deepEqual(at('name = "a'), []);
    assert.deepEqual(at('name in (a'), []);
    assert.deepEqual(at('{ "a'), []);
    assert.deepEqual(complete('ag > 3', 2, fields), { start: 0, end: 2, suggestions: ['age'] });
});
