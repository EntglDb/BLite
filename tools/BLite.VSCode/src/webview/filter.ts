// The filter language of the grid: `age > 30 and (name contains "ada" or email is null)`.
// It is translated to BLQL, which can also be typed directly: `{ "age": { "$gt": 30 } }`.

export class FilterError extends Error {
    constructor(message: string, readonly position: number) {
        super(message);
    }
}

type Json = null | boolean | number | string | Json[] | { [key: string]: Json } | RawNumber;

/** A number kept as typed: JavaScript would round large integers and long decimals. */
class RawNumber {
    constructor(readonly text: string) { }
}

interface Token {
    kind: 'word' | 'string' | 'number' | 'symbol' | 'end';
    text: string;
    start: number;
    end: number;
}

const comparisons: Record<string, string> = {
    '=': '$eq', '==': '$eq', '!=': '$ne', '<>': '$ne', '>': '$gt', '>=': '$gte', '<': '$lt', '<=': '$lte',
};

/**
 * The pattern each text operator looks for. BLQL's own $contains and the like tell upper from
 * lower case, which is not what one expects when searching a table.
 */
const textOperators: Record<string, (text: string) => string> = {
    contains: text => `(?i)${escapePattern(text)}`,
    startswith: text => `(?i)^${escapePattern(text)}`,
    endswith: text => `(?i)${escapePattern(text)}\\z`,
    matches: pattern => pattern,
};

/** Searches with an index or a distance; each works on some fields only. */
const searches = ['search', 'near', 'similar'];

export const operators = ['=', '!=', '>', '>=', '<', '<=', 'contains', 'startsWith', 'endsWith', 'matches', 'in (', 'is null', 'is not null', 'exists'];

/** Translates a filter to BLQL; an empty one to an empty string. */
export function toBlql(filter: string): string {
    const text = filter.trim();
    if (text === '' || text.startsWith('{')) return text;
    return stringify(new Parser(filter).parse());
}

/** Writes a condition that a field has a value, given as JSON, for "Filter by This Value". */
export function formatCondition(field: string, json: string, equal: boolean): string {
    const name = quoteName(field);
    if (json === 'null') return `${name} is ${equal ? '' : 'not '}null`;
    return `${name} ${equal ? '=' : '!='} ${json}`;
}

/** Writes a condition that finds the documents whose vector is nearest to that of the given one. */
export function formatSimilar(field: string, id: string): string {
    return `${quoteName(field)} similar to ${JSON.stringify(id)}`;
}

function quoteName(field: string): string {
    return /^[\p{L}_$][\p{L}\p{N}_$.]*$/u.test(field) && !isKeyword(field) ? field : `\`${field}\``;
}

/** Adds a condition to a filter in either language. */
export function addCondition(filter: string, condition: string): string {
    const text = filter.trim();
    if (text === '') return condition;
    if (text.startsWith('{')) return stringify({ $and: [new RawJson(text), new RawJson(toBlql(condition))] });
    return /\bor\b/i.test(text) ? `(${text}) and ${condition}` : `${text} and ${condition}`;
}

export interface Completion {
    /** The part of the filter that a suggestion replaces. */
    start: number;
    end: number;
    suggestions: string[];
}

export interface CompletionField {
    name: string;
    type: string;
    vectorLength?: number;
    hasTextIndex?: boolean;
}

/** What can come at the cursor: a field, an operator, or a word that joins two conditions. */
export function complete(filter: string, cursor: number, fields: CompletionField[]): Completion | undefined {
    if (filter.trimStart().startsWith('{')) return undefined;
    let tokens: Token[];
    try {
        tokens = tokenize(filter.slice(0, cursor));
    } catch {
        return undefined; // Inside a string.
    }
    tokens.pop(); // The end.
    const last = tokens.at(-1);
    const typing = last?.kind === 'word' && last.end === cursor ? last : undefined;
    if (typing) tokens.pop();
    if (isInsideList(tokens)) return undefined;
    const previous = tokens.at(-1);
    const word = previous?.kind === 'word' ? previous.text.toLowerCase() : previous?.kind === 'symbol' ? previous.text : undefined;
    const before = tokens.at(-2);

    let candidates: string[];
    if (!previous || word === 'and' || word === 'or' || word === 'not' && before?.text.toLowerCase() !== 'is' || word === '(') {
        candidates = fields.map(field => field.name);
    } else if (word === 'is') {
        candidates = ['null', 'not null'];
    } else if (word === 'not') {
        candidates = ['null'];
    } else if (isFieldPosition(tokens)) {
        const field = fields.find(field => field.name === previous.text.toLowerCase());
        const isText = field === undefined || field.type === 'string';
        candidates = [
            ...(field?.hasTextIndex ? ['search'] : []),
            ...(field?.vectorLength === 2 ? ['near ('] : []),
            ...operators.filter(operator => isText || !(operator.toLowerCase() in textOperators)),
        ];
    } else if (previous.kind === 'symbol' && previous.text in comparisons) {
        const type = fields.find(field => field.name === before?.text.toLowerCase())?.type;
        candidates = type === 'bool' ? ['true', 'false'] : [];
    } else if (typing === undefined && !filter.slice(0, cursor).endsWith(' ')) {
        candidates = [];
    } else {
        candidates = ['and', 'or'];
    }

    const typed = typing?.text.toLowerCase() ?? '';
    const suggestions = candidates.filter(candidate => candidate.toLowerCase().startsWith(typed) && candidate.toLowerCase() !== typed);
    return suggestions.length ? { start: typing?.start ?? cursor, end: cursor, suggestions } : undefined;
}

function isInsideList(tokens: Token[]): boolean {
    const open = tokens.findLastIndex(token => token.kind === 'symbol' && (token.text === '(' || token.text === ')'));
    return open > 0 && tokens[open].text === '(' && tokens[open - 1].kind === 'word' && ['in', 'near'].includes(tokens[open - 1].text.toLowerCase());
}

/** Whether the last token is the field that starts a condition. */
function isFieldPosition(tokens: Token[]): boolean {
    const last = tokens.at(-1);
    if (last?.kind !== 'word') return false;
    const before = tokens.at(-2);
    if (!before) return true;
    const text = before.text.toLowerCase();
    return before.kind === 'word' && ['and', 'or', 'not'].includes(text) || before.kind === 'symbol' && text === '(';
}

function isKeyword(word: string): boolean {
    return ['and', 'or', 'not', 'in', 'is', 'exists', 'null', 'true', 'false'].includes(word.toLowerCase()) || word.toLowerCase() in textOperators || searches.includes(word.toLowerCase());
}

function tokenize(text: string): Token[] {
    const tokens: Token[] = [];
    const pattern = /\s+|(?<string>"(?:[^"\\]|\\.)*"|'(?:[^'\\]|\\.)*')|(?<quoted>`[^`]+`)|(?<symbol>[<>!=]=|<>|[=<>(),])|(?<word>[^\s"'`<>!=(),]+)/uy;
    while (pattern.lastIndex < text.length) {
        const start = pattern.lastIndex;
        const match = pattern.exec(text);
        if (!match) {
            const quote = text[start];
            throw new FilterError(quote === '"' || quote === "'" || quote === '`' ? `The text that starts with ${quote} does not end.` : `Unexpected ${quote}`, start);
        }
        const end = pattern.lastIndex;
        const { string, quoted, symbol, word } = match.groups!;
        if (string !== undefined) tokens.push({ kind: 'string', text: unquote(string), start, end });
        else if (quoted !== undefined) tokens.push({ kind: 'word', text: quoted.slice(1, -1), start, end });
        else if (symbol !== undefined) tokens.push({ kind: 'symbol', text: symbol, start, end });
        else if (word !== undefined) tokens.push({ kind: /^-?\d+(\.\d+)?([eE][+-]?\d+)?$/.test(word) ? 'number' : 'word', text: word, start, end });
    }
    tokens.push({ kind: 'end', text: '', start: text.length, end: text.length });
    return tokens;
}

function unquote(literal: string): string {
    if (literal.startsWith('"')) {
        try {
            return JSON.parse(literal) as string;
        } catch {
            // Not JSON escapes, such as a regular expression's "\d".
        }
    }
    return literal.slice(1, -1).replace(/\\(["'\\])/g, '$1');
}

class Parser {
    private readonly tokens: Token[];
    private index = 0;

    constructor(text: string) {
        this.tokens = tokenize(text);
    }

    parse(): Json {
        const result = this.or();
        if (this.current.kind !== 'end') throw this.unexpected('“and” or “or”');
        return result;
    }

    private get current(): Token {
        return this.tokens[this.index];
    }

    private or(): Json {
        const parts = [this.and()];
        while (this.takeWord('or')) parts.push(this.and());
        return parts.length === 1 ? parts[0] : { $or: parts };
    }

    private and(): Json {
        const parts = [this.unary()];
        while (this.takeWord('and')) parts.push(this.unary());
        return parts.length === 1 ? parts[0] : { $and: parts };
    }

    private unary(): Json {
        if (this.takeWord('not')) return { $not: this.unary() };
        if (this.takeSymbol('(')) {
            const inner = this.or();
            if (!this.takeSymbol(')')) throw this.unexpected('“)”');
            return inner;
        }
        return this.condition();
    }

    private condition(): Json {
        const field = this.current;
        if (field.kind !== 'word' && field.kind !== 'string') throw this.unexpected('a field name');
        this.index++;

        const operator = this.current;
        const word = operator.kind === 'word' ? operator.text.toLowerCase() : '';
        this.index++;
        if (operator.kind === 'symbol' && operator.text in comparisons) {
            const value = this.value();
            return { [field.text]: operator.text === '=' || operator.text === '==' ? value : { [comparisons[operator.text]]: value } };
        }
        if (word in textOperators) return { [field.text]: { $regex: textOperators[word](this.text()) } };
        if (word === 'search') return { [field.text]: { $search: this.text() } };
        if (word === 'near') return { [field.text]: { $geoNear: this.near() } };
        if (word === 'similar') return { [field.text]: { $similarTo: this.similar() } };
        if (word === 'exists') return { [field.text]: { $exists: true } };
        if (word === 'in') return { [field.text]: { $in: this.list() } };
        if (word === 'not' && this.takeWord('in')) return { [field.text]: { $nin: this.list() } };
        if (word === 'is') {
            const not = this.takeWord('not');
            if (!this.takeWord('null')) throw this.unexpected('“null”');
            // $ne null would also find the documents without the field.
            return { [field.text]: not ? { $exists: true } : null };
        }
        this.index--;
        throw this.unexpected('an operator such as = or contains');
    }

    /** `(41.9, 12.5) within 10 km`: the latitude first, as BLite stores and shows points. */
    private near(): Json {
        if (!this.takeSymbol('(')) throw this.unexpected('“(” and a latitude');
        const latitude = this.number('a latitude');
        if (!this.takeSymbol(',')) throw this.unexpected('“,” and a longitude');
        const longitude = this.number('a longitude');
        if (!this.takeSymbol(')')) throw this.unexpected('“)”');
        if (!this.takeWord('within')) throw this.unexpected('“within” and a distance, such as within 10 km');
        // Also without a space: 10km.
        const [, amount, unit] = /^(\d+(?:\.\d+)?)(km|m)$/i.exec(this.current.text) ?? [];
        if (amount !== undefined) this.index++;
        const distance = amount === undefined ? this.number('a distance') : new RawNumber(amount);
        const isMeters = unit !== undefined ? unit.toLowerCase() === 'm' : this.takeWord('m');
        if (unit === undefined && !isMeters && !this.takeWord('km')) throw this.unexpected('“km” or “m”');
        // BLQL writes points as GeoJSON does, the longitude first.
        return { $center: [longitude, latitude], $maxDistance: isMeters ? Number(distance.text) / 1000 : distance };
    }

    /** `to "oid:65f0…"`, the id as the grid identifies the document, and optionally `top 20`. */
    private similar(): Json {
        if (!this.takeWord('to')) throw this.unexpected('“to”');
        const document = this.text();
        return this.takeWord('top') ? { $document: document, $k: this.number('how many to find') } : { $document: document };
    }

    private number(expected: string): RawNumber {
        if (this.current.kind !== 'number') throw this.unexpected(expected);
        return new RawNumber(this.tokens[this.index++].text);
    }

    private list(): Json[] {
        if (!this.takeSymbol('(')) throw this.unexpected('“(”');
        const values = [this.value()];
        while (this.takeSymbol(',')) values.push(this.value());
        if (!this.takeSymbol(')')) throw this.unexpected('“,” or “)”');
        return values;
    }

    private value(): Json {
        const token = this.current;
        if (token.kind === 'symbol' || token.kind === 'end') throw this.unexpected('a value');
        this.index++;
        if (token.kind === 'number') return new RawNumber(token.text);
        if (token.kind === 'word') {
            const word = token.text.toLowerCase();
            if (word === 'true' || word === 'false') return word === 'true';
            if (word === 'null') return null;
        }
        return token.text;
    }

    private text(): string {
        const token = this.current;
        if (token.kind === 'symbol' || token.kind === 'end') throw this.unexpected('a text');
        this.index++;
        return token.text;
    }

    private takeWord(word: string): boolean {
        return this.take(this.current.kind === 'word' && this.current.text.toLowerCase() === word);
    }

    private takeSymbol(symbol: string): boolean {
        return this.take(this.current.kind === 'symbol' && this.current.text === symbol);
    }

    private take(matches: boolean): boolean {
        if (matches) this.index++;
        return matches;
    }

    private unexpected(expected: string): FilterError {
        const { kind, text, start } = this.current;
        return new FilterError(kind === 'end' ? `Expected ${expected} at the end.` : `Expected ${expected} instead of “${text}”.`, start);
    }
}

class RawJson {
    constructor(readonly text: string) { }
}

function stringify(json: Json | RawJson | { [key: string]: unknown }): string {
    if (json instanceof RawNumber || json instanceof RawJson) return json.text;
    if (Array.isArray(json)) return `[${json.map(item => stringify(item)).join(', ')}]`;
    if (json !== null && typeof json === 'object')
        return `{ ${Object.entries(json).map(([key, value]) => `${JSON.stringify(key)}: ${stringify(value as Json)}`).join(', ')} }`;
    return JSON.stringify(json);
}

function escapePattern(text: string): string {
    return text.replace(/[\\^$.|?*+()[\]{}]/g, '\\$&');
}
