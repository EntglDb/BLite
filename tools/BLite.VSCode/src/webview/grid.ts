import type { FromWebview, GridState, Query, ToWebview } from '../messages';
import type { Cell, FieldInfo, QueryResult, Row } from '../protocol';
import { addCondition, complete, Completion, FilterError, formatCondition, toBlql } from './filter.js';

declare function acquireVsCodeApi(): { postMessage(message: FromWebview): void; setState(state: GridState): void };
const vscode = acquireVsCodeApi();

const element = <T extends HTMLElement>(id: string) => document.getElementById(id) as T;
const filterInput = element<HTMLInputElement>('filter');
const clearButton = element<HTMLButtonElement>('clear');
const suggestionList = element<HTMLUListElement>('suggestions');
const messageBar = element('message');
const progress = element('progress');
const main = element('main');
const table = element<HTMLTableElement>('grid');
const head = element<HTMLTableSectionElement>('head');
const body = element<HTMLTableSectionElement>('body');
const cols = element('cols');
const empty = element('empty');
const statusText = element('status');
const selectionText = element('selection');
const pageText = element('page');
const previousButton = element<HTMLButtonElement>('previous');
const nextButton = element<HTMLButtonElement>('next');
const newButton = element<HTMLButtonElement>('new');

const maxHistory = 30;
const busyRetryDelay = 2000;
const editableTypes = new Set(['string', 'int', 'long', 'double', 'decimal', 'bool', 'date', 'dateOffset', 'objectId', 'null', '']);
/** Types whose values the engine can compare with a value typed in a filter. */
const filterableTypes = new Set(['string', 'int', 'long', 'double', 'decimal', 'bool', 'date', 'dateOffset', 'objectId', 'null']);

let state: GridState;
let writable = false;
let isMac = false;
let pageSize = 100;
let fields: FieldInfo[] = [];
let columns: string[] = [];
let rows: Row[] = [];
let result: QueryResult | undefined;
let count: number | undefined;
let loadedAt: Date | undefined;
let request = 0;
let retryTimer: number | undefined;
let progressTimer: number | undefined;

const selected = new Set<string>();
/** Where a range selected with Shift starts. */
let anchor = 0;
let focus = { row: 0, column: 0 };
let editor: { row: Row; field: string; input: HTMLInputElement; saving: boolean } | undefined;

// ── Queries ──────────────────────────────────────────────────────────────────

/** The current query, or undefined after showing what is wrong with the filter. */
function currentQuery(): Query | undefined {
    try {
        const filter = toBlql(state.filter);
        if (filter) JSON.parse(filter);
        return { filter, sort: state.sort ? JSON.stringify({ [state.sort.field]: state.sort.descending ? -1 : 1 }) : '', skip: state.skip };
    } catch (error) {
        const text = error instanceof FilterError ? error.message : `The BLQL filter is not valid JSON: ${(error as Error).message}`;
        showFilterProblem(text, error instanceof FilterError ? error.position : undefined);
        return undefined;
    }
}

function load(keepMessage = false): void {
    window.clearTimeout(retryTimer);
    const query = currentQuery();
    if (!query) return;
    if (!keepMessage) hideMessage();
    saveState();
    vscode.postMessage({ type: 'query', request: ++request, query });
    // Most pages arrive at once; showing progress for those would only flicker.
    window.clearTimeout(progressTimer);
    progressTimer = window.setTimeout(() => {
        progress.hidden = false;
        main.classList.add('stale');
    }, 200);
}

function loaded(): void {
    window.clearTimeout(progressTimer);
    progress.hidden = true;
    main.classList.remove('stale');
}

function applyFilter(text: string): void {
    filterInput.value = text;
    state.filter = text.trim();
    state.skip = 0;
    closeSuggestions();
    if (state.filter) state.history = [state.filter, ...state.history.filter(entry => entry !== state.filter)].slice(0, maxHistory);
    historyIndex = -1;
    updateClearButton();
    load();
}

function showResult(next: QueryResult): void {
    // The last document of the last page may be gone: go back to where there are some.
    if (!next.rows.length && state.skip > 0) {
        state.skip = Math.max(0, state.skip - pageSize);
        load();
        return;
    }
    loaded();
    hideMessage();
    const focused = table.contains(document.activeElement);
    result = next;
    rows = next.rows;
    columns = next.columns;
    count = undefined;
    loadedAt = new Date();
    editor = undefined;
    for (const id of [...selected]) if (!rows.some(row => row.id === id)) selected.delete(id);
    render();
    if (focused) focusCell(focus.row, focus.column, false);
}

function showFailure(code: string, message: string): void {
    loaded();
    if (code === 'busy') {
        const since = loadedAt ? ` Showing the documents loaded at ${loadedAt.toLocaleTimeString()}.` : '';
        showMessage(`${message}${since} Waiting for it to close…`, true);
        retryTimer = window.setTimeout(() => load(true), busyRetryDelay);
    } else if (code === 'passphrase_required') {
        showMessage(message, true, { label: 'Unlock', run: () => vscode.postMessage({ type: 'run', command: 'unlock' }) });
    } else if (code === 'invalid') {
        showFilterProblem(message);
    } else {
        showMessage(message, false, { label: 'Try again', run: () => load() });
    }
}

function showMessage(text: string, waiting: boolean, action?: { label: string; run(): void }): void {
    messageBar.replaceChildren(text);
    messageBar.classList.toggle('waiting', waiting);
    messageBar.hidden = false;
    if (action) messageBar.append(createButton(action.label, action.run));
}

function showFilterProblem(text: string, position?: number): void {
    showMessage(text, false);
    filterInput.setAttribute('aria-invalid', 'true');
    if (position !== undefined && document.activeElement === filterInput) {
        const offset = filterInput.value.length - filterInput.value.trimStart().length;
        filterInput.setSelectionRange(position + offset, filterInput.value.length);
    }
}

function hideMessage(): void {
    messageBar.hidden = true;
    filterInput.removeAttribute('aria-invalid');
}

function saveState(): void {
    vscode.setState(state);
    vscode.postMessage({ type: 'state', state });
}

// ── Rendering ────────────────────────────────────────────────────────────────

function render(): void {
    renderHead();
    body.replaceChildren(...rows.map((row, index) => renderRow(row, index)));
    table.hidden = rows.length === 0;
    renderEmpty();
    renderSelection();
    renderStatus();
    focus.row = Math.min(focus.row, Math.max(0, rows.length - 1));
    focus.column = Math.min(focus.column, Math.max(0, columns.length - 1));
    cellAt(focus.row, focus.column)?.setAttribute('tabindex', '0');
}

function renderHead(): void {
    const numberWidth = 24 + String(state.skip + rows.length).length * 8;
    table.style.setProperty('--number-width', `${numberWidth}px`);
    const widths = columns.map(widthOf);
    cols.replaceChildren(...[numberWidth, ...widths].map(width => {
        const col = document.createElement('col');
        col.style.width = `${width}px`;
        return col;
    }));

    const row = document.createElement('tr');
    const number = document.createElement('th');
    number.className = 'number';
    row.append(number);
    columns.forEach((name, index) => {
        const header = document.createElement('th');
        header.className = name === '_id' ? 'id' : '';
        header.dataset.column = String(index);
        const sort = state.sort?.field === name ? state.sort : undefined;
        header.setAttribute('aria-sort', sort ? sort.descending ? 'descending' : 'ascending' : 'none');
        header.append(name, ...(sort ? [sort.descending ? ' ↓' : ' ↑'] : []));
        const type = typeOf(name);
        if (type) header.append(createElement('span', 'type', type));
        header.title = `${name}${type ? `: ${type}` : ''}\nClick to sort`;
        header.append(createElement('span', 'resize'));
        row.append(header);
    });
    head.replaceChildren(row);
}

function typeOf(column: string): string | undefined {
    for (const row of rows) {
        const cell = row.cells[column];
        if (cell && cell.type !== 'null') return cell.type;
    }
    return undefined;
}

function widthOf(column: string): number {
    return state.widths[column] ?? Math.min(320, naturalWidth(column));
}

/** The width that shows every value, estimated from the text to avoid measuring each cell. */
function naturalWidth(column: string): number {
    const context = measure ??= document.createElement('canvas').getContext('2d')!;
    const style = getComputedStyle(table);
    context.font = `${style.fontSize} ${style.fontFamily}`;
    let width = context.measureText(`${column} ${typeOf(column) ?? ''} ↓`).width * 1.05 + 14;
    for (const row of rows) width = Math.max(width, context.measureText(row.cells[column]?.text ?? '').width);
    return Math.ceil(Math.max(60, width + 20));
}
let measure: CanvasRenderingContext2D | undefined;

function renderRow(row: Row, index: number): HTMLTableRowElement {
    const line = document.createElement('tr');
    line.dataset.id = row.id;
    line.append(createElement('td', 'number', String(state.skip + index + 1)));
    columns.forEach((name, column) => {
        const cell = document.createElement('td');
        cell.dataset.column = String(column);
        cell.tabIndex = -1;
        renderCell(cell, row, name);
        line.append(cell);
    });
    return line;
}

function renderCell(element: HTMLTableCellElement, row: Row, name: string): void {
    const cell: Cell | undefined = row.cells[name];
    element.className = `${name === '_id' ? 'id ' : ''}${cell?.type ?? 'missing'}`;
    // One line per row, whatever the text holds.
    element.textContent = cell ? cell.text.replace(/\r?\n|\r/g, '⏎') : '';
    element.title = cell ? cell.text : 'This document does not have the field';
    element.dataset.vscodeContext = JSON.stringify({
        webviewSection: 'cell', panel: document.body.dataset.panel, id: row.id, field: name, writable,
        editable: isEditable(row, name), nullable: name !== '_id' && cell?.type !== 'null', filterable: filterableTypes.has(cell?.type ?? ''),
        preventDefaultContextMenuItems: true,
    });
}

function renderEmpty(): void {
    empty.hidden = rows.length > 0;
    if (rows.length) return;
    const actions = document.createElement('div');
    if (state.filter) {
        actions.append(createButton('Clear the filter', () => applyFilter('')));
        empty.replaceChildren(createElement('p', '', 'No documents match the filter.'), actions);
    } else {
        if (writable) {
            actions.append(createButton('New document', () => vscode.postMessage({ type: 'run', command: 'newDocument' })),
                createButton('Import JSON…', () => vscode.postMessage({ type: 'run', command: 'import' }), 'secondary'));
        }
        empty.replaceChildren(createElement('p', '', 'This collection has no documents yet.'), actions);
    }
}

function renderStatus(): void {
    if (!result) return;
    const total = count ?? (result.hasMore ? undefined : state.skip + rows.length);
    const first = (state.skip + 1).toLocaleString();
    const last = (state.skip + rows.length).toLocaleString();
    statusText.textContent = !rows.length ? 'No documents'
        : `${first}–${last} of ${total === undefined ? 'many, counting…' : total.toLocaleString()}`;
    statusText.title = `The page took ${result.elapsedMs.toLocaleString(undefined, { maximumFractionDigits: 1 })} ms`;
    const pages = total === undefined ? undefined : Math.max(1, Math.ceil(total / pageSize));
    pageText.textContent = `Page ${(state.skip / pageSize + 1).toLocaleString()}${pages ? ` of ${pages.toLocaleString()}` : ''}`;
    previousButton.disabled = state.skip === 0;
    nextButton.disabled = !result.hasMore;
}

function renderSelection(): void {
    for (const line of body.rows) line.setAttribute('aria-selected', String(selected.has(line.dataset.id!)));
    selectionText.textContent = selected.size > 1 ? `· ${selected.size} selected` : '';
}

function createElement(tag: string, className: string, text = ''): HTMLElement {
    const created = document.createElement(tag);
    created.className = className;
    created.textContent = text;
    return created;
}

function createButton(label: string, run: () => void, className = ''): HTMLButtonElement {
    const button = document.createElement('button');
    button.className = className;
    button.textContent = label;
    button.addEventListener('click', run);
    return button;
}

// ── Selection and focus ──────────────────────────────────────────────────────

function cellAt(row: number, column: number): HTMLTableCellElement | undefined {
    return body.rows[row]?.cells[column + 1];
}

function positionOf(target: EventTarget | null): { row: number; column: number } | undefined {
    const cell = (target as Element | null)?.closest?.('td');
    if (!cell) return undefined;
    const row = (cell.parentElement as HTMLTableRowElement).sectionRowIndex;
    return { row, column: cell.dataset.column === undefined ? focus.column : Number(cell.dataset.column) };
}

function focusCell(row: number, column: number, scroll = true): void {
    if (!rows.length) return;
    cellAt(focus.row, focus.column)?.setAttribute('tabindex', '-1');
    focus = { row: clamp(row, rows.length), column: clamp(column, columns.length) };
    const cell = cellAt(focus.row, focus.column)!;
    cell.tabIndex = 0;
    cell.focus({ preventScroll: true });
    if (scroll) scrollTo(cell);
}

/** Scrolls a cell out from under the header and the columns that stay in place. */
function scrollTo(cell: HTMLTableCellElement): void {
    const view = main.getBoundingClientRect();
    const box = cell.getBoundingClientRect();
    const top = view.top + head.offsetHeight;
    if (box.top < top) main.scrollTop -= top - box.top;
    else if (box.bottom > view.top + main.clientHeight) main.scrollTop += box.bottom - view.top - main.clientHeight;
    if (cell.classList.contains('id')) return;
    const left = body.rows[0].cells[1].getBoundingClientRect().right;
    if (box.left < left) main.scrollLeft -= left - box.left;
    else if (box.right > view.left + main.clientWidth) main.scrollLeft += Math.min(box.right - view.left - main.clientWidth, box.left - left);
}

function select(row: number, mode: 'one' | 'toggle' | 'range'): void {
    const id = rows[row]?.id;
    if (!id) return;
    if (mode === 'toggle') {
        if (!selected.delete(id)) selected.add(id);
        anchor = row;
    } else {
        selected.clear();
        if (mode === 'one') anchor = row;
        const [from, to] = [Math.min(anchor, row), Math.max(anchor, row)];
        for (let index = from; index <= to; index++) selected.add(rows[index].id);
    }
    renderSelection();
}

function clamp(value: number, length: number): number {
    return Math.max(0, Math.min(value, length - 1));
}

/** The selected documents if the given one is among them, otherwise that one. */
function targets(id: string): string[] {
    return selected.has(id) ? rows.filter(row => selected.has(row.id)).map(row => row.id) : [id];
}

body.addEventListener('mousedown', event => {
    if (editor && (event.target as Element).closest('.editing')) return;
    const position = positionOf(event.target);
    if (!position) return;
    event.preventDefault();
    if (editor) commitEdit();
    const id = rows[position.row].id;
    const toggles = isMac ? event.metaKey : event.ctrlKey;
    // The right button opens the menu for the selection, unless it is on another row.
    if (event.button === 0 || !selected.has(id)) select(position.row, event.button === 0 && event.shiftKey ? 'range' : event.button === 0 && toggles ? 'toggle' : 'one');
    focusCell(position.row, position.column, false);
});

body.addEventListener('dblclick', event => {
    const position = positionOf(event.target);
    if (!position || editor) return;
    const row = rows[position.row];
    const onNumber = (event.target as Element).closest('td')!.classList.contains('number');
    if (!onNumber && isEditable(row, columns[position.column])) startEdit(position.row, position.column);
    else openDocument(row.id, false);
});

table.addEventListener('keydown', event => {
    if (editor || !rows.length || !body.contains(event.target as Node)) return;
    const row = rows[focus.row];
    const name = columns[focus.column];
    const command = isMac ? event.metaKey : event.ctrlKey;
    const page = Math.max(1, Math.floor(main.clientHeight / body.rows[0].offsetHeight) - 2);
    const move = (to: number, column = focus.column) => {
        focusCell(to, column);
        select(focus.row, event.shiftKey ? 'range' : 'one');
    };
    switch (event.key) {
        case 'ArrowDown': move(command ? rows.length - 1 : focus.row + 1); break;
        case 'ArrowUp': move(command ? 0 : focus.row - 1); break;
        case 'ArrowRight': focusCell(focus.row, command ? columns.length - 1 : focus.column + 1); break;
        case 'ArrowLeft': focusCell(focus.row, command ? 0 : focus.column - 1); break;
        case 'PageDown': move(focus.row + page); break;
        case 'PageUp': move(focus.row - page); break;
        case 'Home': if (command) move(0, 0); else focusCell(focus.row, 0); break;
        case 'End': if (command) move(rows.length - 1); else focusCell(focus.row, columns.length - 1); break;
        case 'Enter': openDocument(row.id, false); break;
        case ' ': openDocument(row.id, true); break;
        case 'F2': if (isEditable(row, name)) startEdit(focus.row, focus.column); else return; break;
        case 'Delete': case 'Backspace': if (writable) vscode.postMessage({ type: 'delete', ids: targets(row.id) }); break;
        case 'a': if (!command) return; rows.forEach(({ id }) => selected.add(id)); renderSelection(); break;
        case 'c': if (!command) return; copy(row.id, name); break;
        case '/': filterInput.focus(); filterInput.select(); break;
        default: return;
    }
    event.preventDefault();
    event.stopPropagation();
});

function openDocument(id: string, keepFocus: boolean): void {
    vscode.postMessage({ type: 'openDocument', id, keepFocus });
}

function copy(id: string, field: string): void {
    if (selected.size > 1 && selected.has(id)) vscode.postMessage({ type: 'copyDocuments', ids: targets(id) });
    else vscode.postMessage({ type: 'copyValue', id, field });
}

// ── Editing a cell ───────────────────────────────────────────────────────────

function isEditable(row: Row, field: string): boolean {
    const cell = row.cells[field];
    return writable && field !== '_id' && editableTypes.has(cell?.type ?? '') && !cell?.isShortened && !/[\r\n]/.test(cell?.text ?? '');
}

function startEdit(rowIndex: number, column: number): void {
    const row = rows[rowIndex];
    const field = columns[column];
    const cell = cellAt(rowIndex, column)!;
    const input = document.createElement('input');
    const value = row.cells[field];
    input.value = value && value.type !== 'null' ? value.text : '';
    input.setAttribute('aria-label', `${field}${value ? `, ${value.type}` : ''}`);
    cell.classList.add('editing');
    cell.replaceChildren(input);
    editor = { row, field, input, saving: false };
    input.focus();
    input.select();
    input.addEventListener('keydown', event => {
        event.stopPropagation();
        if (event.key === 'Enter') commitEdit();
        else if (event.key === 'Escape') cancelEdit();
        else if (event.key === 'Tab') commitEdit();
        else return;
        event.preventDefault();
    });
    input.addEventListener('input', () => {
        input.removeAttribute('aria-invalid');
        cell.querySelector('.problem')?.remove();
    });
    input.addEventListener('blur', () => {
        if (editor?.input === input && !input.hasAttribute('aria-invalid')) commitEdit();
    });
}

function commitEdit(): void {
    if (!editor || editor.saving) return;
    const { row, field, input } = editor;
    const value = row.cells[field];
    const before = value && value.type !== 'null' ? value.text : '';
    if (input.value === before) {
        cancelEdit();
        return;
    }
    editor.saving = true;
    input.readOnly = true;
    vscode.postMessage({ type: 'setCell', id: row.id, field, text: input.value, version: row.version });
}

function cancelEdit(): void {
    if (!editor) return;
    const { row, field, input } = editor;
    const cell = input.closest('td')!;
    const hadFocus = document.activeElement === input;
    editor = undefined;
    renderCell(cell, row, field);
    if (hadFocus) cell.focus({ preventScroll: true });
}

function cellSaved(saved: Row): void {
    const index = rows.findIndex(row => row.id === saved.id);
    if (index < 0) return;
    const field = editor?.row.id === saved.id && editor.saving ? editor.field : undefined;
    const hadFocus = editor && document.activeElement === editor.input;
    if (field) editor = undefined;
    const changed = columns.filter(name => rows[index].cells[name]?.text !== saved.cells[name]?.text || rows[index].cells[name]?.type !== saved.cells[name]?.type || name === field);
    rows[index] = saved;
    for (const name of changed) {
        const cell = cellAt(index, columns.indexOf(name))!;
        renderCell(cell, saved, name);
        cell.classList.add('saved');
        cell.addEventListener('animationend', () => cell.classList.remove('saved'), { once: true });
        if (name === field && hadFocus) focusCell(index, columns.indexOf(name), false);
    }
}

function cellFailed(id: string, field: string, code: string, message: string): void {
    if (code === 'conflict') {
        if (editor?.row.id === id) cancelEdit();
        showMessage('The document changed in the database after it was loaded, so your edit was not saved.', false, { label: 'Reload', run: () => load() });
        return;
    }
    if (editor?.row.id !== id || editor.field !== field) {
        showMessage(message, false);
        return;
    }
    const { input } = editor;
    editor.saving = false;
    input.readOnly = false;
    input.setAttribute('aria-invalid', 'true');
    input.closest('td')!.querySelector('.problem')?.remove();
    const problem = createElement('div', 'problem', message);
    problem.setAttribute('role', 'alert');
    input.after(problem);
    input.focus();
}

// ── Header: sorting and resizing ─────────────────────────────────────────────

head.addEventListener('click', event => {
    const target = event.target as Element;
    const header = target.closest('th');
    if (!header?.dataset.column || target.classList.contains('resize')) return;
    const field = columns[Number(header.dataset.column)];
    // Ascending, descending, then the order of the collection again.
    state.sort = state.sort?.field !== field ? { field, descending: false } : state.sort.descending ? undefined : { field, descending: true };
    state.skip = 0;
    load();
});

head.addEventListener('pointerdown', event => {
    const handle = event.target as HTMLElement;
    if (!handle.classList.contains('resize')) return;
    event.preventDefault();
    const index = Number(handle.closest('th')!.dataset.column);
    const col = cols.children[index + 1] as HTMLElement;
    const start = event.clientX;
    const width = widthOf(columns[index]);
    handle.classList.add('active');
    handle.setPointerCapture(event.pointerId);
    const move = (moved: PointerEvent) => {
        state.widths[columns[index]] = Math.max(40, width + moved.clientX - start);
        col.style.width = `${state.widths[columns[index]]}px`;
    };
    handle.addEventListener('pointermove', move);
    handle.addEventListener('lostpointercapture', () => {
        handle.classList.remove('active');
        handle.removeEventListener('pointermove', move);
        saveState();
    }, { once: true });
});

head.addEventListener('dblclick', event => {
    const handle = event.target as HTMLElement;
    if (!handle.classList.contains('resize')) return;
    const index = Number(handle.closest('th')!.dataset.column);
    state.widths[columns[index]] = naturalWidth(columns[index]);
    (cols.children[index + 1] as HTMLElement).style.width = `${state.widths[columns[index]]}px`;
    saveState();
});

// ── Filter box ───────────────────────────────────────────────────────────────

let completion: Completion | undefined;
let suggestion = -1;
let historyIndex = -1;

function updateClearButton(): void {
    clearButton.hidden = !filterInput.value;
}

function openSuggestions(): void {
    completion = complete(filterInput.value, filterInput.selectionStart ?? 0, fields);
    suggestion = -1;
    if (!completion) {
        closeSuggestions();
        return;
    }
    suggestionList.replaceChildren(...completion.suggestions.map((text, index) => {
        const item = createElement('li', '');
        item.id = `suggestion-${index}`;
        item.setAttribute('role', 'option');
        item.append(createElement('span', '', text));
        const type = fields.find(field => field.name === text)?.type;
        if (type) item.append(createElement('span', 'type', type));
        item.addEventListener('mousedown', event => {
            event.preventDefault();
            accept(index);
        });
        return item;
    }));
    suggestionList.hidden = false;
    filterInput.setAttribute('aria-expanded', 'true');
}

function closeSuggestions(): void {
    completion = undefined;
    suggestion = -1;
    suggestionList.hidden = true;
    filterInput.setAttribute('aria-expanded', 'false');
    filterInput.removeAttribute('aria-activedescendant');
}

function highlight(index: number): void {
    const items = suggestionList.children;
    items[suggestion]?.removeAttribute('aria-selected');
    suggestion = (index + items.length) % items.length;
    items[suggestion].setAttribute('aria-selected', 'true');
    items[suggestion].scrollIntoView({ block: 'nearest' });
    filterInput.setAttribute('aria-activedescendant', items[suggestion].id);
}

function accept(index: number): void {
    const { start, end, suggestions } = completion!;
    const text = suggestions[index] + (suggestions[index].endsWith('(') ? '' : ' ');
    const before = filterInput.value.slice(0, start);
    const gap = before && !/[\s(]$/.test(before) ? ' ' : '';
    filterInput.setRangeText(gap + text, start, end, 'end');
    openSuggestions();
    updateClearButton();
}

filterInput.addEventListener('input', () => {
    hideMessage();
    updateClearButton();
    openSuggestions();
});
filterInput.addEventListener('click', () => openSuggestions());
filterInput.addEventListener('blur', () => closeSuggestions());
filterInput.addEventListener('keydown', event => {
    if (event.isComposing) return;
    switch (event.key) {
        case 'Enter':
            if (suggestion >= 0) accept(suggestion);
            else applyFilter(filterInput.value);
            break;
        case 'Tab':
            if (!completion || event.shiftKey) return;
            accept(Math.max(0, suggestion));
            break;
        case 'ArrowDown':
            if (completion) highlight(suggestion + 1);
            else if (historyIndex >= 0) showHistory(historyIndex - 1);
            else if (rows.length) focusCell(focus.row, focus.column);
            break;
        case 'ArrowUp':
            if (completion && suggestion >= 0) highlight(suggestion - 1);
            else showHistory(historyIndex + 1);
            break;
        case 'Escape':
            if (completion) closeSuggestions();
            else if (filterInput.value) applyFilter('');
            else return;
            break;
        default:
            return;
    }
    event.preventDefault();
});

function showHistory(index: number): void {
    if (index >= state.history.length) return;
    historyIndex = index;
    filterInput.value = index < 0 ? '' : state.history[index];
    closeSuggestions();
    updateClearButton();
}

// ── Buttons and messages ─────────────────────────────────────────────────────

element('run').addEventListener('click', () => applyFilter(filterInput.value));
clearButton.addEventListener('click', () => {
    applyFilter('');
    filterInput.focus();
});
newButton.addEventListener('click', () => vscode.postMessage({ type: 'run', command: 'newDocument' }));
element('refresh').addEventListener('click', () => load());
element('export').addEventListener('click', () => {
    const query = currentQuery();
    if (query) vscode.postMessage({ type: 'export', query });
});
previousButton.addEventListener('click', () => turnPage(-1));
nextButton.addEventListener('click', () => turnPage(1));

function turnPage(direction: number): void {
    state.skip = Math.max(0, state.skip + direction * pageSize);
    selected.clear();
    focus.row = 0;
    anchor = 0;
    main.scrollTop = 0;
    load();
}

function setWritable(value: boolean): void {
    if (writable === value && newButton.hidden === !value) return;
    writable = value;
    newButton.hidden = !value;
    if (result) render();
}

function runCommand({ command, id, field }: Extract<ToWebview, { type: 'command' }>): void {
    const index = rows.findIndex(row => row.id === id);
    if (index < 0) return;
    switch (command) {
        case 'openDocument': openDocument(id, false); break;
        case 'editCell': startEdit(index, columns.indexOf(field)); break;
        case 'setNull': vscode.postMessage({ type: 'setCell', id, field, text: null, version: rows[index].version }); break;
        case 'copyValue': vscode.postMessage({ type: 'copyValue', id, field }); break;
        case 'copyDocuments': vscode.postMessage({ type: 'copyDocuments', ids: targets(id) }); break;
        case 'duplicate': vscode.postMessage({ type: 'duplicate', id }); break;
        case 'delete': vscode.postMessage({ type: 'delete', ids: targets(id) }); break;
        case 'filterEqual': vscode.postMessage({ type: 'filterBy', id, field, equal: true }); break;
        case 'filterNotEqual': vscode.postMessage({ type: 'filterBy', id, field, equal: false }); break;
    }
}

window.addEventListener('message', ({ data }: MessageEvent<ToWebview>) => {
    switch (data.type) {
        case 'init':
            state = data.state;
            pageSize = data.pageSize;
            state.skip -= state.skip % pageSize;
            isMac = data.platform === 'darwin';
            filterInput.value = state.filter;
            filterInput.placeholder = 'Filter, for example: age > 30 and name contains "ada"';
            setWritable(data.writable);
            updateClearButton();
            load();
            break;
        case 'fields':
            // BLQL cannot filter by a field inside another one yet, so those are not suggested.
            fields = data.fields.filter(({ name }) => !name.includes('.'));
            break;
        case 'result':
            if (data.request === request) showResult(data.result);
            break;
        case 'count':
            if (data.request !== request) break;
            count = data.count;
            renderStatus();
            break;
        case 'failed':
            if (data.request === request) showFailure(data.code, data.message);
            break;
        case 'cellSaved': cellSaved(data.row); break;
        case 'cellFailed': cellFailed(data.id, data.field, data.code, data.message); break;
        case 'writable': setWritable(data.writable); break;
        case 'reload':
            // Never throw away what is being typed; saving it brings the row up to date.
            if (!editor) load();
            break;
        case 'filterBy': {
            const { field, json, equal } = JSON.parse(data.condition) as { field: string; json: string; equal: boolean };
            applyFilter(addCondition(state.filter, formatCondition(field, json, equal)));
            break;
        }
        case 'command': runCommand(data); break;
    }
});

vscode.postMessage({ type: 'ready' });
