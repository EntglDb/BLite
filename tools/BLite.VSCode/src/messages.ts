// What the extension and the grid's webview tell each other.
import type { FieldInfo, QueryResult, Row } from './protocol';

/** What the grid shows; also what it is restored from when the window is reloaded. */
export interface GridState {
    database: string;
    collection: string;
    /** As typed, in the filter language or BLQL. */
    filter: string;
    sort?: { field: string; descending: boolean };
    skip: number;
    /** Filters used before, the latest first. */
    history: string[];
    /** Column widths the user set, in pixels. */
    widths: Record<string, number>;
    /** Every column in the order the user gave them; missing until one is moved. */
    order?: string[];
    hidden?: string[];
    /** Paths of the objects whose fields are shown as columns of their own. */
    expanded?: string[];
}

export interface Query {
    /** BLQL. */
    filter: string;
    sort: string;
    skip: number;
    expand: string[];
}

/** The documents to change: these, or all that match a filter in BLQL. */
export type Target = { keys: string[] } | { filter: string };

export type ColumnCommand = 'hide' | 'expand' | 'collapse' | 'moveLeft' | 'moveRight' | 'reset';

export type ToWebview =
    | { type: 'init'; state: GridState; pageSize: number; writable: boolean; platform: string }
    | { type: 'fields'; fields: FieldInfo[] }
    | { type: 'result'; request: number; result: QueryResult }
    | { type: 'count'; request: number; count: number }
    | { type: 'failed'; request: number; code: string; message: string }
    | { type: 'cellSaved'; row: Row }
    | { type: 'cellFailed'; id: string; field: string; code: string; message: string }
    | { type: 'writable'; writable: boolean }
    /** The data changed; load the page again. */
    | { type: 'reload' }
    | { type: 'filterBy'; condition: string }
    | { type: 'hidden'; hidden: string[] }
    | { type: 'column'; command: ColumnCommand; field: string }
    | { type: 'command'; command: 'openDocument' | 'editCell' | 'setNull' | 'setValue' | 'copyValue' | 'copyDocuments' | 'duplicate' | 'delete' | 'filterEqual' | 'filterNotEqual' | 'findSimilar'; id: string; field: string };

export type FromWebview =
    | { type: 'ready' }
    | { type: 'state'; state: GridState }
    | { type: 'query'; request: number; query: Query }
    | { type: 'setCell'; id: string; field: string; text: string | null; version: string }
    | { type: 'openDocument'; id: string; keepFocus: boolean }
    | { type: 'duplicate'; id: string }
    | { type: 'delete'; target: Target }
    /** Changes a field in many documents; without a text, the user is asked for it. */
    | { type: 'setMany'; target: Target; field: string; text?: null }
    | { type: 'revert'; redo: boolean }
    | { type: 'chooseColumns'; columns: string[]; hidden: string[] }
    | { type: 'copyDocuments'; ids: string[] }
    | { type: 'copyValue'; id: string; field: string }
    | { type: 'filterBy'; id: string; field: string; equal: boolean }
    | { type: 'export'; query: Query }
    | { type: 'run'; command: 'newDocument' | 'import' | 'unlock' };
