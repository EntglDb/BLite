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
}

export interface Query {
    /** BLQL. */
    filter: string;
    sort: string;
    skip: number;
}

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
    | { type: 'command'; command: 'openDocument' | 'editCell' | 'setNull' | 'copyValue' | 'copyDocuments' | 'duplicate' | 'delete' | 'filterEqual' | 'filterNotEqual'; id: string; field: string };

export type FromWebview =
    | { type: 'ready' }
    | { type: 'state'; state: GridState }
    | { type: 'query'; request: number; query: Query }
    | { type: 'setCell'; id: string; field: string; text: string | null; version: string }
    | { type: 'openDocument'; id: string; keepFocus: boolean }
    | { type: 'duplicate'; id: string }
    | { type: 'delete'; ids: string[] }
    | { type: 'copyDocuments'; ids: string[] }
    | { type: 'copyValue'; id: string; field: string }
    | { type: 'filterBy'; id: string; field: string; equal: boolean }
    | { type: 'export'; query: Query }
    | { type: 'run'; command: 'newDocument' | 'import' | 'unlock' };
