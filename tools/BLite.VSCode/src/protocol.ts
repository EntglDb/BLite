// What the host process answers; see host/HostServer.cs and host/Models.cs.

export interface DatabaseInfo {
    sizeBytes: number;
    isEncrypted: boolean;
    isReadOnly: boolean;
    collections: CollectionInfo[];
    keyCount: number;
}

export interface CollectionInfo {
    name: string;
    /** Missing while the collection is empty. */
    idType?: string;
    isTimeSeries: boolean;
    indexes: IndexInfo[];
    /** Why the collection cannot be opened, if it cannot. */
    error?: string;
}

export interface IndexInfo {
    name: string;
    type: string;
    field: string;
    isUnique: boolean;
    dimensions?: number;
    metric?: string;
}

export interface FieldInfo {
    name: string;
    type: string;
    /** The JSON of a value, shortened if long. */
    example: string;
    /** For an array of numbers, how many there are. */
    vectorLength?: number;
    /** Whether `search` works on it. */
    hasTextIndex?: boolean;
    /** Whether `similar to` works on it. */
    hasVectorIndex?: boolean;
}

export interface QueryResult {
    columns: string[];
    rows: Row[];
    hasMore: boolean;
    elapsedMs: number;
}

export interface Row {
    id: string;
    /** Changes whenever the document does. */
    version: string;
    size: number;
    cells: Record<string, Cell>;
}

export interface Cell {
    type: string;
    text: string;
    isShortened?: boolean;
}

export interface StoredDocument {
    id: string;
    version: string;
    json: string;
}

export interface EditResult {
    count: number;
    /** What to undo the change by; missing if it is too large. */
    undoId?: number;
    /** Whether it was cancelled after changing `count` documents. */
    isCancelled: boolean;
}

export interface Measure {
    count: number;
    canUndo: boolean;
    /** Whether the documents could be put back after deleting them. */
    canRestore: boolean;
}

/** Empty if there was nothing to undo. */
export interface RevertResult {
    count?: number;
    /** Documents left alone because someone changed them since. */
    skipped?: number;
    effect?: 'inserted' | 'deleted' | 'changed';
}

export interface KeyValueEntry {
    key: string;
    size: number;
    text: string;
    isBinary: boolean;
    version: string;
    /** When the entry is dropped, if ever. */
    expiresAt?: string;
}

export type HostErrorCode =
    | 'busy' | 'passphrase_required' | 'wrong_passphrase' | 'master_key_required' | 'wrong_master_key' | 'not_blite' | 'not_found' | 'not_open'
    | 'read_only' | 'conflict' | 'invalid' | 'cancelled' | 'bad_request' | 'error' | 'host';

export class HostError extends Error {
    constructor(readonly code: HostErrorCode, message: string) {
        super(message);
    }
}
