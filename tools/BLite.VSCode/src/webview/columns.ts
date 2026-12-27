// Which columns the grid shows, and in what order.

/**
 * Puts the columns of a page in the order the user gave them. One that the user has not seen yet
 * goes after the column it follows in the documents. The id always comes first.
 */
export function arrange(columns: string[], order: string[] = [], hidden: string[] = []): string[] {
    const arranged = order.filter(name => name !== '_id' && columns.includes(name));
    let previous = -1;
    for (const name of columns) {
        const known = arranged.indexOf(name);
        if (name === '_id' || known >= 0) {
            previous = known;
            continue;
        }
        // Before any column is moved this keeps the order of the documents.
        arranged.splice(++previous, 0, name);
    }
    return ['_id', ...arranged].filter(name => columns.includes(name) && !hidden.includes(name));
}

/** Moves a column in front of another one, or to the end. */
export function move(columns: string[], name: string, before: string | undefined): string[] {
    if (name === before) return columns;
    const rest = columns.filter(column => column !== name);
    const index = before === undefined ? rest.length : rest.indexOf(before);
    // The id stays first.
    rest.splice(Math.max(rest[0] === '_id' ? 1 : 0, index), 0, name);
    return rest;
}

/** The expanded object a column belongs to: the innermost one. */
export function parentOf(column: string, expanded: string[] = []): string | undefined {
    return expanded.filter(path => column.startsWith(`${path}.`)).sort((a, b) => b.length - a.length)[0];
}

/** Forgets an expanded object and the ones inside it. */
export function collapse(path: string, expanded: string[] = []): string[] {
    return expanded.filter(other => other !== path && !other.startsWith(`${path}.`));
}
