import _ from 'lodash';

// Resolve index-stable patches against individual messages. The caller supplies
// its existing patch implementation, including its validation and error types.
export async function planMessagePatch(chat, operations, apply) {
    const paths = operations.map(op => {
        if (typeof op?.path !== 'string') return null;
        const match = /^\/(0|[1-9]\d*)(\/.*)?$/s.exec(op?.path);
        if (!match || Number(match[1]) >= chat.messageCount || op.from !== undefined) return null;
        if (!['add', 'remove', 'replace', 'test'].includes(op.op)) return null;
        if (!match[2] && (op.op === 'add' || op.op === 'remove')) return null;
        return { index: Number(match[1]), relative: `/0${match[2] ?? ''}` };
    });
    if (paths.some(path => path === null)) return null;

    const changed = new Map();
    for (const [i, { index, relative }] of paths.entries()) {
        const message = changed.has(index) ? changed.get(index) : await chat.readMessage(index);
        const op = operations[i];
        const [next] = apply([message], [{ ...op, path: relative }]);
        if (!_.isEqual(message, next)) changed.set(index, next);
    }
    return { updates: changed };
}

export function replaceChangedMessages(before, after) {
    if (!Array.isArray(after)) throw new TypeError('Message patch must produce an array root.');
    if (before.length === after.length) {
        const updates = [];
        for (let i = 0; i < before.length; i++) {
            if (!_.isEqual(before[i], after[i])) updates.push([i, after[i]]);
        }
        return { updates };
    }
    let start = 0;
    while (start < before.length && start < after.length && _.isEqual(before[start], after[start])) start++;
    return { replaceFrom: start, messages: after.slice(start) };
}
