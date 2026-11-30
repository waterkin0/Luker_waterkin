import { applyPatch } from './fast-json-patch.js';
import { cloneAsJsonWire } from './json-clone.js';
import { createPatchTestOperation } from '../lib/json-fingerprint.js';

/**
 * Prepare a patch against a private, JSON-normalized chat snapshot. Untouched
 * messages may be shared between snapshots. Return null for structural edits
 * and invalid patches so the caller can use the general path.
 */
export function prepareIndexStableChatPatch(previous, operations) {
    if (!Array.isArray(previous)) return null;
    if (!operations.length) return { operations, snapshot: previous };

    const paths = operations.map(operation => {
        if (!operation || typeof operation !== 'object') return null;
        const op = operation.op;
        const match = typeof operation.path === 'string' && /^\/(0|[1-9]\d*)(\/.*)?$/s.exec(operation.path);
        if (!match || Number(match[1]) >= previous.length || operation.from !== undefined
            || !['add', 'remove', 'replace', 'test'].includes(op)
            || (!match[2] && (op === 'add' || op === 'remove'))) return null;
        return Number(match[1]);
    });
    if (paths.includes(null)) return null;

    const next = previous.slice();
    const edited = new Set();
    const guarded = [];
    let lastTestedIndex = null;
    for (const [position, operation] of operations.entries()) {
        const index = paths[position];
        const op = operation.op;
        if (op === 'test') {
            lastTestedIndex = index;
        } else {
            if ((op === 'replace' || op === 'remove') && index !== lastTestedIndex) {
                guarded.push(createPatchTestOperation(`/${index}`, next[index]));
                lastTestedIndex = index;
            }
            if (!edited.has(index)) {
                next[index] = cloneAsJsonWire(next[index]);
                edited.add(index);
            }
        }

        try {
            applyPatch(next, [operation], true, true);
        } catch {
            return null;
        }
        guarded.push(operation);
        if (op === 'add' || op === 'remove') lastTestedIndex = null;
    }
    return { operations: guarded, snapshot: next };
}
