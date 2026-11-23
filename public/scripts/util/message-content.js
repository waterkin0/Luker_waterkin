import { morphdom } from '../../lib.js';

const formattedContent = new WeakMap();

/** Store the formatter output separately from DOM decorated by extensions. */
export function setMessageContent(element, html, render) {
    if (!element) return;
    if (render) render(element, html);
    else element.innerHTML = html;
    formattedContent.set(element, html);
}

function getRetainedPaths(container, draft, retainedNodes) {
    const paths = new Map();
    const livePaths = new Map();
    for (const [live, proposed] of retainedNodes) {
        const path = [];
        let current = live;
        let replacement = proposed;
        while (current && replacement && current !== container && replacement !== draft
            && current.tagName === replacement.tagName
            && (!paths.has(replacement) || paths.get(replacement) === current)
            && (!livePaths.has(current) || livePaths.get(current) === replacement)) {
            path.push([replacement, current]);
            current = current.parentElement;
            replacement = replacement.parentElement;
        }
        if (current !== container || replacement !== draft) continue;
        for (const [replacement, current] of path) {
            paths.set(replacement, current);
            livePaths.set(current, replacement);
        }
    }
    return paths;
}

function patchAroundRetainedNodes(element, draft, paths, retainedNodes) {
    const anchors = Array.from(draft.children, child => paths.get(child)).filter(Boolean);
    if (!anchors.length || anchors.some((anchor, index) => index > 0
        && !(anchors[index - 1].compareDocumentPosition(anchor) & Node.DOCUMENT_POSITION_FOLLOWING))) {
        morphdom(element, draft, { childrenOnly: true });
        return;
    }

    // Moving a live iframe with insertBefore reloads it. Replace only the
    // ranges between retained nodes, leaving their ancestors attached too.
    let cursor = element.firstChild;
    for (const child of Array.from(draft.childNodes)) {
        const anchor = paths.get(child);
        if (!anchor) {
            element.insertBefore(child, cursor);
            continue;
        }
        while (cursor !== anchor) {
            const next = cursor.nextSibling;
            cursor.remove();
            cursor = next;
        }
        if (retainedNodes.get(anchor) !== child) {
            morphdom(anchor, child, { onBeforeElChildrenUpdated: () => false });
            patchAroundRetainedNodes(anchor, child, paths, retainedNodes);
        }
        cursor = anchor.nextSibling;
    }
    while (cursor) {
        const next = cursor.nextSibling;
        cursor.remove();
        cursor = next;
    }
}

/** Refresh an existing message, with optional runtime nodes supplied by extensions. */
export function patchMessageContent(element, html) {
    if (!element || formattedContent.get(element) === html) return false;

    const draft = element.cloneNode(false);
    draft.innerHTML = html;
    const retainedNodes = new Map();
    document.dispatchEvent(new CustomEvent('luker:prepare-message-reformat', {
        detail: { current: element, draft, retainedNodes },
    }));

    patchAroundRetainedNodes(element, draft, getRetainedPaths(element, draft, retainedNodes), retainedNodes);
    formattedContent.set(element, html);
    return true;
}
