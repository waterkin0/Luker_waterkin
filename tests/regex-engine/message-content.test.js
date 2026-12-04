/**
 * @jest-environment jsdom
 * @jest-environment-options {"customExportConditions":["node","node-addons"]}
 */

import { jest } from '@jest/globals';
import morphdom from 'morphdom';
import * as libStub from '../util/lib-stub.js';

jest.unstable_mockModule('../../public/lib.js', () => ({ ...libStub, morphdom }));
const { patchMessageContent, setMessageContent } = await import('../../public/scripts/util/message-content.js');
const prepareEvent = 'luker:prepare-message-reformat';

test('unchanged formatter output keeps extension DOM and skips preparation', () => {
    const message = document.createElement('div');
    setMessageContent(message, '<p>Hello</p>');
    const extensionNode = document.createElement('input');
    message.append(extensionNode);

    expect(patchMessageContent(message, '<p>Hello</p>')).toBe(false);
    expect(message.lastChild).toBe(extensionNode);
});

test('changes siblings around a nested live runtime without disconnecting it', () => {
    const message = document.createElement('div');
    document.body.append(message);
    setMessageContent(message, '<section><p>Old</p><div class="runtime"><iframe></iframe></div></section>');
    const live = message.querySelector('.runtime');
    const frame = live.firstChild;
    const loadContext = frame.contentWindow;
    document.addEventListener(prepareEvent, event => {
        const { draft, retainedNodes } = event.detail;
        retainedNodes.set(live, draft.querySelector('.runtime'));
    }, { once: true });

    expect(patchMessageContent(message, '<section class="updated"><aside>New</aside><hr><div class="runtime"></div></section>')).toBe(true);
    expect(message.querySelector('.updated > aside').textContent).toBe('New');
    expect(message.querySelector('.runtime')).toBe(live);
    expect(frame.contentWindow).toBe(loadContext);
    expect(live.previousElementSibling.tagName).toBe('HR');
    message.remove();
});
