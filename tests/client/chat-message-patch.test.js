import { prepareIndexStableChatPatch } from '../../public/scripts/util/chat-message-patch.js';
import { applyPatch } from '../../public/scripts/util/fast-json-patch.js';
import { fingerprintJsonValue } from '../../public/scripts/lib/json-fingerprint.js';

describe('chat message snapshot patches', () => {
    test('copies only edited messages and retains sequential conflict tests', () => {
        const previous = [
            { mes: 'previous floor', variables: [{ flag: true }] },
            { mes: 'current floor', swipes: ['one', 'two'], extra: { flag: true } },
        ];
        const operations = [
            { op: 'replace', path: '/1/mes', value: 'edited' },
            { op: 'add', path: '/1/extra/property', value: { nested: true } },
            { op: 'remove', path: '/1/swipes/0' },
            { op: 'replace', path: '/1/extra/property/nested', value: false },
        ];
        const prepared = prepareIndexStableChatPatch(previous, operations);
        const afterAdd = { mes: 'edited', swipes: ['one', 'two'], extra: { flag: true, property: { nested: true } } };
        expect(prepared.operations.filter(op => op.op === 'test')).toEqual([
            previous[1], afterAdd, { ...afterAdd, swipes: ['two'] },
        ].map(value => ({ op: 'test', path: '/1', hash: fingerprintJsonValue(value) })));
        expect(applyPatch(previous, prepared.operations).newDocument).toEqual(prepared.snapshot);
        expect(prepared.snapshot[0]).toBe(previous[0]);
        expect(prepared.snapshot[1]).not.toBe(previous[1]);
        expect(previous[1].swipes).toEqual(['one', 'two']);
        expect(operations[1].value).toEqual({ nested: true });
    });

    test('preserves explicit JSON Patch tests and rejects a failed test', () => {
        const previous = [{ mes: 'original' }];
        const test = { op: 'test', path: '/0/mes', value: 'original' };
        const replace = { op: 'replace', path: '/0/mes', value: 'next' };
        expect(prepareIndexStableChatPatch(previous, [test, replace]).operations).toEqual([test, replace]);
        expect(prepareIndexStableChatPatch(previous, [{ ...test, value: 'outdated' }, replace])).toBeNull();
    });

    test.each([
        { op: 'add', path: '/0', value: {} },
        { op: 'remove', path: '/0' },
        { op: 'replace', path: '', value: [] },
        null,
    ])('leaves unsupported operations to the general path (%j)', (operation) => {
        expect(prepareIndexStableChatPatch([{ mes: 'original' }], [operation])).toBeNull();
    });
});
