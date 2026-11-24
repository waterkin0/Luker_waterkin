import { createHash } from 'node:crypto';
import _ from 'lodash';
import { chatLocation, parseChatJson } from '../engines/chat-record.js';

async function* readMessages(chat, key) {
    let position = 0;
    for await (const row of chat.readRows()) {
        if (Number(row.position) !== position) throw new Error(`Chat message missing at ${chatLocation(key)} position ${position}`);
        yield parseChatJson(row.doc, `${chatLocation(key)} position ${position++}`);
    }
}

export async function checkChatRows(chat, key) {
    for await (const message of readMessages(chat, key)) {
        // Reading each record checks its index and JSON without accumulating a body.
        void message;
    }
}

export async function writeVerifiedChatRows(source, key, write, readTarget) {
    const expected = createHash('sha256');
    let expectedCount = 0;
    async function* input() {
        for await (const message of readMessages(source, key)) {
            expected.update(JSON.stringify(message)).update('\n');
            expectedCount++;
            yield message;
        }
    }
    await write(input());
    const target = await readTarget();
    if (!target || !target.storedInRows
        || !_.isEqual(source.header, target.header)
        || target.integrity !== source.integrity
        || Number(target.createdAt) !== Number(source.createdAt)
        || Number(target.updatedAt) !== Number(source.updatedAt)) {
        throw new Error(`chat verify mismatch for ${chatLocation(key)} (header, integrity or timestamps)`);
    }
    const actual = createHash('sha256');
    let actualCount = 0;
    for await (const message of readMessages(target, key)) {
        actual.update(JSON.stringify(message)).update('\n');
        actualCount++;
    }
    if (expectedCount !== actualCount || expected.digest('hex') !== actual.digest('hex')) {
        throw new Error(`chat verify mismatch for ${chatLocation(key)} (message content or order)`);
    }
}
