import { chatHeaderWithIntegrity, chatLocation, parseChatDocument, parseChatJson } from './chat-record.js';

const where = 'handle=? AND char_dir=? AND name=? AND is_group=? AND group_id=?';
const columns = 'handle, char_dir, name, is_group, group_id';

export function chatKeyToParams(key) {
    // Group chats use the same value for name and group ID. Fill either
    // from the other for callers that supply only one of them.
    const isGroup = !!key.isGroup;
    const groupId = String(key.groupId ?? '');
    const name = String(key.name ?? '');
    return {
        handle: key.handle,
        char_dir: key.charDir ?? '',
        name: isGroup ? name || groupId : name,
        is_group: isGroup ? 1 : 0,
        group_id: isGroup ? groupId || name : groupId,
    };
}

export function readChatBackupSnapshot(db, key) {
    const params = Object.values(chatKeyToParams(key));
    const row = db.prepare(`SELECT doc, integrity FROM chats WHERE ${where} AND message_storage=1`).get(...params);
    if (!row) return null;
    const { header } = parseChatDocument(row.doc, key);
    const metadata = header.chat_metadata;
    header.chat_metadata = metadata && typeof metadata === 'object' && !Array.isArray(metadata) ? metadata : {};
    if (row.integrity) header.chat_metadata.integrity = row.integrity;
    return {
        header,
        messages: db.prepare(`SELECT doc FROM chat_messages WHERE ${where} ORDER BY position`).iterate(...params),
    };
}

export function prepareChatMessages(db) {
    const latest = db.prepare(`SELECT position FROM chat_messages WHERE ${where} ORDER BY position DESC LIMIT 1`);
    const one = db.prepare(`SELECT doc FROM chat_messages WHERE ${where} AND position=?`);
    const all = db.prepare(`SELECT position, doc FROM chat_messages WHERE ${where} ORDER BY position`);
    const hasGeneration = db.prepare(`SELECT 1 FROM chat_messages WHERE ${where} AND gen_id=? LIMIT 1`);
    const insert = db.prepare(`INSERT INTO chat_messages (${columns}, position, doc) VALUES (?, ?, ?, ?, ?, ?, ?)`);
    const update = db.prepare(`UPDATE chat_messages SET doc=? WHERE ${where} AND position=?`);
    const size = db.prepare(`SELECT length(CAST(doc AS BLOB)) AS bytes FROM chat_messages WHERE ${where} AND position=?`);
    const tailSize = db.prepare(`SELECT coalesce(sum(length(CAST(doc AS BLOB))), 0) AS bytes FROM chat_messages WHERE ${where} AND position>=?`);
    const deleteTail = db.prepare(`DELETE FROM chat_messages WHERE ${where} AND position>=?`);
    const updateParent = db.prepare(`UPDATE chats SET doc=?, updated_at=?, message_bytes=? WHERE ${where}`);
    const copy = db.prepare(`INSERT INTO chat_messages (${columns}, position, doc)
        SELECT ?, ?, ?, ?, ?, position, doc FROM chat_messages WHERE ${where}`);

    function readBody(params, key) {
        const messages = [];
        for (const row of all.iterate(...params)) {
            messages.push(parseChatJson(row.doc, chatLocation(key)));
        }
        return messages;
    }

    function insertAt(params, start, messages) {
        let bytes = 0;
        for (const [index, message] of messages.entries()) {
            const doc = JSON.stringify(message) ?? 'null';
            insert.run(...params, start + index, doc);
            bytes += Buffer.byteLength(doc, 'utf8');
        }
        return bytes;
    }

    return {
        readBody,
        rawMessages: params => all.iterate(...params),
        async replaceAllRows(params, messages) {
            deleteTail.run(...params, 0);
            let position = 0;
            let bytes = 0;
            for await (const message of messages) {
                const doc = JSON.stringify(message) ?? 'null';
                insert.run(...params, position++, doc);
                bytes += Buffer.byteLength(doc);
            }
            return bytes;
        },
        read(params, key, row) {
            const { header } = parseChatDocument(row.doc, key);
            const messageCount = (latest.get(...params)?.position ?? -1) + 1;
            return {
                header,
                integrity: row.integrity ?? '',
                updatedAt: row.updated_at,
                createdAt: row.created_at,
                messageCount,
                byteSize: Buffer.byteLength(JSON.stringify(header), 'utf8') + row.message_bytes + messageCount,
                readMessage(index) {
                    const result = one.get(...params, index);
                    return result && parseChatJson(result.doc, chatLocation(key));
                },
                readBody: () => readBody(params, key),
                hasGeneration: id => !!hasGeneration.get(...params, id),
                write(record, { append, replaceFrom, messages = [], updates = [] }) {
                    let bytes = row.message_bytes;
                    if (replaceFrom !== undefined) {
                        bytes -= tailSize.get(...params, replaceFrom).bytes;
                        deleteTail.run(...params, replaceFrom);
                        bytes += insertAt(params, replaceFrom, messages);
                    }
                    if (append) bytes += insertAt(params, messageCount, append);
                    for (const [index, message] of updates) {
                        const old = size.get(...params, index);
                        if (!old) throw new RangeError(`No chat message at position ${index}`);
                        const doc = JSON.stringify(message) ?? 'null';
                        update.run(doc, ...params, index);
                        bytes += Buffer.byteLength(doc, 'utf8') - old.bytes;
                    }
                    const doc = JSON.stringify({ header: chatHeaderWithIntegrity(record), body: [] });
                    updateParent.run(doc, record.updatedAt, bytes, ...params);
                },
            };
        },
        replaceAll(params, messages) {
            deleteTail.run(...params, 0);
            return insertAt(params, 0, messages);
        },
        copy: (source, destination) => copy.run(...destination, ...source),
    };
}
