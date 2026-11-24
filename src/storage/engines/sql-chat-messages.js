import { createHash } from 'node:crypto';
import { chatHeaderWithIntegrity, chatLocation, parseChatDocument, parseChatJson } from './chat-record.js';

const columns = 'handle, char_dir, name, is_group, group_id';
const where = 'handle=? AND char_dir=? AND name=? AND is_group=? AND group_id=?';
const pageRows = 128;
const pageBytes = 1024 * 1024;

function generationHash(id) {
    return typeof id === 'string' && id.length > 0
        ? createHash('sha256').update(JSON.stringify(id)).digest('hex')
        : null;
}

export function postgresChatQuery(client) {
    return async (sql, params) => {
        let index = 0;
        return (await client.query(sql.replaceAll('?', () => `$${++index}`), params)).rows;
    };
}

export async function* dumpSqlChatMessages(query, handle) {
    const chats = await query(`SELECT ${columns} FROM chats WHERE handle=? AND message_storage=1`, [handle]);
    const { rawMessages } = prepareSqlChatMessages(query);
    for (const chat of chats) {
        const params = [chat.handle, chat.char_dir, chat.name, chat.is_group, chat.group_id];
        for await (const row of rawMessages(params)) yield { ...chat, ...row };
    }
}

async function* readPages(readSizes, readDocs) {
    let start = 0;
    for (;;) {
        const rows = await readSizes(start);
        if (rows.length === 0) return;
        let end = Number(rows[0].position);
        let bytes = 0;
        for (const row of rows) {
            if (bytes > 0 && bytes + Number(row.doc_bytes) > pageBytes) break;
            bytes += Number(row.doc_bytes);
            end = Number(row.position);
        }
        for (const row of await readDocs(start, end)) yield { ...row, position: Number(row.position) };
        start = end + 1;
    }
}

export function prepareSqlChatMessages(query, { mysql = false, lockingReads = false } = {}) {
    let packetLimit = Infinity;
    let packetLimitRead = !mysql;
    const select = (sql, params) => query(lockingReads ? sql + ' FOR SHARE' : sql, params);

    async function getPacketLimit() {
        if (!packetLimitRead) {
            const [row] = await query('SELECT @@max_allowed_packet AS max_packet', []);
            packetLimit = Number(row.max_packet);
            packetLimitRead = true;
        }
        return packetLimit;
    }

    function messageTooLarge(key, position, bytes) {
        return new RangeError(`Chat message at ${chatLocation(key)} position ${position} (${bytes} bytes) exceeds the MySQL packet limit`);
    }

    function rawMessages(params) {
        return readPages(
            start => select(`SELECT position, doc_bytes FROM chat_messages WHERE ${where}
                AND position>=? ORDER BY position LIMIT ${pageRows}`, [...params, start]),
            (start, end) => select(`SELECT position, doc, gen_hash FROM chat_messages WHERE ${where}
                AND position BETWEEN ? AND ? ORDER BY position`, [...params, start, end]),
        );
    }

    function stream(params, key, row) {
        if (!row) return null;
        const storedInRows = Number(row.message_storage) === 1;
        const header = parseChatJson(row.header, chatLocation(key));
        if (!header || typeof header !== 'object' || Array.isArray(header) || row.message_count == null) {
            throw new Error(`Unreadable chat document at ${chatLocation(key)}: expected an object header and message array`);
        }
        const legacyCount = Number(row.message_count);
        const message = mysql
            ? 'CAST(JSON_EXTRACT(chats.doc, CONCAT(\'$.body[\', positions.position, \']\')) AS CHAR)'
            : '(chats.doc -> \'body\' -> CAST(positions.position AS INTEGER))::text';
        const indices = mysql ? 'SIGNED' : 'BIGINT';
        const fromLegacy = (start, end, fields) => select(`WITH RECURSIVE positions(position) AS (
            SELECT CAST(? AS ${indices}) UNION ALL SELECT position+1 FROM positions WHERE position<?
        ) SELECT positions.position, ${fields} FROM positions CROSS JOIN chats WHERE ${where} ORDER BY positions.position`, [start, end, ...params]);
        return {
            header,
            integrity: row.integrity ?? '',
            updatedAt: row.updated_at,
            createdAt: row.created_at,
            storedInRows,
            readRows: storedInRows ? () => rawMessages(params) : () => readPages(
                start => start >= legacyCount ? [] : fromLegacy(start, Math.min(start + pageRows, legacyCount) - 1, `OCTET_LENGTH(${message}) AS doc_bytes`),
                (start, end) => fromLegacy(start, end, `${message} AS doc`),
            ),
        };
    }

    async function readBody(params, key) {
        const body = [];
        for await (const { doc } of rawMessages(params)) body.push(parseChatJson(doc, chatLocation(key)));
        return body;
    }

    async function insertAt(params, key, start, messages) {
        const limit = await getPacketLimit();
        const overhead = 256 + Buffer.byteLength(JSON.stringify(params));
        const budget = Math.min(pageBytes, limit);
        let position = start;
        let batch = [];
        let batchBytes = 0;
        let bytes = 0;
        async function flush() {
            if (batch.length === 0) return;
            await query(`INSERT INTO chat_messages (${columns}, position, doc, gen_hash) VALUES ${batch.map(() => '(?, ?, ?, ?, ?, ?, ?, ?)').join(', ')}`, batch.flat());
            batch = [];
            batchBytes = 0;
        }
        for await (const message of messages) {
            const doc = JSON.stringify(message) ?? 'null';
            const size = Buffer.byteLength(doc);
            if (size + overhead > limit) throw messageTooLarge(key, position, size);
            if (batch.length >= pageRows || batchBytes + size + overhead > budget) await flush();
            batch.push([...params, position++, doc, generationHash(message?.extra?.gen_id)]);
            batchBytes += size + overhead;
            bytes += size;
        }
        await flush();
        return bytes;
    }

    async function updateParent(params, header, updatedAt, bytes) {
        const doc = JSON.stringify({ header, body: [] });
        await query(`UPDATE chats SET doc=?, updated_at=?, message_storage=1, message_bytes=? WHERE ${where}`, [doc, updatedAt, bytes, ...params]);
    }

    async function removeFrom(params, start) {
        await query(`DELETE FROM chat_messages WHERE ${where} AND position>=?`, [...params, start]);
    }

    return {
        rawMessages,
        readBody,
        stream,
        async replaceAll(params, key, record, messages) {
            await removeFrom(params, 0);
            await updateParent(params, record.header, record.updatedAt, await insertAt(params, key, 0, messages));
        },
        copy(source, destination) {
            return query(`INSERT INTO chat_messages (${columns}, position, doc, gen_hash)
                SELECT ?, ?, ?, ?, ?, position, doc, gen_hash FROM chat_messages WHERE ${where}`, [...destination, ...source]);
        },
        async read(params, key, row) {
            const { header } = parseChatDocument(row.doc, key);
            const [latest] = await select(`SELECT position FROM chat_messages WHERE ${where} ORDER BY position DESC LIMIT 1`, params);
            const messageCount = latest ? Number(latest.position) + 1 : 0;
            const messageBytes = Number(row.message_bytes);
            return {
                header,
                integrity: row.integrity ?? '',
                updatedAt: row.updated_at,
                createdAt: row.created_at,
                messageCount,
                byteSize: Buffer.byteLength(JSON.stringify(header)) + messageBytes + messageCount,
                async readMessage(index) {
                    const [result] = await select(`SELECT doc FROM chat_messages WHERE ${where} AND position=?`, [...params, index]);
                    return result && parseChatJson(result.doc, chatLocation(key));
                },
                readBody: () => readBody(params, key),
                messageDocuments: () => rawMessages(params),
                async hasGeneration(id) {
                    const rows = await select(`SELECT doc FROM chat_messages WHERE ${where} AND gen_hash=?`, [...params, generationHash(id)]);
                    return rows.some(result => parseChatJson(result.doc, chatLocation(key))?.extra?.gen_id === id);
                },
                async write(record, { append, replaceFrom, messages = [], updates = [] }) {
                    let bytes = messageBytes;
                    if (replaceFrom !== undefined) {
                        const [tail] = await select(`SELECT COALESCE(SUM(doc_bytes), 0) AS bytes FROM chat_messages WHERE ${where} AND position>=?`, [...params, replaceFrom]);
                        bytes -= Number(tail.bytes);
                        await removeFrom(params, replaceFrom);
                        bytes += await insertAt(params, key, replaceFrom, messages);
                    }
                    if (append) bytes += await insertAt(params, key, messageCount, append);
                    for (const [index, message] of updates) {
                        const [old] = await select(`SELECT doc_bytes FROM chat_messages WHERE ${where} AND position=?`, [...params, index]);
                        if (!old) throw new RangeError(`No chat message at position ${index}`);
                        const doc = JSON.stringify(message) ?? 'null';
                        const size = Buffer.byteLength(doc);
                        if (size + 256 + Buffer.byteLength(JSON.stringify(params)) > await getPacketLimit()) throw messageTooLarge(key, index, size);
                        await query(`UPDATE chat_messages SET doc=?, gen_hash=? WHERE ${where} AND position=?`, [doc, generationHash(message?.extra?.gen_id), ...params, index]);
                        bytes += size - Number(old.doc_bytes);
                    }
                    await updateParent(params, chatHeaderWithIntegrity(record), record.updatedAt, bytes);
                },
            };
        },
    };
}
