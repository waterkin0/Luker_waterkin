import { CURRENT_SCHEMA_VERSION } from './sqlite-schema.js';

const keyColumns = 'handle, char_dir, name, is_group, group_id';
const sourceMessages = `SELECT c.rowid AS chat_row, m.key AS position,
    CASE WHEN m.type IN ('object', 'array') THEN m.value ELSE c.doc -> m.fullkey END AS doc
    FROM chats c CROSS JOIN json_each(c.doc, '$.body') m WHERE c.rowid=?`;
const chatKeys = `c.handle = m.handle AND c.char_dir = m.char_dir AND c.name = m.name
    AND c.is_group = m.is_group AND c.group_id = m.group_id`;

export function inspectSqliteChatDocuments(db) {
    const version = db.pragma('user_version', { simple: true });
    if (version < 1 || version > CURRENT_SCHEMA_VERSION) {
        throw new Error(`Unsupported Luker SQLite schema version ${version}`);
    }
    const hasFormat = db.pragma('table_info(chats)').some(column => column.name === 'message_storage');
    const legacy = hasFormat ? 'message_storage = 0' : '1 = 1';
    const { pending, converted, invalid } = db.prepare(`
        SELECT count(*) FILTER (WHERE ${legacy}) AS pending,
            count(*) FILTER (WHERE NOT (${legacy})) AS converted,
            count(*) FILTER (WHERE NOT CASE
                WHEN NOT json_valid(doc) THEN 0
                WHEN ${legacy} THEN json_type(doc, '$.header') IS 'object' AND json_type(doc, '$.body') IS 'array'
                ELSE json_type(doc, '$.header') IS 'object' AND json_type(doc, '$.body') IS 'array'
                    AND json_array_length(doc, '$.body') = 0
            END) AS invalid
        FROM chats`).get();
    return { version, pending, converted, invalid };
}

export function convertLegacySqliteChats(db, onProgress) {
    const next = db.prepare('SELECT rowid FROM chats WHERE message_storage=0 ORDER BY rowid LIMIT 1');
    const insert = db.prepare(`INSERT INTO chat_messages (${keyColumns}, position, doc)
        SELECT c.handle, c.char_dir, c.name, c.is_group, c.group_id, src.position, src.doc
        FROM (${sourceMessages}) src JOIN chats c ON c.rowid = src.chat_row`);
    const verify = db.prepare(`SELECT count(*) AS expected,
        coalesce(sum(length(CAST(src.doc AS BLOB))), 0) AS bytes,
        count(*) FILTER (WHERE m.doc IS NULL OR m.doc != src.doc) AS differences
        FROM (${sourceMessages}) src JOIN chats c ON c.rowid = src.chat_row
        LEFT JOIN chat_messages m ON ${chatKeys} AND m.position = src.position`);
    const snapshot = db.prepare(`SELECT integrity, updated_at, created_at, doc -> '$.header' AS header
        FROM chats WHERE rowid=?`);
    const update = db.prepare(`UPDATE chats SET doc=json_object('header', json(doc -> '$.header'), 'body', json('[]')),
        message_storage=1, message_bytes=? WHERE rowid=?`);
    const convertOne = db.transaction(rowid => {
        const original = snapshot.get(rowid);
        const written = insert.run(rowid).changes;
        const verified = verify.get(rowid);
        if (written !== verified.expected || verified.differences !== 0) {
            throw new Error(`Message verification failed for SQLite chat row ${rowid}`);
        }
        update.run(verified.bytes, rowid);
        const saved = snapshot.get(rowid);
        if (Object.keys(original).some(field => original[field] !== saved[field])) {
            throw new Error(`Chat header verification failed for SQLite chat row ${rowid}`);
        }
        return written;
    });
    let chats = 0;
    let messages = 0;
    let row;
    while ((row = next.get())) {
        messages += convertOne.immediate(row.rowid);
        chats++;
        onProgress?.({ chats, messages });
    }
    return { chats, messages };
}

export function checkConvertedSqlite(db, expectedChats, convertedChats) {
    if (convertedChats !== expectedChats
        || db.pragma('integrity_check', { simple: true }) !== 'ok'
        || db.pragma('foreign_key_check').length !== 0) {
        throw new Error('Converted SQLite database did not pass verification.');
    }
}
