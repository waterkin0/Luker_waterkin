const nonChatTables = ['settings', 'presets', 'preset_states', 'worlds', 'named_docs', 'groups_table', 'stats'];
const chatColumns = ['char_dir', 'name', 'is_group', 'group_id'];

function number(value) {
    return Number(value ?? 0);
}

function chatScope(handle, { isGroup, charDir, name, groupId } = {}) {
    const clauses = ['handle=?'];
    const args = [handle];
    for (const [field, value] of [['is_group', isGroup], ['char_dir', charDir], ['name', name], ['group_id', groupId]]) {
        if (value === undefined) continue;
        clauses.push(`${field}=?`);
        args.push(value);
    }
    return { where: clauses.join(' AND '), args };
}

export function createSqlStorageInspection(query, dialect, { legacySchema = false } = {}) {
    const length = dialect === 'sqlite'
        ? value => `length(CAST(${value} AS BLOB))`
        : dialect === 'mysql'
            ? value => `OCTET_LENGTH(CAST(${value} AS CHAR CHARACTER SET utf8mb4))`
            : value => `OCTET_LENGTH((${value})::text)`;
    const header = dialect === 'mysql' ? 'JSON_EXTRACT(doc, \'$.header\')'
        : dialect === 'postgres' ? 'doc -> \'header\'' : 'doc -> \'$.header\'';
    const headerBytes = `COALESCE(${length(header)}, 0)`;
    const docBytes = length('doc');
    const chatBytes = legacySchema ? docBytes : `CASE WHEN message_storage=1 THEN ${headerBytes}+message_bytes ELSE ${docBytes} END`;

    return {
        async totals(handle) {
            const sources = [['chats', chatBytes], ['chat_states', docBytes], ...nonChatTables.map(table => [table, docBytes])];
            // UNION ALL result order is not guaranteed. Carry the bucket in the query.
            const labeledSql = sources.map(([table, bytes]) => `SELECT '${table}' AS bucket, COALESCE(SUM(${bytes}), 0) AS bytes, COUNT(*) AS count FROM ${table} WHERE handle=?`).join(' UNION ALL ');
            const rows = await query(labeledSql, sources.map(() => handle));
            const totals = { chatBytes: 0, chatCount: 0, otherBytes: 0, otherCount: 0 };
            for (const row of rows) {
                if (row.bucket === 'chats' || row.bucket === 'chat_states') totals.chatBytes += number(row.bytes);
                else {
                    totals.otherBytes += number(row.bytes);
                    totals.otherCount += number(row.count);
                }
                if (row.bucket === 'chats') totals.chatCount = number(row.count);
            }
            return totals;
        },
        async groups(handle) {
            const groupKey = 'CASE WHEN is_group=1 THEN \'\' ELSE char_dir END';
            const rows = await query(`SELECT char_dir, is_group, SUM(bytes) AS bytes, SUM(chat_count) AS chat_count FROM (
                SELECT ${groupKey} AS char_dir, is_group, SUM(${chatBytes}) AS bytes, COUNT(*) AS chat_count FROM chats WHERE handle=? GROUP BY is_group, ${groupKey}
                UNION ALL
                SELECT ${groupKey} AS char_dir, is_group, SUM(${docBytes}) AS bytes, 0 AS chat_count FROM chat_states WHERE handle=? GROUP BY is_group, ${groupKey}
            ) AS buckets GROUP BY char_dir, is_group`, [handle, handle]);
            return rows.map(row => ({ charDir: row.char_dir, isGroup: Boolean(Number(row.is_group)), sizeBytes: number(row.bytes), chatCount: number(row.chat_count) }));
        },
        async chats(handle, filter) {
            const { where, args } = chatScope(handle, filter);
            const columns = chatColumns.join(', ');
            const rows = await query(`SELECT ${columns}, latest.updated_at, latest.bytes + COALESCE(states.bytes, 0) AS bytes,
                COALESCE(states.state_count, 0) AS state_count
                FROM (SELECT ${columns}, updated_at, ${chatBytes} AS bytes FROM chats WHERE ${where}) AS latest
                LEFT JOIN (SELECT ${columns}, SUM(${docBytes}) AS bytes, COUNT(*) AS state_count FROM chat_states
                    WHERE ${where} GROUP BY ${columns}) AS states USING (${columns})`, [...args, ...args]);
            return rows.map(row => ({
                charDir: row.char_dir, name: row.name, groupId: row.group_id,
                updatedAt: number(row.updated_at), sizeBytes: number(row.bytes), stateCount: number(row.state_count),
            }));
        },
        async chat(handle, key) {
            const { where, args } = chatScope(handle, key);
            const rows = await query(`SELECT 'chat' AS kind, '' AS namespace, updated_at, ${headerBytes} AS header_bytes, ${chatBytes} AS bytes
                FROM chats WHERE ${where}
                UNION ALL
                SELECT 'state' AS kind, namespace, NULL AS updated_at, 0 AS header_bytes, ${docBytes} AS bytes FROM chat_states WHERE ${where}`, [...args, ...args]);
            const chat = rows.find(row => row.kind === 'chat');
            if (!chat) return null;
            const metadataBytes = number(chat.header_bytes);
            return {
                updatedAt: number(chat.updated_at), metadataBytes, messageBytes: number(chat.bytes) - metadataBytes,
                states: rows.filter(row => row.kind === 'state').map(row => ({ namespace: row.namespace, sizeBytes: number(row.bytes) })),
            };
        },
    };
}
