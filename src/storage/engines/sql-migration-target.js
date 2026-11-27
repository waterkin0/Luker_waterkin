import { dumpSqlChatMessages } from './sql-chat-messages.js';

// Parent tables come before children. Generated columns are rebuilt on restore.
export const DUMP_TABLES = Object.freeze([
    { name: 'settings', cols: ['handle', 'doc', 'updated_at'], key: [] },
    { name: 'stats', cols: ['handle', 'doc', 'updated_at'], key: [] },
    { name: 'groups_table', cols: ['handle', 'id', 'doc', 'updated_at', 'created_at'], key: ['id'] },
    { name: 'named_docs', cols: ['handle', 'bucket', 'name', 'doc', 'updated_at'], key: ['bucket', 'name'] },
    { name: 'worlds', cols: ['handle', 'name', 'doc', 'updated_at'], key: ['name'] },
    { name: 'presets', cols: ['handle', 'dir_key', 'name', 'doc', 'updated_at'], key: ['dir_key', 'name'] },
    { name: 'preset_states', cols: ['handle', 'dir_key', 'name', 'namespace', 'doc'], key: ['dir_key', 'name', 'namespace'] },
    { name: 'chats', cols: ['handle', 'char_dir', 'name', 'is_group', 'group_id', 'doc', 'updated_at', 'created_at', 'message_storage', 'message_bytes'], key: ['char_dir', 'name', 'is_group', 'group_id'] },
    { name: 'chat_messages', cols: ['handle', 'char_dir', 'name', 'is_group', 'group_id', 'position', 'doc', 'gen_hash'] },
    { name: 'chat_states', cols: ['handle', 'char_dir', 'name', 'is_group', 'group_id', 'namespace', 'doc'], key: ['char_dir', 'name', 'is_group', 'group_id', 'namespace'] },
]);

const chatTable = DUMP_TABLES.find(table => table.name === 'chats');
const legacyChatColumns = chatTable.cols.slice(0, -2);
export const DUMP_RESTORE_TABLES = Object.freeze([
    ...DUMP_TABLES,
    { ...chatTable, cols: legacyChatColumns },
    ...chatTable.cols.slice(-2).map(column => ({ ...chatTable, cols: [...legacyChatColumns, column] })),
]);

export async function readExistingSqlSchema(query, kind) {
    const columns = kind === 'mysql'
        ? await query('SELECT TABLE_NAME AS table_name, COLUMN_NAME AS column_name FROM information_schema.COLUMNS WHERE TABLE_SCHEMA=DATABASE()', [])
        : await query(`SELECT c.relname AS table_name, a.attname AS column_name FROM pg_catalog.pg_class c
            JOIN pg_catalog.pg_attribute a ON a.attrelid=c.oid AND a.attnum>0 AND NOT a.attisdropped
            WHERE pg_catalog.pg_table_is_visible(c.oid) AND c.relkind IN ('r','p')`, []);
    const byName = new Map();
    for (const { table_name: table, column_name: column } of columns) {
        if (!byName.has(table)) byName.set(table, new Set());
        byName.get(table).add(column);
    }

    let schemaVersion = 1;
    if (byName.has('_storage_meta')) {
        const metaKey = kind === 'mysql' ? '`key`' : '"key"';
        const [row] = await query(`SELECT value FROM _storage_meta WHERE ${metaKey}=?`, ['schema_version']);
        if (row) schemaVersion = Number(row.value);
        if (![1, 2, 3].includes(schemaVersion)) throw new Error('Unsupported existing SQL schema version');
    }

    if (kind === 'mysql') {
        // information_schema hides tables the caller cannot access. Check the
        // known missing names explicitly so denied access isn't read as empty.
        for (const { name } of DUMP_TABLES) {
            if (byName.has(name)) continue;
            try {
                await query(`SELECT handle FROM ${name} LIMIT 0`, []);
                throw new Error(`Could not inspect columns of ${name}`);
            } catch (error) {
                if (error.code !== 'ER_NO_SUCH_TABLE') throw error;
            }
        }
    }

    const tables = DUMP_TABLES.flatMap(table => {
        const existing = byName.get(table.name);
        if (!existing) return [];
        const optional = table.name === 'chats' ? new Set(['message_storage', 'message_bytes']) : new Set();
        if (table.cols.some(column => !existing.has(column) && !optional.has(column))) {
            throw new Error(`Unsupported existing table layout for ${table.name}`);
        }
        return [{ ...table, cols: table.cols.filter(column => existing.has(column)) }];
    });
    return { tables, schemaVersion };
}

export async function collectTargetRows(query, tables, toOwner = handle => handle) {
    const users = new Map();
    for (const { name, cols } of tables) {
        const revision = cols.includes('updated_at') ? 'MAX(updated_at)' : 'NULL';
        const rows = await query(`SELECT handle, COUNT(*) AS row_count, ${revision} AS revision FROM ${name} GROUP BY handle`, []);
        for (const row of rows) {
            const handle = toOwner(row.handle);
            if (!users.has(handle)) users.set(handle, []);
            users.get(handle).push({ table: name, owner: row.handle, count: Number(row.row_count), revision: row.revision == null ? null : String(row.revision) });
        }
    }
    return [...users].map(([handle, tables]) => ({ handle, tables }));
}

export async function* dumpExistingSqlUser(query, tables, handle, kind) {
    for (const table of tables) {
        const { name, cols, key } = table;
        const placeholders = cols.map((_, index) => kind === 'mysql' ? '?' : `$${index + 1}`).join(', ');
        const sql = `INSERT INTO ${name} (${cols.join(', ')}) VALUES (${placeholders})`;
        const rows = name === 'chat_messages' ? dumpSqlChatMessages(query, handle) : readRows();
        for await (const row of rows) {
            const params = cols.map(column => {
                const value = row[column];
                return value != null && typeof value === 'object' && !Buffer.isBuffer(value) && !(value instanceof Date)
                    ? JSON.stringify(value) : value;
            });
            yield JSON.stringify({ sql, params }) + '\n';
        }

        async function* readRows() {
            const select = `SELECT ${cols.join(', ')} FROM ${name} WHERE handle=?`;
            if (!key.length) {
                yield* await query(select, [handle]);
                return;
            }
            const keys = await query(`SELECT ${key.join(', ')} FROM ${name} WHERE handle=?`, [handle]);
            const filter = key.map(column => `${column}=?`).join(' AND ');
            for (const values of keys) yield* await query(`${select} AND ${filter}`, [handle, ...key.map(column => values[column])]);
        }
    }
}
