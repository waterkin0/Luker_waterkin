import path from 'node:path';
import { fileURLToPath } from 'node:url';
import { runMigrationsSync } from './schema-runner.js';

export const CURRENT_SCHEMA_VERSION = 3;

// SQLite schema mirroring mysql/postgres counterparts. Statements live in
// ./migrations/sqlite/0001-initial.sql; this module bootstraps nothing — sqlite
// uses the built-in `user_version` pragma instead of a `_storage_meta` table.
// We delegate to the sync variant of the migration runner because better-sqlite3
// is sync end-to-end and the engine's `_dbFor(handle)` relies on `initSchema`
// returning without a Promise boundary.

const __dirname = path.dirname(fileURLToPath(import.meta.url));
const MIGRATIONS_DIR = path.join(__dirname, 'migrations');

export function initSchema(db, { targetVersion = CURRENT_SCHEMA_VERSION } = {}) {
    // Wrap the whole migration sweep in a transaction so a mid-DDL failure
    // rolls back cleanly and leaves user_version untouched (the runner only
    // calls writeVersion after a successful executor call, but ROLLBACK gives
    // us belt-and-suspenders against partial CREATE TABLE state).
    db.exec('BEGIN');
    try {
        runMigrationsSync({
            kind: 'sqlite',
            executor: (sql, version) => {
                if (version !== 3) {
                    db.exec(sql);
                    return;
                }
                // Version 2 from either branch can already contain some of these columns.
                for (const statement of sql.split(/;\s*\n/).map(part => part.trim()).filter(Boolean)) {
                    const addition = /^ALTER TABLE (\w+) ADD COLUMN (\w+)\b/i.exec(statement);
                    if (addition) {
                        const [, table, column] = addition;
                        if (db.pragma(`table_xinfo(${table})`).some(entry => entry.name === column)) continue;
                    }
                    db.exec(statement);
                }
            },
            migrationsDir: MIGRATIONS_DIR,
            targetVersion,
            readVersion: () => db.pragma('user_version', { simple: true }),
            // PRAGMA does not accept bound parameters, so inline the integer.
            // The value comes from the migration filename (parsed to Number),
            // never from user input.
            writeVersion: (n) => {
                if (n === 3) {
                    db.prepare('SELECT revision FROM worlds LIMIT 0').all();
                    db.prepare('SELECT message_storage, message_bytes FROM chats LIMIT 0').all();
                    db.prepare('SELECT position, doc, gen_id FROM chat_messages LIMIT 0').all();
                }
                db.pragma(`user_version = ${n}`);
            },
        });
        db.exec('COMMIT');
    } catch (err) {
        try { db.exec('ROLLBACK'); } catch { /* engine may already have rolled back */ }
        throw err;
    }
}
