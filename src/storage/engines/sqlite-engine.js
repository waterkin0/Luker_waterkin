import path from 'node:path';
import fs from 'node:fs';
import fsPromises from 'node:fs/promises';
import os from 'node:os';
import { randomBytes, randomUUID } from 'node:crypto';
import { Worker } from 'node:worker_threads';
import Database from 'better-sqlite3';
import { SqliteTransaction } from './sqlite-engine-transaction.js';
import { createSqlStorageInspection } from './sql-storage-inspector.js';
import { DUMP_TABLES, collectTargetRows } from './sql-migration-target.js';
import { CURRENT_SCHEMA_VERSION, initSchema } from './sqlite-schema.js';
import { acquireReader } from '../../sync/in-progress-gate.js';

const SQLITE_FILENAME = 'luker-storage.sqlite';

async function openExistingDatabase(file) {
    try { await fsPromises.stat(file); } catch (error) {
        if (error.code === 'ENOENT') return null;
        throw error;
    }
    return new Database(file, { readonly: true, fileMustExist: true });
}

async function fileRevision(file) {
    try {
        const { size, mtimeNs } = await fsPromises.stat(file, { bigint: true });
        return `${size}:${mtimeNs}`;
    } catch (error) {
        if (error.code === 'ENOENT') return null;
        throw error;
    }
}

export class SqliteEngine {
    constructor({ directoriesByHandle }) {
        if (typeof directoriesByHandle !== 'function') {
            throw new TypeError('SqliteEngine requires { directoriesByHandle: (handle) => dirs }');
        }
        this.kind = 'sqlite';
        this._directoriesByHandle = directoriesByHandle;
        this._dbs = new Map();
        // Per-handle async tail. `withTransaction` chains onto the previous
        // promise for the same handle, so two parallel HTTP requests on the
        // same user's DB don't both run `BEGIN IMMEDIATE` and trip
        // "cannot start a transaction within a transaction". better-sqlite3
        // is synchronous per-call but `withTransaction` accepts async work,
        // which the language alone can't serialize.
        this._txTail = new Map();
        this._activeChatBackups = new Map();
        this._chatBackupBlocks = new Map();
        this._chatBackupRevisions = new Map();
    }

    _dbFor(handle) {
        if (this._dbs.has(handle)) return this._dbs.get(handle);
        const root = this._directoriesByHandle(handle).root;
        fs.mkdirSync(root, { recursive: true });
        const dbPath = path.join(root, 'luker-storage.sqlite');
        const db = new Database(dbPath);
        db.pragma('journal_mode = WAL');
        db.pragma('synchronous = NORMAL');
        db.pragma('foreign_keys = ON');
        initSchema(db);
        this._dbs.set(handle, db);
        return db;
    }

    async ping(handle) {
        // Sqlite is per-handle: each user has their own DB file, opened lazily.
        // A transport-level ping with no handle (e.g. the public
        // /api/storage/health probe) has no global DB to query, so treat
        // it as a no-op — the SqliteEngine instance existing is itself the
        // "engine is loaded" signal. Per-handle pings still verify SELECT 1.
        if (handle === undefined || handle === null) return;
        const db = this._dbFor(handle);
        db.prepare('SELECT 1').get();
    }

    getSchemaVersion() {
        return CURRENT_SCHEMA_VERSION;
    }

    async inspectMigrationTarget({ handles, dataRoot }) {
        const files = new Map(handles.map(handle => [handle, path.join(this._directoriesByHandle(handle).root, SQLITE_FILENAME)]));
        for (const entry of await fsPromises.readdir(dataRoot, { withFileTypes: true })) {
            if (entry.isDirectory() && /^[a-z0-9-]+$/i.test(entry.name) && !files.has(entry.name)) {
                files.set(entry.name, path.join(dataRoot, entry.name, SQLITE_FILENAME));
            }
        }
        const users = [];
        for (const [handle, file] of files) {
            const db = await openExistingDatabase(file);
            if (!db) continue;
            try {
                db.exec('BEGIN');
                const schemaVersion = db.pragma('user_version', { simple: true });
                const existing = new Set(db.prepare('SELECT name FROM sqlite_schema WHERE type=?').all('table').map(row => row.name));
                const tables = DUMP_TABLES.filter(table => existing.has(table.name));
                if (tables.length > 0 && (schemaVersion < 1 || schemaVersion > CURRENT_SCHEMA_VERSION)) {
                    throw new Error(`Unsupported existing SQLite schema version ${schemaVersion}`);
                }
                const query = (sql, args) => db.prepare(sql).all(...args);
                const [account] = await collectTargetRows(query, tables, () => handle);
                if (account) users.push({ ...account, schemaVersion, revision: [await fileRevision(file), await fileRevision(`${file}-wal`)] });
            } finally {
                db.close();
            }
        }
        return { identity: path.resolve(dataRoot), users };
    }

    withStorageInspection(handle, inspect) {
        return this._enqueue(handle, async () => {
            const existing = this._dbs.get(handle);
            const dbPath = path.join(this._directoriesByHandle(handle).root, 'luker-storage.sqlite');
            if (!existing) {
                try { await fsPromises.stat(dbPath); } catch (error) {
                    if (error.code === 'ENOENT') return null;
                    throw error;
                }
            }
            const db = existing ?? new Database(dbPath, { readonly: true, fileMustExist: true });
            try {
                const version = db.pragma('user_version', { simple: true });
                if (version !== 1 && version !== CURRENT_SCHEMA_VERSION) throw new Error(`Unsupported SQLite schema version ${version}`);
                const query = (sql, args) => db.prepare(sql).all(...args);
                return await inspect(createSqlStorageInspection(query, 'sqlite', { legacySchema: version === 1 }));
            } finally {
                if (!existing) db.close();
            }
        });
    }

    countLegacyChats(handle) {
        const databasePath = path.join(this._directoriesByHandle(handle).root, 'luker-storage.sqlite');
        if (!fs.existsSync(databasePath)) return 0;
        const existing = this._dbs.get(handle);
        const db = existing ?? new Database(databasePath, { readonly: true, fileMustExist: true });
        try {
            const version = db.pragma('user_version', { simple: true });
            if (version === 1) return db.prepare('SELECT count(*) AS count FROM chats').get().count;
            if (version !== CURRENT_SCHEMA_VERSION) throw new Error(`Unsupported SQLite schema version ${version}`);
            return db.prepare('SELECT count(*) AS count FROM chats WHERE message_storage=0').get().count;
        } finally {
            if (!existing) db.close();
        }
    }

    convertLegacyChats(handle, backupPath, onProgress) {
        return this._enqueue(handle, async () => {
            const databasePath = this._dbFor(handle).name;
            const worker = new Worker(new URL('./sqlite-chat-conversion-worker.js', import.meta.url), {
                workerData: { databasePath, backupPath },
                execArgv: [],
            });
            return new Promise((resolve, reject) => {
                let result;
                let failure;
                worker.on('message', message => {
                    if (message.result) result = message.result;
                    else onProgress?.(message);
                });
                worker.once('error', error => { failure = error; });
                worker.once('exit', code => {
                    if (code === 0 && result) resolve(result);
                    else reject(failure ?? new Error(`SQLite conversion worker exited with code ${code}`));
                });
            });
        });
    }

    createRowChatBackupWriter(key) {
        const { handle } = key;
        const revision = this._chatBackupRevisions.get(handle);
        if (this._chatBackupBlocks.has(handle)) return async () => false;
        return file => this._writeRowChatBackup(key, file, revision);
    }

    async _writeRowChatBackup(key, file, revision) {
        const { handle } = key;
        const root = this._directoriesByHandle(handle).root;
        const release = await acquireReader(root);
        const temporaryFile = `${file}.${randomUUID()}.tmp`;
        try {
            if (this._chatBackupBlocks.has(handle) || this._chatBackupRevisions.get(handle) !== revision) return false;
            const worker = new Worker(new URL('./sqlite-chat-backup-worker.js', import.meta.url), {
                workerData: { databasePath: path.join(root, 'luker-storage.sqlite'), key, file, temporaryFile },
                execArgv: [],
            });
            const done = new Promise((resolve, reject) => {
                let exported;
                let failure;
                worker.once('message', result => { exported = result.exported; });
                worker.once('error', error => { failure = error; });
                worker.once('exit', code => {
                    if (code === 0 && typeof exported === 'boolean') resolve(exported);
                    else reject(failure ?? new Error(`SQLite chat backup worker exited with code ${code}`));
                });
            });
            const active = this._activeChatBackups.get(handle) ?? new Set();
            this._activeChatBackups.set(handle, active);
            active.add(done);
            try {
                return await done;
            } finally {
                active.delete(done);
                if (active.size === 0) this._activeChatBackups.delete(handle);
            }
        } catch (err) {
            await fsPromises.rm(temporaryFile, { force: true }).catch(() => {});
            throw err;
        } finally {
            release();
        }
    }

    async _withoutChatBackups(handle, fn) {
        this._chatBackupRevisions.set(handle, (this._chatBackupRevisions.get(handle) ?? 0) + 1);
        this._chatBackupBlocks.set(handle, (this._chatBackupBlocks.get(handle) ?? 0) + 1);
        try {
            await Promise.allSettled(this._activeChatBackups.get(handle) ?? []);
            return await fn();
        } finally {
            const count = this._chatBackupBlocks.get(handle) - 1;
            if (count === 0) this._chatBackupBlocks.delete(handle);
            else this._chatBackupBlocks.set(handle, count);
        }
    }

    /**
     * No-op for "engine row removal" per design spec §4.1 / §5.3 — every byte
     * of a sqlite user's data lives in `dirs.root/luker-storage.sqlite`, and
     * the admin `/delete` handler's `purge=true` branch is the single,
     * explicit owner of removing the user dir (which sweeps the .sqlite file
     * with it). `deleteUser` runs unconditionally and must therefore preserve
     * the file when the admin chose `purge=false`.
     *
     * We DO still close + evict the cached `Database` handle here so a
     * subsequent `purge=true` `fs.rm(dirs.root)` doesn't race an open file
     * descriptor (Windows refuses to delete in-use files; *nix would leave a
     * dangling unlinked inode). Idempotent — missing handle is a no-op.
     * @param {string} handle
     */
    async deleteUser(handle) {
        await this._withoutChatBackups(handle, () => this.closeHandle(handle));
    }

    /**
     * sqlite returns a binary stream of the per-user .sqlite
     * file. Uses better-sqlite3's online backup API for crash-consistency
     * under concurrent writes (`db.backup(tmpPath)` is preferable to a raw
     * `fs.createReadStream` on the live file, which could capture a half-baked
     * page mid-write). The backup is written to `os.tmpdir()` first, then
     * streamed; the temp file is unlinked when the stream closes (success or
     * error).
     * @param {string} handle
     * @returns {Promise<import('node:stream').Readable>}
     */
    async dumpUser(handle, { existingOnly = false } = {}) {
        const db = existingOnly
            ? await openExistingDatabase(path.join(this._directoriesByHandle(handle).root, SQLITE_FILENAME))
            : this._dbFor(handle);
        if (!db) throw new Error('The target SQLite database disappeared before backup');
        const tmpPath = path.join(os.tmpdir(), `luker-dump-${randomBytes(8).toString('hex')}.sqlite`);
        try {
            await db.backup(tmpPath);
        } catch (error) {
            await fsPromises.rm(tmpPath, { force: true }).catch(() => {});
            throw error;
        } finally {
            if (existingOnly) db.close();
        }
        const stream = fs.createReadStream(tmpPath);
        const cleanup = () => {
            fsPromises.rm(tmpPath, { force: true }).catch(() => { /* best-effort */ });
        };
        stream.on('close', cleanup);
        stream.on('error', cleanup);
        return stream;
    }

    /**
     * sqlite restore writes the incoming bytes into
     * `dirs.root/luker-storage.sqlite`. Closes + evicts the cached `Database`
     * handle first so the rename doesn't race an open handle (Windows refuses
     * to replace open files; *nix would leave readers on a dangling inode).
     * Writes to a temp file first then `fs.rename`s atomically over the final
     * path — a partial write or a crash mid-stream leaves the previous DB
     * intact. The next `_dbFor(handle)` call re-opens the new file and runs
     * `initSchema` to bring any older dump schema forward.
     * @param {string} handle
     * @param {import('node:stream').Readable} stream
     */
    async restoreUser(handle, stream) {
        await this._withoutChatBackups(handle, () => this._restoreUser(handle, stream));
    }

    async _restoreUser(handle, stream) {
        const existing = this._dbs.get(handle);
        if (existing) {
            try { existing.close(); } catch { /* best-effort */ }
            this._dbs.delete(handle);
            this._txTail.delete(handle);
        }
        const dirs = this._directoriesByHandle(handle);
        const finalPath = path.join(dirs.root, 'luker-storage.sqlite');
        const tmpPath = path.join(os.tmpdir(), `luker-restore-${randomBytes(8).toString('hex')}.sqlite`);
        try {
            await new Promise((resolve, reject) => {
                const write = fs.createWriteStream(tmpPath);
                stream.on('error', reject);
                write.on('error', reject);
                write.on('finish', resolve);
                stream.pipe(write);
            });
            // Ensure the parent dir exists — restore can run before any other
            // write has materialized the per-user directory.
            await fsPromises.mkdir(dirs.root, { recursive: true });
            await fsPromises.rename(tmpPath, finalPath);
        } catch (err) {
            await fsPromises.rm(tmpPath, { force: true }).catch(() => { /* best-effort */ });
            throw err;
        }
    }

    _enqueue(handle, fn) {
        // Conversion shares the queue so the main thread never attempts
        // BEGIN IMMEDIATE while its own worker is holding the database lock.
        const prev = this._txTail.get(handle) || Promise.resolve();
        const run = prev.then(fn);
        this._txTail.set(handle, run.catch(() => {}));
        return run;
    }

    withTransaction(handle, fn) {
        return this._enqueue(handle, async () => {
            const db = this._dbFor(handle);
            const tx = new SqliteTransaction({ db, handle, directoriesByHandle: this._directoriesByHandle });
            // better-sqlite3 `db.transaction()` only wraps sync functions; we need to
            // await an async closure, so drive BEGIN/COMMIT/ROLLBACK manually.
            db.exec('BEGIN IMMEDIATE');
            try {
                const result = await fn(tx);
                db.exec('COMMIT');
                return result;
            } catch (err) {
                try { db.exec('ROLLBACK'); } catch { /* engine may already have rolled back */ }
                throw err;
            }
        });
    }

    close() {
        for (const db of this._dbs.values()) {
            db.close();
        }
        this._dbs.clear();
        this._txTail.clear();
    }

    /**
     * Drop the cached connection for a single handle. Subsequent storage
     * calls for that handle go through `_dbFor`, which lazily reopens
     * against whatever DB file is on disk at that time.
     *
     * After a caller swaps in a fresh `luker-storage.sqlite` by rename,
     * better-sqlite3's cached handle pins the OLD (now unlinked)
     * inode and silently returns stale data, so the caller MUST drop it before
     * the next read or write. Per-handle (rather than `close()`)
     * preserves any other user's connection in the same process.
     *
     * Concurrency: a caller that swaps the DB file must hold
     * the sync write gate's writer side across the swap and this call.
     * Every endpoint that writes synced data waits for a reader slot while
     * the writer is held, so no app write reaches the cached connection
     * between the swap and `closeHandle` and lands on the old inode.
     *
     * Idempotent: a handle with no cached connection is a no-op. Safe to
     * call multiple times in sequence.
     *
     * @param {string} handle
     */
    closeHandle(handle) {
        const db = this._dbs.get(handle);
        if (db) {
            db.close();
            this._dbs.delete(handle);
        }
        // Drop the per-handle tx tail too; any in-flight transaction
        // should already be drained by the caller's serialization, and a
        // dangling tail would keep the chained promise pinned in memory.
        this._txTail.delete(handle);
    }
}
