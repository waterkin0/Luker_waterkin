import fs from 'node:fs/promises';
import os from 'node:os';
import path from 'node:path';
import { Readable } from 'node:stream';
import Database from 'better-sqlite3';
import storage from 'node-persist';
import { router } from '../../../src/endpoints/users-admin.js';
import { DEFAULT_USER } from '../../../src/constants.js';
import { getStorageEngine, initStorage } from '../../../src/storage/index.js';
import { getUserDirectories, initUserStorage, toKey } from '../../../src/users.js';
import { ChatRepo } from '../../../src/storage/repositories/chat-repo.js';
import { SettingsRepo } from '../../../src/storage/repositories/settings-repo.js';
import { openEngineDumpStream } from '../../../src/storage/migration/engine-dump-stream.js';
import { previewMigrationTarget, protectMigrationTarget, requireTargetConfirmation } from '../../../src/storage/migration/target-protection.js';
import { CONTRACT_HARNESSES, makeTempSqliteEngineHarness } from '../harness/contract-harness.js';

const body = [{ mes: 'previous data 😀' }];
const state = { cursor: 12 };
const settings = { username: 'original target' };
const header = { chat_metadata: { integrity: 'old-target' } };

async function seedV1(harness, handle = harness.handle, file = path.join(harness.dirs.root, 'luker-storage.sqlite')) {
    const { engine, kind } = harness;
    const ddl = await fs.readFile(new URL(`../../../src/storage/engines/migrations/${kind}/0001-initial.sql`, import.meta.url), 'utf8');
    const statements = [
        ['INSERT INTO settings (handle, doc, updated_at) VALUES (?, ?, 1)', [handle, JSON.stringify(settings)]],
        ['INSERT INTO chats (handle, char_dir, name, is_group, group_id, doc, updated_at, created_at) VALUES (?, ?, ?, 0, ?, ?, 1, 1)', [handle, 'Alice', 'base', '', JSON.stringify({ header, body })]],
        ['INSERT INTO chat_states (handle, char_dir, name, is_group, group_id, namespace, doc) VALUES (?, ?, ?, 0, ?, ?, ?)', [handle, 'Alice', 'base', '', 'plugin', JSON.stringify(state)]],
    ];
    if (kind === 'sqlite') {
        await fs.mkdir(path.dirname(file), { recursive: true });
        const db = new Database(file);
        try {
            db.exec(ddl);
            db.pragma('user_version = 1');
            for (const [sql, args] of statements) db.prepare(sql).run(...args);
        } finally { db.close(); }
    } else if (kind === 'mysql') {
        for (const statement of ddl.split(/;\s*\n/).filter(s => s.trim())) await engine._pool.query(statement);
        for (const [sql, args] of statements) await engine._pool.execute(sql, args);
    } else {
        await engine._pool.query(ddl);
        for (const [sql, args] of statements) {
            let index = 0;
            await engine._pool.query(sql.replaceAll('?', () => `$${++index}`), args);
        }
    }
}

describe.each(CONTRACT_HARNESSES.filter(({ name }) => name !== 'FsEngine'))('target protection on $name', ({ make }) => {
    let harness;
    beforeEach(async () => { harness = await make(); });
    afterEach(async () => { await harness?.cleanup(); });

    test('empty preview is read-only and legacy data can be backed up and restored', async () => {
        const { engine, handle, dataRoot, backupRoot } = harness;
        const options = { engine, dataRoot, backupRoot, handles: [handle], fingerprint: engine.kind };
        const empty = await previewMigrationTarget(options);
        expect(empty).toMatchObject({ hasData: false, affected: [], otherAccountCount: 0 });
        expect(await protectMigrationTarget(options, empty)).toBeNull();
        await seedV1(harness);
        const preview = await previewMigrationTarget(options);
        expect(preview).toMatchObject({ hasData: true, affected: [{ handle, schemaVersion: 1 }] });
        expect(() => requireTargetConfirmation(preview, null)).toThrow(expect.objectContaining({ code: 'target_confirmation_required' }));
        expect(() => requireTargetConfirmation(preview, { token: empty.token, action: 'proceed' })).toThrow(expect.objectContaining({ code: 'target_changed' }));
        const backup = await protectMigrationTarget(options, preview, { token: preview.token, action: 'backup' });
        expect(backup.accounts).toEqual([expect.objectContaining({ handle, schemaVersion: 1, sha256: expect.stringMatching(/^[0-9a-f]{64}$/) })]);
        const afterBackup = await previewMigrationTarget(options);
        expect(afterBackup.token).toBe(preview.token);
        expect(afterBackup.affected[0].schemaVersion).toBe(1);

        const chat = new ChatRepo({ engine });
        const prefs = new SettingsRepo({ engine });
        await prefs.save(handle, { username: 'migrated' });
        await chat.save(handle, 'Alice', 'base', header, [{ mes: 'migrated' }]);
        await chat.save(handle, 'Alice', 'new-format', header, body);
        await chat.setState(handle, 'Alice', 'base', 'plugin', { cursor: 0 });
        const changed = await previewMigrationTarget(options);
        expect(changed.token).not.toBe(preview.token);
        const rowBackup = await protectMigrationTarget(options, changed, { token: changed.token, action: 'backup' });
        expect(rowBackup.accounts[0].schemaVersion).toBe(3);
        const dump = await openEngineDumpStream(path.join(backup.directory, backup.accounts[0].file));
        await engine.restoreUser(handle, dump);
        await expect(prefs.get(handle)).resolves.toEqual(settings);
        await expect(chat.get(handle, 'Alice', 'base')).resolves.toMatchObject({ body, integrity: 'old-target' });
        await expect(chat.getState(handle, 'Alice', 'base', 'plugin')).resolves.toEqual(state);
        const rowDump = await openEngineDumpStream(path.join(rowBackup.directory, rowBackup.accounts[0].file));
        await engine.restoreUser(handle, rowDump);
        await expect(chat.get(handle, 'Alice', 'new-format')).resolves.toMatchObject({ body });
    });
});

test('other SQLite accounts are reported separately and preview leaves missing databases absent', async () => {
    const harness = await makeTempSqliteEngineHarness();
    try {
        const options = { ...harness, handles: [harness.handle], fingerprint: 'sqlite' };
        const file = path.join(harness.dirs.root, 'luker-storage.sqlite');
        expect((await previewMigrationTarget(options)).hasData).toBe(false);
        await expect(fs.stat(file)).rejects.toMatchObject({ code: 'ENOENT' });
        await seedV1(harness, 'other', path.join(harness.dataRoot, 'other', 'luker-storage.sqlite'));
        const preview = await previewMigrationTarget(options);
        expect(preview).toMatchObject({ hasData: true, affected: [], otherAccountCount: 1 });
        await expect(protectMigrationTarget(options, preview, { token: preview.token, action: 'backup' })).resolves.toBeNull();
    } finally { await harness.cleanup(); }
});

test('failed target inspection and interrupted writes fail closed', async () => {
    const backupRoot = await fs.mkdtemp(path.join(os.tmpdir(), 'luker-target-failure-'));
    const engine = { kind: 'mysql', inspectMigrationTarget: () => Promise.reject(new Error('connection details')), dumpUser: () => null };
    const options = { engine, handles: ['account'], backupRoot, fingerprint: 'mysql' };
    try {
        await expect(previewMigrationTarget(options)).rejects.toMatchObject({ code: 'target_inspection_failed', status: 503 });
        engine.inspectMigrationTarget = () => ({ identity: 'target', schemaVersion: 1, users: [
            { handle: 'account', tables: [{ table: 'chats', owner: 'account', count: 1 }] },
        ] });
        engine.dumpUser = () => Readable.from((async function* () { yield Buffer.from('prefix'); throw new Error('lost connection'); })());
        const preview = await previewMigrationTarget(options);
        await expect(protectMigrationTarget(options, preview, { token: preview.token, action: 'backup' })).rejects.toMatchObject({ code: 'target_backup_failed', status: 500 });
        const directories = await fs.readdir(path.join(backupRoot, 'targets'));
        expect(directories).toHaveLength(1);
        const artifacts = await fs.readdir(path.join(backupRoot, 'targets', directories[0]));
        expect(artifacts).not.toContain('target-backup.json');
    } finally { await fs.rm(backupRoot, { recursive: true, force: true }); }
});

function callAdmin(route, body) {
    const handler = router.stack.find(layer => layer.route?.path === route).route.stack.at(-1).handle;
    const response = {
        statusCode: 200,
        status(code) { this.statusCode = code; return this; },
        send(data) { this.data = data; return this; },
        json(data) { return this.send(data); },
    };
    return Promise.resolve(handler({ body }, response)).then(() => response);
}

test('admin blocks an occupied target until confirmation and reuses the saved backup on resume', async () => {
    const harness = await makeTempSqliteEngineHarness();
    const previousRoot = globalThis.DATA_ROOT;
    const request = { targetMode: 'sqlite' };
    try {
        globalThis.DATA_ROOT = harness.dataRoot;
        await initUserStorage(harness.dataRoot);
        await storage.removeItem(toKey(DEFAULT_USER.handle));
        await storage.setItem(toKey(harness.handle), { ...DEFAULT_USER, handle: harness.handle });
        await initStorage({ mode: 'fs', directoriesByHandle: getUserDirectories });
        const empty = await callAdmin('/storage/migrate/preflight', request);
        expect(empty.data.target.hasData).toBe(false);
        await seedV1(harness);

        const occupied = await callAdmin('/storage/migrate', request);
        expect(occupied).toMatchObject({ statusCode: 409, data: { error: 'target_confirmation_required' } });
        const stale = await callAdmin('/storage/migrate', { ...request, targetConfirmation: { token: empty.data.target.token, action: 'proceed' } });
        expect(stale).toMatchObject({ statusCode: 409, data: { error: 'target_changed' } });
        expect((await callAdmin('/storage/status', {})).data.state).toBeNull();

        getStorageEngine().withTransaction = async () => { throw new Error('simulated source read failure after backup'); };
        const confirmation = { token: occupied.data.target.token, action: 'backup' };
        const attempt = await callAdmin('/storage/migrate', { ...request, targetConfirmation: confirmation });
        expect(attempt).toMatchObject({ statusCode: 500, data: { targetBackupPath: expect.any(String) } });
        const resumePreview = await callAdmin('/storage/migrate/preflight', request);
        expect(resumePreview.data).toMatchObject({ resuming: true, targetBackupPath: attempt.data.targetBackupPath });
        const retried = await callAdmin('/storage/migrate', request);
        expect(retried).toMatchObject({ statusCode: 500, data: { targetBackupPath: attempt.data.targetBackupPath } });
        expect(await fs.readdir(path.join(harness.backupRoot, 'targets'))).toHaveLength(1);
    } finally {
        await callAdmin('/storage/migrate/reset', {});
        globalThis.DATA_ROOT = previousRoot;
        await harness.cleanup();
    }
});
