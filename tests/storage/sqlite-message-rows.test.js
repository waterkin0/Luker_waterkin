import assert from 'node:assert/strict';
import { spawnSync } from 'node:child_process';
import fs from 'node:fs';
import os from 'node:os';
import path from 'node:path';
import { fileURLToPath } from 'node:url';
import Database from 'better-sqlite3';
import { SqliteEngine } from '../../src/storage/engines/sqlite-engine.js';
import { getChatRepo, getStorageEngine, initStorage } from '../../src/storage/index.js';
import { ChatRepo } from '../../src/storage/repositories/chat-repo.js';

const initialSchema = fs.readFileSync(new URL('../../src/storage/engines/migrations/sqlite/0001-initial.sql', import.meta.url), 'utf8');
const converter = fileURLToPath(new URL('../../scripts/convert-sqlite-chats.js', import.meta.url));
const header = { chat_metadata: { integrity: 'old', custom: true } };
const body = [{ mes: '你好', swipes: ['a\0b'], extra: { gen_id: 'a\0b' } }, { mes: 'second' }];

function temp() {
    const root = fs.mkdtempSync(path.join(os.tmpdir(), 'luker-message-rows-'));
    return { root, file: path.join(root, 'luker-storage.sqlite'), clean: () => fs.rmSync(root, { recursive: true }) };
}

function seedV1(file) {
    const db = new Database(file);
    db.pragma('journal_mode = WAL');
    db.pragma('wal_autocheckpoint = 0');
    db.pragma('foreign_keys = ON');
    db.exec(initialSchema);
    db.pragma('user_version = 1');
    const insert = db.prepare('INSERT INTO chats (handle, char_dir, name, is_group, group_id, doc, updated_at, created_at) VALUES (?, ?, ?, ?, ?, ?, 91, 42)');
    insert.run('u', 'Alice', 'legacy', 0, '', JSON.stringify({ header, body }));
    insert.run('u', '', 'group', 1, 'group', JSON.stringify({ header, body: [true, null, 7, 'a\0b', ...body] }));
    insert.run('u', 'Alice', 'empty', 0, '', JSON.stringify({ header, body: [] }));
    db.prepare('INSERT INTO chat_states VALUES (?, ?, ?, ?, ?, ?, ?)').run('u', 'Alice', 'legacy', 0, '', 'plugin', '{"enabled":true}');
    db.prepare('INSERT INTO settings VALUES (?, ?, ?)').run('u', '{"otherData":true}', 42);
    return db;
}

test('schema upgrade keeps legacy chats while new chats append and patch individual rows', async () => {
    const env = temp();
    seedV1(env.file).close();
    const engine = new SqliteEngine({ directoriesByHandle: () => ({ root: env.root }) });
    const repo = new ChatRepo({ engine });
    try {
        const original = await repo.get('u', 'Alice', 'legacy');
        assert.deepEqual(original.body, body);
        await repo.append('u', 'Alice', 'legacy', [{ mes: 'old format' }], original.integrity);
        await repo.renameCharDir('u', 'Alice', 'Renamed');
        await repo.rename('u', 'Renamed', 'legacy', 'old');
        const db = engine._dbs.get('u');
        const legacy = db.prepare("SELECT doc, message_storage FROM chats WHERE name='old'").get();
        assert.equal(legacy.message_storage, 0);
        assert.equal(JSON.parse(legacy.doc).body.length, 3);
        assert.deepEqual(await repo.getState('u', 'Renamed', 'old', 'plugin'), { enabled: true });

        const group = { isGroup: true, groupId: 'new' };
        const open = await repo.save('u', '', 'new', header, body, null, group);
        const parent = db.prepare("SELECT doc, message_storage FROM chats WHERE name='new'").get();
        assert.equal(parent.message_storage, 1);
        assert.deepEqual(JSON.parse(parent.doc).body, []);
        db.exec(`CREATE TEMP TABLE writes (op TEXT, position INTEGER);
            CREATE TEMP TRIGGER row_insert AFTER INSERT ON chat_messages BEGIN INSERT INTO writes VALUES ('insert', new.position); END;
            CREATE TEMP TRIGGER row_update AFTER UPDATE ON chat_messages BEGIN INSERT INTO writes VALUES ('update', new.position); END;
            CREATE TEMP TRIGGER row_delete AFTER DELETE ON chat_messages BEGIN INSERT INTO writes VALUES ('delete', old.position); END;`);
        const attempts = await Promise.allSettled([
            repo.append('u', '', 'new', [{ extra: { gen_id: 'a\0b' } }, { mes: 'added' }], open.integrity, group),
            repo.append('u', '', 'new', [{ mes: 'loses conflict' }], open.integrity, group),
        ]);
        assert.equal(attempts[0].value.accepted, 1);
        assert.equal(attempts[1].reason.code, 'integrity_mismatch');
        const integrity = attempts[0].value.integrity;
        await repo.patch('u', '', 'new', [{ op: 'replace', path: '/body/0/mes', value: 'edited 🦌' }], integrity, group);
        await repo.updateChatMetadata('u', '', 'new', { another: true }, null, group);
        assert.deepEqual(Array.from(db.prepare('SELECT * FROM writes').iterate(), row => ({ ...row })), [
            { op: 'insert', position: 2 }, { op: 'update', position: 0 },
        ]);
        const current = await repo.get('u', '', 'new', group);
        await assert.rejects(repo.patch('u', '', 'new', [
            { op: 'replace', path: '/body/0/mes', value: 'would be rolled back' },
            { op: 'test', path: '/body/1/mes', value: 'wrong' },
        ], current.integrity, group), { code: 'patch_test_failed' });
        assert.deepEqual(await repo.get('u', '', 'new', group), current);
        await repo.patch('u', '', 'new', [{ op: 'remove', path: '/body/1' }], current.integrity, group);
        const { lastMessage, messageCount, byteSize } = await repo.getInfo('u', '', 'new', group);
        const shortened = await repo.get('u', '', 'new', group);
        assert.deepEqual(lastMessage, { mes: 'added' });
        assert.equal(messageCount, 2);
        assert.equal(byteSize, Buffer.byteLength([shortened.header, ...shortened.body].map(doc => JSON.stringify(doc)).join('\n')));
        await repo.rename('u', '', 'new', 'moved', group);
        assert.deepEqual((await repo.get('u', '', 'moved', { isGroup: true })).body, shortened.body);
        await repo.delete('u', '', 'moved', { isGroup: true });
        assert.equal(db.prepare('SELECT count(*) AS count FROM chat_messages').get().count, 0);
    } finally {
        engine.close();
        env.clean();
    }
});

test('converter includes WAL data, preserves chat values, and rejects invalid or occupied output', () => {
    const env = temp();
    const source = seedV1(env.file);
    const output = path.join(env.root, 'converted.sqlite');
    const run = (...args) => spawnSync(process.execPath, [converter, ...args], { encoding: 'utf8' });
    try {
        assert.ok(fs.statSync(`${env.file}-wal`).size > 0);
        const dryRun = run('--source', env.file, '--dry-run');
        assert.equal(dryRun.status, 0, dryRun.stderr);
        assert.deepEqual(JSON.parse(dryRun.stdout), { version: 1, pending: 3, converted: 0, invalid: 0 });
        const conversion = run('--source', env.file, '--output', output);
        assert.equal(conversion.status, 0, conversion.stderr);
        assert.equal(source.pragma('user_version', { simple: true }), 1);
        const target = new Database(output, { readonly: true, fileMustExist: true });
        try {
            assert.equal(target.pragma('user_version', { simple: true }), 3);
            const parents = target.prepare('SELECT integrity, updated_at, created_at, message_storage FROM chats ORDER BY name');
            assert.deepEqual(Array.from(parents.iterate(), row => ({ ...row })),
                Array.from({ length: 3 }, () => ({ integrity: 'old', updated_at: 91, created_at: 42, message_storage: 1 })));
            const grouped = target.prepare("SELECT doc FROM chat_messages WHERE name='group' ORDER BY position");
            assert.deepEqual(Array.from(grouped.iterate(), row => JSON.parse(row.doc)),
                [true, null, 7, 'a\0b', ...body]);
            assert.equal(target.prepare('SELECT doc FROM chat_states').get().doc, '{"enabled":true}');
            assert.equal(target.prepare('SELECT doc FROM settings').get().doc, '{"otherData":true}');
        } finally {
            target.close();
        }
        const alreadyConverted = run('--source', output, '--dry-run');
        assert.deepEqual(JSON.parse(alreadyConverted.stdout), { version: 3, pending: 0, converted: 3, invalid: 0 });
        assert.notEqual(run('--source', env.file, '--output', output).status, 0);
        source.prepare("UPDATE chats SET doc='null' WHERE name='legacy'").run();
        const badOutput = path.join(env.root, 'invalid.sqlite');
        assert.notEqual(run('--source', env.file, '--output', badOutput).status, 0);
        assert.equal(fs.existsSync(badOutput), false);
    } finally {
        source.close();
        env.clean();
    }
});

test('online SQLite conversion retains a backup and rolls back the account on failure', async () => {
    const env = temp();
    seedV1(env.file).close();
    const engine = new SqliteEngine({ directoriesByHandle: () => ({ root: env.root }) });
    try {
        assert.equal(engine.countLegacyChats('u'), 3);
        await engine.ping('u');
        const db = engine._dbs.get('u');
        db.exec(`CREATE TRIGGER reject_second_conversion BEFORE UPDATE OF message_storage ON chats
            WHEN OLD.name='group' AND NEW.message_storage=1 BEGIN SELECT RAISE(ABORT, 'conversion failure'); END`);
        const failedBackup = path.join(env.root, 'failed-attempt.sqlite');
        await assert.rejects(engine.convertLegacyChats('u', failedBackup), error => error.code === 'SQLITE_CONSTRAINT_TRIGGER');
        assert.equal(engine.countLegacyChats('u'), 3);
        assert.equal(db.prepare('SELECT count(*) AS count FROM chat_messages').get().count, 0);
        assert.ok(fs.existsSync(failedBackup));

        db.exec('DROP TRIGGER reject_second_conversion');
        const backupPath = path.join(env.root, 'before-conversion.sqlite');
        const conversion = engine.convertLegacyChats('u', backupPath);
        const queuedRead = new ChatRepo({ engine }).get('u', 'Alice', 'legacy');
        const result = await conversion;
        assert.equal(result.chats, 3);
        assert.equal(engine.countLegacyChats('u'), 0);
        assert.deepEqual((await queuedRead).body, body);
        const backup = new Database(backupPath, { readonly: true, fileMustExist: true });
        try {
            assert.equal(backup.prepare('SELECT count(*) AS count FROM chats WHERE message_storage=0').get().count, 3);
            assert.equal(backup.prepare('SELECT count(*) AS count FROM chat_messages').get().count, 0);
        } finally {
            backup.close();
        }
    } finally {
        engine.close();
        env.clean();
    }
});

test('SQLite chat HTTP handlers preserve JSON responses and use line based backups', async () => {
    const env = temp();
    const directories = Object.fromEntries(['chats', 'groupChats', 'groups', 'characters', 'backups'].map(name => [name, path.join(env.root, name)]));
    directories.root = env.root;
    for (const dir of Object.values(directories)) fs.mkdirSync(dir, { recursive: true });
    const { router } = await import('../../src/endpoints/chats.js');
    const { appendMessages } = await import('../../src/chats/service.js');
    const { flushChatBackups } = await import('../../src/chats/backups.js');
    await initStorage({ mode: 'sqlite', directoriesByHandle: () => directories });
    const repo = getChatRepo();
    function call(route, payload) {
        const handler = router.stack.find(layer => layer.route?.path === route && layer.route.methods.post).route.stack.at(-1).handle;
        const request = { user: { profile: { handle: 'u' }, directories }, headers: {}, body: payload };
        const response = {
            statusCode: 200, setHeader() {},
            status(code) { this.statusCode = code; return this; },
            send(data) { return { code: this.statusCode, data }; },
            json(data) { return this.send(data); },
            sendStatus(code) { return this.status(code).send(); },
        };
        return handler(request, response);
    }
    try {
        const target = { avatar_url: 'Alice.png', file_name: 'chat' };
        const { data: initial } = await call('/append', { ...target, messages: [{ mes: 'first' }] });
        assert.equal(initial.created, true);
        const { code, data: patch } = await call('/patch', { ...target, integrity: initial.integrity, operations: [
            { op: 'replace', path: '/0/mes', value: 'updated' },
            { op: 'add', path: '/0/swipes', value: ['x', 'y'] },
        ] });
        assert.equal(code, 200);
        assert.equal(patch.total_messages, 1);
        const stale = await call('/append', { ...target, messages: [{ mes: 'stale' }], integrity: initial.integrity });
        assert.equal(stale.code, 409);
        assert.equal(stale.data.current_integrity, patch.integrity);
        const metadata = await call('/meta/patch', { ...target, operations: [{ op: 'add', path: '/flag', value: true }] });
        assert.equal(metadata.code, 200);
        const fetched = await call('/get', target);
        assert.equal(fetched.data[0].chat_metadata.flag, true);
        assert.deepEqual(fetched.data.slice(1), [{ mes: 'updated', swipes: ['x', 'y'] }]);
        const exported = await call('/export', { avatar_url: target.avatar_url, file: target.file_name, exportfilename: 'export.jsonl', is_group: false, format: 'jsonl' });
        assert.deepEqual(exported.data.trimEnd().split('\n').map(line => JSON.parse(line)), fetched.data);
        await flushChatBackups(directories.backups);
        const backups = fs.readdirSync(directories.backups);
        const backup = backups.find(file => file.toLowerCase().startsWith('chat_alice_'));
        assert.ok(backup, JSON.stringify(backups));
        assert.ok(backups.some(file => file.toLowerCase().startsWith('chat_alice_')
            && JSON.parse(fs.readFileSync(path.join(directories.backups, file), 'utf8').split('\n')[1]).mes === 'updated'));

        const group = { isGroup: true, groupId: 'g' };
        const generated = await appendMessages({ handle: 'u', directories }, { isGroup: true, id: 'g' },
            { messages: [{ mes: 'generated' }] });
        assert.equal(generated.appended, 1);
        const groupPatch = await call('/group/patch', { id: 'g', integrity: generated.integrity, operations: [
            { op: 'replace', path: '/body/0/mes', value: 'group edit' },
        ] });
        assert.equal(groupPatch.code, 200);
        assert.deepEqual((await repo.get('u', '', 'g', group)).body, [{ mes: 'group edit' }]);
    } finally {
        await flushChatBackups(directories.backups);
        getStorageEngine().close();
        env.clean();
    }
});
