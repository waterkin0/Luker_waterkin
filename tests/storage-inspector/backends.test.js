import fs from 'node:fs/promises';
import os from 'node:os';
import path from 'node:path';
import Database from 'better-sqlite3';
import { SqliteEngine } from '../../src/storage/engines/sqlite-engine.js';
import { postgresChatQuery } from '../../src/storage/engines/sql-chat-messages.js';
import { enumerateAggregateCategory, enumerateAggregateRoot, enumerateStorageAccounts, resolvePath } from '../../src/storage/inspector.js';
import { ChatRepo } from '../../src/storage/repositories/chat-repo.js';
import { SettingsRepo } from '../../src/storage/repositories/settings-repo.js';
import { CONTRACT_HARNESSES } from '../storage/harness/contract-harness.js';

const adminSettings = { storage: { defaultUserQuotaBytes: -1 } };
const header = { chat_metadata: { topic: '储存测量' } };
const messages = [{ mes: 'private message 你好 😀' }];
const state = { note: 'private state 状态' };
const group = { isGroup: true, groupId: 'party' };

const sumEntries = response => response.entries.reduce((sum, entry) => sum + (entry.sizeBytes ?? 0), 0);

async function insertLegacyChat(engine, handle) {
    const insert = `INSERT INTO chats (handle, char_dir, name, is_group, group_id, doc, updated_at, created_at)
        VALUES (?, ?, ?, 0, '', ?, 100, 100)`;
    const args = [handle, 'Alice', 'legacy', JSON.stringify({ header, body: messages })];
    await engine.withTransaction(handle, tx => {
        if (engine.kind === 'mysql') return tx._conn.execute(insert, args);
        if (engine.kind === 'postgres') return postgresChatQuery(tx._client)(insert, args);
        return tx._db.prepare(insert).run(...args);
    });
}

describe.each(CONTRACT_HARNESSES)('storage inspector on $name', ({ make }) => {
    let h;
    beforeEach(async () => {
        h = await make();
        await fs.mkdir(h.dirs.root, { recursive: true });
    });
    afterEach(async () => { await h?.cleanup(); });

    test('chat totals match character, group, single-chat and admin views', async () => {
        const { handle, engine, dirs } = h;
        const user = { handle, storageQuotaBytes: 1 };
        const opts = { user, adminSettings, engine, target: { type: 'self', handle } };
        const inspect = segments => resolvePath(dirs.root, segments, opts);
        const repo = new ChatRepo({ engine });
        await repo.save(handle, 'Alice', 'current', header, messages);
        await repo.save(handle, '', 'party', header, messages, null, group);
        await repo.setState(handle, 'Alice', 'current', 'sample', state);
        await repo.setState(handle, '', 'party', 'sample', state, group);
        await new SettingsRepo({ engine }).save(handle, { fixture: 'non-chat data' });

        if (engine.kind !== 'fs') {
            await insertLegacyChat(engine, handle);
            await fs.mkdir(path.join(dirs.root, 'chats', 'old'), { recursive: true });
            await fs.writeFile(path.join(dirs.root, 'chats', 'old', 'stale.jsonl'), 'historical');
        }

        const root = await inspect([]);
        const chats = await inspect(['chats']);
        expect(root.entries.find(entry => entry.key === 'chats').sizeBytes).toBe(sumEntries(chats));
        expect(root.quota.usedBytes).toBe(sumEntries(root));
        expect(root.quota).toMatchObject({ over: true, partial: false });
        for (const bucket of chats.entries.filter(entry => entry.canDrill)) {
            const conversationList = await inspect(['chats', bucket.key]);
            expect(sumEntries(conversationList)).toBe(bucket.sizeBytes);
            for (const conversation of conversationList.entries) {
                const leaf = await inspect(['chats', bucket.key, conversation.key]);
                expect(sumEntries(leaf)).toBe(conversation.sizeBytes);
                expect(leaf.entries.map(entry => entry.kind)).toEqual(expect.arrayContaining(['chat-metadata', 'chat-messages']));
                expect(JSON.stringify(leaf)).not.toContain('private message');
                expect(JSON.stringify(leaf)).not.toContain('private state');
                if (conversation.label === 'party' || conversation.label === 'party.jsonl') {
                    expect(leaf.entries).toContainEqual(expect.objectContaining({ label: 'sample', kind: 'chat-sidecar' }));
                }
            }
        }

        const users = [{ handle, root: dirs.root }];
        const admin = await enumerateAggregateRoot(users, adminSettings, engine);
        expect(admin.quota.usedBytes).toBe(root.quota.usedBytes);
        const adminChats = await enumerateAggregateCategory(users, 'chats', engine);
        expect(sumEntries(adminChats)).toBe(sumEntries(chats));
        const overview = await enumerateStorageAccounts([{ user, root: dirs.root }], adminSettings, engine);
        expect(overview).toEqual([root.quota]);

        if (engine.kind !== 'fs') {
            const other = await inspect(['other']);
            expect(root.entries.find(entry => entry.key === 'other').sizeBytes).toBe(sumEntries(other));
            expect(other.entries).toContainEqual(expect.objectContaining({ label: 'Historical chat files', sizeBytes: 10 }));
            expect(other.entries).toContainEqual(expect.objectContaining({ label: 'Other database data' }));
            expect(chats.entries.some(entry => entry.label === 'old')).toBe(false);
        }
        if (engine.kind === 'sqlite') {
            const other = await inspect(['other']);
            expect(other.entries.some(entry => entry.key.startsWith('luker-storage.sqlite'))).toBe(false);
            expect(root.storageDetails.sqliteDiskBytes).toBeGreaterThan(root.quota.usedBytes);
            expect(root.quota.localUsedBytes).toBeGreaterThanOrEqual(root.storageDetails.sqliteDiskBytes);
        }
    });

    test('empty accounts have zero chats and SQLite inspection does not create a database', async () => {
        const { engine, handle, dirs } = h;
        const root = await resolvePath(dirs.root, [], { user: { handle }, adminSettings, engine });
        expect(root.entries.find(entry => entry.key === 'chats')).toMatchObject({ sizeBytes: 0, childCount: 0 });
        if (engine.kind === 'sqlite') await expect(fs.stat(path.join(dirs.root, 'luker-storage.sqlite'))).rejects.toMatchObject({ code: 'ENOENT' });
    });

    test('queries are scoped to the selected account', async () => {
        if (!['mysql', 'postgres'].includes(h.kind)) return;
        const { engine, handle, dirs } = h;
        const repo = new ChatRepo({ engine });
        await repo.save('different-account', 'Other', 'secret-chat', header, messages);
        const opts = { user: { handle }, adminSettings, engine, target: { handle, type: 'self' } };
        const a = await resolvePath(dirs.root, ['chats'], opts);
        expect(a.entries).not.toContainEqual(expect.objectContaining({ label: 'Other' }));
        const b = await resolvePath(dirs.root, ['chats'], { ...opts, target: { handle: 'different-account', type: 'user' } });
        const pathToOther = ['chats', b.entries.find(entry => entry.label === 'Other').key];
        await expect(resolvePath(dirs.root, pathToOther, opts)).rejects.toMatchObject({ code: 'E_INVALID_PATH' });
        const aggregate = await enumerateAggregateCategory([{ handle, root: dirs.root }, { handle: 'different-account', root: dirs.root }], 'chats', engine);
        expect(aggregate.entries.map(entry => entry.key)).toEqual(['different-account']);
    });
});

test('cold v1 SQLite is measured without opening it for writes or applying v2', async () => {
    const root = await fs.mkdtemp(path.join(os.tmpdir(), 'luker-inspector-v1-'));
    const file = path.join(root, 'luker-storage.sqlite');
    const engine = new SqliteEngine({ directoriesByHandle: () => ({ root }) });
    const handle = 'cold';
    try {
        const schema = await fs.readFile(new URL('../../src/storage/engines/migrations/sqlite/0001-initial.sql', import.meta.url), 'utf8');
        const db = new Database(file);
        try {
            db.exec(schema);
            db.pragma('user_version = 1');
            db.prepare('INSERT INTO chats (handle, char_dir, name, doc, updated_at, created_at) VALUES (?, \'Alice\', \'legacy\', ?, 10, 10)')
                .run(handle, JSON.stringify({ header, body: messages }));
        } finally { db.close(); }
        const result = await resolvePath(root, [], { user: { handle }, adminSettings, engine });
        expect(result.entries.find(entry => entry.key === 'chats')).toMatchObject({ childCount: 1 });
        const reopened = new Database(file, { readonly: true });
        try { expect(reopened.pragma('user_version', { simple: true })).toBe(1); } finally { reopened.close(); }
    } finally {
        await engine.close();
        await fs.rm(root, { recursive: true, force: true });
    }
});

test('a database failure keeps local files visible and marks database totals as incomplete', async () => {
    const root = await fs.mkdtemp(path.join(os.tmpdir(), 'luker-inspector-down-'));
    const engine = { kind: 'mysql', withStorageInspection: () => Promise.reject(new Error('connection failed')) };
    const opts = { user: { handle: 'down' }, adminSettings, engine };
    try {
        await fs.writeFile(path.join(root, 'stats.json'), '{}');
        const result = await resolvePath(root, [], opts);
        expect(result.quota).toMatchObject({ partial: true, usedBytes: 2 });
        expect(result.entries.find(entry => entry.key === 'chats')).toMatchObject({ sizeBytes: null, partial: true });
        const details = await resolvePath(root, ['other'], opts);
        expect(details.entries).toContainEqual(expect.objectContaining({ key: 'stats.json', sizeBytes: 2 }));
        expect(details.entries).toContainEqual(expect.objectContaining({ kind: 'database-data', sizeBytes: null }));
    } finally {
        await fs.rm(root, { recursive: true, force: true });
    }
});
