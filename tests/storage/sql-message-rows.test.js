import { Readable } from 'node:stream';
import { MigrationRunner } from '../../src/storage/migration/runner.js';
import { ChatRepo } from '../../src/storage/repositories/chat-repo.js';
import { GroupRepo } from '../../src/storage/repositories/group-repo.js';
import { makeTempSqliteEngineHarness } from './harness/contract-harness.js';
import { makeTempMysqlEngineHarness } from './harness/mysql-harness.js';
import { makeTempPgEngineHarness } from './harness/pg-harness.js';

const handle = 'u';
const key = { kind: 'chat', handle, charDir: '角色', name: 'chat' };
const header = { chat_metadata: { note: '开场' } };
const sidecar = { entry: [{ floor: 0 }] };

const suites = [
    [process.env.LUKER_DISABLE_MYSQL_TESTS ? describe.skip : describe, 'MySQL', makeTempMysqlEngineHarness],
    [process.env.LUKER_DISABLE_POSTGRES_TESTS ? describe.skip : describe, 'PostgreSQL', makeTempPgEngineHarness],
];

for (const [suite, name, make] of suites) {
    suite(`${name} chat message rows`, () => {
        let h;
        let repo;
        beforeEach(async () => {
            h = await make();
            repo = new ChatRepo({ engine: h.engine });
        });
        afterEach(async () => h?.cleanup());

        test('append, dedup, patch, preview and move use the message rows', async () => {
            const initial = [{ mes: '中文\u0000😀', extra: { gen_id: 'id' } }, { mes: 'second' }];
            const saved = await repo.save(handle, key.charDir, key.name, header, initial);
            const added = { mes: 'third', extra: { gen_id: 'ID' } };
            const append = await repo.append(handle, key.charDir, key.name, [initial[0], added], saved.integrity);
            expect(append).toMatchObject({ accepted: 1, dedupedGenIds: ['id'] });
            const edited = await repo.patch(handle, key.charDir, key.name, [{ op: 'remove', path: '/body/1' }], append.integrity);
            await expect(repo.getInfo(handle, key.charDir, key.name)).resolves.toMatchObject({ messageCount: 2, lastMessage: added, integrity: edited.integrity });

            const outcomes = await Promise.allSettled([
                repo.append(handle, key.charDir, key.name, [{ mes: 'race 1' }], edited.integrity),
                repo.append(handle, key.charDir, key.name, [{ mes: 'race 2' }], edited.integrity),
            ]);
            expect(outcomes.map(o => o.status).sort()).toEqual(['fulfilled', 'rejected']);
            await repo.setState(handle, key.charDir, key.name, 'plugin', sidecar);
            await repo.rename(handle, key.charDir, key.name, 'renamed');
            await expect(repo.get(handle, key.charDir, key.name)).resolves.toBeNull();
            const moved = await repo.get(handle, key.charDir, 'renamed');
            expect(moved.body.slice(0, 2)).toEqual([initial[0], added]);
            expect(moved.body).toHaveLength(3);
            await expect(repo.getState(handle, key.charDir, 'renamed', 'plugin')).resolves.toEqual(sidecar);
        });

        test('compatible legacy rows convert in place and survive dump restore', async () => {
            const body = [{ mes: 'legacy 😀', extra: { gen_id: 'old' } }, null, { mes: 'last' }];
            const record = { header: { chat_metadata: { integrity: 'legacy' } }, body };
            const params = [handle, key.charDir, key.name, 0, '', JSON.stringify(record), 20, 10];
            const placeholders = params.map((_, i) => h.kind === 'mysql' ? '?' : `$${i + 1}`).join(', ');
            const sql = `INSERT INTO chats (handle, char_dir, name, is_group, group_id, doc, updated_at, created_at) VALUES (${placeholders})`;
            await h.engine.restoreUser(handle, Readable.from([Buffer.from(JSON.stringify({ sql, params }) + '\n')]));
            await expect(repo.get(handle, key.charDir, key.name)).resolves.toMatchObject(record);
            await repo.setState(handle, key.charDir, key.name, 'plugin', sidecar);
            await expect(repo.convertLegacySqlChats(handle, { dryRun: true })).resolves.toBe(1);
            await expect(repo.convertLegacySqlChats(handle)).resolves.toBe(1);
            await expect(repo.convertLegacySqlChats(handle)).resolves.toBe(0);

            const snapshot = [];
            for await (const line of await h.engine.dumpUser(handle)) snapshot.push(Buffer.from(line));
            expect(snapshot.some(line => line.toString().includes('INSERT INTO chat_messages'))).toBe(true);
            await expect(h.engine.restoreUser(handle, Readable.from([...snapshot, Buffer.from('invalid JSON')]))).rejects.toThrow();
            await expect(repo.get(handle, key.charDir, key.name)).resolves.toMatchObject({ ...record, updatedAt: 20, createdAt: 10 });

            await h.engine.deleteUser(handle);
            await h.engine.restoreUser(handle, Readable.from(snapshot));
            await expect(repo.get(handle, key.charDir, key.name)).resolves.toMatchObject({ ...record, updatedAt: 20, createdAt: 10 });
            await expect(repo.getState(handle, key.charDir, key.name, 'plugin')).resolves.toEqual(sidecar);
        });

        test('migration copies SQLite rows and group sidecars in order without the full-chat API', async () => {
            const source = await makeTempSqliteEngineHarness();
            const chats = new ChatRepo({ engine: source.engine });
            const groups = new GroupRepo({ engine: source.engine });
            const group = { isGroup: true, groupId: 'group-chat' };
            const body = Array.from({ length: 135 }, (_, i) => ({ mes: `${i}:\u0000` + '字'.repeat(3500) }));
            const legacy = { header: { title: 'sqlite-v1' }, body: [null, { mes: '\u0000' }, false] };
            try {
                await chats.saveRaw(handle, key.charDir, key.name, { header, body, integrity: 'one', updatedAt: 34, createdAt: 12 });
                await source.engine.withTransaction(handle, tx => tx._db.prepare(`INSERT INTO chats
                    (handle, char_dir, name, is_group, group_id, doc, updated_at, created_at) VALUES (?, ?, ?, 0, '', ?, 40, 30)`)
                    .run(handle, key.charDir, 'legacy', JSON.stringify(legacy)));
                await chats.saveRaw(handle, '', group.groupId, { header, body: body.slice(-2), integrity: 'two', updatedAt: 35, createdAt: 13 }, group);
                await groups.save(handle, 'group', { id: 'group', chats: [group.groupId] });
                await chats.setState(handle, '', group.groupId, 'plugin', sidecar, group);
                chats.get = () => { throw new Error('Migration materialized the entire source chat'); };
                const runner = new MigrationRunner({
                    sourceRepos: { chat: chats, group: groups },
                    destRepos: { chat: repo },
                    snapshotPaths: { backupRoot: source.backupRoot, getUserRoot: () => source.dirs.root },
                    categories: { settings: false, presets: false, namedDocs: false, worlds: false, chats: true, groups: false, stats: false },
                    skipInternalSnapshot: true,
                });
                const result = await runner.migrateUser(handle);
                expect(result).toMatchObject({ chats: 3, chat_states: 1, verified: true });
                await expect(repo.get(handle, key.charDir, key.name)).resolves.toMatchObject({ body, integrity: 'one', updatedAt: 34, createdAt: 12 });
                await expect(repo.get(handle, key.charDir, 'legacy')).resolves.toMatchObject({ ...legacy, integrity: '', updatedAt: 40, createdAt: 30 });
                await expect(repo.get(handle, '', group.groupId, group)).resolves.toMatchObject({ body: body.slice(-2), integrity: 'two' });
                await expect(repo.getState(handle, '', group.groupId, 'plugin', group)).resolves.toEqual(sidecar);

                await source.engine.withTransaction(handle, tx => tx._db.prepare(`DELETE FROM chat_messages
                    WHERE handle=? AND char_dir=? AND name=? AND position=?`).run(handle, key.charDir, key.name, 120));
                await expect(repo.copyChatRowsFrom(chats, handle, handle, key)).rejects.toThrow(/position 120/);
                await expect(repo.get(handle, key.charDir, key.name)).resolves.toMatchObject({ body, integrity: 'one', updatedAt: 34, createdAt: 12 });
            } finally {
                await source.cleanup();
            }
        });
    });
}
