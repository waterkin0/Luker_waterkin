import { createHash, randomUUID } from 'node:crypto';
import { createWriteStream } from 'node:fs';
import fs from 'node:fs/promises';
import path from 'node:path';
import { Readable } from 'node:stream';
import { pipeline } from 'node:stream/promises';
import archiver from 'archiver';
import { ENGINE_DUMP_ENTRY, ENGINE_META_ENTRY } from '../engine-backup-entries.js';
import { openEngineDumpStream } from './engine-dump-stream.js';

const databaseModes = new Set(['sqlite', 'mysql', 'postgres']);
const sortText = (a, b) => a < b ? -1 : a > b ? 1 : 0;

export function isMigrationDatabaseTarget(mode) {
    return databaseModes.has(mode);
}

export class MigrationTargetError extends Error {
    constructor(code, message, options = {}) {
        super(message, { cause: options.cause });
        this.code = code;
        this.preview = options.preview;
        this.status = options.status ?? 409;
    }
}

export async function previewMigrationTarget({ engine, handles, dataRoot, fingerprint }) {
    let target;
    try {
        target = await engine.inspectMigrationTarget({ handles, dataRoot });
    } catch (cause) {
        throw new MigrationTargetError('target_inspection_failed', 'Could not verify the target database. Check the connection and read permissions.', { cause, status: 503 });
    }
    const scope = [...handles].sort(sortText);
    const scopeSet = new Set(scope);
    const users = target.users.map(user => ({
        ...user,
        tables: [...user.tables].sort((a, b) => sortText(a.table, b.table) || sortText(a.owner, b.owner)),
    })).sort((a, b) => sortText(a.handle, b.handle));
    const affected = users.flatMap(user => {
        // MySQL's default Luker key collation ignores trailing ASCII spaces.
        const handle = engine.kind === 'mysql' ? user.handle.replace(/ +$/, '') : user.handle;
        return scopeSet.has(handle) ? [{
            handle: user.handle,
            categories: user.tables.map(({ table, count }) => ({ table, count })),
            schemaVersion: user.schemaVersion ?? target.schemaVersion,
        }] : [];
    });
    const token = createHash('sha256').update(JSON.stringify({ fingerprint, target: target.identity, schemaVersion: target.schemaVersion, scope, users })).digest('hex');
    return { token, hasData: users.length > 0, affected, otherAccountCount: users.length - affected.length };
}

export function requireTargetConfirmation(preview, confirmation) {
    if (confirmation && confirmation.token !== preview.token) {
        throw new MigrationTargetError('target_changed', 'The target database or account scope changed. Inspect it and confirm again.', { preview });
    }
    if (preview.hasData && !['backup', 'proceed'].includes(confirmation?.action)) {
        throw new MigrationTargetError('target_confirmation_required', 'The target database contains data. Choose whether to back it up before migrating.', { preview });
    }
}

async function writeTargetArchive(engine, account, archivePath) {
    const { handle, schemaVersion } = account;
    const input = await engine.dumpUser(handle, { existingOnly: true });
    if (!input) throw new Error('Target data is no longer available for backup');
    const createdAt = new Date().toISOString();
    const archive = archiver('zip', { forceZip64: true, zlib: { level: 1 } });
    const expected = createHash('sha256');
    let bytes = 0;
    const measured = Readable.from((async function* () {
        for await (const chunk of input) {
            const buffer = Buffer.isBuffer(chunk) ? chunk : Buffer.from(chunk);
            expected.update(buffer);
            bytes += buffer.length;
            yield buffer;
        }
    })());
    measured.once('error', error => archive.destroy(error));
    const part = `${archivePath}.partial`;
    try {
        const written = pipeline(archive, createWriteStream(part, { flags: 'wx', mode: 0o600 }));
        archive.append(JSON.stringify({ schemaVersion: 1, handle, createdAt, selection: { chats: true, settings: true, lorebooks: true, presets: true } }), { name: 'manifest.json' });
        archive.append(JSON.stringify({ engineKind: engine.kind, schemaVersion, handle, createdAt }), { name: ENGINE_META_ENTRY });
        archive.append(measured, { name: ENGINE_DUMP_ENTRY });
        await Promise.all([archive.finalize(), written]);

        if (bytes === 0) throw new Error('Target backup is missing its database dump');
        const saved = await openEngineDumpStream(part);
        if (!saved) throw new Error('Target backup is missing its database dump');
        const actual = createHash('sha256');
        for await (const chunk of saved) actual.update(chunk);
        const sha256 = expected.digest('hex');
        if (actual.digest('hex') !== sha256) throw new Error('Target backup checksum did not match');
        await fs.rename(part, archivePath);
        return { handle, file: path.basename(archivePath), schemaVersion, sha256, bytes };
    } catch (error) {
        input.destroy();
        measured.destroy();
        archive.destroy();
        await fs.rm(part, { force: true }).catch(() => {});
        throw error;
    }
}

export async function backupMigrationTarget(engine, preview, backupRoot) {
    if (preview.affected.length === 0) return null;
    const date = new Date().toISOString().replace(/[:.]/g, '-');
    const directory = path.join(backupRoot, 'targets', `${date}-${engine.kind}-${randomUUID()}`);
    try {
        await fs.mkdir(directory, { recursive: true, mode: 0o700 });
        const accounts = [];
        for (const [index, account] of preview.affected.entries()) {
            accounts.push(await writeTargetArchive(engine, account, path.join(directory, `${index + 1}.zip`)));
        }
        await fs.writeFile(path.join(directory, 'target-backup.json'), JSON.stringify({ engineKind: engine.kind, accounts }, null, 2), { flag: 'wx', mode: 0o600 });
        return { directory, accounts };
    } catch (cause) {
        throw new MigrationTargetError('target_backup_failed', 'Target backup failed. No migration writes were started.', { cause, status: 500 });
    }
}

export async function protectMigrationTarget(options, preview, confirmation) {
    requireTargetConfirmation(preview, confirmation);
    if (confirmation?.action !== 'backup' || preview.affected.length === 0) return null;
    const backup = await backupMigrationTarget(options.engine, preview, options.backupRoot);
    try {
        requireTargetConfirmation(await previewMigrationTarget(options), confirmation);
    } catch (error) {
        error.targetBackupPath = backup.directory;
        throw error;
    }
    return backup;
}
