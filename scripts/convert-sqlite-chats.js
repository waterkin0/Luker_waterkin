import fs from 'node:fs';
import path from 'node:path';
import { parseArgs } from 'node:util';
import Database from 'better-sqlite3';
import { initSchema } from '../src/storage/engines/sqlite-schema.js';
import { checkConvertedSqlite, convertLegacySqliteChats, inspectSqliteChatDocuments } from '../src/storage/engines/sqlite-chat-conversion.js';

function checkOutputPath(output) {
    // A stale WAL or journal is unsafe even when the main destination is free.
    for (const suffix of ['', '-wal', '-shm', '-journal']) {
        if (fs.lstatSync(output + suffix, { throwIfNoEntry: false })) {
            throw new Error('The output path or a SQLite side file already exists.');
        }
    }
}

async function run({ source, output, 'dry-run': dryRun }) {
    const database = new Database(source, { readonly: true, fileMustExist: true });
    let tempDir;
    try {
        if (dryRun) {
            const report = inspectSqliteChatDocuments(database);
            console.log(JSON.stringify(report));
            if (report.invalid) process.exitCode = 1;
            return;
        }
        checkOutputPath(output);
        tempDir = fs.mkdtempSync(path.join(path.dirname(output), '.sqlite-chat-conversion-'));
        const tempFile = path.join(tempDir, 'luker-storage.sqlite');
        await database.backup(tempFile);
        const target = new Database(tempFile, { fileMustExist: true });
        try {
            const report = inspectSqliteChatDocuments(target);
            console.log(JSON.stringify(report));
            if (report.invalid) throw new Error(`Found ${report.invalid} invalid chat document(s) in the snapshot.`);
            target.pragma('foreign_keys = ON');
            target.pragma('journal_mode = DELETE');
            initSchema(target);
            const converted = convertLegacySqliteChats(target, ({ chats, messages }) => {
                console.log(`Converted ${chats} chat(s), ${messages} message(s).`);
            });
            checkConvertedSqlite(target, report.pending, converted.chats);
        } finally {
            target.close();
        }
        checkOutputPath(output);
        // The temporary file and output share a volume. Link atomically
        // without replacing a destination created while conversion ran.
        fs.linkSync(tempFile, output);
        console.log(`Verified database written to ${output}`);
    } finally {
        database.close();
        if (tempDir) {
            for (const file of fs.readdirSync(tempDir)) fs.unlinkSync(path.join(tempDir, file));
            fs.rmdirSync(tempDir);
        }
    }
}

const usage = 'Usage: npm run storage:convert-sqlite-chats -- --source <file> (--dry-run | --output <new-file>)';
try {
    const { values } = parseArgs({
        options: { source: { type: 'string' }, output: { type: 'string' }, 'dry-run': { type: 'boolean' }, help: { type: 'boolean' } },
    });
    if (values.help) {
        console.log(usage);
    } else {
        if (!values.source || Boolean(values['dry-run']) === Boolean(values.output)) throw new Error(usage);
        await run(values);
    }
} catch (error) {
    console.error(error.message);
    process.exitCode = 1;
}
