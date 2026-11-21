import fs from 'node:fs';
import path from 'node:path';
import { parentPort, workerData } from 'node:worker_threads';
import Database from 'better-sqlite3';
import { checkConvertedSqlite, convertLegacySqliteChats, inspectSqliteChatDocuments } from './sqlite-chat-conversion.js';

async function convertUser({ databasePath, backupPath }) {
    const db = new Database(databasePath, { fileMustExist: true });
    const temporaryBackup = backupPath + '.tmp';
    try {
        db.pragma('foreign_keys = ON');
        db.pragma('synchronous = FULL');
        db.exec('BEGIN IMMEDIATE');
        const report = inspectSqliteChatDocuments(db);
        if (report.invalid) throw new Error(`Found ${report.invalid} invalid chat document(s).`);
        if (!report.pending) {
            db.exec('COMMIT');
            return { chats: 0, messages: 0 };
        }

        // A separate reader can back up the committed database while this
        // connection holds the write lock. No writer can slip in after the
        // snapshot and before conversion.
        parentPort.postMessage({ stage: 'backup' });
        fs.mkdirSync(path.dirname(backupPath), { recursive: true, mode: 0o700 });
        const reader = new Database(databasePath, { readonly: true, fileMustExist: true });
        try {
            await reader.backup(temporaryBackup);
        } finally {
            reader.close();
        }
        const backup = new Database(temporaryBackup, { readonly: true, fileMustExist: true });
        try {
            if (backup.pragma('quick_check', { simple: true }) !== 'ok') throw new Error('SQLite backup did not pass verification.');
        } finally {
            backup.close();
        }
        fs.renameSync(temporaryBackup, backupPath);

        const converted = convertLegacySqliteChats(db, ({ chats }) => {
            parentPort.postMessage({ stage: 'converting', chats });
        });
        parentPort.postMessage({ stage: 'checking', chats: converted.chats });
        checkConvertedSqlite(db, report.pending, converted.chats);
        db.exec('COMMIT');
        return { ...converted, backedUp: true };
    } finally {
        // Closing an uncommitted transaction rolls back all chat changes for
        // this account. Keep a completed backup even if conversion failed.
        db.close();
        fs.rmSync(temporaryBackup, { force: true });
    }
}

const result = await convertUser(workerData);
parentPort.postMessage({ result });
