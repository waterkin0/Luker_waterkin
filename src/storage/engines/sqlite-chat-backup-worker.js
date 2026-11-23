import fs from 'node:fs';
import path from 'node:path';
import { parentPort, workerData } from 'node:worker_threads';
import Database from 'better-sqlite3';
import { readChatBackupSnapshot } from './sqlite-chat-messages.js';

function exportSnapshot({ databasePath, key, file, temporaryFile }) {
    const db = new Database(databasePath, { readonly: true, fileMustExist: true });
    let exported;
    try {
        // WAL readers see one consistent revision while ordinary writes proceed.
        exported = db.transaction(() => {
            const snapshot = readChatBackupSnapshot(db, key);
            if (!snapshot) return false;

            fs.mkdirSync(path.dirname(file), { recursive: true });
            const fd = fs.openSync(temporaryFile, 'wx');
            try {
                fs.writeFileSync(fd, JSON.stringify(snapshot.header));
                for (const { doc } of snapshot.messages) fs.writeFileSync(fd, `\n${doc}`);
            } finally {
                fs.closeSync(fd);
            }
            return true;
        })();
    } finally {
        db.close();
    }

    if (exported) fs.renameSync(temporaryFile, file);
    return exported;
}

try {
    parentPort.postMessage({ exported: exportSnapshot(workerData) });
} finally {
    fs.rmSync(workerData.temporaryFile, { force: true });
}
