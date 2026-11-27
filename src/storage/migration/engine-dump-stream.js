import yauzl from 'yauzl';
import { ENGINE_DUMP_ENTRY } from '../engine-backup-entries.js';

export function openEngineDumpStream(zipPath) {
    return new Promise((resolve, reject) => {
        yauzl.open(zipPath, { lazyEntries: true, decodeStrings: true }, (openErr, zipfile) => {
            if (openErr) return reject(openErr);
            let settled = false;
            zipfile.readEntry();
            zipfile.on('entry', (entry) => {
                if (entry.fileName !== ENGINE_DUMP_ENTRY) {
                    zipfile.readEntry();
                    return;
                }
                zipfile.openReadStream(entry, (streamErr, readStream) => {
                    if (settled) return;
                    settled = true;
                    if (streamErr) {
                        try { zipfile.close(); } catch { /* best-effort */ }
                        return reject(streamErr);
                    }
                    // Keep the ZIP open until the consumer finishes or cancels.
                    let closed = false;
                    const close = () => {
                        if (closed) return;
                        closed = true;
                        zipfile.close();
                    };
                    readStream.once('end', close);
                    readStream.once('error', close);
                    readStream.once('close', close);
                    resolve(readStream);
                });
            });
            zipfile.on('end', () => {
                if (!settled) {
                    settled = true;
                    resolve(null);
                }
            });
            zipfile.on('error', (err) => {
                if (!settled) { settled = true; reject(err); }
            });
        });
    });
}
