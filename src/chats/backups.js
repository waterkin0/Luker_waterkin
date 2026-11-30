import crypto from 'node:crypto';
import fs from 'node:fs';
import path from 'node:path';
import process from 'node:process';

import sanitize from 'sanitize-filename';

import {
    createDrainingThrottle,
    generateTimestamp,
    getConfigValue,
    removeOldBackups,
    tryWriteFileSync,
} from '../util.js';
import { applyIntegrityToMetadata } from './transforms.js';

export const CHAT_BACKUPS_PREFIX = 'chat_';

function isChatBackupEnabled() {
    return !!getConfigValue('backups.chat.enabled', true, 'boolean');
}

function getMaxTotalChatBackups() {
    return Number(getConfigValue('backups.chat.maxTotalBackups', -1, 'number'));
}

function getChatBackupThrottleInterval() {
    const value = Number(getConfigValue('backups.chat.throttleInterval', 10_000, 'number'));
    return Number.isFinite(value) && value >= 0 ? value : 10_000;
}

/**
 * Reads `backups.chat.checkIntegrity` dynamically on each check.
 * @returns {boolean}
 */
export function isChatIntegrityCheckEnabled() {
    return !!getConfigValue('backups.chat.checkIntegrity', true, 'boolean');
}

/**
 * Builds a stable filename key for a chat's backups.
 * Non-ASCII names include a short SHA-256 hash suffix so distinct CJK names do
 * not collapse onto the same sanitized underscore key and share one quota.
 * @param {string} name The name of the chat.
 * @returns {string} Sanitized filename key for backup files.
 */
export function getBackupKey(name) {
    const sanitized = sanitize(name).replace(/[^a-z0-9]/gi, '_').toLowerCase();
    if (/[^\x20-\x7E]/.test(name)) {
        const hash = crypto.createHash('sha256').update(name).digest('hex').slice(0, 8);
        return `${sanitized}_${hash}`;
    }
    return sanitized;
}

async function backupChat(directory, name, data, backupPrefix = CHAT_BACKUPS_PREFIX) {
    try {
        if (!isChatBackupEnabled()) {
            return;
        }
        if (!fs.existsSync(directory)) {
            console.error(`The chat couldn't be backed up because no directory exists at ${directory}!`);
        }
        name = getBackupKey(name);

        const backupFile = path.join(directory, `${backupPrefix}${name}_${generateTimestamp()}.jsonl`);

        if (typeof data === 'function') {
            if (!await data(backupFile)) return;
        } else {
            tryWriteFileSync(backupFile, data);
        }
        removeOldBackups(directory, `${backupPrefix}${name}_`);
        const maxTotalChatBackups = getMaxTotalChatBackups();
        if (isNaN(maxTotalChatBackups) || maxTotalChatBackups < 0) {
            return;
        }
        removeOldBackups(directory, backupPrefix, maxTotalChatBackups);
    } catch (err) {
        console.error(`Could not backup chat for ${name}`, err);
    }
}

const backupFunctions = new Map();
const pendingRowBackups = new Map();
let rowBackupDrain = null;

function getBackupFunction(handle, name, directory, schedule = backupChat) {
    let functions = backupFunctions.get(directory);
    if (!functions) {
        functions = new Map();
        backupFunctions.set(directory, functions);
    }
    const key = JSON.stringify([handle, name]);
    const existing = functions.get(key);
    if (!isChatBackupEnabled()) {
        existing?.cancel();
        functions.delete(key);
        return () => { };
    }
    const currentInterval = getChatBackupThrottleInterval();
    if (!existing || existing.interval !== currentInterval) {
        existing?.cancel();
        const entry = currentInterval === 0
            ? { run: schedule, flush: () => { }, cancel: () => { }, interval: 0 }
            : { ...createDrainingThrottle(schedule, currentInterval), interval: currentInterval };
        functions.set(key, entry);
        return entry.run;
    }
    return existing.run;
}

/**
 * Flushes pending throttled chat backups and releases timers for `directory`.
 * @param {string} directory The backup directory being closed.
 */
export async function flushChatBackups(directory) {
    const functions = backupFunctions.get(directory);
    backupFunctions.delete(directory);
    if (functions) for (const entry of functions.values()) entry.flush();
    await rowBackupDrain;
}

export async function flushAllChatBackups() {
    await Promise.all([...backupFunctions.keys()].map(flushChatBackups));
    await rowBackupDrain;
}

export function scheduleRowChatBackup(repo, resolved, backupDirectory) {
    const { handle, charDir, name, backupName, repoOptions } = resolved;
    if (!backupDirectory || !backupName) return;
    const chatKey = [charDir, name, !!repoOptions.isGroup, repoOptions.groupId ?? ''];
    const key = JSON.stringify([backupDirectory, handle, ...chatKey]);
    const schedule = getBackupFunction(handle, chatKey, backupDirectory, write => {
        pendingRowBackups.set(key, () => backupChat(backupDirectory, backupName, write));
        rowBackupDrain ??= drainRowBackups();
    });
    if (!isChatBackupEnabled()) return;
    const write = repo.createRowChatBackupWriter(handle, charDir, name, repoOptions)
        ?? (file => repo.editRowChat(handle, charDir, name, null, chat => writeSqlChatBackup(file, chat), repoOptions));
    schedule(write);
}

async function drainRowBackups() {
    try {
        for (const [key, write] of pendingRowBackups) {
            pendingRowBackups.delete(key);
            await write();
        }
    } finally {
        rowBackupDrain = null;
    }
}

async function writeSqlChatBackup(file, chat) {
    fs.mkdirSync(path.dirname(file), { recursive: true });
    const temp = `${file}.${crypto.randomUUID()}.tmp`;
    const fd = fs.openSync(temp, 'wx');
    try {
        try {
            fs.writeFileSync(fd, JSON.stringify({
                ...chat.header,
                chat_metadata: applyIntegrityToMetadata(chat.header.chat_metadata, chat.integrity),
            }));
            for await (const { doc } of chat.messageDocuments()) fs.writeFileSync(fd, `\n${doc}`);
        } finally {
            fs.closeSync(fd);
        }
        fs.renameSync(temp, file);
        return true;
    } finally {
        fs.rmSync(temp, { force: true });
    }
}

/**
 * Serializes a chat document with its current integrity slug and schedules a
 * throttled backup write into `backupDirectory`.
 * @param {object} params
 * @param {string} params.handle User handle.
 * @param {string} params.backupName Character directory name or group chat id.
 * @param {string} params.backupDirectory Target backups directory.
 * @param {object} params.header Chat header object.
 * @param {object[]} params.body Chat message array.
 * @param {string} [params.integrity] Current chat integrity slug.
 * @param {string} [params.contextLabel] Context label for error logging.
 */
export function scheduleChatBackup({
    handle,
    backupName,
    backupDirectory,
    header,
    body,
    integrity,
    contextLabel = 'write',
} = {}) {
    if (!handle || !backupName || !backupDirectory) {
        return;
    }
    try {
        const runBackup = getBackupFunction(handle, backupName, backupDirectory);
        if (!isChatBackupEnabled()) {
            return;
        }
        const headerWithIntegrity = {
            ...(header ?? {}),
            chat_metadata: applyIntegrityToMetadata(header?.chat_metadata, integrity),
        };
        const jsonlData = [headerWithIntegrity, ...(Array.isArray(body) ? body : [])]
            .map(m => JSON.stringify(m))
            .join('\n');
        runBackup(backupDirectory, backupName, jsonlData);
    } catch (backupErr) {
        console.error(`Chat backup after ${contextLabel} failed`, backupErr);
    }
}

process.on('exit', () => {
    for (const directory of backupFunctions.keys()) {
        void flushChatBackups(directory);
    }
});
