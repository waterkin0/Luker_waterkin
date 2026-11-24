import { StringDecoder } from 'node:string_decoder';

// chat_messages and chat_states also cascade on deletion of the parent chat.
export const USER_DELETE_TABLES = Object.freeze([
    'chat_states', 'preset_states', 'chats', 'presets', 'worlds',
    'named_docs', 'groups_table', 'settings', 'stats',
]);

export async function replayUserDump(stream, query) {
    const decoder = new StringDecoder('utf8');
    async function replay(line) {
        if (!line.trim()) return;
        const { sql, params } = JSON.parse(line);
        await query(sql, params);
    }
    let buf = '';
    let offset = 0;
    for await (const chunk of stream) {
        buf += decoder.write(chunk);
        let nl;
        while ((nl = buf.indexOf('\n', offset)) >= 0) {
            await replay(buf.slice(0, nl));
            buf = buf.slice(nl + 1);
            offset = 0;
        }
        offset = buf.length;
    }
    await replay(buf + decoder.end());
}
