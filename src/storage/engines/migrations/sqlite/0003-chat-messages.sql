ALTER TABLE worlds ADD COLUMN revision TEXT;

ALTER TABLE chats ADD COLUMN message_storage INTEGER NOT NULL DEFAULT 0 CHECK (message_storage IN (0, 1));
ALTER TABLE chats ADD COLUMN message_bytes INTEGER NOT NULL DEFAULT 0 CHECK (message_bytes >= 0);

CREATE TABLE IF NOT EXISTS chat_messages (
    handle TEXT NOT NULL,
    char_dir TEXT NOT NULL,
    name TEXT NOT NULL,
    is_group INTEGER NOT NULL,
    group_id TEXT NOT NULL,
    position INTEGER NOT NULL CHECK (position >= 0),
    doc TEXT NOT NULL,
    gen_id TEXT GENERATED ALWAYS AS (
        CASE WHEN json_type(doc, '$.extra.gen_id') = 'text' THEN json_extract(doc, '$.extra.gen_id') END
    ) STORED,
    PRIMARY KEY (handle, char_dir, name, is_group, group_id, position),
    FOREIGN KEY (handle, char_dir, name, is_group, group_id)
        REFERENCES chats(handle, char_dir, name, is_group, group_id) ON DELETE CASCADE
) WITHOUT ROWID;

CREATE INDEX IF NOT EXISTS chat_messages_generation ON chat_messages(handle, char_dir, name, is_group, group_id, gen_id)
    WHERE gen_id IS NOT NULL;
