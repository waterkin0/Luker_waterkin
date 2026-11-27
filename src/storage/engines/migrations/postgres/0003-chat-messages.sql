ALTER TABLE worlds ADD COLUMN IF NOT EXISTS revision VARCHAR(36);

ALTER TABLE chats
    ADD COLUMN IF NOT EXISTS message_storage SMALLINT NOT NULL DEFAULT 0 CHECK (message_storage IN (0, 1)),
    ADD COLUMN IF NOT EXISTS message_bytes BIGINT NOT NULL DEFAULT 0 CHECK (message_bytes >= 0);

CREATE TABLE IF NOT EXISTS chat_messages (
    handle VARCHAR(128) NOT NULL,
    char_dir VARCHAR(128) NOT NULL,
    name VARCHAR(128) NOT NULL,
    is_group SMALLINT NOT NULL,
    group_id VARCHAR(128) NOT NULL,
    position BIGINT NOT NULL CHECK (position >= 0),
    doc TEXT NOT NULL,
    doc_bytes BIGINT GENERATED ALWAYS AS (OCTET_LENGTH(doc)) STORED,
    gen_hash CHAR(64),
    PRIMARY KEY (handle, char_dir, name, is_group, group_id, position),
    FOREIGN KEY (handle, char_dir, name, is_group, group_id)
        REFERENCES chats(handle, char_dir, name, is_group, group_id) ON DELETE CASCADE
);

CREATE INDEX IF NOT EXISTS chat_messages_generation
    ON chat_messages (handle, char_dir, name, is_group, group_id, gen_hash) WHERE gen_hash IS NOT NULL;
