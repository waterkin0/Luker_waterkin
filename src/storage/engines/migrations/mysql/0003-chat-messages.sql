ALTER TABLE worlds ADD COLUMN revision VARCHAR(36) NULL;

ALTER TABLE chats ADD COLUMN message_storage TINYINT NOT NULL DEFAULT 0 CHECK (message_storage IN (0, 1));
ALTER TABLE chats ADD COLUMN message_bytes BIGINT NOT NULL DEFAULT 0 CHECK (message_bytes >= 0);

CREATE TABLE IF NOT EXISTS chat_messages (
    handle VARCHAR(128) NOT NULL,
    char_dir VARCHAR(128) NOT NULL,
    name VARCHAR(128) NOT NULL,
    is_group TINYINT NOT NULL,
    group_id VARCHAR(128) NOT NULL,
    position BIGINT NOT NULL CHECK (position >= 0),
    doc LONGTEXT NOT NULL,
    doc_bytes BIGINT GENERATED ALWAYS AS (OCTET_LENGTH(doc)) STORED,
    gen_hash CHAR(64) CHARACTER SET ascii COLLATE ascii_bin,
    PRIMARY KEY (handle, char_dir, name, is_group, group_id, position),
    KEY chat_messages_generation (handle, char_dir, name, is_group, group_id, gen_hash),
    FOREIGN KEY (handle, char_dir, name, is_group, group_id)
        REFERENCES chats(handle, char_dir, name, is_group, group_id) ON DELETE CASCADE
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin;
