-- Use the same UTF-8 byte order as Rust, independent of cluster collation.
-- JSON text preserves literal nulls, escape sequences and application numbers.
CREATE TABLE ph_store_kv (
    namespace TEXT COLLATE "C" NOT NULL,
    entry_key TEXT COLLATE "C" NOT NULL,
    revision BIGINT NOT NULL CHECK (revision > 0),
    payload TEXT,
    PRIMARY KEY (namespace, entry_key)
);

CREATE INDEX ph_store_live_keys ON ph_store_kv (namespace, entry_key)
    WHERE payload IS NOT NULL;

CREATE TABLE ph_store_events (
    ordinal BIGINT PRIMARY KEY CHECK (ordinal > 0),
    document_id TEXT COLLATE "C" NOT NULL,
    branch TEXT COLLATE "C" NOT NULL,
    scope TEXT COLLATE "C" NOT NULL,
    stream_index BIGINT NOT NULL CHECK (stream_index >= 0),
    operation_id TEXT NOT NULL,
    payload TEXT NOT NULL,
    source_peer TEXT,
    UNIQUE (document_id, branch, scope, stream_index)
);

CREATE INDEX ph_store_document ON ph_store_events (document_id, branch, ordinal);

CREATE TABLE ph_store_purges (
    document_id TEXT COLLATE "C" PRIMARY KEY
);
