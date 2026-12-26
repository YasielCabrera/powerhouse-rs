-- A tombstone retains the old key's revision. The partial index skips it
-- when paging through live jobs, subscriptions or projection entries.
CREATE TABLE ph_store_kv (
    namespace TEXT COLLATE BINARY NOT NULL,
    entry_key TEXT COLLATE BINARY NOT NULL,
    revision INTEGER NOT NULL CHECK (revision > 0),
    payload TEXT,
    PRIMARY KEY (namespace, entry_key)
) STRICT, WITHOUT ROWID;

CREATE INDEX ph_store_live_keys ON ph_store_kv (namespace, entry_key)
    WHERE payload IS NOT NULL;

-- An INTEGER PRIMARY KEY stores the physical row at its assigned ordinal.
CREATE TABLE ph_store_events (
    ordinal INTEGER PRIMARY KEY CHECK (ordinal > 0),
    document_id TEXT COLLATE BINARY NOT NULL,
    branch TEXT COLLATE BINARY NOT NULL,
    scope TEXT COLLATE BINARY NOT NULL,
    stream_index INTEGER NOT NULL CHECK (stream_index >= 0),
    operation_id TEXT NOT NULL,
    payload TEXT NOT NULL,
    source_peer TEXT,
    UNIQUE (document_id, branch, scope, stream_index)
) STRICT;

CREATE INDEX ph_store_document ON ph_store_events (document_id, branch, ordinal);

CREATE TABLE ph_store_purges (
    document_id TEXT COLLATE BINARY PRIMARY KEY
) STRICT, WITHOUT ROWID;
