-- Old operations of one document and branch that lie in a file outside of the
-- database. A row without ordinals notes the name of a file before its upload.
-- Its operations are still in `ph_store_events`. Only a store in a Durable
-- Object has rows here. The new version stops an earlier program, which would
-- show a history without its beginning.
CREATE TABLE ph_store_segments (
    id INTEGER PRIMARY KEY,
    name TEXT NOT NULL,
    document_id TEXT COLLATE BINARY NOT NULL,
    branch TEXT COLLATE BINARY NOT NULL,
    noted_at INTEGER NOT NULL,
    first_ordinal INTEGER,
    last_ordinal INTEGER,
    contents TEXT
) STRICT;

CREATE INDEX ph_store_segment_document
    ON ph_store_segments (document_id, branch, first_ordinal);
CREATE INDEX ph_store_segment_ordinals
    ON ph_store_segments (first_ordinal, last_ordinal);
