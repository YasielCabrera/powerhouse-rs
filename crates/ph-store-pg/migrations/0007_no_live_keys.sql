-- A store in a SQLite file loses the index of the live keys. PostgreSQL needs it
-- for a scan over many deleted keys, and this keeps the version equal in every
-- store.
SELECT 1;
