-- Each row of an analytics source moved to a record of its own. The tables stay
-- the same. The new version stops an earlier program, which would not see
-- these rows, from writing to this store.
SELECT 1;
