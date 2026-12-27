-- The first commit of a purge can leave rows of the document, which
-- `store.purges` hides. The tables stay the same. The new version stops an
-- earlier program, which would show these rows again, from using this store.
SELECT 1;
