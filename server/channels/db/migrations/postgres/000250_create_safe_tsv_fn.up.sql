-- Truncate oversized FileInfo.Content when building tsvectors so GIN index
-- builds and content searches do not fail with "string is too long for tsvector".
-- Search queries must call safe_tsv_fn(FileInfo.Content) so PostgreSQL can use
-- idx_fileinfo_content_txt after migration 000252 recreates that index.
CREATE OR REPLACE FUNCTION safe_tsv_fn(content text)
RETURNS tsvector
LANGUAGE sql
IMMUTABLE
PARALLEL SAFE
AS $$
    SELECT to_tsvector('english'::regconfig, substring(coalesce(content, ''), 1, 1000000));
$$;
