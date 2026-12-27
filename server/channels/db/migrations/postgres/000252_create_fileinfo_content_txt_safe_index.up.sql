-- morph:nontransactional
CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_fileinfo_content_txt ON fileinfo USING gin (safe_tsv_fn(content));
