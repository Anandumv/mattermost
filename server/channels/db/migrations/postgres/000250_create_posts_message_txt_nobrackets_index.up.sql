-- morph:nontransactional
-- PostgreSQL's text search parser discards <...> as HTML/XML tags, so words inside
-- angle brackets never enter the tsvector. Index the message with <> replaced by
-- spaces so those words are searchable. Build the new index first so search keeps
-- using the legacy index until the query and cutover migrations land.
CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_posts_message_txt_nobrackets ON posts USING gin(to_tsvector('english', translate(message, '<>', '  ')));
