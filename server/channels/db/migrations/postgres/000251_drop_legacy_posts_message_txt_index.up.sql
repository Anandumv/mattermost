-- morph:nontransactional
-- Post search now uses translate(message, '<>', '  '), served by
-- idx_posts_message_txt_nobrackets. Drop the legacy expression index.
DROP INDEX CONCURRENTLY IF EXISTS idx_posts_message_txt;
