DO $$
BEGIN
    IF EXISTS (
        SELECT 1 FROM pg_class c
        JOIN pg_namespace n ON n.oid = c.relnamespace
        WHERE c.relkind = 'i'
          AND c.relname = 'idx_posts_message_txt_nobrackets'
          AND n.nspname = 'public'
    ) AND NOT EXISTS (
        SELECT 1 FROM pg_class c
        JOIN pg_namespace n ON n.oid = c.relnamespace
        WHERE c.relkind = 'i'
          AND c.relname = 'idx_posts_message_txt'
          AND n.nspname = 'public'
    ) THEN
        ALTER INDEX idx_posts_message_txt_nobrackets RENAME TO idx_posts_message_txt;
    END IF;
END $$;
