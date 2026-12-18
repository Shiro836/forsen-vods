-- 007_archive_links_views.sql
-- Store YouTube view counts for archive links and add sorting/filtering indexes.

ALTER TABLE archive_links
    ADD COLUMN IF NOT EXISTS yt_view_count BIGINT
    CHECK (yt_view_count IS NULL OR yt_view_count >= 0);

CREATE INDEX IF NOT EXISTS idx_archive_links_channel_name_lower
    ON archive_links (lower(channel_name))
    WHERE channel_name <> '';

CREATE INDEX IF NOT EXISTS idx_archive_links_yt_view_count
    ON archive_links (yt_view_count DESC NULLS LAST)
    WHERE yt_view_count IS NOT NULL;
