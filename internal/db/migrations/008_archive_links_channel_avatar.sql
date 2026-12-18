-- 008_archive_links_channel_avatar.sql
-- Store mirrored MinIO object keys for YouTube channel avatars.

ALTER TABLE archive_links
    ADD COLUMN IF NOT EXISTS channel_avatar_key TEXT NOT NULL DEFAULT '';
