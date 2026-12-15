-- Additive migration: Archive Links & Custom Segments + Links Scan Status

ALTER TABLE archives
    ADD COLUMN IF NOT EXISTS links_scan_status TEXT NOT NULL DEFAULT 'pending'
    CHECK (links_scan_status IN ('pending', 'ok', 'warning', 'dismissed', 'failed'));

ALTER TABLE archives
    ADD COLUMN IF NOT EXISTS links_scan_warning TEXT NOT NULL DEFAULT '';

CREATE TABLE archive_links (
    id             UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    archive_id     UUID NOT NULL REFERENCES archives(id) ON DELETE CASCADE,
    kind           TEXT NOT NULL DEFAULT 'youtube' CHECK (kind IN ('youtube', 'custom')),
    source         TEXT NOT NULL DEFAULT 'auto' CHECK (source IN ('auto', 'manual')),
    youtube_id     TEXT NOT NULL DEFAULT '',
    url            TEXT NOT NULL DEFAULT '',
    title          TEXT NOT NULL,
    channel_name   TEXT NOT NULL DEFAULT '',
    channel_url    TEXT NOT NULL DEFAULT '',
    tag            TEXT NOT NULL DEFAULT '',
    thumbnail_key  TEXT NOT NULL DEFAULT '',
    start_ms       BIGINT NOT NULL CHECK (start_ms >= 0),
    end_ms         BIGINT NOT NULL CHECK (end_ms >= start_ms),
    watched_ms     BIGINT NOT NULL CHECK (watched_ms >= 0),
    yt_duration_ms BIGINT NOT NULL DEFAULT 0 CHECK (yt_duration_ms >= 0),
    yt_start_sec   INT NOT NULL DEFAULT 0 CHECK (yt_start_sec >= 0),
    created_by     TEXT NOT NULL DEFAULT '',
    created_at     TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX idx_archive_links_archive ON archive_links (archive_id, start_ms ASC);
CREATE INDEX idx_archive_links_created ON archive_links (created_at DESC);
CREATE INDEX idx_archive_links_kind ON archive_links (kind);
CREATE INDEX idx_archives_links_warnings ON archives (started_at DESC)
    WHERE links_scan_status IN ('warning', 'failed');
