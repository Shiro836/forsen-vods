-- Persistent date-sorted map of discovered external/native VOD sources and download URLs,
-- dynamically joined against archives for live missing/importing/ready status in Admin UI.

CREATE TABLE vod_catalog (
    id             UUID        PRIMARY KEY DEFAULT gen_random_uuid(),
    source_name    TEXT        NOT NULL,
    external_id    TEXT        NOT NULL,
    canonical_id   TEXT        NOT NULL DEFAULT '',
    twitch_vod_id  TEXT        NOT NULL DEFAULT '',
    title          TEXT        NOT NULL DEFAULT '',
    source_url     TEXT        NOT NULL DEFAULT '',
    started_at     TIMESTAMPTZ NOT NULL,
    duration_ms    BIGINT      NOT NULL DEFAULT 0,
    size_bytes     BIGINT      NOT NULL DEFAULT 0,
    chapter_count  INT         NOT NULL DEFAULT 0,
    discovered_at  TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at     TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    UNIQUE (source_name, external_id)
);

CREATE INDEX idx_vod_catalog_started_at ON vod_catalog (started_at DESC);
CREATE INDEX idx_vod_catalog_source_started ON vod_catalog (source_name, started_at DESC);
CREATE INDEX idx_vod_catalog_twitch_vod_id ON vod_catalog (twitch_vod_id) WHERE twitch_vod_id <> '';
