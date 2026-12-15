CREATE EXTENSION IF NOT EXISTS pgcrypto;

-- 1. Core VOD / Live Archive Registry
CREATE TABLE archives (
    id                  UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    twitch_stream_id    TEXT UNIQUE,                         -- Helix stream ID (set for live captures)
    twitch_vod_id       TEXT UNIQUE,                         -- Helix video ID (linked post-stream or via backfill)
    source              TEXT NOT NULL CHECK (source IN ('live', 'vod_backfill')),
    status              TEXT NOT NULL CHECK (status IN ('recording', 'recorded', 'transcoding', 'ready', 'failed')),
    active_codec        TEXT NOT NULL CHECK (active_codec IN ('h264', 'av1')),
    title               TEXT NOT NULL DEFAULT '',
    width               INTEGER NOT NULL CHECK (width >= 1920),
    height              INTEGER NOT NULL CHECK (height >= 1080),
    fps                 NUMERIC(6,3) NOT NULL CHECK (fps > 0),
    started_at          TIMESTAMPTZ NOT NULL,
    ended_at            TIMESTAMPTZ,
    duration_ms         BIGINT NOT NULL DEFAULT 0 CHECK (duration_ms >= 0),
    source_size_bytes   BIGINT NOT NULL DEFAULT 0 CHECK (source_size_bytes >= 0),
    archived_size_bytes BIGINT NOT NULL DEFAULT 0 CHECK (archived_size_bytes >= 0),
    hls_h264_key        TEXT NOT NULL DEFAULT '',            -- e.g. archives/{id}/h264/playlist.m3u8
    hls_av1_key         TEXT NOT NULL DEFAULT '',            -- e.g. archives/{id}/av1/playlist.m3u8
    segment_index_key   TEXT NOT NULL DEFAULT '',            -- Active segments.json key for cutter
    thumbs_vtt_key      TEXT NOT NULL DEFAULT '',            -- e.g. archives/{id}/thumbs/thumbs.vtt
    emote_manifest_key  TEXT NOT NULL DEFAULT '',            -- e.g. archives/{id}/chat/manifest.json
    chat_chunk_count    INTEGER NOT NULL DEFAULT 0 CHECK (chat_chunk_count >= 0),
    muted_segments      JSONB NOT NULL DEFAULT '[]'::jsonb,  -- [{"offset_ms":..., "duration_ms":...}]
    has_ad_warning      BOOLEAN NOT NULL DEFAULT FALSE,
    h264_deleted_at     TIMESTAMPTZ,                         -- Populated if raw H.264 cleaned after AV1 verification
    error_message       TEXT NOT NULL DEFAULT '',
    created_at          TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at          TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

-- Enforce at most ONE active live recording at a time
CREATE UNIQUE INDEX idx_archives_single_active_recording
    ON archives ((1))
    WHERE status = 'recording';

CREATE INDEX idx_archives_started_at_desc ON archives (started_at DESC);
CREATE INDEX idx_archives_status ON archives (status);

-- 2. Stream Chapters (Game / Title Transitions)
CREATE TABLE archive_chapters (
    id          BIGSERIAL PRIMARY KEY,
    archive_id  UUID NOT NULL REFERENCES archives(id) ON DELETE CASCADE,
    offset_ms   BIGINT NOT NULL CHECK (offset_ms >= 0),
    duration_ms BIGINT NOT NULL DEFAULT 0 CHECK (duration_ms >= 0),
    game_id     TEXT NOT NULL DEFAULT '',
    game_name   TEXT NOT NULL DEFAULT '',
    title       TEXT NOT NULL DEFAULT '',
    box_art_url TEXT NOT NULL DEFAULT '',
    created_at  TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    UNIQUE (archive_id, offset_ms)
);

CREATE INDEX idx_archive_chapters_archive_offset ON archive_chapters (archive_id, offset_ms);
CREATE INDEX idx_archive_chapters_game_id ON archive_chapters (game_id);

-- 3. Time-Series Viewer Counts (Sampled every 15s during live)
CREATE TABLE archive_viewer_samples (
    archive_id   UUID NOT NULL REFERENCES archives(id) ON DELETE CASCADE,
    offset_ms    BIGINT NOT NULL CHECK (offset_ms >= 0),
    viewer_count INTEGER NOT NULL CHECK (viewer_count >= 0),
    PRIMARY KEY (archive_id, offset_ms)
);

-- 4. Twitch Game Metadata Cache
CREATE TABLE games (
    game_id     TEXT PRIMARY KEY,
    name        TEXT NOT NULL,
    box_art_url TEXT NOT NULL DEFAULT '',
    igdb_id     TEXT NOT NULL DEFAULT '',
    updated_at  TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

-- 5. Deduplicated Emote & Badge Asset Mirror Registry
CREATE TABLE emote_assets (
    provider     TEXT NOT NULL CHECK (provider IN ('twitch', '7tv', 'bttv', 'ffz', 'twitch_badge')),
    external_id  TEXT NOT NULL,                              -- Emote ID or "{set_id}/{version_id}" for badges
    scale        TEXT NOT NULL,                              -- e.g. "1x", "2x", "3x", "4x"
    storage_key  TEXT NOT NULL UNIQUE,                       -- MinIO key under assets/emotes/... or assets/badges/...
    width        INTEGER NOT NULL DEFAULT 0,
    height       INTEGER NOT NULL DEFAULT 0,
    animated     BOOLEAN NOT NULL DEFAULT FALSE,
    zero_width   BOOLEAN NOT NULL DEFAULT FALSE,
    content_type TEXT NOT NULL,                              -- image/webp, image/png, image/gif, image/avif
    created_at   TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (provider, external_id, scale)
);

-- 6. Post-Stream Transcode Worker Queue
CREATE TABLE transcode_jobs (
    id            UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    archive_id    UUID NOT NULL REFERENCES archives(id) ON DELETE CASCADE,
    status        TEXT NOT NULL CHECK (status IN ('queued', 'running', 'completed', 'failed')),
    codec         TEXT NOT NULL DEFAULT 'av1',
    preset        INTEGER NOT NULL DEFAULT 5,
    progress_pct  SMALLINT NOT NULL DEFAULT 0 CHECK (progress_pct BETWEEN 0 AND 100),
    chunks_total  INTEGER NOT NULL DEFAULT 0,
    chunks_done   INTEGER NOT NULL DEFAULT 0,
    avg_vmaf      REAL,                                      -- Optional sampled VMAF verification score
    input_bytes   BIGINT NOT NULL DEFAULT 0,
    output_bytes  BIGINT NOT NULL DEFAULT 0,
    started_at    TIMESTAMPTZ,
    finished_at   TIMESTAMPTZ,
    error_message TEXT NOT NULL DEFAULT '',
    created_at    TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX idx_transcode_jobs_queue ON transcode_jobs (status, created_at)
    WHERE status IN ('queued', 'running');
CREATE INDEX idx_transcode_jobs_archive ON transcode_jobs (archive_id, created_at DESC);

-- 7. User-Requested VOD Clip Export Jobs
CREATE TABLE clip_jobs (
    id               UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    archive_id       UUID NOT NULL REFERENCES archives(id) ON DELETE CASCADE,
    start_ms         BIGINT NOT NULL CHECK (start_ms >= 0),
    end_ms           BIGINT NOT NULL CHECK (end_ms > start_ms),
    mode             TEXT NOT NULL CHECK (mode IN ('copy', 'h264')),
    status           TEXT NOT NULL CHECK (status IN ('queued', 'running', 'ready', 'failed')),
    snapped_start_ms BIGINT,
    snapped_end_ms   BIGINT,
    file_path        TEXT NOT NULL DEFAULT '',               -- MinIO key or ephemeral /tmp path
    file_size_bytes  BIGINT NOT NULL DEFAULT 0,
    error_message    TEXT NOT NULL DEFAULT '',
    created_at       TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    expires_at       TIMESTAMPTZ NOT NULL
);

CREATE INDEX idx_clip_jobs_queue ON clip_jobs (status, created_at)
    WHERE status IN ('queued', 'running');
CREATE INDEX idx_clip_jobs_expires ON clip_jobs (expires_at);
