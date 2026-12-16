-- 006_schema_hardening.sql
-- Schema hardening: trigram search indexes, AV1 promotion timestamp, job lease
-- expiry + LISTEN/NOTIFY wakeup trigger, permission revocation audit columns,
-- check constraints, redundant index cleanup, and replacement of legacy
-- clip_jobs with the DAG-backed clips table.

CREATE EXTENSION IF NOT EXISTS pg_trgm;

-- 1. Drop redundant or unused indexes
DROP INDEX IF EXISTS idx_archive_chapters_archive_offset;
DROP INDEX IF EXISTS idx_permissions_twitch_user_id;
DROP INDEX IF EXISTS idx_jobs_blocked;
DROP INDEX IF EXISTS idx_archive_links_created;
DROP INDEX IF EXISTS idx_jobs_batch;

-- 2. Harden archives table
ALTER TABLE archives
    ADD COLUMN IF NOT EXISTS av1_promoted_at TIMESTAMPTZ;

UPDATE archives
SET av1_promoted_at = updated_at
WHERE active_codec = 'av1'
  AND status = 'ready'
  AND av1_promoted_at IS NULL;

UPDATE archives
SET ended_at = started_at
WHERE ended_at IS NOT NULL
  AND ended_at < started_at;

ALTER TABLE archives
    ADD CONSTRAINT chk_archives_ended_after_started
    CHECK (ended_at IS NULL OR ended_at >= started_at);

CREATE INDEX IF NOT EXISTS idx_archives_h264_cleanup
    ON archives (av1_promoted_at)
    WHERE active_codec = 'av1' AND status = 'ready' AND hls_h264_key <> '' AND h264_deleted_at IS NULL;

CREATE INDEX IF NOT EXISTS idx_archives_title_trgm
    ON archives USING GIN (title gin_trgm_ops);

-- 3. Harden archive_chapters search indexes
CREATE INDEX IF NOT EXISTS idx_archive_chapters_game_name_lower
    ON archive_chapters (lower(game_name));

CREATE INDEX IF NOT EXISTS idx_archive_chapters_game_name_trgm
    ON archive_chapters USING GIN (game_name gin_trgm_ops);

CREATE INDEX IF NOT EXISTS idx_archive_chapters_title_trgm
    ON archive_chapters USING GIN (title gin_trgm_ops);

-- 4. Harden archive_links table & search indexes
ALTER TABLE archive_links
    ADD COLUMN IF NOT EXISTS updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW();

CREATE INDEX IF NOT EXISTS idx_archive_links_title_trgm
    ON archive_links USING GIN (title gin_trgm_ops);

CREATE INDEX IF NOT EXISTS idx_archive_links_channel_name_trgm
    ON archive_links USING GIN (channel_name gin_trgm_ops);

CREATE INDEX IF NOT EXISTS idx_archive_links_tag_trgm
    ON archive_links USING GIN (tag gin_trgm_ops);

CREATE INDEX IF NOT EXISTS idx_archive_links_youtube_id_trgm
    ON archive_links USING GIN (youtube_id gin_trgm_ops);

-- 5. Harden jobs & job_batches tables
ALTER TABLE jobs
    ADD COLUMN IF NOT EXISTS lease_expires_at TIMESTAMPTZ;

ALTER TABLE jobs
    ADD CONSTRAINT chk_jobs_attempts_nonneg CHECK (attempts >= 0);

ALTER TABLE jobs
    ADD CONSTRAINT chk_jobs_max_retries_pos CHECK (max_retries >= 1);

ALTER TABLE jobs
    ADD CONSTRAINT chk_jobs_timeout_pos CHECK (timeout_seconds > 0);

DROP INDEX IF EXISTS idx_jobs_claimable;
CREATE INDEX idx_jobs_claimable
    ON jobs (job_type, priority DESC, scheduled_at ASC, created_at ASC)
    WHERE status = 'pending';

CREATE INDEX IF NOT EXISTS idx_jobs_batch_created
    ON jobs (batch_id, created_at ASC, id ASC)
    WHERE batch_id IS NOT NULL;

CREATE INDEX IF NOT EXISTS idx_jobs_recent_created
    ON jobs (created_at DESC, id DESC);

DROP INDEX IF EXISTS idx_jobs_running;
CREATE INDEX idx_jobs_running_lease
    ON jobs (COALESCE(lease_expires_at, updated_at))
    WHERE status = 'running';

CREATE OR REPLACE FUNCTION notify_jobs_wakeup_fn() RETURNS TRIGGER AS $$
BEGIN
    PERFORM pg_notify('jobs_wakeup', NEW.job_type);
    RETURN NEW;
END;
$$ LANGUAGE plpgsql;

DROP TRIGGER IF EXISTS notify_jobs_wakeup ON jobs;
CREATE TRIGGER notify_jobs_wakeup
    AFTER INSERT OR UPDATE OF status ON jobs
    FOR EACH ROW
    WHEN (NEW.status = 'pending')
    EXECUTE FUNCTION notify_jobs_wakeup_fn();

CREATE INDEX IF NOT EXISTS idx_job_batches_archive_id
    ON job_batches (archive_id)
    WHERE archive_id IS NOT NULL;

-- 6. Harden permissions audit metadata
ALTER TABLE permissions
    ADD COLUMN IF NOT EXISTS revoked_by TEXT NOT NULL DEFAULT '';

ALTER TABLE permissions
    ADD COLUMN IF NOT EXISTS revoked_at TIMESTAMPTZ;

-- 7. Harden emote_assets dimensions
ALTER TABLE emote_assets
    ADD CONSTRAINT chk_emote_assets_dims_nonneg
    CHECK (width >= 0 AND height >= 0);

-- 8. Replace legacy clip_jobs with DAG-backed clips table
CREATE TABLE clips (
    id               UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    archive_id       UUID NOT NULL REFERENCES archives(id) ON DELETE CASCADE,
    job_id           UUID REFERENCES jobs(id) ON DELETE SET NULL,
    created_by       TEXT NOT NULL DEFAULT '',
    start_ms         BIGINT NOT NULL CHECK (start_ms >= 0),
    end_ms           BIGINT NOT NULL CHECK (end_ms > start_ms),
    format           TEXT NOT NULL CHECK (format IN ('copy', 'h264')),
    status           TEXT NOT NULL DEFAULT 'queued' CHECK (status IN ('queued', 'running', 'ready', 'failed')),
    snapped_start_ms BIGINT CHECK (snapped_start_ms IS NULL OR snapped_start_ms >= 0),
    snapped_end_ms   BIGINT CHECK (snapped_end_ms IS NULL OR (snapped_start_ms IS NOT NULL AND snapped_end_ms > snapped_start_ms)),
    file_path        TEXT NOT NULL DEFAULT '',
    file_size_bytes  BIGINT NOT NULL DEFAULT 0 CHECK (file_size_bytes >= 0),
    error_message    TEXT NOT NULL DEFAULT '',
    created_at       TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at       TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    expires_at       TIMESTAMPTZ NOT NULL
);

CREATE INDEX idx_clips_job_id ON clips (job_id) WHERE job_id IS NOT NULL;
CREATE INDEX idx_clips_archive_created ON clips (archive_id, created_at DESC);
CREATE INDEX idx_clips_created_desc ON clips (created_at DESC);
CREATE INDEX idx_clips_expires ON clips (expires_at);

INSERT INTO clips (
    id, archive_id, start_ms, end_ms, format, status,
    snapped_start_ms, snapped_end_ms, file_path, file_size_bytes,
    error_message, created_at, updated_at, expires_at
)
SELECT
    id,
    archive_id,
    start_ms,
    end_ms,
    mode,
    status,
    CASE WHEN snapped_start_ms >= 0 THEN snapped_start_ms ELSE NULL END,
    CASE WHEN snapped_start_ms >= 0 AND snapped_end_ms > snapped_start_ms THEN snapped_end_ms ELSE NULL END,
    file_path,
    GREATEST(file_size_bytes, 0),
    error_message,
    created_at,
    created_at,
    expires_at
FROM clip_jobs;

DROP TABLE clip_jobs;
