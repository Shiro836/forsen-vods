-- 012_hardening_indexes_and_cascaded.sql
-- Add 'cascaded' error_class for upstream DAG failure propagation, and add
-- missing query/search indexes for archive_links URL search, clip reuse/active
-- user caps, and keyset archive iteration.

ALTER TABLE jobs
    DROP CONSTRAINT IF EXISTS jobs_error_class_check;

ALTER TABLE jobs
    ADD CONSTRAINT jobs_error_class_check
    CHECK (error_class IS NULL OR error_class IN ('transient', 'permanent', 'cascaded'));

CREATE INDEX IF NOT EXISTS idx_archive_links_url_trgm
    ON archive_links USING GIN (url gin_trgm_ops);

CREATE INDEX IF NOT EXISTS idx_clips_reusable
    ON clips (archive_id, start_ms, end_ms, format);

CREATE INDEX IF NOT EXISTS idx_clips_active_by_user
    ON clips (created_by, status)
    WHERE status IN ('queued', 'running');

CREATE INDEX IF NOT EXISTS idx_archives_started_at_id
    ON archives (started_at DESC, id DESC);
