-- 009_external_sources.sql
-- Support modular external VOD sources (Archive.org, etc.) with provenance tracking
-- and cross-source deduplication.

ALTER TABLE archives
    DROP CONSTRAINT IF EXISTS archives_source_check;

ALTER TABLE archives
    ADD CONSTRAINT archives_source_check
    CHECK (source IN ('live', 'vod_backfill', 'external_import'));

ALTER TABLE archives
    ADD COLUMN IF NOT EXISTS external_source TEXT NOT NULL DEFAULT '';

ALTER TABLE archives
    ADD COLUMN IF NOT EXISTS external_id TEXT;

ALTER TABLE archives
    ADD COLUMN IF NOT EXISTS external_url TEXT NOT NULL DEFAULT '';

CREATE UNIQUE INDEX IF NOT EXISTS idx_archives_external_id_unique
    ON archives (external_id)
    WHERE external_id IS NOT NULL AND external_id <> '';
