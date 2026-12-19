-- 010_archive_importing_status.sql
-- Introduce a dedicated 'importing' lifecycle state for in-progress VOD backfills
-- and pending remote transcodes instead of abusing 'failed'.

ALTER TABLE archives
    DROP CONSTRAINT IF EXISTS archives_status_check;

ALTER TABLE archives
    ADD CONSTRAINT archives_status_check
    CHECK (status IN ('recording', 'importing', 'recorded', 'transcoding', 'ready', 'failed'));
