-- 004_drop_legacy_transcode_jobs.sql
-- Remove the legacy transcode_jobs queue table now that all post-stream and
-- AV1 transcoding workflows execute exclusively through the unified DAG jobs table.

DROP TABLE IF EXISTS transcode_jobs;
