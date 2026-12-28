-- 013_vod_catalog_archive_link.sql
-- Add explicit relational ownership (archive_id FK) and deterministic deduplication
-- classification (disposition, group_key) to vod_catalog, replacing fuzzy lateral joins.

ALTER TABLE vod_catalog
    ADD COLUMN IF NOT EXISTS archive_id UUID REFERENCES archives(id) ON DELETE SET NULL,
    ADD COLUMN IF NOT EXISTS disposition TEXT NOT NULL DEFAULT 'active',
    ADD COLUMN IF NOT EXISTS group_key TEXT NOT NULL DEFAULT '';

ALTER TABLE vod_catalog
    DROP CONSTRAINT IF EXISTS vod_catalog_disposition_check;

ALTER TABLE vod_catalog
    ADD CONSTRAINT vod_catalog_disposition_check
    CHECK (disposition IN ('active', 'superseded', 'fragment'));

CREATE INDEX IF NOT EXISTS idx_vod_catalog_archive_id
    ON vod_catalog (archive_id)
    WHERE archive_id IS NOT NULL;

CREATE INDEX IF NOT EXISTS idx_vod_catalog_disposition_started
    ON vod_catalog (disposition, started_at DESC);

-- Backfill vod_catalog.archive_id strictly by exact identity keys only
-- (canonical_id = archives.external_id, or twitch_vod_id = archives.twitch_vod_id
-- without crossing distinct same-source external_ids). Zero fuzzy time heuristics.
UPDATE vod_catalog AS c
SET archive_id = matched.id
FROM (
    SELECT
        vc.id AS catalog_id,
        (
            SELECT a.id
            FROM archives a
            WHERE (vc.canonical_id <> '' AND a.external_id = vc.canonical_id)
               OR (
                    vc.twitch_vod_id <> ''
                    AND a.twitch_vod_id = vc.twitch_vod_id
                    AND (
                        a.external_source <> vc.source_name
                        OR a.external_id IS NULL
                        OR a.external_id = ''
                        OR a.external_id = vc.canonical_id
                    )
               )
            ORDER BY
                (vc.canonical_id <> '' AND a.external_id = vc.canonical_id) DESC,
                a.created_at ASC
            LIMIT 1
        ) AS id
    FROM vod_catalog vc
    WHERE vc.archive_id IS NULL
) AS matched
WHERE c.id = matched.catalog_id
  AND matched.id IS NOT NULL;
