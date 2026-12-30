ALTER TABLE users
    ADD COLUMN IF NOT EXISTS last_seen_at TIMESTAMPTZ;

UPDATE users
   SET last_seen_at = updated_at
 WHERE last_seen_at IS NULL;

CREATE INDEX IF NOT EXISTS idx_users_last_seen_at
    ON users (last_seen_at DESC)
 WHERE last_seen_at IS NOT NULL;

CREATE TABLE IF NOT EXISTS site_counters (
    key        TEXT PRIMARY KEY,
    value      BIGINT NOT NULL DEFAULT 0,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);
