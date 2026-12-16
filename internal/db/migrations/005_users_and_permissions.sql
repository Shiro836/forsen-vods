-- Additive migration: Users & DB-backed role permissions (mod, admin)

CREATE TABLE IF NOT EXISTS users (
    id             UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    twitch_user_id TEXT NOT NULL UNIQUE,
    twitch_login   TEXT NOT NULL,
    display_name   TEXT NOT NULL DEFAULT '',
    avatar_url     TEXT NOT NULL DEFAULT '',
    created_at     TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at     TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_users_twitch_login ON users (lower(twitch_login));

CREATE TABLE IF NOT EXISTS permissions (
    id             UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    twitch_user_id TEXT NOT NULL,
    twitch_login   TEXT NOT NULL,
    role           TEXT NOT NULL CHECK (role IN ('mod', 'admin')),
    status         TEXT NOT NULL DEFAULT 'granted' CHECK (status IN ('granted', 'denied')),
    granted_by     TEXT NOT NULL DEFAULT '',
    created_at     TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at     TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    UNIQUE (twitch_user_id, role)
);

CREATE INDEX IF NOT EXISTS idx_permissions_twitch_user_id ON permissions (twitch_user_id);
CREATE INDEX IF NOT EXISTS idx_permissions_twitch_login ON permissions (lower(twitch_login));
CREATE INDEX IF NOT EXISTS idx_permissions_role_status ON permissions (role, status);
