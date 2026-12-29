-- 014_linkle_engine.sql
-- Normalized Linkle engine schema: scalar link/chapter chat signals, relational emote
-- stats, cached Vision frame layouts, game visibility config, daily puzzles, sessions
-- with optimistic version locking, and append-only turn logs.

CREATE TABLE IF NOT EXISTS link_signals (
    link_id                 UUID PRIMARY KEY REFERENCES archive_links(id) ON DELETE CASCADE,
    unique_chatters         INT NOT NULL DEFAULT 0 CHECK (unique_chatters >= 0),
    msg_count               INT NOT NULL DEFAULT 0 CHECK (msg_count >= 0),
    peak_5s_offset_ms       BIGINT NOT NULL DEFAULT 0 CHECK (peak_5s_offset_ms >= 0),
    peak_10s_msgs           INT NOT NULL DEFAULT 0 CHECK (peak_10s_msgs >= 0),
    peak_clean_msgs         INT NOT NULL DEFAULT 0 CHECK (peak_clean_msgs >= 0),
    distinctive_emote_count INT NOT NULL DEFAULT 0 CHECK (distinctive_emote_count >= 0),
    effective_rem_ms        BIGINT NOT NULL DEFAULT 0 CHECK (effective_rem_ms >= 0),
    outcome                 TEXT NOT NULL DEFAULT 'unknown' CHECK (outcome IN ('early_skip', 'mid_skip', 'dono_cap', 'finished', 'overtime', 'unknown')),
    is_muted                BOOLEAN NOT NULL DEFAULT FALSE,
    computed_at             TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_link_signals_outcome
    ON link_signals (outcome);

CREATE INDEX IF NOT EXISTS idx_link_signals_unique_chatters
    ON link_signals (unique_chatters DESC);

CREATE TABLE IF NOT EXISTS link_emote_stats (
    link_id      UUID NOT NULL REFERENCES archive_links(id) ON DELETE CASCADE,
    emote_code   TEXT NOT NULL,
    unique_users INT NOT NULL CHECK (unique_users > 0),
    msg_hits     INT NOT NULL DEFAULT 0 CHECK (msg_hits >= 0),
    share        REAL NOT NULL CHECK (share >= 0 AND share <= 1),
    lift         REAL NOT NULL DEFAULT 0 CHECK (lift >= 0),
    rank         SMALLINT NOT NULL CHECK (rank >= 1),
    emote_asset  TEXT NOT NULL DEFAULT '',
    PRIMARY KEY (link_id, emote_code)
);

CREATE INDEX IF NOT EXISTS idx_link_emote_stats_code_users
    ON link_emote_stats (emote_code, unique_users DESC);

CREATE INDEX IF NOT EXISTS idx_link_emote_stats_code_rank
    ON link_emote_stats (emote_code, rank) WHERE rank <= 10;

CREATE INDEX IF NOT EXISTS idx_link_emote_stats_link_rank
    ON link_emote_stats (link_id, rank) WHERE rank <= 12;

CREATE TABLE IF NOT EXISTS chapter_signals (
    chapter_id              BIGINT PRIMARY KEY REFERENCES archive_chapters(id) ON DELETE CASCADE,
    unique_chatters         INT NOT NULL DEFAULT 0 CHECK (unique_chatters >= 0),
    msg_count               INT NOT NULL DEFAULT 0 CHECK (msg_count >= 0),
    peak_5s_offset_ms       BIGINT NOT NULL DEFAULT 0 CHECK (peak_5s_offset_ms >= 0),
    peak_10s_msgs           INT NOT NULL DEFAULT 0 CHECK (peak_10s_msgs >= 0),
    peak_clean_msgs         INT NOT NULL DEFAULT 0 CHECK (peak_clean_msgs >= 0),
    distinctive_emote_count INT NOT NULL DEFAULT 0 CHECK (distinctive_emote_count >= 0),
    is_muted                BOOLEAN NOT NULL DEFAULT FALSE,
    computed_at             TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_chapter_signals_unique_chatters
    ON chapter_signals (unique_chatters DESC);

CREATE TABLE IF NOT EXISTS chapter_emote_stats (
    chapter_id   BIGINT NOT NULL REFERENCES archive_chapters(id) ON DELETE CASCADE,
    emote_code   TEXT NOT NULL,
    unique_users INT NOT NULL CHECK (unique_users > 0),
    msg_hits     INT NOT NULL DEFAULT 0 CHECK (msg_hits >= 0),
    share        REAL NOT NULL CHECK (share >= 0 AND share <= 1),
    lift         REAL NOT NULL DEFAULT 0 CHECK (lift >= 0),
    rank         SMALLINT NOT NULL CHECK (rank >= 1),
    emote_asset  TEXT NOT NULL DEFAULT '',
    PRIMARY KEY (chapter_id, emote_code)
);

CREATE INDEX IF NOT EXISTS idx_chapter_emote_stats_code_users
    ON chapter_emote_stats (emote_code, unique_users DESC);

CREATE INDEX IF NOT EXISTS idx_chapter_emote_stats_code_rank
    ON chapter_emote_stats (emote_code, rank) WHERE rank <= 10;

CREATE INDEX IF NOT EXISTS idx_chapter_emote_stats_chapter_rank
    ON chapter_emote_stats (chapter_id, rank) WHERE rank <= 12;

CREATE TABLE IF NOT EXISTS frame_layouts (
    archive_id         UUID NOT NULL REFERENCES archives(id) ON DELETE CASCADE,
    offset_ms          BIGINT NOT NULL CHECK (offset_ms >= 0),
    frame_width        INT NOT NULL DEFAULT 1920,
    frame_height       INT NOT NULL DEFAULT 1080,
    cam_visible        BOOLEAN NOT NULL DEFAULT FALSE,
    cam_x              INT NOT NULL DEFAULT 0,
    cam_y              INT NOT NULL DEFAULT 0,
    cam_w              INT NOT NULL DEFAULT 0,
    cam_h              INT NOT NULL DEFAULT 0,
    link_box_visible   BOOLEAN NOT NULL DEFAULT FALSE,
    link_box_layout    TEXT NOT NULL DEFAULT 'none' CHECK (link_box_layout IN ('none', 'default', 'shorts', 'theater', 'fullscreen')),
    link_box_x         INT NOT NULL DEFAULT 0,
    link_box_y         INT NOT NULL DEFAULT 0,
    link_box_w         INT NOT NULL DEFAULT 0,
    link_box_h         INT NOT NULL DEFAULT 0,
    yt_logo_visible    BOOLEAN NOT NULL DEFAULT FALSE,
    yt_logo_is_premium BOOLEAN NOT NULL DEFAULT FALSE,
    yt_logo_x          INT NOT NULL DEFAULT 0,
    yt_logo_y          INT NOT NULL DEFAULT 0,
    yt_logo_w          INT NOT NULL DEFAULT 0,
    yt_logo_h          INT NOT NULL DEFAULT 0,
    giveaways          JSONB NOT NULL DEFAULT '[]'::jsonb,
    model              TEXT NOT NULL DEFAULT '',
    analyzed_at        TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (archive_id, offset_ms)
);

CREATE TABLE IF NOT EXISTS linkle_games (
    game_id            TEXT PRIMARY KEY,
    visibility         TEXT NOT NULL DEFAULT 'admin' CHECK (visibility IN ('admin', 'mod', 'public')),
    daily_enabled      BOOLEAN NOT NULL DEFAULT FALSE,
    default_filter_dsl TEXT NOT NULL DEFAULT '',
    sort_order         SMALLINT NOT NULL DEFAULT 0,
    updated_by         TEXT NOT NULL DEFAULT '',
    updated_at         TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

INSERT INTO linkle_games (game_id, visibility, sort_order) VALUES
    ('forsguesser',   'admin', 1),
    ('classic',       'admin', 2),
    ('linkgrid',      'admin', 3),
    ('emotle',        'admin', 4),
    ('rankle',        'admin', 5),
    ('hear_the_chat', 'admin', 6)
ON CONFLICT (game_id) DO NOTHING;

CREATE TABLE IF NOT EXISTS linkle_daily_puzzles (
    game_id       TEXT NOT NULL REFERENCES linkle_games(game_id) ON DELETE CASCADE,
    puzzle_date   DATE NOT NULL,
    seed_key      TEXT NOT NULL,
    filter_dsl    TEXT NOT NULL DEFAULT '',
    initial_board JSONB NOT NULL,
    created_at    TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (game_id, puzzle_date)
);

CREATE TABLE IF NOT EXISTS linkle_sessions (
    id           UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    game_id      TEXT NOT NULL REFERENCES linkle_games(game_id),
    mode         TEXT NOT NULL DEFAULT 'practice' CHECK (mode IN ('daily', 'practice', 'custom')),
    daily_date   DATE,
    seed_key     TEXT NOT NULL DEFAULT '',
    filter_dsl   TEXT NOT NULL DEFAULT '',
    user_id      UUID REFERENCES users(id) ON DELETE SET NULL,
    player_key   TEXT NOT NULL,
    status       TEXT NOT NULL DEFAULT 'active' CHECK (status IN ('active', 'won', 'lost', 'abandoned')),
    score        INT NOT NULL DEFAULT 0,
    max_score    INT NOT NULL DEFAULT 0,
    round_index  SMALLINT NOT NULL DEFAULT 0 CHECK (round_index >= 0),
    round_count  SMALLINT NOT NULL DEFAULT 1 CHECK (round_count >= 1),
    turn_count   INT NOT NULL DEFAULT 0 CHECK (turn_count >= 0),
    version      INT NOT NULL DEFAULT 1 CHECK (version >= 1),
    board_state  JSONB NOT NULL DEFAULT '{}'::jsonb,
    created_at   TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at   TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    completed_at TIMESTAMPTZ
);

CREATE INDEX IF NOT EXISTS idx_linkle_sessions_player_game
    ON linkle_sessions (player_key, game_id, created_at DESC);

CREATE UNIQUE INDEX IF NOT EXISTS idx_linkle_sessions_daily_unique
    ON linkle_sessions (player_key, game_id, daily_date)
    WHERE mode = 'daily' AND daily_date IS NOT NULL;

CREATE TABLE IF NOT EXISTS linkle_turns (
    session_id     UUID NOT NULL REFERENCES linkle_sessions(id) ON DELETE CASCADE,
    turn_seq       INT NOT NULL CHECK (turn_seq >= 1),
    round_index    SMALLINT NOT NULL CHECK (round_index >= 0),
    action_kind    TEXT NOT NULL,
    action_payload JSONB NOT NULL DEFAULT '{}'::jsonb,
    score_delta    INT NOT NULL DEFAULT 0,
    created_at     TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (session_id, turn_seq)
);
