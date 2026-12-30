-- Rename the flagship progressive-deduction game from 'classic' to 'linkle'.
-- Preserves any configured game settings, migrates dependent daily puzzles
-- and sessions, and removes the old 'classic' row.

INSERT INTO linkle_games (game_id, visibility, daily_enabled, default_filter_dsl, sort_order, updated_by, updated_at)
SELECT 'linkle', visibility, daily_enabled, default_filter_dsl, sort_order, updated_by, updated_at
FROM linkle_games
WHERE game_id = 'classic'
ON CONFLICT (game_id) DO NOTHING;

INSERT INTO linkle_games (game_id, visibility, sort_order)
VALUES ('linkle', 'admin', 2)
ON CONFLICT (game_id) DO NOTHING;

UPDATE linkle_daily_puzzles
SET game_id = 'linkle'
WHERE game_id = 'classic'
  AND NOT EXISTS (
      SELECT 1 FROM linkle_daily_puzzles existing
      WHERE existing.game_id = 'linkle' AND existing.puzzle_date = linkle_daily_puzzles.puzzle_date
  );

UPDATE linkle_sessions
SET game_id = 'linkle'
WHERE game_id = 'classic';

DELETE FROM linkle_games
WHERE game_id = 'classic';
