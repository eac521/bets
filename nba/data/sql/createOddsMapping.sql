-- Odds mapping layer (docs/decisions/lines-consolidation.md), shared by the live and historical odds pulls.
-- Ids are TEXT to match teamLog.game_id / team_id and players.player_id.

-- Odds API event -> NBA game: same two teams, nearest teamLog game within +/-2 days of the ET tip date
CREATE TABLE IF NOT EXISTS odds_events (
    event_id         TEXT PRIMARY KEY,
    game_id          TEXT NOT NULL,
    game_date        TEXT NOT NULL,  -- teamLog's date (after any reschedule)
    commence_time_et TEXT,
    home_team_id     TEXT,
    away_team_id     TEXT,
    matched_by       TEXT,           -- same_date / shift_+1d / shift_-2d ...
    created_at       TEXT
);
CREATE INDEX IF NOT EXISTS idx_odds_events_game ON odds_events (game_id);

-- Events with no single regular-season game, kept with the reason (never dropped silently)
CREATE TABLE IF NOT EXISTS odds_events_unmatched (
    event_id         TEXT PRIMARY KEY,
    commence_time_et TEXT,
    home_team        TEXT,
    away_team        TEXT,
    reason           TEXT,
    created_at       TEXT
);

-- Book player name -> player_id
CREATE TABLE IF NOT EXISTS player_alias (
    player_name TEXT PRIMARY KEY,  -- as the book lists it
    player_id   TEXT NOT NULL,
    source      TEXT,              -- exact / name_map / normalized / fuzzy / manual
    created_at  TEXT
);
