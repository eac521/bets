-- Odds summary tables (docs/decisions/lines-consolidation.md), derived from the raw odds parquet by nba/lines.py
-- and rebuilt per game_date. Ids are TEXT to match teamLog, plyrLogs and players.
-- Book columns: latest American price per book (API keys; espnbet = theScore); exchange prices are before fees.

CREATE TABLE IF NOT EXISTS playerLines (
    game_id          TEXT NOT NULL,
    game_date        TEXT NOT NULL,
    player_id        TEXT NOT NULL,
    team_id          TEXT,
    stat             TEXT NOT NULL,   -- threes / points / pra / first_basket / first_team_basket / q1_points
    number           REAL NOT NULL,   -- 0 for first basket / first team basket
    side             TEXT NOT NULL,   -- over / under, yes / no
    is_main          INTEGER,
    status           TEXT,            -- ok / void / no_close
    fanduel INTEGER, draftkings INTEGER, betmgm INTEGER, espnbet INTEGER, pinnacle INTEGER,
    williamhill_us INTEGER, fanatics INTEGER, betrivers INTEGER, kalshi INTEGER, novig INTEGER,
    n_books          INTEGER,
    fair_p_open      REAL,
    fair_p_last      REAL,
    fair_p_change    REAL,
    fair_source_open TEXT,            -- quoted / fitted
    fair_source_last TEXT,
    logit_sd         REAL,
    cv               REAL,
    book_mean_open   REAL,
    book_mean_last   REAL,
    mean_cv          REAL,
    snapshot_ts      TEXT,
    is_final         INTEGER,
    updated_at       TEXT,
    PRIMARY KEY (game_date, player_id, stat, number, side)   -- a player has one game per date, so game_id isn't needed
) WITHOUT ROWID;   -- rows stored by the PK (date first): no rowid, no separate PK or date index (Dec 7)
CREATE INDEX IF NOT EXISTS idx_playerLines_player ON playerLines (player_id, stat);

-- h2h: team_id = the team, number 0, side win; spreads: number = that team's spread, side cover;
-- totals: team_id '0' (game level), number = the total, side over / under
CREATE TABLE IF NOT EXISTS teamLines (
    game_id          TEXT NOT NULL,
    game_date        TEXT NOT NULL,
    team_id          TEXT NOT NULL,
    market           TEXT NOT NULL,   -- h2h / spreads / totals
    number           REAL NOT NULL,
    side             TEXT NOT NULL,   -- win / cover / over / under
    is_main          INTEGER,
    fanduel INTEGER, draftkings INTEGER, betmgm INTEGER, espnbet INTEGER, pinnacle INTEGER,
    williamhill_us INTEGER, fanatics INTEGER, betrivers INTEGER, kalshi INTEGER, novig INTEGER,
    n_books          INTEGER,
    fair_p_open      REAL,
    fair_p_last      REAL,
    fair_p_change    REAL,
    logit_sd         REAL,
    cv               REAL,
    snapshot_ts      TEXT,
    is_final         INTEGER,
    updated_at       TEXT,
    PRIMARY KEY (game_id, team_id, market, number, side)
);
CREATE INDEX IF NOT EXISTS idx_teamLines_date ON teamLines (game_date);

-- One row per game_id x team_id: consensus main spread and total, and de-vigged win probability, open and last.
-- Joins to teamLog on (game_id, team_id).
DROP VIEW IF EXISTS v_team_game_lines;
CREATE VIEW v_team_game_lines AS
SELECT g.game_id, g.game_date, g.team_id,
       s.number      AS spread,
       s.fair_p_open AS cover_p_open,
       s.fair_p_last AS cover_p_last,
       t.number      AS total,
       t.fair_p_open AS over_p_open,
       t.fair_p_last AS over_p_last,
       w.fair_p_open AS win_p_open,
       w.fair_p_last AS win_p_last,
       g.is_final
FROM (SELECT DISTINCT game_id, game_date, team_id, is_final FROM teamLines WHERE team_id != '0') g
LEFT JOIN teamLines s ON s.game_id = g.game_id AND s.team_id = g.team_id AND s.market = 'spreads' AND s.is_main = 1
LEFT JOIN teamLines t ON t.game_id = g.game_id AND t.team_id = '0' AND t.market = 'totals' AND t.side = 'over' AND t.is_main = 1
LEFT JOIN teamLines w ON w.game_id = g.game_id AND w.team_id = g.team_id AND w.market = 'h2h';
