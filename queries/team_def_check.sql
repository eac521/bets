-- Team defense check: two teams vs league
-- Last :n games and season-to-date for :team_a, :team_b and the league. Played games only: team_def holds
-- the schedule through April as placeholder rows (threes_fga = 0) until the box score is loaded.
-- :season = 2026-27
-- :n = 5
-- :team_a = BOS
-- :team_b = NYK
WITH def AS (
    SELECT team, game_date, pace, defensive_rating,
           threes_fga,
           lc_fgm + rc_fgm + abv_fgm AS threes_fgm,
           open_fg3a, wide_fg3a,
           CASE WHEN wide_fg3a IS NOT NULL THEN threes_fga END AS trk_fga,   -- denominator only where tracking loaded
           ROW_NUMBER() OVER (PARTITION BY team ORDER BY game_date DESC) AS recency   -- 1 = latest game
    FROM team_def
    WHERE season = :season
      AND game_id LIKE '002%'
      AND game_date < date('now', 'localtime')
      AND threes_fga > 0
),
sums AS (
    SELECT team, 'L' || :n AS span, COUNT(*) AS games,
           SUM(pace) AS pace, SUM(defensive_rating) AS def_rtg,
           SUM(threes_fga) AS fga3, SUM(threes_fgm) AS fgm3,
           SUM(open_fg3a) AS open3, SUM(wide_fg3a) AS wide3, SUM(trk_fga) AS trk
    FROM def
    WHERE recency <= :n
    GROUP BY team
    UNION ALL
    SELECT team, 'Season', COUNT(*),
           SUM(pace), SUM(defensive_rating),
           SUM(threes_fga), SUM(threes_fgm),
           SUM(open_fg3a), SUM(wide_fg3a), SUM(trk_fga)
    FROM def
    GROUP BY team
),
stacked AS (
    SELECT * FROM sums
    UNION ALL
    SELECT 'LEAGUE', span, SUM(games), SUM(pace), SUM(def_rtg),
           SUM(fga3), SUM(fgm3), SUM(open3), SUM(wide3), SUM(trk)
    FROM sums
    GROUP BY span
)
SELECT team, span, games,
       ROUND(fga3 / games, 1)                AS fg3a,
       ROUND(fgm3 * 1.0 / games, 1)          AS fg3m,
       ROUND(fgm3 / fga3, 3)                 AS fg3_pct,
       ROUND(wide3 * 1.0 / trk, 3)           AS wide3_rate,
       ROUND((open3 + wide3) * 1.0 / trk, 3) AS good3_rate,
       ROUND(pace / games, 1)                AS pace,
       ROUND(def_rtg / games, 1)             AS def_rating
FROM stacked
WHERE team IN (:team_a, :team_b, 'LEAGUE')
ORDER BY team = 'LEAGUE', team, span
