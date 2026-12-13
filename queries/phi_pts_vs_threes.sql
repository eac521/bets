-- Phi coefficient: points vs threes per player, vs league (main lines)
-- pts_line / threes_line = the main lines on :game_date (blank if the player has none that day); history is
-- games before :game_date. Players with lines that day come first, each group sorted weakest link vs league first.
-- Filters (applied last): :todays_games_only = Yes keeps only players with lines on :game_date;
-- :team = a team abbreviation (e.g. BOS) keeps only that team's game on :game_date (both teams), all = every game.
-- "True" = points :pts_side AND threes :threes_side (Over / Under), each graded against that game's main
-- line in playerLines (is_main = 1, status ok). Only games with both main lines and minutes played count.
-- phi > 0 = the combo hits together more than independence; phi_vs_lg = player minus the "standard player"
-- (games-weighted average of the players' own phis). Pooling all games instead would mostly measure that
-- high scorers make more threes. phi_z ~ (phi - league phi) * sqrt(games): |phi_z| under ~2 is noise.
-- phi is left blank unless each leg hits and misses at least :min_margin times.
-- p_both = how often the combo hit; p_both_if_indep = from this player's own leg hit rates;
-- p_both_mkt_indep = average of the two legs' no-vig fair prices multiplied (the market if the legs were independent).
-- :start_date = 2026-10-01
-- :pts_side = Over
-- :threes_side = Under
-- :min_games = 10
-- :min_margin = 3
-- :todays_games_only = Yes
-- :team = all
WITH g AS (
    SELECT pl.player_id,
           CASE WHEN :pts_side = 'Over' THEN pl.pts > lp.number ELSE pl.pts < lp.number END AS p_true,
           CASE WHEN :threes_side = 'Over' THEN pl.abv_fgm + pl.rc_fgm + pl.lc_fgm > lt.number
                ELSE pl.abv_fgm + pl.rc_fgm + pl.lc_fgm < lt.number END AS t_true,
           lp.fair_p_last * lt.fair_p_last AS mkt_indep
    FROM plyrLogs pl
    JOIN playerLines lp ON lp.game_id = pl.game_id AND lp.player_id = pl.player_id
     AND lp.stat = 'points' AND lp.is_main = 1 AND lp.status = 'ok' AND lp.side = lower(:pts_side)
    JOIN playerLines lt ON lt.game_id = pl.game_id AND lt.player_id = pl.player_id
     AND lt.stat = 'threes' AND lt.is_main = 1 AND lt.status = 'ok' AND lt.side = lower(:threes_side)
    WHERE pl.game_date >= :start_date AND pl.game_date < :game_date
      AND pl.game_id LIKE '002%'
      AND pl.min > 0
),
matrix AS (   -- a = both true, b = points only, c = threes only, d = neither
    SELECT player_id,
           SUM(p_true AND t_true)         AS a,
           SUM(p_true AND NOT t_true)     AS b,
           SUM(NOT p_true AND t_true)     AS c,
           SUM(NOT p_true AND NOT t_true) AS d,
           AVG(mkt_indep)                 AS mkt_indep
    FROM g
    GROUP BY player_id
    HAVING COUNT(*) >= :min_games
),
phi AS (
    SELECT player_id, a, b, c, d, a + b + c + d AS n, mkt_indep,
           CASE WHEN MIN(a + b, c + d, a + c, b + d) >= :min_margin   -- each leg hits and misses often enough
                THEN (1.0 * a * d - 1.0 * b * c) / SQRT(1.0 * (a + b) * (c + d) * (a + c) * (b + d)) END AS phi
    FROM matrix
),
withlg AS (
    SELECT * FROM phi
    UNION ALL
    SELECT NULL, SUM(a), SUM(b), SUM(c), SUM(d), SUM(n), SUM(mkt_indep * n) / SUM(n), SUM(phi * n) / SUM(n)
    FROM phi WHERE phi IS NOT NULL
),
lg AS (SELECT phi FROM withlg WHERE player_id IS NULL),
day AS (   -- main lines on :game_date
    SELECT player_id, MAX(game_id) AS game_id,
           MAX(CASE WHEN stat = 'points' THEN number END) AS pts_line,
           MAX(CASE WHEN stat = 'threes' THEN number END) AS threes_line
    FROM playerLines
    WHERE game_date = :game_date AND is_main = 1 AND status = 'ok' AND side = 'over'
      AND stat IN ('points', 'threes')
    GROUP BY player_id
)
SELECT COALESCE(p.name, 'LEAGUE') AS name, x.player_id, t.pts_line, t.threes_line, x.n AS games,
       x.a AS both_true, x.b AS pts_only, x.c AS threes_only, x.d AS neither,
       ROUND(1.0 * x.a / x.n, 3)                              AS p_both,
       ROUND(1.0 * (x.a + x.b) / x.n * (x.a + x.c) / x.n, 3)  AS p_both_if_indep,
       ROUND(x.mkt_indep, 3)                                  AS p_both_mkt_indep,
       ROUND(x.phi, 3)                                        AS phi,
       ROUND(x.phi - lg.phi, 3)                               AS phi_vs_lg,
       ROUND((x.phi - lg.phi) * SQRT(x.n), 2)                 AS phi_z
FROM withlg x
CROSS JOIN lg
LEFT JOIN players p USING (player_id)
LEFT JOIN day t USING (player_id)
WHERE x.player_id IS NULL   -- the LEAGUE row always shows
   OR ((:todays_games_only <> 'Yes' OR t.player_id IS NOT NULL)
       AND (:team = 'all' OR t.game_id IN (SELECT pl.game_id FROM playerLines pl JOIN teams tm USING (team_id)
                                           WHERE pl.game_date = :game_date AND tm.teamAbrv = upper(:team))))
ORDER BY x.player_id IS NOT NULL, t.player_id IS NULL, x.phi IS NULL,
         (x.phi - lg.phi) * CASE WHEN lg.phi < 0 THEN -1 ELSE 1 END   -- weakest link vs league first
