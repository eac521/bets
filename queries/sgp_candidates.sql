-- SGP candidates for a day: points + threes
-- For each player with main points and threes lines on :game_date, the joint probability of
-- points :pts_side AND threes :threes_side three ways:
--   joint_indep  = p_pts * p_threes (legs independent)
--   joint_lg     = with the league "standard player" phi (roughly how a book pricing a standard correlation sees it)
--   joint_player = with this player's own phi from games since :start_date, before :game_date
-- edge = joint_player - joint_lg: > 0 means the combo is likelier for this player than standard pricing implies.
-- p_threes = your model (predictions, market threes); p_pts = no-vig fair price of the main points line.
-- Joint from phi: p1*p2 + phi*sqrt(p1(1-p1)p2(1-p2)), kept within the possible range.
-- Player phi is shrunk toward league: (n*phi + :shrink_games*lg) / (n + :shrink_games); 0 = no shrinkage.
-- :start_date = 2026-10-01
-- :pts_side = Over
-- :threes_side = Under
-- :min_games = 10
-- :min_margin = 3
-- :shrink_games = 0
WITH hist AS (   -- past games graded against their main lines
    SELECT pl.player_id,
           CASE WHEN :pts_side = 'Over' THEN pl.pts > lp.number ELSE pl.pts < lp.number END AS p_true,
           CASE WHEN :threes_side = 'Over' THEN pl.abv_fgm + pl.rc_fgm + pl.lc_fgm > lt.number
                ELSE pl.abv_fgm + pl.rc_fgm + pl.lc_fgm < lt.number END AS t_true
    FROM plyrLogs pl
    JOIN playerLines lp ON lp.game_id = pl.game_id AND lp.player_id = pl.player_id
     AND lp.stat = 'points' AND lp.is_main = 1 AND lp.status = 'ok' AND lp.side = 'over'
    JOIN playerLines lt ON lt.game_id = pl.game_id AND lt.player_id = pl.player_id
     AND lt.stat = 'threes' AND lt.is_main = 1 AND lt.status = 'ok' AND lt.side = 'over'
    WHERE pl.game_date >= :start_date AND pl.game_date < :game_date
      AND pl.game_id LIKE '002%'
      AND pl.min > 0
),
matrix AS (
    SELECT player_id,
           SUM(p_true AND t_true) AS a, SUM(p_true AND NOT t_true) AS b,
           SUM(NOT p_true AND t_true) AS c, SUM(NOT p_true AND NOT t_true) AS d
    FROM hist
    GROUP BY player_id
    HAVING COUNT(*) >= :min_games
),
phi AS (
    SELECT player_id, a + b + c + d AS n,
           CASE WHEN MIN(a + b, c + d, a + c, b + d) >= :min_margin
                THEN (1.0 * a * d - 1.0 * b * c) / SQRT(1.0 * (a + b) * (c + d) * (a + c) * (b + d)) END AS phi
    FROM matrix
),
lg AS (SELECT SUM(phi * n) / SUM(n) AS phi FROM phi WHERE phi IS NOT NULL),
today AS (
    SELECT lp.player_id, lp.number AS pts_line, lt.number AS threes_line,
           lp.fair_p_last AS p_pts, lt.fair_p_last AS p_threes_book
    FROM playerLines lp
    JOIN playerLines lt ON lt.game_id = lp.game_id AND lt.player_id = lp.player_id
     AND lt.stat = 'threes' AND lt.is_main = 1 AND lt.status = 'ok' AND lt.side = lower(:threes_side)
    WHERE lp.game_date = :game_date
      AND lp.stat = 'points' AND lp.is_main = 1 AND lp.status = 'ok' AND lp.side = lower(:pts_side)
),
model AS (   -- your PMF -> probability of the threes leg at today's main line
    SELECT t.player_id,
           SUM(CASE WHEN (:threes_side = 'Over' AND pr.number > t.threes_line)
                      OR (:threes_side = 'Under' AND pr.number < t.threes_line) THEN pr.model_prob ELSE 0 END) AS p_threes
    FROM today t
    JOIN predictions pr ON pr.player_id = t.player_id AND pr.date = :game_date AND pr.market = 'threes'
    GROUP BY t.player_id
),
j AS (
    SELECT t.*, m.p_threes, ph.n AS games, ph.phi AS phi_raw,
           (ph.n * ph.phi + :shrink_games * lg.phi) / (ph.n + :shrink_games) AS phi_player, lg.phi AS phi_lg,
           SQRT(t.p_pts * (1 - t.p_pts) * m.p_threes * (1 - m.p_threes)) AS sd,
           MAX(0, t.p_pts + m.p_threes - 1) AS lo, MIN(t.p_pts, m.p_threes) AS hi
    FROM today t
    JOIN model m USING (player_id)
    LEFT JOIN phi ph USING (player_id)
    CROSS JOIN lg
)
SELECT p.name, j.pts_line, j.threes_line,
       ROUND(j.p_pts, 3) AS p_pts, ROUND(j.p_threes, 3) AS p_threes, ROUND(j.p_threes_book, 3) AS p_threes_book,
       j.games, ROUND(j.phi_raw, 3) AS phi_raw, ROUND(j.phi_player, 3) AS phi_player, ROUND(j.phi_lg, 3) AS phi_lg,
       ROUND(j.p_pts * j.p_threes, 3)                                         AS joint_indep,
       ROUND(MIN(j.hi, MAX(j.lo, j.p_pts * j.p_threes + j.phi_lg * j.sd)), 3)     AS joint_lg,
       ROUND(MIN(j.hi, MAX(j.lo, j.p_pts * j.p_threes + j.phi_player * j.sd)), 3) AS joint_player,
       ROUND(MIN(j.hi, MAX(j.lo, j.p_pts * j.p_threes + j.phi_player * j.sd))
           - MIN(j.hi, MAX(j.lo, j.p_pts * j.p_threes + j.phi_lg * j.sd)), 3)      AS edge,
       ROUND((j.phi_raw - j.phi_lg) * SQRT(j.games), 2)                       AS phi_z
FROM j
JOIN players p USING (player_id)
ORDER BY edge IS NULL, edge DESC
