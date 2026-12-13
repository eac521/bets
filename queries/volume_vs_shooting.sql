-- Threes bets: volume vs shooting, before vs after a date
-- usual = the player's previous 10 games played (the bet's game excluded).
-- :start_date = 2026-10-01
-- :split_date = 2026-11-14
WITH g AS (
    SELECT player_id, game_date, threesMade AS fg3m, threesAtt AS fg3a,
           SUM(threesAtt) OVER w10 AS a10, SUM(threesMade) OVER w10 AS m10, COUNT(*) OVER w10 AS n10
    FROM pgames
    WHERE min > 0
    WINDOW w10 AS (PARTITION BY player_id ORDER BY game_date ROWS BETWEEN 10 PRECEDING AND 1 PRECEDING)
),
bt AS (
    SELECT CASE WHEN b.date >= :split_date THEN 'b ' || :split_date || '+' ELSE 'a before' END AS period,
           b.over_under AS side, b.bet_amount AS stake, g.fg3m, g.fg3a,
           1.0 * g.a10 / g.n10 AS base_a, 1.0 * g.m10 / g.a10 AS base_p,
           CASE WHEN b.over_under = 'Over' THEN g.fg3m > b.number ELSE g.fg3m < b.number END AS won
    FROM bets b
    JOIN g ON g.player_id = b.player_id AND g.game_date = b.date
    WHERE b.market = 'threes' AND b.date >= :start_date AND g.a10 > 0
),
rows AS (
    SELECT period, side, CASE WHEN won THEN 'won' ELSE 'lost' END AS result, * FROM bt
    UNION ALL
    SELECT period, side, 'all', * FROM bt
)
SELECT period, side, result,
       COUNT(*) AS bets,
       ROUND(SUM(stake), 0) AS staked,
       ROUND(AVG(fg3a), 2) AS fg3a,
       ROUND(AVG(base_a), 2) AS usual_fg3a,
       ROUND(1.0 * SUM(fg3m) / SUM(fg3a), 3) AS fg3_pct,
       ROUND(SUM(base_p * fg3a) / SUM(fg3a), 3) AS usual_pct,
       ROUND(AVG((fg3a - base_a) * base_p), 3) AS from_volume,
       ROUND(AVG(fg3m - fg3a * base_p), 3) AS from_shooting,
       ROUND(AVG(CASE WHEN fg3a >= 2 AND 1.0 * fg3m / fg3a >= 0.5 THEN 1.0 ELSE 0 END), 3) AS hot_50,
       ROUND(AVG(CASE WHEN fg3a >= 2 AND 1.0 * fg3m / fg3a <= 0.3 THEN 1.0 ELSE 0 END), 3) AS cold_30
FROM rows
GROUP BY period, side, result
ORDER BY period, side, result
