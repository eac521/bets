-- Calibration by week (threes model)
-- Predicted vs actual by week from :start_date to :end_date, regular season, DNPs excluded.
-- Expects one 10-class PMF (0-9) per player-day; a player-day with any other row count is dropped.
-- :start_date = 2026-10-01
WITH pmf AS (
    SELECT player_id, date,
           SUM(number * model_prob) AS mu,
           SUM(number * number * model_prob) AS m2,
           SUM(CASE WHEN number <= 0 THEN model_prob END) AS f0,
           SUM(CASE WHEN number <= 1 THEN model_prob END) AS f1,
           SUM(CASE WHEN number <= 2 THEN model_prob END) AS f2,
           SUM(CASE WHEN number <= 3 THEN model_prob END) AS f3,
           SUM(CASE WHEN number <= 4 THEN model_prob END) AS f4,
           SUM(CASE WHEN number <= 5 THEN model_prob END) AS f5,
           SUM(CASE WHEN number <= 6 THEN model_prob END) AS f6,
           SUM(CASE WHEN number <= 7 THEN model_prob END) AS f7,
           SUM(CASE WHEN number <= 8 THEN model_prob END) AS f8
    FROM predictions
    WHERE market = 'threes' AND date BETWEEN :start_date AND :end_date
    GROUP BY 1, 2
    HAVING COUNT(model_prob) = 10
),
scored AS (
    SELECT p.*, MIN(g.threesMade, 9) AS y, date(p.date, '-6 days', 'weekday 1') AS week
    FROM pmf p
    JOIN pgames g ON g.player_id = p.player_id AND g.game_date = p.date
    WHERE g.min > 0
      AND g.game_id LIKE '002%'
),
rows AS (
    SELECT week, * FROM scored
    UNION ALL
    SELECT 'All', * FROM scored
)
SELECT week,
       COUNT(*) AS n,
       COUNT(DISTINCT date) AS days,
       ROUND(AVG(mu), 3) AS pred_mean,
       ROUND(AVG(y), 3) AS actual_mean,
       ROUND(AVG((y - mu) * (y - mu)) / AVG(m2 - mu * mu), 3) AS sq_err_over_pred_var,
       ROUND(AVG(1 - f0), 3) AS pred_over_0_5, ROUND(AVG(y > 0), 3) AS act_over_0_5,
       ROUND(AVG(1 - f1), 3) AS pred_over_1_5, ROUND(AVG(y > 1), 3) AS act_over_1_5,
       ROUND(AVG(1 - f2), 3) AS pred_over_2_5, ROUND(AVG(y > 2), 3) AS act_over_2_5,
       ROUND(AVG(1 - f3), 3) AS pred_over_3_5, ROUND(AVG(y > 3), 3) AS act_over_3_5,
       ROUND(AVG(1 - f4), 3) AS pred_over_4_5, ROUND(AVG(y > 4), 3) AS act_over_4_5,
       ROUND(AVG((f0 - (y <= 0)) * (f0 - (y <= 0)) + (f1 - (y <= 1)) * (f1 - (y <= 1)) + (f2 - (y <= 2)) * (f2 - (y <= 2))
               + (f3 - (y <= 3)) * (f3 - (y <= 3)) + (f4 - (y <= 4)) * (f4 - (y <= 4)) + (f5 - (y <= 5)) * (f5 - (y <= 5))
               + (f6 - (y <= 6)) * (f6 - (y <= 6)) + (f7 - (y <= 7)) * (f7 - (y <= 7)) + (f8 - (y <= 8)) * (f8 - (y <= 8))), 4) AS rps
FROM rows
GROUP BY week
ORDER BY week
