-- Team 3PA allowed vs league
-- Team three-point attempts allowed per game minus league average (team - league): L10, L30, season-to-date.
-- Positive = team allows more than league. Same filters as shotsAllowedRolling.sql.
WITH games AS (
    SELECT sa.team_id, sa.game_date, sa.abv_fga, sa.crn_fga, sa.wide_fg3a, sa.open_fg3a,
           ROW_NUMBER() OVER (PARTITION BY sa.team_id ORDER BY sa.game_date DESC) AS rn
    FROM shotsAllowed sa
    WHERE sa.game_id LIKE '002%'
      AND substr(sa.game_id, 4, 2) = (SELECT MAX(substr(game_id, 4, 2)) FROM shotsAllowed
                                      WHERE game_id LIKE '002%' AND abv_fga + crn_fga > 0)
      AND sa.abv_fga + sa.crn_fga > 0
),
team AS (
    SELECT t.teamAbrv AS team,
           COUNT(*) AS gp,
           AVG(CASE WHEN g.rn <= 10 THEN g.abv_fga END)   AS abv_fga_l10,
           AVG(CASE WHEN g.rn <= 30 THEN g.abv_fga END)   AS abv_fga_l30,
           AVG(g.abv_fga)                                 AS abv_fga_szn,
           AVG(CASE WHEN g.rn <= 10 THEN g.crn_fga END)   AS crn_fga_l10,
           AVG(CASE WHEN g.rn <= 30 THEN g.crn_fga END)   AS crn_fga_l30,
           AVG(g.crn_fga)                                 AS crn_fga_szn,
           AVG(CASE WHEN g.rn <= 10 THEN g.wide_fg3a END) AS wide_fg3a_l10,
           AVG(CASE WHEN g.rn <= 30 THEN g.wide_fg3a END) AS wide_fg3a_l30,
           AVG(g.wide_fg3a)                               AS wide_fg3a_szn,
           AVG(CASE WHEN g.rn <= 10 THEN g.open_fg3a END) AS open_fg3a_l10,
           AVG(CASE WHEN g.rn <= 30 THEN g.open_fg3a END) AS open_fg3a_l30,
           AVG(g.open_fg3a)                               AS open_fg3a_szn
    FROM games g
    JOIN teams t ON t.team_id = g.team_id
    GROUP BY t.teamAbrv
),
league AS (
    SELECT AVG(abv_fga_l10) AS abv_fga_l10, AVG(abv_fga_l30) AS abv_fga_l30, AVG(abv_fga_szn) AS abv_fga_szn,
           AVG(crn_fga_l10) AS crn_fga_l10, AVG(crn_fga_l30) AS crn_fga_l30, AVG(crn_fga_szn) AS crn_fga_szn,
           AVG(wide_fg3a_l10) AS wide_fg3a_l10, AVG(wide_fg3a_l30) AS wide_fg3a_l30, AVG(wide_fg3a_szn) AS wide_fg3a_szn,
           AVG(open_fg3a_l10) AS open_fg3a_l10, AVG(open_fg3a_l30) AS open_fg3a_l30, AVG(open_fg3a_szn) AS open_fg3a_szn
    FROM team
)
SELECT t.team, t.gp,
       ROUND(t.abv_fga_l10 - l.abv_fga_l10, 1)     AS abv_fga_l10_res,
       ROUND(t.abv_fga_l30 - l.abv_fga_l30, 1)     AS abv_fga_l30_res,
       ROUND(t.abv_fga_szn - l.abv_fga_szn, 1)     AS abv_fga_szn_res,
       ROUND(t.crn_fga_l10 - l.crn_fga_l10, 1)     AS crn_fga_l10_res,
       ROUND(t.crn_fga_l30 - l.crn_fga_l30, 1)     AS crn_fga_l30_res,
       ROUND(t.crn_fga_szn - l.crn_fga_szn, 1)     AS crn_fga_szn_res,
       ROUND(t.wide_fg3a_l10 - l.wide_fg3a_l10, 1) AS wide_fg3a_l10_res,
       ROUND(t.wide_fg3a_l30 - l.wide_fg3a_l30, 1) AS wide_fg3a_l30_res,
       ROUND(t.wide_fg3a_szn - l.wide_fg3a_szn, 1) AS wide_fg3a_szn_res,
       ROUND(t.open_fg3a_l10 - l.open_fg3a_l10, 1) AS open_fg3a_l10_res,
       ROUND(t.open_fg3a_l30 - l.open_fg3a_l30, 1) AS open_fg3a_l30_res,
       ROUND(t.open_fg3a_szn - l.open_fg3a_szn, 1) AS open_fg3a_szn_res
FROM team t
CROSS JOIN league l
ORDER BY t.team;
