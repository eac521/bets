-- Defensive 3PT profile: last N games vs league
-- Each team's last :n games this regular season, vs the league over the same window. :n = 999 gives
-- season-to-date. "_vs_lg" = team minus league.
-- :n = 5
WITH played AS (
    SELECT sht.team_id, sht.game_id, sht.game_date,
           sht.lc_fga + sht.rc_fga                AS crn_fga,
           sht.abv_fga,
           sht.lc_fga + sht.rc_fga + sht.abv_fga  AS fg3a,
           sht.lc_fgm + sht.rc_fgm + sht.abv_fgm  AS fg3m,
           sht.wide_fg3a + sht.open_fg3a          AS wo_fg3a,
           CASE WHEN sht.wide_fg3a + sht.open_fg3a > 0 THEN 1 ELSE 0 END AS has_tracking,
           sht.ra_fga
    FROM shotsAllowed sht
    JOIN teamLog tl USING (team_id, game_id)
    WHERE sht.game_date < date('now', 'localtime')
      AND sht.game_id LIKE '002%'
      AND sht.lc_fga + sht.rc_fga + sht.abv_fga > 0
      AND tl.season = (SELECT MAX(season) FROM teamLog
                       WHERE game_date < date('now', 'localtime'))
),
lastn AS (
    SELECT p.*, -ts.teamResidThrees AS resid3,   -- + = allowed more than the offense usually makes
           ROW_NUMBER() OVER (PARTITION BY p.team_id ORDER BY p.game_date DESC) AS rn
    FROM played p
    LEFT JOIN teamShots ts ON ts.game_id = p.game_id AND ts.team_id <> p.team_id
),
agg AS (
    SELECT team_id,
           COUNT(*)                                                    AS games,
           AVG(resid3)                                                 AS resid,
           SUM(crn_fga) * 1.0 / COUNT(*)                               AS crn,
           SUM(abv_fga) * 1.0 / COUNT(*)                               AS abv,
           SUM(fg3m) * 1.0 / SUM(fg3a)                                 AS pct3,
           SUM(CASE WHEN has_tracking = 1 THEN wo_fg3a END) * 1.0
             / SUM(CASE WHEN has_tracking = 1 THEN fg3a END)           AS wo,
           SUM(ra_fga) * 1.0 / COUNT(*)                                AS rim
    FROM lastn
    WHERE rn <= :n
    GROUP BY team_id
),
lg AS (
    SELECT AVG(resid3)                                                 AS resid,
           SUM(crn_fga) * 1.0 / COUNT(*)                               AS crn,
           SUM(abv_fga) * 1.0 / COUNT(*)                               AS abv,
           SUM(fg3m) * 1.0 / SUM(fg3a)                                 AS pct3,
           SUM(CASE WHEN has_tracking = 1 THEN wo_fg3a END) * 1.0
             / SUM(CASE WHEN has_tracking = 1 THEN fg3a END)           AS wo,
           SUM(ra_fga) * 1.0 / COUNT(*)                                AS rim
    FROM lastn
    WHERE rn <= :n
)
SELECT * FROM (
SELECT t.teamAbrv                       AS team,
       a.games,
       ROUND(a.resid, 2)                AS resid_3pm,
       ROUND(a.crn, 1)                  AS crn_3pa_pg,
       ROUND(a.crn - lg.crn, 1)         AS crn_vs_lg,
       ROUND(a.abv, 1)                  AS abv_3pa_pg,
       ROUND(a.abv - lg.abv, 1)         AS abv_vs_lg,
       ROUND(a.pct3, 3)                 AS fg3_pct,
       ROUND(a.pct3 - lg.pct3, 3)       AS fg3_pct_vs_lg,
       ROUND(a.wo, 3)                   AS wide_open_rate,
       ROUND(a.wo - lg.wo, 3)           AS wide_open_vs_lg,
       ROUND(a.rim, 1)                  AS rim_fga_pg,
       ROUND(a.rim - lg.rim, 1)         AS rim_vs_lg
FROM agg a
CROSS JOIN lg
JOIN teams t USING (team_id)
UNION ALL
SELECT 'LG', NULL, ROUND(resid, 2), ROUND(crn, 1), 0, ROUND(abv, 1), 0,
       ROUND(pct3, 3), 0, ROUND(wo, 3), 0, ROUND(rim, 1), 0
FROM lg
)
ORDER BY team = 'LG' DESC, team
