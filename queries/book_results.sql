-- Book results for a day
-- Threes bets graded against the box score, one row per book. Voids (player didn't play) are counted
-- separately and left out of plays, win rate and profit (stake refunded). Free bets and boosts are not
-- adjusted: Pikkit is the source of truth for the bankroll.
WITH graded AS (
    SELECT b.bet_book, b.bet_amount, b.final_line,
           COALESCE(pl.min, 0) = 0 AS void,
           (pl.abv_fgm + pl.rc_fgm + pl.lc_fgm > b.number AND b.over_under = 'Over')
        OR (pl.abv_fgm + pl.rc_fgm + pl.lc_fgm < b.number AND b.over_under = 'Under') AS won
    FROM bets b
    LEFT JOIN plyrLogs pl ON pl.game_date = b.date AND pl.player_id = b.player_id
    WHERE b.date = :game_date
      AND b.market = 'threes'
)
SELECT bet_book,
       SUM(void)                                      AS voids,
       SUM(NOT void)                                  AS plays,
       SUM(won AND NOT void)                          AS wins,
       ROUND(AVG(CASE WHEN NOT void THEN won END), 3) AS win_rate,
       ROUND(SUM(CASE WHEN NOT void THEN bet_amount END), 2) AS staked,
       ROUND(SUM(CASE WHEN void THEN 0
                      WHEN won AND final_line < 0 THEN ABS(100 / final_line) * bet_amount
                      WHEN won THEN final_line / 100 * bet_amount
                      ELSE -bet_amount END), 2)       AS profit
FROM graded
GROUP BY bet_book
ORDER BY profit DESC
