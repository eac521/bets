-- Player detail for one book on a day
-- One row per threes bet at :bet_book (e.g. BetMGM, FanDuel, DraftKings). Voids show void = 1 and profit 0.
SELECT p.name, b.number, b.over_under, b.bet_amount, b.final_line,
       pl.abv_fgm + pl.rc_fgm + pl.lc_fgm AS made,
       COALESCE(pl.min, 0) = 0 AS void,
       CASE WHEN COALESCE(pl.min, 0) = 0 THEN NULL
            WHEN (pl.abv_fgm + pl.rc_fgm + pl.lc_fgm > b.number AND b.over_under = 'Over')
              OR (pl.abv_fgm + pl.rc_fgm + pl.lc_fgm < b.number AND b.over_under = 'Under') THEN 1 ELSE 0 END AS win,
       ROUND(CASE WHEN COALESCE(pl.min, 0) = 0 THEN 0
                  WHEN (pl.abv_fgm + pl.rc_fgm + pl.lc_fgm > b.number AND b.over_under = 'Over')
                    OR (pl.abv_fgm + pl.rc_fgm + pl.lc_fgm < b.number AND b.over_under = 'Under')
                  THEN CASE WHEN b.final_line < 0 THEN ABS(100 / b.final_line) * b.bet_amount
                            ELSE b.final_line / 100 * b.bet_amount END
                  ELSE -b.bet_amount END, 2) AS profit
FROM bets b
JOIN players p USING (player_id)
LEFT JOIN plyrLogs pl ON pl.game_date = b.date AND pl.player_id = b.player_id
WHERE b.date = :game_date
  AND b.bet_book = :bet_book
  AND b.market = 'threes'
ORDER BY profit
