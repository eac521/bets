-- Bets placed for a day
-- :over_under = Over
SELECT p.name, b.bet_book, b.over_under, b.number, b.final_line, b.bet_amount
FROM bets b
JOIN players p USING (player_id)
WHERE b.date = :game_date
  AND b.over_under = :over_under
ORDER BY b.bet_amount DESC
