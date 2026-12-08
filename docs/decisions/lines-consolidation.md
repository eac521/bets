# Odds consolidation: `playerLines` and `teamLines` (decided Dec 3, 2026)

Build on `dev` (`~/code/bets-dev` on the mini), release through `main` per `git-workflow.md`. Save this spec to `docs/decisions/` in the repo.

## Why
Odds live in five places with different schemas, and the live pull is missing game lines:
- `odds_live/` parquet (live snapshots, all 10 books, since Oct 27). Threes, points, PRA (main + alternate), first basket, first team basket and Q1 points are all pulled live. Game lines are **not**.
- `lines` table (SQLite): threes only, and only FanDuel, DraftKings and theScore, written by `create_todays_bets` whenever its 5-minute cache misses, so its timestamps are meaningless for CLV. Rows run from 2024-12-15 on.
- `odds_hist/` (threes, points, PRA, main + alt), `odds_hist_extra/` (first basket, first team basket, Q1 points), `odds_featured` (game lines): dev only.

Goal: **one raw layer, one mapping layer, two SQLite tables.**

## Decisions
1. **Raw layer:** every snapshot (open, morning, midday, close, manual refresh) of every market is kept as immutable long-format parquet, using the existing backfill row schema plus `source` (`live` / `hist`). The SQLite tables are derived from it and can be fully rebuilt.
2. **SQLite holds summaries only:** `playerLines` and `teamLines`, wide by book. The book set is fixed at 10 by the one-region billing cap (the code asserts against an 11th), so the columns are stable.
3. **Markets.** Player: threes, points, PRA (main + alternate each), first basket, first team basket, Q1 points. Team: `h2h` (moneyline), `spreads`, `totals`. Alternate spreads and totals are out of scope for v1.
4. **One mapping layer in `nba.db`:** `odds_events` and `player_alias`, shared by the live and historical pulls.
5. **Consensus fair probability:** equal weight across books in v1. A derived weighted consensus is added later, only if it beats equal weight out of sample (see Analysis).
6. **Dispersion:** SD of logit(fair p) is the main measure, with EAC's CV stored next to it. Both use two-way main-line quotes only and need at least 3 books. In the live data, Q1 points comes from FanDuel alone and first team basket from FanDuel and DraftKings alone, so their dispersion is always null.
7. **`lines` is retired** after the app moves to `playerLines`. Archive it to parquet first.
8. **`teams` table:** MIL (`1610612749`) renamed to Milwaukee Bucks on Dec 3. Audit the rest and fix at the source; no workarounds in code.
9. **Backfill pulls all four snapshots** (open, morning, midday, close) for the 2026-27 gaps (decided Dec 3).
10. **Prior seasons (2023-26) stay as dev parquet** until the blend work needs them (decided Dec 3). Only 2026-27 goes into prod.
11. **De-vig method is decided by the notebook** (`claude/devig-and-weights-notebook.md`): Shin vs power vs additive vs the current `market.py` method. Until then the builders use `market.py`'s method, with the de-vig as a swappable function argument, so a change means a rebuild and no code edits.
12. **Exchange quotes (Novig, Kalshi) are kept as is** (decided Dec 3, phase 2): no margin cap or filter. Their junk quotes on illiquid lines (e.g. −3233 one-sided, or two-way margins up to ~0.4) cause most of the large non-monotonic jumps in fair P(over) by number (16 jumps > 0.05 on Dec 2 + Oct 21 with them, 2 without).
13. **First basket / first team basket consensus is rescaled to sum to 1** over the field (the game, or the team) after the per-book field de-vig and the logit-mean consensus (decided Dec 3, phase 2). Books that list part of the field otherwise push the sum to 1.06 per game (median), up to 1.20.
14. **Points / PRA SD for fitted numbers: this season's regular-season games with minutes before the date, 10+ games** (decided Dec 3, phase 2). Fewer than 10 → no SD, so that player's unquoted numbers aren't fitted.
15. **Live snapshots stand in for the historical ones** (decided Dec 3, phase 4; answers Open question 1): live `open` (05:30) counts as `open` and live `close` (T−15 to 25) as `close`. The props backfill pulls only what live lacks; historical first-posted opens aren't pulled from Oct 28 on (about 37k credits). So `fair_p_open` is the 05:30 quote from Oct 28 on and the first-posted quote for Oct 20–27.
16. **Game-lines backfill: morning, midday and close** for Oct 28 → Dec 2, plus close for Oct 20–27 (decided Dec 3, phase 4). Live never pulled game lines before Dec 3, so a backfilled game's `teamLines` open is the 10:00 quote.
17. **`playerLines` is a `WITHOUT ROWID` table keyed by (`game_date`, `player_id`, `stat`, `number`, `side`)** (decided Dec 7): a player has one game per date, so `game_id` is a plain column. Rows are stored by the PK in date order, so there's no hidden rowid, no separate PK index and no date index.
18. **No row for a side no book quoted** (decided Dec 7; replaces "both sides for each number"): alternates are posted Over-only, so the Under rows carried no price, only 1 − the Over's fair p, which a query derives. They were 22% of the table; first basket "No" rows go the same way. A side quoted at the open but not the last snapshot (line move, void) keeps its row.
19. **Quotes filed under a game the player isn't in are dropped and logged** (decided Dec 7). The Odds API sometimes lists a player under another game that night (2023-11-17 and 2023-11-21 FanDuel, 2024-01-21 BetMGM); the raw parquet stays as is. A player with no box score for the game takes his `rosters` team on the date, else his latest `plyrLogs` team, so offseason moves (Kris Murray to MEM, Tobias Harris to SAS) aren't mistaken for misfiled quotes.
20. **The database holds the current season only** (decided Dec 7; confirms decision 10). Prior seasons stay as the raw `odds_hist` parquet and are built on demand, not stored in `nba.db`.

## Raw layer
- Long format: one row per game × snapshot × book × market × player (or team) × side × line.
- Columns: `game_date`, `commence_time_et`, `home_team`, `away_team`, `pull_sequence` (open / morning / midday / close / refresh), `snapshot_ts`, `book`, `market` (API key), `player_name` (null for team markets), `side`, `line`, `price`, `last_update`, `is_stale`, `source`.
- Game lines: one call to `/v4/sports/basketball_nba/odds` with `h2h,spreads,totals` covers every game for that snapshot.
- Player props: the per-event endpoint, as now.

## Mapping layer (`nba.db`)
**`odds_events`**: `event_id` (PK), `game_id`, `game_date`, `commence_time_et`, `home_team_id`, `away_team_id`, `matched_by`, `created_at`.
- Match on **team pair + the nearest scheduled `teamLog` game within ±2 days**, not team pair + exact date. The Dec 2 TOR-SAS / IND-ATL reschedule would have broken an exact-date join.
- Unmatched events go to a log table with the reason. Never drop them silently.

**`player_alias`**: `player_name` (as the book lists it), `player_id`, `source` (exact / name_map / normalized / fuzzy / manual), `created_at`.
- Migrate the 693 rows from `odds_hist.db`.
- Match against that game's roster (existing `--alias` logic). Coverage bar: 98%.

## `playerLines`
**Grain:** one row per `game_date` × `player_id` × `stat` × `number` × `side`, for every number and side any book quoted (main or alt) at the open or last snapshot. A side no book quoted has no row; its fair p is 1 − the other side's (decision 18).

**Freshness:** rows are rebuilt after every pull from the latest snapshot, so the app sees current prices during the day. `is_final` flips to 1 once the close snapshot (tip − 20 min) is loaded. Analysis and CLV use `is_final = 1` only.

| Column | Type | Notes |
|---|---|---|
| `game_id` | TEXT | |
| `game_date` | TEXT | `YYYY-MM-DD` |
| `player_id`, `team_id` | INTEGER | |
| `stat` | TEXT | `threes` / `points` / `pra` / `first_basket` / `first_team_basket` / `q1_points` |
| `number` | REAL | 0 for first basket |
| `side` | TEXT | `over` / `under` (`yes` / `no` for first basket) |
| `is_main` | INTEGER | 1 if this is the main line for the most books at the latest snapshot |
| `status` | TEXT | `ok` / `void` (player's market pulled: ruled out) / `no_close` |
| `fanduel`, `draftkings`, `betmgm`, `espnbet`, `pinnacle`, `williamhill_us`, `fanatics`, `betrivers`, `kalshi`, `novig` | INTEGER | Latest American price per book; null if not quoted. `espnbet` = theScore. Exchange prices are before fees |
| `n_books` | INTEGER | Books quoting this row |
| `fair_p_open` | REAL | Equal-weight consensus fair probability at the open |
| `fair_p_last` | REAL | Same, at the latest snapshot (the close once `is_final = 1`) |
| `fair_p_change` | REAL | `fair_p_last − fair_p_open`, probability points |
| `fair_source_open`, `fair_source_last` | TEXT | `quoted` / `fitted` |
| `logit_sd` | REAL | SD of logit(per-book fair p); two-way main-line quotes, ≥ 3 books, else null |
| `cv` | REAL | SD ÷ mean of per-book fair p; same restrictions |
| `book_mean_open`, `book_mean_last` | REAL | Consensus implied mean for the player-stat (repeated on each row) |
| `mean_cv` | REAL | CV of the books' implied means (a ratio scale, so CV is valid here) |
| `snapshot_ts`, `is_final`, `updated_at` | | |

**PK:** (`game_date`, `player_id`, `stat`, `number`, `side`), `WITHOUT ROWID` (decision 17). First basket uses `number = 0`, because SQLite treats NULLs as distinct in a PK.

### Fair probability, per book per snapshot
1. **Two-way quote at the number:** de-vig the pair (method per decision 11).
2. **One-sided alt quote:** de-vig with that book's main-line margin at the same snapshot.
3. **Number not quoted:** read it from the book's fitted distribution.
   - Threes: Poisson λ from the main line (`market.py`). Fit to the full alt ladder later.
   - Points / PRA: normal, mean from the main line, SD from the player's history strictly before the game date.
   - First basket / Q1: quoted only, no fitting.
4. **Under** = 1 − over (stored only where a book quoted the under).

**Consensus:** the mean of logit(fair p) across books that quoted the number at that snapshot. If none did (for example, the open quoted 2.5 and the row is 1.5), use the books' fitted values and set `fair_source = fitted`.

### Line moves and ruled-out players
- **The line moves (1.5 → 2.5):** rows are keyed by number, so `fair_p_change` at 1.5 is still defined, from the fitted distribution if needed. `book_mean_open → book_mean_last` is the one-number summary of the move.
- **The player is ruled out:** books pull his market, so there's no close. Set `status = void` and exclude the row from close stats and CLV.
- **A teammate is ruled out:** the line jumps. Keep it; it's real information. Later, join the injury-report pull to tag moves driven by news.

## `teamLines`
**Grain:** one row per `game_id` × `team_id` × `market` × `number` × `side`.
- `h2h`: `team_id` = the team, `number` = 0, `side` = `win`.
- `spreads`: `team_id` = the team, `number` = that team's spread (e.g. −5.5), `side` = `cover`.
- `totals`: `team_id` = 0 (game level), `number` = the total, `side` = `over` / `under`.

Columns: the same 10 book columns, `n_books`, `is_main`, `fair_p_open`, `fair_p_last`, `fair_p_change`, `logit_sd`, `cv`, `snapshot_ts`, `is_final`, `updated_at`.

**View `v_team_game_lines`:** one row per `game_id` × `team_id` with the consensus main spread, total and de-vigged win probability, open and last. It joins straight to `teamLog`. Per-book columns stay available for "the line at the book I bet".

## Live pull changes
- Player markets need no change: `live_markets` (`betting/constants.py`) already pulls threes, points and PRA (main + alternate), first basket, first team basket and Q1 points (confirmed in phase 0).
- Add the game-lines call at each scheduled pull.
- Keep the current schedule: `open` (05:30, after the morning run), `midday` (14:00), `close` (each game once, T−15 to 25 min). Refresh Lines button snapshots are currently tagged `manual` (the spec's `refresh`).
- After every pull, run the table builders for that date.

## 2026-27 backfill
- Scope: Oct 20 → present, **all four snapshots** (open, morning, midday, close). Pull **only the (game, snapshot, market) combinations missing from the live raw layer.** Historical calls cost 10× live calls.
- Live gaps found in phase 0: Oct 20–26 have no live snapshots (52 games); Oct 27 has `manual` snapshots only; Oct 31 has no midday; midday is short by 1–2 games on Oct 29, Nov 7, 13, 14, 15, 18, 20 and 21; Nov 1 has 8 of the 10 books. Game lines are missing live for every date.
- The live and historical snapshot definitions differ: historical `open` is the first posted quote (searched), `morning` is 10:00 and `close` is T−20; live `open` is 05:30 and `close` is T−15 to 25. The rule for "missing from the live raw layer" depends on how these map (see Open questions).
- Where live and historical both exist for a game, snapshot and market, the builders use live.
- Run `--estimate` first and report credits needed vs the balance before any paid call.
- 2026-27 historical parquet moves into prod's raw layer, so the prod tables can be built from it. 2023-26 stays in dev.

## Phases (stop and report after each)
0. **Inventory (read-only).** Markets and books in `odds_live` by date; rows per game-snapshot; parquet sizes; whether extras are pulled live; Odds API credits remaining; every code path that reads or writes `lines` (grep). **Done Dec 3:** 409 files, 21 MB, 5.83M rows; paid key 18,165 credits left. `lines` is written only by `create_todays_bets` (`app.py:121`) and read by its test mode (`app.py:110`), `player_view.lines_today`, `NBAodds.compare_live_lines` and `Notebooks/2526Runs.ipynb`.
1. **Mapping layer.** Create `odds_events` and `player_alias` in `nba.db`; migrate the alias rows; report 2026-27 match coverage and unmatched events. Audit `teams`.
2. **Builders.** `build_player_lines(date, devig=...)` and `build_team_lines(date, devig=...)`: idempotent (delete that date, then insert). Unit tests for: a line move with fitted fair p, a void (player ruled out), a two-way vs one-sided de-vig, fewer than 3 books → null dispersion, and the PK holding for first basket and totals.
3. **Live pull.** New markets and game lines; builders run after each pull. Check one full day: row counts by stat and book.
4. **Backfill.** Estimate → EAC approves → run → build tables for every 2026-27 date. Check: games per date match `teamLog`. **Done Dec 7:** all 2026-27 dates match `teamLog` in prod for `playerLines` and `teamLines` (games, `h2h`, `is_final`). Three game-lines closes (0022600001, 0022600056, 0022600165) had come back empty because the API's tip had drifted 5–10 min from the manifest's and the close call asked for the exact tip; the close call now asks for tip ± 30 min and keeps the task's own games. Re-pulled Dec 7 (90 credits, on the paid key because the historical key was deactivated; future historical pulls get their own key).
5. **App moves to the new tables.** `create_todays_bets`, Player tab, Tracking CLV (which reads `odds_live` close snapshots today, not `lines`), and `NBAodds.compare_live_lines`. Archive `lines` (all of it, 2024-12-15 on) to `nba/data/archive/`, verify for a few days, then drop it. Note: the `date` → `game_date` rename touches `lines`. That part is now moot; it's still needed for `bets` and `predictions`. Phase 0 found no uncommitted rename on `dev` (`~/nba_copy.db` still has `date`), and `nba/eda.py` `_date_col` accepts either name, which should go once the rename lands. **Part 1 done Dec 7:** `create_todays_bets`, test mode and the Player tab read `playerLines`; `compare_live_lines` removed; `lines` archived to `nba/data/archive/lines_2024-12-15_2026-12-07.parquet` (274,316 rows) and dropped from prod. **Done Dec 7:** Tracking CLV reads final `playerLines` rows, matched on `player_id` (was name matching on `odds_live` close snapshots). Same close p on every bet both matched; adds the Oct 20-27 bets the live close pull didn't cover (consensus matches 2,617 of 2,618 bets).

## Open questions (from phase 0, Dec 3)
1. **Snapshot mapping, live ↔ historical.** Does live `open` (05:30) count as historical `open` (first posted), `morning` (10:00), or neither? Same for live `close` (T−15 to 25) vs historical `close` (T−20). This sets which backfill combinations are "missing" and what `fair_p_open` means.
2. **`pull_sequence` label for the Refresh Lines button:** keep `manual` (what the 174 existing files use) or rename to `refresh`.
3. **`lines` archive file name:** the table covers 2024-12-15 on, not just 2026-27.
4. **Referenced files not in the repo:** `git-workflow.md` and `claude/devig-and-weights-notebook.md`.
5. **`is_stale`** is false on all 5.83M live rows. Check whether that's real or the flag isn't working before the builders use it.

## Analysis (separate from the build)
De-vig method choice and consensus weights: see `claude/devig-and-weights-notebook.md`. Add `fair_p_wtd` to the tables only if the weighted consensus beats equal weight out of sample. Separately test whether `logit_sd` or `cv` predicts model edge or outcome residuals; watch for the price confound in `cv`, which runs high for longshots.
