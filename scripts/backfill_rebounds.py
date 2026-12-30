'''
One-off: fill the 10 rebound split / tracking columns in plyrLogs where a failed pull was saved as 0 (one NBA.com call
per date). Only UPDATEs rows that are blank (0 or null) in all 10 columns, and only when the pulled offensive + defensive
rebounds equal the box score reb. Never inserts or deletes. Commits per date; finished dates drop off the list, so it can
be stopped and rerun. Without --apply it only lists the dates and writes nothing.
Usage (back up the DB first, per CLAUDE.md):
    python scripts/backfill_rebounds.py --db <path to nba.db> [--dates 2025-12-16 2026-01-18] [--apply]
'''
import argparse
import sqlite3
import time

from nba_api.stats.endpoints import LeagueDashPtStats

from nba.NBAetl import etl

cols = ['OREB', 'OREB_CONTEST', 'OREB_CHANCES', 'OREB_CHANCE_DEFER', 'AVG_OREB_DIST',
        'DREB', 'DREB_CONTEST', 'DREB_CHANCES', 'DREB_CHANCE_DEFER', 'AVG_DREB_DIST']
blank = ' AND '.join(f'COALESCE({c.lower()}, 0) = 0' for c in cols)
games = "min > 0 AND game_id LIKE '002%'"

ap = argparse.ArgumentParser()
ap.add_argument('--db', required=True)
ap.add_argument('--dates', nargs='*', help='default: every date where a player has rebounds but no split')
ap.add_argument('--apply', action='store_true', help='write; without it, only list the dates')
args = ap.parse_args()

con = sqlite3.connect(args.db, timeout=60) if args.apply else sqlite3.connect(f'file:{args.db}?mode=ro', uri=True)
gaps = dict(con.execute(f'SELECT game_date, SUM(reb > 0 AND {blank}) FROM plyrLogs WHERE {games} GROUP BY 1 HAVING SUM(reb > 0 AND {blank}) > 0 ORDER BY 1'))
dates = args.dates or list(gaps)
print(f'{args.db}: {len(gaps)} dates, {sum(gaps.values()):,} player-games with rebounds but no split')
if not args.apply:
    for season in sorted({etl.derive_season(None, d) for d in dates}):
        ds = [d for d in dates if etl.derive_season(None, d) == season]
        print(f'{season}: {len(ds)} dates, {sum(gaps.get(d, 0) for d in ds):,} player-games, {ds[0]} to {ds[-1]}')
    raise SystemExit('list only, nothing written')

for d in dates:
    try:
        df = LeagueDashPtStats(date_from_nullable=d, date_to_nullable=d, season=etl.derive_season(None, d),
                               pt_measure_type='Rebounding', player_or_team='Player', timeout=60).get_data_frames()[0]
        df['PLAYER_ID'] = df.PLAYER_ID.astype(int).astype(str)
        with con:
            n = con.executemany(f"UPDATE plyrLogs SET {', '.join(f'{c.lower()} = ?' for c in cols)} "
                                f"WHERE player_id = ? AND game_date = ? AND {games} AND {blank} AND reb = ? + ?",
                                [r + [d, r[0], r[5]] for r in df[cols + ['PLAYER_ID']].values.tolist()]).rowcount
        left = con.execute(f'SELECT COUNT(*) FROM plyrLogs WHERE game_date = ? AND {games} AND reb > 0 AND {blank}', (d,)).fetchone()[0]
        print(f'{d}: {len(df)} players returned, {n} rows updated, {left} still blank', flush=True)
    except Exception as e:
        print(f'{d}: failed, nothing written - {e!r}', flush=True)
    time.sleep(.8)
