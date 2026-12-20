'''
One-off: fill the touches columns on existing playerTracking rows (one NBA.com call per date). Only UPDATEs those
8 columns; never inserts rows. Commits per date and skips dates already filled, so it can be stopped and rerun.
Usage (add the columns and back up the DB first, per CLAUDE.md):
    python scripts/backfill_touches.py --db <path to nba.db> [--dates 2022-12-16 2026-12-18]
'''
import argparse
import sqlite3
import time

from nba_api.stats.endpoints import LeagueDashPtStats

from nba.NBAetl import etl

ap = argparse.ArgumentParser()
ap.add_argument('--db', required=True)
ap.add_argument('--dates', nargs='*', help='default: every date with no touches yet')
args = ap.parse_args()

cols = ['TOUCHES', 'FRONT_CT_TOUCHES', 'TIME_OF_POSS', 'AVG_SEC_PER_TOUCH', 'AVG_DRIB_PER_TOUCH',
        'ELBOW_TOUCHES', 'POST_TOUCHES', 'PAINT_TOUCHES']
con = sqlite3.connect(args.db, timeout=60)
dates = args.dates or [d for d, in con.execute(
    'SELECT game_date FROM playerTracking GROUP BY 1 HAVING COUNT(touches) = 0 ORDER BY 1')]
for d in dates:
    try:
        df = LeagueDashPtStats(date_from_nullable=d, date_to_nullable=d, season=etl.derive_season(None, d),
                               pt_measure_type='Possessions', player_or_team='Player', timeout=60).get_data_frames()[0]
        df['PLAYER_ID'] = df.PLAYER_ID.astype(int).astype(str)
        with con:
            n = con.executemany(f"UPDATE playerTracking SET {', '.join(f'{c.lower()} = ?' for c in cols)} WHERE player_id = ? AND game_date = ?",
                                [r + [d] for r in df[cols + ['PLAYER_ID']].values.tolist()]).rowcount
        total = con.execute('SELECT COUNT(*) FROM playerTracking WHERE game_date = ?', (d,)).fetchone()[0]
        print(f'{d}: {len(df)} players returned, {n} of {total} rows updated', flush=True)
    except Exception as e:
        print(f'{d}: failed, nothing written - {e!r}', flush=True)
    time.sleep(.8)
