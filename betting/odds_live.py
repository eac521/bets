'''
Scheduled live odds snapshots (threes, points, PRA main and alternate, first basket, first team basket, Q1 points;
plus game lines h2h / spreads / totals on scheduled pulls; 10 books). After every pull, playerLines / teamLines are
rebuilt for that date (nba/lines.py).
  open    first pull of the day, run by run_pipeline after the morning model run (skipped if today's open exists)
  morning 10:00 ET, same time as the historical backfill's morning pull
  midday  14:00 ET, same time as the historical backfill's midday pull
  close   checked every 5 minutes; pulls each game once when its tip is 15-25 minutes away
Manual pulls come from the app's Refresh Lines button (pull_sequence = manual).
Files: nba/data/odds_live/{season}/{pull_sequence}/{date}_{HHMMSS}.parquet

python -m betting.odds_live --pull morning
python -m betting.odds_live --pull midday
python -m betting.odds_live --pull close
'''
import os
os.makedirs('logs', exist_ok=True)
import logging
logging.basicConfig(
    filename='logs/odds_live.log',
    level=logging.INFO,
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s')
logger = logging.getLogger(__name__)
import argparse
import time
import pandas as pd
import requests

from betting import funcs
from betting.funcs import ET


def build_tables(df):
    '''
    After a pull: maps its games and players (odds_events, player_alias) and rebuilds playerLines / teamLines for
    each date in it. Never raises: the snapshot file is already written, so a failed build only logs.
    '''
    if df is None or df.empty:
        return
    try:
        from nba import lines  # lazy: keeps betting importable without loading the nba package
        for d in sorted(df.game_date.unique()):
            p, t = lines.refresh(d)
            logger.info('{}: playerLines {:,} rows, teamLines {:,} rows'.format(d, len(p), len(t)))
    except Exception:
        logger.exception('playerLines / teamLines build failed')


def pull_open(od, force=False):
    if not force and not od.read_snapshots(pull_sequence='open').empty:
        return logger.info('Open already pulled today, skipping')
    df = od.pull_snapshot('open', game_lines=True)
    build_tables(df)
    return df


def pull_close(od, lo=15, hi=25):
    done = od.read_snapshots(pull_sequence='close')
    done = set(done.event_id) if not done.empty else set()
    now = pd.Timestamp.now(tz=ET)
    due = lambda events: [e for e in events
                          if lo < (pd.Timestamp(e['commence_time']) - now).total_seconds() / 60 <= hi
                          and e['id'] not in done]
    df = od.pull_snapshot('close', select=due, game_lines=True)
    build_tables(df)
    return df


if __name__ == '__main__':
    parser = argparse.ArgumentParser()
    parser.add_argument('--pull', required=True, choices=['open', 'morning', 'midday', 'close'])
    parser.add_argument('--force', action='store_true', help='pull open even if today already has one')
    args = parser.parse_args()
    od = funcs.odds()
    try:
        if args.pull == 'open':
            pull_open(od, args.force)
        elif args.pull in ('morning', 'midday'):
            for attempt in range(4):  # The Odds API has short 502 outages (Oct 31 lost its midday): retry for ~15 minutes
                try:
                    build_tables(od.pull_snapshot(args.pull, game_lines=True))
                    break
                except requests.exceptions.HTTPError:
                    if attempt == 3:
                        raise
                    logger.warning('{} pull failed (attempt {}), retrying in 5 minutes'.format(args.pull, attempt + 1))
                    time.sleep(300)
        else:
            pull_close(od)
    except Exception:
        logger.exception('{} odds pull failed'.format(args.pull))
        raise
