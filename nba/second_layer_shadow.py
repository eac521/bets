'''
Second-layer shadow for threes: tilts the live model's stored PMF for who is expected to play, from the 11:30 AM ET
injury report and the frozen v1 parameters (nba/data/model/2026-27Run/second_layer_v1.json). Nothing bets on it.
Reads the database read-only; writes nba/data/shadow/threes_second_layer/{date}.parquet in the predictions table's long
format (market, player_id, date, number, model_prob = tilted) plus base_prob, d3pa, z, report_ts and model_version.
An existing file is never replaced without --overwrite. No report within MAX_AGE of the run's time: logs it and writes nothing.
The 5:30 run (--at 05:30) uses the 5:30 report and the 5:30 predictions, which the 11:30 run then replaces in the table, so
its base_prob is the only copy. It writes to threes_second_layer_0530, and model_version says P(plays) was fit on 11:30 reports.

    python -m nba.second_layer_shadow                       # today, after the 11:30 run
    python -m nba.second_layer_shadow --at 05:30            # today, after the 5:30 run
    python -m nba.second_layer_shadow --date 2026-12-27     # an earlier date (created_at shows it was a backfill)
'''
import argparse
import datetime as dt
import json
import logging
import os

import numpy as np
import pandas as pd

from . import injury_reports as ir
from . import second_layer as sl
from .constants import _BASE_DIR

logger = logging.getLogger(__name__)
MARKET = 'threes_second_layer'
PARAMS = os.path.join(_BASE_DIR, 'data', 'model', '2026-27Run', 'second_layer_v1.json')
OUT_DIR = os.path.join(_BASE_DIR, 'data', 'shadow', MARKET)
MAX_AGE = dt.timedelta(minutes=30)


def get_report(date, at='11:30'):
    '''Latest report published by `at` (ET) on the date. Output: (report_ts, rows for that date), or (None, reason).'''
    from injury_view import ensure_java, season_of
    target = dt.datetime.strptime(f'{date} {at}', '%Y-%m-%d %H:%M')
    if dt.datetime.now() < target:                                       # the mini runs on ET
        return None, f'the {at} report is not out yet'
    ensure_java()
    ts, state = ir.resolve(season_of(date), target, {}, pause=(0, 0))
    if state != 'ok':
        return None, f'no report ({state})'
    if target - ts > MAX_AGE:
        return None, f'latest report is {ts:%H:%M}, more than {MAX_AGE} before {at}'
    rep = pd.read_parquet(ir.report_path(season_of(date), ts))
    rep = rep[rep.game_date == date]
    return (ts, rep) if len(rep) else (None, f'the {ts:%H:%M} report has no rows for {date}')


def base_pmf(conn, date):
    '''The live run's stored PMF for the date, one row per player, columns 0..9.'''
    p = pd.read_sql("SELECT player_id, number, model_prob FROM predictions WHERE market = 'threes' AND date = ?", conn, params=[date])
    return p.assign(number=p.number.astype(int)).pivot(index='player_id', columns='number', values='model_prob')


def layer(conn, date, rep, players, params):
    '''Bet-time d3pa for the given players. Shares, absence state and team volume use games before the date only;
    tonight's rows are stubs for the priced players from the rosters table, never box scores (other teammates count once
    they have played or been listed inactive for the team, as in the notebook).'''
    H = params['d3pa']['share_halflife_games']
    df = sl.player_games(conn)
    inact = sl.inactive_rows(conn)
    df, inact = df[df.game_date < date].reset_index(drop=True), inact[inact.game_date < date]
    games = pd.read_sql('SELECT game_id, team_id, game_date, season FROM teamLog WHERE game_date = ?', conn, params=[date])
    roster = pd.read_sql('''SELECT DISTINCT playerId AS player_id, teamId AS team_id FROM rosters
                            WHERE startDate <= ? AND (endDate IS NULL OR endDate >= ?)''', conn, params=[date, date])
    stub = roster[roster.player_id.isin(players)].merge(games, on='team_id')
    aug = pd.concat([df, stub], ignore_index=True).sort_values(['player_id', 'game_date']).reset_index(drop=True)

    state = sl.absence_state(aug, inact, H)
    state['missed_prev'] = sl.carry_forward(state)
    grid = state[state.game_id.isin(games.game_id)].merge(sl.player_names(conn), on='player_id', how='left')
    grid['nm'] = grid.name.map(sl.norm_name)
    share = sl.last_share(df, H).drop_duplicates('player_id', keep='last').set_index('player_id').fg3a_share_ewm
    grid['sh'] = grid.player_id.map(share).fillna(0)

    teams = pd.read_sql('SELECT team_id, teamName AS team FROM teams', conn).replace({'team': {'Los Angeles Clippers': 'LA Clippers'}})
    rep = rep.merge(teams, on='team', how='left').merge(games[['game_id', 'team_id']], on='team_id', how='left')
    if rep.game_id.isna().any():
        logger.warning(f'{date}: report teams with no game in teamLog: {sorted(rep.team[rep.game_id.isna()].unique())}')
    rep['nm'] = rep.player_name.map(sl.norm_name)
    stt = sl.report_status(grid, rep)
    listed = rep[~rep.unsubmitted].merge(grid[['team_id', 'nm']].drop_duplicates(), on=['team_id', 'nm'], how='left', indicator=True)
    logger.info(f"{date}: {(listed._merge == 'both').sum()} of {len(listed)} listed players matched | not matched: "
                f"{sorted(listed.player_name[listed._merge != 'both'].astype(str))}")
    pp = params['p_plays']
    X = sl.lr_X(stt)
    assert X.columns.tolist() == pp['features'], 'P(plays) inputs are not in the frozen order'
    stt['e'] = 1 - 1 / (1 + np.exp(-(pp['intercept'] + X.to_numpy() @ np.array(pp['coef']))))

    pre = aug[['player_id', 'team_id', 'game_id']].join(sl.ewma_share(aug, H)[['fg3a_share_ewm', 'fg3a_pg_ewm']])
    tg = df[['team_id', 'game_id', 'game_date', 'team_fg3a']].drop_duplicates(['team_id', 'game_id']).sort_values(['team_id', 'game_date'])
    vol = tg.groupby('team_id').team_fg3a.apply(lambda s: s.ewm(halflife=params['d3pa']['team_3pa_halflife_games'], min_periods=3).mean().iloc[-1])
    out = pre[pre.game_id.isin(games.game_id) & pre.player_id.isin(players)].rename(columns={'fg3a_share_ewm': 's3'}).reset_index(drop=True)
    out['team_fg3a_ewm'] = out.team_id.map(vol)
    out['d3pa'] = sl.d3pa_bettime(stt, out, stt.e.to_numpy())
    out['bettable'] = out.fg3a_pg_ewm >= params['bettable_cutoff']
    return out.merge(stt[['player_id', 'team_id', 'st']], on=['player_id', 'team_id'], how='left'), stt


def run_shadow(date=None, overwrite=False, out_dir=None, at='11:30'):
    '''Writes the date's shadow file. Output: its path, or None when nothing was written (the log says why).'''
    date = date or dt.date.today().strftime('%Y-%m-%d')
    early = at != '11:30'
    path = os.path.join(out_dir or OUT_DIR + ('_0530' if early else ''), f'{date}.parquet')
    if os.path.exists(path) and not overwrite:
        return logger.warning(f'{date}: {path} already exists, left as is (--overwrite replaces it)')
    with open(PARAMS) as f:
        params = json.load(f)
    conn = sl.connect(os.environ.get('NBA_DB_PATH', os.path.join(_BASE_DIR, 'data', 'database', 'nba.db')))
    base = base_pmf(conn, date)
    if base.empty:
        return logger.info(f'{date}: no live predictions, nothing written')
    full = base.dropna(how='all')                                        # the live run stores nulls for players with no 3PA history
    assert base.columns.tolist() == list(range(params['tilt']['y_cap'] + 1)) and (full.sum(axis=1, skipna=False) - 1).abs().max() < 1e-4, \
        'live PMF is not a full 0 to 9+'
    report_ts, rep = get_report(date, at)
    if report_ts is None:
        return logger.warning(f'{date}: {rep}, nothing written')

    x, _ = layer(conn, date, rep, base.index, params)
    x = base.reset_index()[['player_id']].merge(x, on='player_id', how='left')
    P, K = base.to_numpy(), np.arange(base.shape[1])
    x['base_var'] = P @ K ** 2 - (P @ K) ** 2
    x['z'] = (x.d3pa - params['tilt']['centre']) / x.base_var
    Q = sl.tilt(P, x[['z']].fillna(0).to_numpy(), np.array([params['tilt']['beta']]), 0.0)     # no d3pa: tilted = base
    if x.d3pa.isna().any():
        logger.warning(f"{date}: no d3pa (under 3 games, or not on tonight's roster), base kept for {x.player_id[x.d3pa.isna()].tolist()}")
    long = pd.DataFrame({'market': MARKET, 'player_id': np.repeat(x.player_id.to_numpy(), len(K)), 'date': date,
                         'number': np.tile(K, len(x)).astype(float), 'model_prob': Q.ravel().round(6), 'base_prob': P.ravel()})
    long = long.merge(x[['player_id', 'team_id', 'game_id', 'st', 'bettable', 'd3pa', 'base_var', 'z']].rename(columns={'st': 'status'}), on='player_id')
    long = long.assign(report_ts=pd.Timestamp(report_ts), model_version=params['name'] + (', run on the 05:30 report' if early else ''), created_at=pd.Timestamp.now())
    os.makedirs(os.path.dirname(path), exist_ok=True)
    long.to_parquet(f'{path}.tmp', index=False)
    os.replace(f'{path}.tmp', path)
    logger.info(f'{date}: {len(x)} players ({int(x.bettable.eq(True).sum())} bettable), report {report_ts:%H:%M} -> {path}')
    return path


if __name__ == '__main__':
    os.makedirs('logs', exist_ok=True)
    logging.basicConfig(level=logging.INFO, format='%(asctime)s %(levelname)s %(message)s',
                        handlers=[logging.FileHandler('logs/second_layer_shadow.log'), logging.StreamHandler()])
    ap = argparse.ArgumentParser()
    ap.add_argument('--date')
    ap.add_argument('--overwrite', action='store_true')
    ap.add_argument('--at', default='11:30', choices=['05:30', '11:30'])
    a = ap.parse_args()
    run_shadow(a.date, a.overwrite, at=a.at)
