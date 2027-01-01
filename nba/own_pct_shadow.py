'''
Own-3P% shadow for threes: same base PMF and extra attempts (d3pa) as the second-layer shadow, but each extra attempt is worth
the player's own 3P% instead of one number for everyone. Extra makes = p_type x attempts_slope x d3pa; the base PMF is tilted until
its mean has moved by that much. p_type = his last 247 games' threes, pulled toward the average of his pregame player type.
Nothing bets on it. Runs after nba.second_layer_shadow and reads that run's file, so both shadows share one report and one base.
Reads the database read-only, games before the date only; writes nba/data/shadow/threes_own_pct[_0530]/{date}.parquet with
model_prob (the rule), centred_prob (same, with the training average d3pa taken out: separates who gets the lift from
lifting everyone) and layer_prob (the second layer). An existing file is never replaced without --overwrite.

    python -m nba.own_pct_shadow                       # today, after the 11:30 second-layer shadow
    python -m nba.own_pct_shadow --at 05:30            # today, after the 5:30 one
'''
import argparse
import datetime as dt
import json
import logging
import os
import re

import numpy as np
import pandas as pd

from . import second_layer as sl
from . import second_layer_shadow as ss
from .constants import _BASE_DIR

logger = logging.getLogger(__name__)
MARKET = 'threes_own_pct'
PARAMS = os.path.join(_BASE_DIR, 'data', 'model', '2026-27Run', 'own_pct_v1.json')
OUT_DIR = os.path.join(_BASE_DIR, 'data', 'shadow', MARKET)
ZONES = ['rim', 'paint', 'mid', 'corner3', 'above3']
SUMS = ['games', 'min', 'blk'] + ZONES + ['fga', 'trk_min', 'trk_fga', 'touches', 'top_min', 'drives', 'pot_ast', 'pullup', 'cs', 'inside']
POS = {'Guard': 1, 'G': 1, 'Guard-Forward': 1.5, 'Forward-Guard': 1.5, 'G-F': 1.5, 'Forward': 2, 'F': 2,
       'Forward-Center': 2.5, 'Center-Forward': 2.5, 'F-C': 2.5, 'Center': 3, 'C': 3}


def traits(x, P):
    '''The 15 traits from summed games x (index player_id). P: height in inches and position number by player_id.'''
    d = x[['fga', 'trk_min', 'trk_fga', 'touches', 'min']].replace(0, np.nan)
    f = x[ZONES].div(d.fga, axis=0)
    f['pullup'], f['touches36'], f['sec_touch'] = x.pullup / d.trk_fga, d.touches / d.trk_min * 36, x.top_min * 60 / d.touches
    f['drives36'], f['potast36'], f['inside_touch'] = x.drives / d.trk_min * 36, x.pot_ast / d.trk_min * 36, x.inside / d.touches
    f['blk36'] = x.blk / d['min'] * 36
    f['height'], f['position'] = P.height.reindex(x.index), P.position.reindex(x.index)
    f['cs_share'] = x.cs / d.trk_fga                                     # catch-and-shoot share of his shots
    return f


def pregame_types(conn, date, params):
    '''Type of every player in the players table, from games before `date`: n/(n+8) x this season to date + the rest last
    season, in SD units. Last season uses last season's mean and SD (400+ minutes, 300+ with tracking). This season uses
    the mean and SD of players with 100+ minutes to date once there are 100 of them, last season's before that.'''
    y = int(date[:4]) - (int(date[5:7]) < 9)
    season, last = f'{y}-{(y + 1) % 100:02d}', f'{y - 1}-{y % 100:02d}'
    g = pd.read_sql('''
        SELECT p.player_id, t.season, 1.0 games, p.min, p.blk, p.ra_fga rim, p.paint_fga paint, p.mid_fga mid,
               COALESCE(p.lc_fga, 0) + COALESCE(p.rc_fga, 0) corner3, p.abv_fga above3, k.touches IS NOT NULL trk, k.touches,
               k.time_of_poss top_min, k.drive_fga drives, k.potential_assists pot_ast,
               COALESCE(k.pullup_fg2a, 0) + COALESCE(k.pullup_fg3a, 0) pullup,
               COALESCE(k.catchshoot_fg2a, 0) + COALESCE(k.catchshoot_fg3a, 0) cs,
               k.elbow_touches + k.post_touches + k.paint_touches inside
        FROM plyrLogs p JOIN teamLog t USING (game_id, team_id)
        LEFT JOIN playerTracking k ON k.player_id = p.player_id AND k.game_date = p.game_date
        WHERE p.min > 0 AND substr(p.game_id, 1, 3) = '002' AND p.game_date < ? AND t.season IN (?, ?)''', conn, params=[date, last, season])
    g = g.fillna({c: 0 for c in g.columns if c not in ('player_id', 'season')})
    g['fga'] = g[ZONES].sum(axis=1)
    g['trk_min'], g['trk_fga'], g['pullup'], g['cs'] = g['min'] * g.trk, g.fga * g.trk, g.pullup * g.trk, g.cs * g.trk
    P = pd.read_sql('SELECT player_id, height, pos FROM players', conn).drop_duplicates('player_id').set_index('player_id')
    feet = lambda h: [int(v) for v in h.split('-')]
    P['height'] = [feet(h)[0] * 12 + feet(h)[1] if re.match(r'^\d-\d+$', str(h)) else pd.to_numeric(h, errors='coerce') for h in P.height]
    P['position'] = P.pos.map(POS)

    cols = params['traits']
    x0, x1 = [g[g.season == s].groupby('player_id')[SUMS].sum() for s in (last, season)]
    f0 = traits(x0, P)[cols]
    ref = f0[(x0['min'] >= 400) & (x0.trk_min >= 300) & f0.notna().all(axis=1)]
    mu, sd = ref.mean(), ref.std()
    z = ((f0 - mu) / sd)[x0['min'] >= 200].clip(-4, 4).reindex(P.index).fillna(0)
    for c in ('height', 'position'):
        z[c] = ((P[c] - mu[c]) / sd[c]).fillna(0)
    if len(x1):
        f1 = traits(x1, P)[cols]
        pool = f1[x1['min'] >= 100]
        m, s = (pool.mean(), pool.std()) if len(pool) >= 100 else (mu, sd)
        n = x1.games.reindex(P.index).fillna(0)
        z = z + (((f1 - m) / s).clip(-4, 4).reindex(P.index) - z).fillna(0).mul(n / (n + 8), axis=0)
    pc = z.to_numpy() @ np.array(params['pca_components']).T
    dist = ((pc[:, None, :] - np.array(params['centroids'])[None]) ** 2).sum(2)
    return pd.Series(np.array(params['type_names'])[dist.argmin(1)], index=P.index)


def own_pct(conn, date, params, players):
    '''Per player: p_own and att247 (last 247 regular-season games before the date), type, and p_type (p_own pulled toward his
    type's average with K pseudo-attempts; the league average when he is missing from the players table).'''
    h = pd.read_sql('''
        SELECT p.player_id, p.game_date, COALESCE(p.lc_fga, 0) + COALESCE(p.rc_fga, 0) + COALESCE(p.abv_fga, 0) att,
               COALESCE(p.lc_fgm, 0) + COALESCE(p.rc_fgm, 0) + COALESCE(p.abv_fgm, 0) mk
        FROM plyrLogs p JOIN teamLog t USING (game_id, team_id)
        WHERE p.min > 0 AND substr(p.game_id, 1, 3) = '002' AND p.game_date >= ? AND p.game_date < ?''', conn, params=[params['history_start'], date])
    h = h.sort_values(['player_id', 'game_date']).groupby('player_id').tail(params['window_games']).groupby('player_id')[['att', 'mk']].sum()
    h = h.reindex(players).fillna(0)
    out = pd.DataFrame({'p_own': h.mk / h.att.replace(0, np.nan), 'att247': h.att}, index=players)
    out['type'] = pregame_types(conn, date, params).reindex(players)
    out['p_type'] = (h.mk + params['K'] * out.type.map(params['type_pct']).fillna(params['league_pct'])) / (h.att + params['K'])
    return out


def shift_mean(P, delta):
    '''Tilts each row of P until its mean has moved by delta (new mean kept within .05 to 8.5).'''
    K = np.arange(P.shape[1])
    goal, eta = np.clip(P @ K + delta, .05, 8.5), np.zeros(len(P))
    for _ in range(60):
        W = sl.tilt(P, eta[:, None], np.ones(1), 0.0)
        mean = W @ K
        step = np.clip((goal - mean) / (W @ K ** 2 - mean ** 2).clip(.02), -1, 1)
        eta += step
        if np.abs(step).max() < 1e-9:
            break
    return sl.tilt(P, eta[:, None], np.ones(1), 0.0)


def run_shadow(date=None, overwrite=False, out_dir=None, at='11:30', layer_dir=None):
    '''Writes the date's shadow file. Output: its path, or None when nothing was written (the log says why).'''
    date = date or dt.date.today().strftime('%Y-%m-%d')
    early = '_0530' if at != '11:30' else ''
    path, source = [os.path.join(d + early, f'{date}.parquet') for d in (out_dir or OUT_DIR, layer_dir or ss.OUT_DIR)]
    if os.path.exists(path) and not overwrite:
        return logger.warning(f'{date}: {path} already exists, left as is (--overwrite replaces it)')
    if not os.path.exists(source):
        return logger.warning(f'{date}: no second-layer file at {source}, nothing written')
    with open(PARAMS) as f:
        params = json.load(f)
    d = pd.read_parquet(source).rename(columns={'model_prob': 'layer_prob'}).sort_values(['player_id', 'number']).reset_index(drop=True)
    base = d.pivot(index='player_id', columns='number', values='base_prob')
    conn = sl.connect(os.environ.get('NBA_DB_PATH', os.path.join(_BASE_DIR, 'data', 'database', 'nba.db')))
    x = own_pct(conn, date, params, base.index)
    d3pa = d.drop_duplicates('player_id').set_index('player_id').d3pa
    x['extra_makes'] = x.p_type * params['attempts_slope'] * d3pa
    x['centred_makes'] = x.p_type * params['attempts_slope'] * (d3pa - params['centre_for_check'])
    P, ok = base.to_numpy(float), (x.extra_makes.notna() & base.notna().all(axis=1)).to_numpy()
    for prob, makes in (('model_prob', 'extra_makes'), ('centred_prob', 'centred_makes')):
        Q = P.copy()                                                     # no d3pa: the base PMF is kept
        if ok.any():
            Q[ok] = shift_mean(P[ok], x[makes].to_numpy()[ok])
        d[prob] = Q.ravel().round(6)
    d = d.drop(columns=['z', 'base_var']).merge(x.reset_index(), on='player_id', how='left')
    d = d.assign(market=MARKET, model_version=params['name'] + (', run on the 05:30 report' if early else ''), created_at=pd.Timestamp.now())
    first = ['market', 'player_id', 'date', 'number', 'model_prob', 'centred_prob', 'layer_prob', 'base_prob']
    os.makedirs(os.path.dirname(path), exist_ok=True)
    d[first + [c for c in d.columns if c not in first]].to_parquet(f'{path}.tmp', index=False)
    os.replace(f'{path}.tmp', path)
    logger.info(f'{date}: {len(x)} players, {int(x.type.isna().sum())} without a type, {int((~ok).sum())} kept at base -> {path}')
    return path


if __name__ == '__main__':
    os.makedirs('logs', exist_ok=True)
    logging.basicConfig(level=logging.INFO, format='%(asctime)s %(levelname)s %(message)s',
                        handlers=[logging.FileHandler('logs/own_pct_shadow.log'), logging.StreamHandler()])
    ap = argparse.ArgumentParser()
    ap.add_argument('--date')
    ap.add_argument('--overwrite', action='store_true')
    ap.add_argument('--at', default='11:30', choices=['05:30', '11:30'])
    a = ap.parse_args()
    run_shadow(a.date, a.overwrite, at=a.at)
