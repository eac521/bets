'''
Shadow of the threes base model: the live pipeline, rows, bins, cap and scaling, refit with two feature changes.
  resid_att  replaces threes_residualsAllowedMv: the same recipe on opponents' three-point attempts instead of makes
  lshare     added: log of the player's pregame share of his team's three-point attempts (halflife 6 games)
Nothing bets on it. Frozen in nba/data/model/2026-27Run/base_shadow_v1.json (features, scaler, coefficients), next to
live_refit_v1.json: the live features refit on the same rows, so the comparison is the features and not the training data.
Reads the database, never writes to it; writes nba/data/shadow/threes_base_shadow/{date}.parquet in the predictions table's
long format (market, player_id, date, number, model_prob) plus base_prob (the live features' refit), the two raw features,
model_version and created_at.
An existing file is never replaced without --overwrite.

    python -m nba.base_shadow                       # today, after the live run
    python -m nba.base_shadow --date 2026-12-29
    python -m nba.base_shadow --fit                 # writes the frozen files; one that exists is left as is
'''
import argparse
import datetime as dt
import json
import logging
import os

import numpy as np
import pandas as pd
import statsmodels.api as sm

from . import NBAmodels
from . import second_layer as sl
from .NBAdata import data as Data
from .constants import _BASE_DIR

logger = logging.getLogger(__name__)
MARKET = 'threes_base_shadow'
PARAMS = os.path.join(_BASE_DIR, 'data', 'model', '2026-27Run', 'base_shadow_v1.json')
PARAMS_LIVE = os.path.join(_BASE_DIR, 'data', 'model', '2026-27Run', 'live_refit_v1.json')
OUT_DIR = os.path.join(_BASE_DIR, 'data', 'shadow', MARKET)
NEW = ['resid_att', 'lshare']
TRAIN = ('2023-10-01', '2026-07-01')                                     # the live model's three seasons, 2023-24 to 2025-26
Y_MAX, HALFLIFE = 9, 6


def add_features(conn, td):
    '''Adds opp_id, min, resid_att, fg3a_share_ewm and lshare to the cleaned live frame. Both features use games before
    the row's date only, the same way for training rows and for tonight.'''
    # opponent from the game itself: teamLog.opp_id is empty until the game is played. Games with no box score stay null
    att = pd.read_sql('''SELECT t.team_id, t.game_id, t.season, t.game_date, o.team_id AS opp_id,
                                SUM(CASE WHEN p.min > 0 THEN COALESCE(p.lc_fga, 0) + COALESCE(p.rc_fga, 0) + COALESCE(p.abv_fga, 0) END) AS att
                         FROM teamLog t JOIN teamLog o ON o.game_id = t.game_id AND o.team_id <> t.team_id
                         LEFT JOIN plyrLogs p ON p.game_id = t.game_id AND p.team_id = t.team_id
                         WHERE t.game_date >= '2022-10-01' GROUP BY 1, 2, 3, 4, 5''', conn).sort_values('game_date')
    # 6-game average minus tonight, by offense; then EWMA halflife 15 of earlier games, by defense (as teamShots + rolling_team_sa)
    att['resid_att'] = att.groupby(['season', 'team_id']).att.transform(lambda s: s.shift().rolling(6, min_periods=1).mean()) - att.att
    att = Data.weighted_moving_avg(att, 5, 15, 'resid_att', 'opp_id')
    td = td.drop(columns=['opp_id', 'min'], errors='ignore').merge(
        pd.read_sql('SELECT player_id, game_id, opp_id, min FROM pgames', conn), on=['player_id', 'game_id'], how='left')
    td = td.merge(att[['opp_id', 'game_id', 'resid_attMv']].rename(columns={'resid_attMv': 'resid_att'}), on=['opp_id', 'game_id'], how='left')
    share = sl.last_share(sl.player_games(conn), HALFLIFE)[['player_id', 'last_date', 'fg3a_share_ewm']]
    td = pd.merge_asof(td.assign(gd=pd.to_datetime(td.game_date)).sort_values('gd', kind='stable'), share, left_on='gd', right_on='last_date',
                       by='player_id', allow_exact_matches=False).drop(columns=['gd', 'last_date'])
    td['lshare'] = np.log(td.fg3a_share_ewm.clip(lower=0.01))
    return td


def training_frame(data, prod):
    '''The live model's training rows (retrain_2026-27.ipynb), unscaled, with the two new features.'''
    td = data.clean_na(data.threes_pipe(prod.data[prod.data.game_date < TRAIN[1]].copy()))
    td = td[(td.eligible == 1) & (td.game_date >= TRAIN[0])].dropna(subset=prod.features[1:] + ['threesMade'])
    td = add_features(data.conn, td)
    return td[td['min'] > 0].assign(y=lambda d: d.threesMade.clip(upper=Y_MAX).astype(int)).reset_index(drop=True)


def fit(td, feats, noscale):
    '''MNLogit as the live model is fit. Output: frozen parameters (dict). Missing new features sit at the training mean.'''
    scaler = {c: {'center': td[c].mean(), 'var': td[c].std(ddof=0)} for c in feats if c not in noscale}
    m = sm.MNLogit(td.y.values, sm.add_constant(scale(td, feats, scaler))).fit(method='bfgs', maxiter=5000, disp=0)
    assert m.mle_retvals['converged'], 'the fit did not converge'
    return {'features': feats, 'scaler': scaler, 'coef': m.params.to_numpy().tolist(), 'n': int(m.nobs)}


def scale(td, feats, scaler):
    X = td[feats].astype(float).copy()
    for c, s in scaler.items():
        X[c] = (X[c] - s['center']) / s['var']
    X[[c for c in NEW if c in X]] = X[[c for c in NEW if c in X]].fillna(0)
    return X


def predict(td, params):
    '''PMF 0 to 9+, one row per row of td.'''
    u = np.c_[np.zeros(len(td)), np.c_[np.ones(len(td)), scale(td, params['features'], params['scaler'])] @ np.array(params['coef'])]
    p = np.exp(u - u.max(axis=1, keepdims=True))
    return p / p.sum(axis=1, keepdims=True)


def freeze():
    '''Fits the shadow and the live features on the same training rows and writes the frozen files. Never replaces one.'''
    data, prod = Data(), NBAmodels.models('threes')
    live = prod.features[1:]
    feats = ['resid_att' if c == 'threes_residualsAllowedMv' else c for c in live] + ['lshare']
    td = training_frame(data, prod)
    for path, cols in ((PARAMS, feats), (PARAMS_LIVE, live)):
        if os.path.exists(path):
            logger.info(f'{path} already exists, left as is')
            continue
        name = os.path.basename(path).removesuffix('.json')
        params = {'name': name, 'train': TRAIN, **fit(td, cols, [c for c in live if c not in prod.scaler])}
        with open(path, 'x') as f:
            json.dump(params, f, indent=1)
        logger.info(f"{params['n']} rows, {cols} -> {path}")


def run_shadow(date=None, overwrite=False, out_dir=OUT_DIR):
    '''Writes the date's shadow file. Output: its path, or None when nothing was written (the log says why).'''
    date = date or dt.date.today().strftime('%Y-%m-%d')
    path = os.path.join(out_dir, f'{date}.parquet')
    if os.path.exists(path) and not overwrite:
        return logger.warning(f'{date}: {path} already exists, left as is (--overwrite replaces it)')
    with open(PARAMS) as f, open(PARAMS_LIVE) as g:
        params, params_live = json.load(f), json.load(g)
    data, prod = Data(), NBAmodels.models('threes')
    td = data.clean_na(data.threes_pipe(prod.data))
    td = td[(td.game_date == date) & (td.eligible == 1)]
    if td.empty:
        return logger.info(f'{date}: no eligible players, nothing written')
    td = add_features(data.conn, td)
    assert not td.player_id.duplicated().any(), 'duplicate players'
    for c in NEW:
        if td[c].isna().any():
            logger.warning(f'{date}: no {c}, training mean used for {td.player_id[td[c].isna()].tolist()}')
    P, K = predict(td, params), np.arange(Y_MAX + 1)
    long = pd.DataFrame({'market': MARKET, 'player_id': np.repeat(td.player_id.to_numpy(), len(K)), 'date': date,
                         'number': np.tile(K, len(td)).astype(float), 'model_prob': P.ravel().round(6),
                         'base_prob': predict(td, params_live).ravel().round(6)})
    long = long.merge(td[['player_id', 'resid_att', 'fg3a_share_ewm']], on='player_id')
    long = long.assign(model_version=params['name'], created_at=pd.Timestamp.now())
    os.makedirs(out_dir, exist_ok=True)
    long.to_parquet(f'{path}.tmp', index=False)
    os.replace(f'{path}.tmp', path)
    logger.info(f'{date}: {len(td)} players -> {path}')
    return path


if __name__ == '__main__':
    os.makedirs('logs', exist_ok=True)
    logging.basicConfig(level=logging.INFO, format='%(asctime)s %(levelname)s %(message)s',
                        handlers=[logging.FileHandler('logs/base_shadow.log'), logging.StreamHandler()])
    ap = argparse.ArgumentParser()
    ap.add_argument('--date')
    ap.add_argument('--overwrite', action='store_true')
    ap.add_argument('--fit', action='store_true')
    a = ap.parse_args()
    freeze() if a.fit else run_shadow(a.date, a.overwrite)
