import json
import sqlite3

import numpy as np
import pandas as pd

from nba import base_shadow as bs

DATE = '2026-11-20'


def make_db(path, tonight_3pa=None):
    '''Two teams, 12 games before DATE and one on it. tonight_3pa: box scores for DATE, or None (not played, no opp_id).'''
    logs, games = [], []
    for i, day in enumerate([f'2026-11-{d:02d}' for d in range(1, 13)] + [DATE]):
        done = day < DATE or tonight_3pa is not None
        for t, o in (('1', '2'), ('2', '1')):
            games.append((f'g{i:02d}', day, t, o if done else None, '2026-27'))
            for j in range(4):
                a = (tonight_3pa if day == DATE else 2 + j + (i * int(t)) % 3) if done else None
                logs.append((f'{t}{j}', t, f'g{i:02d}', day, 30.0 if done else None, a, None))     # corner zones null, as in plyrLogs
    conn = sqlite3.connect(path)
    pl = pd.DataFrame(logs, columns=['player_id', 'team_id', 'game_id', 'game_date', 'min', 'abv_fga', 'lc_fga'])
    pl = pl.assign(rc_fga=None, **{c: 0 for c in ['lc_fgm', 'rc_fgm', 'abv_fgm', 'ra_fga', 'paint_fga', 'mid_fga', 'fta', 'tov']})
    pl.to_sql('plyrLogs', conn, index=False)
    pl.assign(opp_id=pl.team_id.map({'1': '2', '2': '1'}))[['player_id', 'game_id', 'opp_id', 'min']].to_sql('pgames', conn, index=False)
    pd.DataFrame(games, columns=['game_id', 'game_date', 'team_id', 'opp_id', 'season']).to_sql('teamLog', conn, index=False)
    return conn


def tonight(conn):
    td = pd.DataFrame({'player_id': ['10', '23', 'new'], 'game_id': 'g12', 'game_date': DATE})
    return bs.add_features(conn, td).set_index('player_id')


def test_tonights_box_scores_do_not_change_the_features(tmp_path):
    a, b = (tonight(make_db(tmp_path / f'{i}.db', t))[bs.NEW] for i, t in enumerate([None, 25]))
    assert a.loc[['10', '23']].notna().all().all() and np.isnan(a.lshare['new'])
    pd.testing.assert_frame_equal(a, b)


def test_attempts_residual_is_the_opponents_earlier_games(tmp_path):
    x = tonight(make_db(tmp_path / 'a.db'))
    att = pd.Series([sum(2 + j + (i * 2) % 3 for j in range(4)) for i in range(12)], dtype=float)     # what team 2 took against team 1
    r = att.shift().rolling(6, min_periods=1).mean() - att
    assert np.isclose(x.resid_att['23'], r.ewm(halflife=15).mean().iloc[-1])                         # player 23 (team 2) faces team 1


def test_frozen_file_gives_a_pmf_and_missing_new_features_sit_at_the_mean():
    with open(bs.PARAMS) as f:
        p = json.load(f)
    assert 'threes_residualsAllowedMv' not in p['features'] and p['features'][-1] == 'lshare'
    td = pd.DataFrame({c: [p['scaler'].get(c, {}).get('center', 1.0)] * 2 for c in p['features']})
    td.loc[1, bs.NEW] = np.nan
    P = bs.predict(td, p)
    assert P.shape == (2, bs.Y_MAX + 1) and np.allclose(P.sum(axis=1), 1) and np.allclose(P[0], P[1])


def test_live_refit_has_the_live_features_and_the_same_rows():
    with open(bs.PARAMS) as f, open(bs.PARAMS_LIVE) as g:
        p, q = json.load(f), json.load(g)
    assert q['features'] == ['threes_residualsAllowedMv' if c == 'resid_att' else c for c in p['features'][:-1]]
    assert (q['n'], q['train']) == (p['n'], p['train'])
    P = bs.predict(pd.DataFrame({c: [q['scaler'].get(c, {}).get('center', 1.0)] for c in q['features']}), q)
    assert P.shape == (1, bs.Y_MAX + 1) and np.allclose(P.sum(), 1)
