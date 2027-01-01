import hashlib
import json
import sqlite3

import numpy as np
import pandas as pd

from nba import own_pct_shadow as op
from nba import second_layer as sl

DATE = '2026-11-20'
NUM = ['blk', 'ra_fga', 'paint_fga', 'mid_fga', 'lc_fga', 'rc_fga', 'abv_fga', 'lc_fgm', 'rc_fgm', 'abv_fgm']
TRK = ['touches', 'time_of_poss', 'drive_fga', 'potential_assists', 'pullup_fg2a', 'pullup_fg3a', 'catchshoot_fg2a', 'catchshoot_fg3a',
       'elbow_touches', 'post_touches', 'paint_touches']


def make_db(path, late=None):
    '''Six players, 15 games last season and 12 this one before DATE. late: box-score value for rows on and after DATE, or None (no rows).'''
    days = [(f'2025-11-{d:02d}', '2025-26') for d in range(1, 16)] + [(f'2026-11-{d:02d}', '2026-27') for d in range(1, 13)]
    days += [(DATE, '2026-27'), ('2026-11-22', '2026-27')] if late is not None else []
    rng, logs, trk, games = np.random.default_rng(0), [], [], []
    for i, (day, season) in enumerate(days):
        games.append((f'002{i:03d}', day, '1', season))
        for j in range(6):
            v = rng.integers(1, 6, len(NUM) + len(TRK)) + j if day < DATE else np.full(len(NUM) + len(TRK), late)
            logs.append((f'p{j}', '1', f'002{i:03d}', day, 30.0, *v[:len(NUM)].tolist()))
            trk.append((f'p{j}', day, *v[len(NUM):].tolist()))
    conn = sqlite3.connect(path)
    pd.DataFrame(logs, columns=['player_id', 'team_id', 'game_id', 'game_date', 'min'] + NUM).to_sql('plyrLogs', conn, index=False)
    pd.DataFrame(trk, columns=['player_id', 'game_date'] + TRK).to_sql('playerTracking', conn, index=False)
    pd.DataFrame(games, columns=['game_id', 'game_date', 'team_id', 'season']).to_sql('teamLog', conn, index=False)
    pd.DataFrame({'player_id': [f'p{j}' for j in range(6)], 'height': [74, 76, 78, 80, 82, 84],
                  'pos': ['Guard', 'Guard', 'Guard-Forward', 'Forward', 'Forward-Center', 'Center']}).to_sql('players', conn, index=False)
    conn.commit()
    conn.close()
    return str(path)


def make_layer(folder):
    '''Second-layer file: p0 normal, p1 with a null base, p2 without d3pa, zz missing from the players table.'''
    folder.mkdir()
    pmf = np.array([.25, .25, .2, .12, .08, .05, .02, .01, .01, .01])
    rows = [dict(market='threes_second_layer', player_id=p, date=DATE, number=float(k), model_prob=b[k], base_prob=b[k], team_id='1', game_id='g',
                 status='not listed', bettable=True, d3pa=e, base_var=1.0, z=0.0, report_ts=pd.Timestamp(f'{DATE} 11:30'), model_version='x',
                 created_at=pd.Timestamp.now())
            for p, b, e in [('p0', pmf, 1.5), ('p1', np.full(10, np.nan), 1.0), ('p2', pmf, np.nan), ('zz', pmf, -.5)] for k in range(10)]
    pd.DataFrame(rows).to_parquet(folder / f'{DATE}.parquet', index=False)
    return folder / f'{DATE}.parquet'


def params():
    with open(op.PARAMS) as f:
        return json.load(f)


def test_shift_mean_moves_the_mean_by_exactly_delta():
    P, K = np.array([[.3, .3, .2, .1, .1], [.7, .2, .05, .03, .02]]), np.arange(5)
    delta = np.array([.4, -.2])
    Q = op.shift_mean(P, delta)
    assert np.allclose(Q @ K - P @ K, delta, atol=1e-8) and np.allclose(Q.sum(axis=1), 1)
    assert np.allclose(op.shift_mean(P, np.zeros(2)), P)


def test_rows_on_and_after_the_date_do_not_change_own_pct(tmp_path):
    players = pd.Index([f'p{j}' for j in range(6)], name='player_id')
    frames = [op.own_pct(sl.connect(make_db(tmp_path / f'{i}.db', v)), DATE, params(), players) for i, v in enumerate([None, 0, 40])]
    assert frames[0].type.notna().all() and (frames[0].att247 > 0).all()
    for f in frames[1:]:
        pd.testing.assert_frame_equal(frames[0], f)


def test_missing_second_layer_file_writes_nothing(tmp_path, monkeypatch):
    monkeypatch.setenv('NBA_DB_PATH', make_db(tmp_path / 'a.db'))
    assert op.run_shadow(DATE, out_dir=str(tmp_path / 'out'), layer_dir=str(tmp_path / 'none')) is None
    assert not (tmp_path / 'out').exists()


def test_file_format_no_silent_overwrite_and_source_untouched(tmp_path, monkeypatch):
    monkeypatch.setenv('NBA_DB_PATH', make_db(tmp_path / 'a.db'))
    source = make_layer(tmp_path / 'layer')
    before = hashlib.sha256(source.read_bytes()).hexdigest()
    run = lambda **k: op.run_shadow(DATE, out_dir=str(tmp_path / 'out'), layer_dir=str(tmp_path / 'layer'), **k)
    path = run()
    d = pd.read_parquet(path)
    assert d.columns[:8].tolist() == ['market', 'player_id', 'date', 'number', 'model_prob', 'centred_prob', 'layer_prob', 'base_prob']
    assert len(d) == 40 and d.market.eq(op.MARKET).all() and d.model_version.eq(params()['name']).all()
    g = {p: x for p, x in d.groupby('player_id')}
    for p in ('p0', 'zz'):                                                # the mean moves by 3P% x slope x d3pa
        x = g[p]
        assert np.isclose(x.model_prob.sum(), 1, atol=1e-5)
        assert np.isclose((x.model_prob - x.base_prob) @ x.number, x.p_type.iloc[0] * params()['attempts_slope'] * x.d3pa.iloc[0], atol=1e-4)
    assert g['zz'].type.isna().all() and np.allclose(g['zz'].p_type, params()['league_pct'])
    assert g['p1'][['model_prob', 'centred_prob']].isna().all().all()     # null base stays null
    assert np.allclose(g['p2'].model_prob, g['p2'].base_prob)             # no d3pa: the base is kept
    assert run() is None and pd.read_parquet(path).created_at.equals(d.created_at)
    assert run(overwrite=True) == path
    assert hashlib.sha256(source.read_bytes()).hexdigest() == before
