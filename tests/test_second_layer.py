import json
import sqlite3
from datetime import datetime

import numpy as np
import pandas as pd
import pytest

from nba import second_layer as sl
from nba import second_layer_shadow as ss

DATE = '2026-11-20'
PLAYERS = ['p1', 'p2', 'p3', 'p4']


def make_db(path, tonight_3pa=None):
    '''Two teams, 12 games before DATE and one on it. tonight_3pa: box scores for DATE and a later game, or None (not played).'''
    days = [f'2026-11-{d:02d}' for d in range(1, 13)] + [DATE, '2026-11-22']
    logs, games = [], []
    for i, day in enumerate(days):
        done = day < DATE or tonight_3pa is not None
        for t in ('1', '2'):
            out = 'p2' if t == '1' and done and i % 3 == 0 else ''
            games.append((f'g{i:02d}', day, t, '2026-27', out if done else None))
            for j, p in enumerate(PLAYERS if t == '1' else ['q1', 'q2', 'q3', 'q4']):
                if p != out:
                    logs.append((p, t, f'g{i:02d}', day, 30.0 if done else None, (tonight_3pa if day >= DATE else 2 + j + i % 2) if done else None))
    conn = sqlite3.connect(path)
    pl = pd.DataFrame(logs, columns=['player_id', 'team_id', 'game_id', 'game_date', 'min', 'abv_fga'])
    pl.assign(**{c: 0 for c in ['lc_fga', 'rc_fga', 'lc_fgm', 'rc_fgm', 'abv_fgm', 'ra_fga', 'paint_fga', 'mid_fga', 'fta', 'tov']}).to_sql('plyrLogs', conn, index=False)
    pd.DataFrame(games, columns=['game_id', 'game_date', 'team_id', 'season', 'inactive']).to_sql('teamLog', conn, index=False)
    ids = PLAYERS + ['q1', 'q2', 'q3', 'q4']
    pd.DataFrame({'player_id': ids, 'name': [f'First{c} Last{c}' for c in 'abcdefgh']}).to_sql('players', conn, index=False)
    pd.DataFrame({'playerId': ids, 'teamId': ['1'] * 4 + ['2'] * 4, 'startDate': '2026-10-20', 'endDate': None}).to_sql('rosters', conn, index=False)
    pd.DataFrame({'team_id': ['1', '2'], 'teamName': ['Ones', 'Twos']}).to_sql('teams', conn, index=False)
    pd.DataFrame([('p1', DATE, 'threes', float(k), 0.1) for k in range(10)] + [('q1', DATE, 'threes', float(k), None) for k in range(10)],
                 columns=['player_id', 'date', 'market', 'number', 'model_prob']).to_sql('predictions', conn, index=False)
    conn.commit()
    conn.close()
    return str(path)


def report():
    return pd.DataFrame({'game_date': DATE, 'team': ['Ones', 'Twos'], 'player_name': ['Lastb, Firstb', None], 'status': ['Out', None],
                         'reason': ['', 'NOT YET SUBMITTED'], 'unsubmitted': [False, True]})


def params():
    with open(ss.PARAMS) as f:
        return json.load(f)


def test_tilt_zero_is_the_base_and_positive_raises_the_mean():
    P, K = np.array([[.3, .3, .2, .1, .1]]), np.arange(5)
    assert np.allclose(sl.tilt(P, np.zeros((1, 1)), np.array([.2]), 0.0), P)
    Q = sl.tilt(P, np.ones((1, 1)), np.array([.2]), 0.0)
    assert np.isclose(Q.sum(), 1) and (Q @ K)[0] > (P @ K)[0]


def test_norm_name():
    assert sl.norm_name('Porter Jr., Michael') == sl.norm_name('Michael Porter Jr.') == 'michael porter'
    assert sl.norm_name('Dončić, Luka') == 'luka doncic'


def test_tonight_and_later_box_scores_do_not_change_the_layer(tmp_path):
    frames = [ss.layer(sl.connect(make_db(tmp_path / f'{i}.db', t)), DATE, report(), ['p1', 'q1'], params())[0]
              for i, t in enumerate([None, 0, 25])]
    assert frames[0].d3pa.notna().all()
    for f in frames[1:]:
        pd.testing.assert_frame_equal(frames[0], f)


def test_statuses(tmp_path):
    x, stt = ss.layer(sl.connect(make_db(tmp_path / 'a.db')), DATE, report(), ['p1', 'q1'], params())
    st = stt.set_index('player_id').st
    assert st['p2'] == 'Out' and st['p3'] == 'not listed' and st['q2'] == 'team not submitted'
    assert x.set_index('player_id').d3pa['p1'] > 0                        # a teammate is out: more attempts for him


def test_no_or_late_report_writes_nothing(tmp_path, monkeypatch):
    monkeypatch.setenv('NBA_DB_PATH', make_db(tmp_path / 'a.db'))
    monkeypatch.setattr(ss, 'get_report', lambda d, at: (None, 'no report'))
    assert ss.run_shadow(DATE, out_dir=str(tmp_path / 'out')) is None
    assert not (tmp_path / 'out').exists()


@pytest.mark.parametrize('result', [(None, 'none_in_lookback'), (datetime(2026, 11, 20, 10, 45), 'ok'), (datetime(2026, 11, 20, 11, 30), 'error')])
def test_get_report_refuses_missing_late_or_failed(monkeypatch, result):
    monkeypatch.setattr(ss.ir, 'resolve', lambda *a, **k: result)
    assert ss.get_report(DATE)[0] is None


def test_get_report_at_0530_uses_that_hours_report(tmp_path, monkeypatch):
    p = tmp_path / 'r.parquet'
    report().to_parquet(p)
    monkeypatch.setattr(ss.ir, 'report_path', lambda *a: str(p))
    for ts, ok in [(datetime(2026, 11, 20, 5, 15), True), (datetime(2026, 11, 20, 4, 45), False)]:
        targets = []
        monkeypatch.setattr(ss.ir, 'resolve', lambda season, target, *a, **k: (targets.append(target), (ts, 'ok'))[1])
        got = ss.get_report(DATE, '05:30')[0]
        assert targets == [datetime(2026, 11, 20, 5, 30)] and got == (ts if ok else None)


def test_0530_and_1130_files_are_separate(tmp_path, monkeypatch):
    monkeypatch.setenv('NBA_DB_PATH', make_db(tmp_path / 'a.db'))
    monkeypatch.setattr(ss, 'OUT_DIR', str(tmp_path / 'threes_second_layer'))
    monkeypatch.setattr(ss, 'get_report', lambda d, at: (datetime.strptime(f'{d} {at}', '%Y-%m-%d %H:%M'), report()))
    early = ss.run_shadow(DATE, at='05:30')
    conn = sqlite3.connect(tmp_path / 'a.db')                            # the 11:30 run replaces the predictions
    conn.execute("UPDATE predictions SET model_prob = CASE number WHEN 0 THEN 0.55 ELSE 0.05 END WHERE player_id = 'p1'")
    conn.commit()
    conn.close()
    late = ss.run_shadow(DATE)
    assert early == str(tmp_path / 'threes_second_layer_0530' / f'{DATE}.parquet') and late == str(tmp_path / 'threes_second_layer' / f'{DATE}.parquet')
    e, l = pd.read_parquet(early), pd.read_parquet(late)
    assert e.columns.tolist() == l.columns.tolist() and np.allclose(e.base_prob[e.player_id == 'p1'], .1)
    assert e.report_ts.dt.hour.eq(5).all() and l.report_ts.dt.hour.eq(11).all()
    assert e.model_version.eq(params()['name'] + ', run on the 05:30 report').all() and l.model_version.eq(params()['name']).all()


def test_file_format_and_no_silent_overwrite(tmp_path, monkeypatch):
    monkeypatch.setenv('NBA_DB_PATH', make_db(tmp_path / 'a.db'))
    monkeypatch.setattr(ss, 'get_report', lambda d, at: (datetime(2026, 11, 20, 11, 30), report()))
    path = ss.run_shadow(DATE, out_dir=str(tmp_path))
    d = pd.read_parquet(path)
    assert d.columns[:5].tolist() == ['market', 'player_id', 'date', 'number', 'model_prob'] and len(d) == 20
    p1 = d[d.player_id == 'p1']
    assert np.isclose(p1.model_prob.sum(), 1, atol=1e-5) and np.allclose(p1.base_prob, .1)
    assert d[d.player_id == 'q1'].model_prob.isna().all()                 # null in the live table stays null
    assert ss.run_shadow(DATE, out_dir=str(tmp_path)) is None
    assert pd.read_parquet(path).created_at.equals(d.created_at)
