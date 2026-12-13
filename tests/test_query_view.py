import sqlite3

import query_view as qv


def test_param_names_skip_strings_and_comments():
    sql = "-- :note in a comment\nSELECT '19:30', a::text FROM t /* :x */ WHERE d = :game_date AND p = :player AND q = :game_date"
    assert qv.param_names(sql) == ['game_date', 'player']


def test_load_presets_title_and_defaults(tmp_path):
    (tmp_path / 'team_def.sql').write_text('-- Team def check\n-- :season = 2026-27\nSELECT :season, :team')
    (tmp_path / 'bare.sql').write_text('-- :n = 5\nSELECT :n')
    (tmp_path / 'notes.txt').write_text('ignored')
    p = qv.load_presets(str(tmp_path))
    assert list(p) == ['Team def check', 'bare']
    assert p['Team def check']['params'] == ['season', 'team'] and p['Team def check']['defaults'] == {'season': '2026-27'}
    assert p['bare']['defaults'] == {'n': '5'}


def test_to_value():
    assert qv.to_value(' 10 ') == 10 and qv.to_value('0.5') == 0.5 and qv.to_value('-3') == -3
    assert qv.to_value('2026-27') == '2026-27' and qv.to_value('BOS') == 'BOS' and qv.to_value('17.5') == 17.5


def test_run_query_binds_named_params_read_only(tmp_path, monkeypatch):
    db = tmp_path / 't.db'
    with sqlite3.connect(db) as c:
        c.execute('CREATE TABLE g (game_id TEXT, n INTEGER)')
        c.executemany('INSERT INTO g VALUES (?, ?)', [('0022600001', 3), ('0022600002', 7)])
    monkeypatch.setattr(qv, 'DB_PATH', str(db))
    df, _ = qv.run_query('SELECT game_id FROM g WHERE n >= :n LIMIT :k', {'n': qv.to_value('5'), 'k': qv.to_value('10')})
    assert df.game_id.tolist() == ['0022600002']
    try:
        qv.run_query('DELETE FROM g')
        assert False, 'write was allowed'
    except Exception as e:
        assert 'readonly' in str(e).lower() or 'read-only' in str(e).lower()
