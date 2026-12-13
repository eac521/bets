import os
import sqlite3

import pandas as pd
import pytest

import nba.NBAetl
from nba.rosters import roster_change

TODAY = '2026-12-05'
LAL, GSW = '1610612747', '1610612744'


@pytest.fixture
def db(tmp_path, monkeypatch):
    '''Small copy DB with the real tables' key columns; IDs stored as text, as in prod.'''
    path = str(tmp_path / 'nba.db')
    c = sqlite3.connect(path)
    c.executescript('''
        CREATE TABLE teams (team_id TEXT PRIMARY KEY, teamAbrv TEXT, teamName TEXT);
        CREATE TABLE players (player_id TEXT PRIMARY KEY, name TEXT);
        CREATE TABLE rosters (teamId TEXT, seasonYear TEXT, playerId TEXT, startDate TEXT, endDate TEXT,
                              PRIMARY KEY (teamId, playerId, seasonYear));
        CREATE TABLE teamLog (game_id TEXT, game_date TEXT, team_id TEXT, PRIMARY KEY (game_id, team_id));
        CREATE TABLE plyrLogs (player_id TEXT, team_id TEXT, game_id TEXT, game_date TEXT, min FLOAT, pts INT,
                               PRIMARY KEY (player_id, game_id));
    ''')
    c.executemany('INSERT INTO teams VALUES (?,?,?)', [(LAL, 'LAL', 'Los Angles Lakers'), (GSW, 'GSW', 'Golden St')])
    c.executemany('INSERT INTO players VALUES (?,?)', [
        ('2544', 'LeBron James'), ('100', 'Late Trader'), ('201', 'Jalen Williams'), ('202', 'Jalen Williams'),
        ('301', 'Marcus Morris'), ('302', 'Markieff Morris')])
    c.executemany('INSERT INTO rosters VALUES (?,?,?,?,NULL)', [
        (LAL, '2026-27', '2544', '2026-10-20'), (LAL, '2026-27', '100', '2026-10-20')])
    lal = [('0022600101', '2026-12-01'), ('0022600103', '2026-12-03'), ('0022600105', '2026-12-05'), ('0022600107', '2026-12-07')]
    gsw = [('0022600102', '2026-12-02'), ('0022600104', '2026-12-04'), ('0022600106', '2026-12-06'), ('0022600108', '2026-12-08')]
    c.executemany('INSERT INTO teamLog VALUES (?,?,?)', [(g, d, LAL) for g, d in lal] + [(g, d, GSW) for g, d in gsw])
    for pid in ['2544', '100']:
        c.executemany('INSERT INTO plyrLogs VALUES (?,?,?,?,?,?)', [
            (pid, LAL, lal[0][0], lal[0][1], 30.0, 20),
            (pid, LAL, lal[1][0], lal[1][1], 31.0 if pid == '2544' else None, 22 if pid == '2544' else None),
            (pid, LAL, lal[2][0], lal[2][1], None, None),
            (pid, LAL, lal[3][0], lal[3][1], None, None)])
    c.commit()
    c.close()
    monkeypatch.setenv('NBA_DB_PATH', path)
    return path


def q(db, sql, *args):
    c = sqlite3.connect(db)
    out = c.execute(sql, args).fetchall()
    c.close()
    return out


def logs(db, pid):
    return q(db, 'SELECT game_date, team_id, min FROM plyrLogs WHERE player_id = ? ORDER BY game_date', pid)


class FakeEtl:
    '''Stands in for NBAetl.etl: box scores for GSW's past games, IDs as ints like nba_api returns them.'''
    calls = []

    def __init__(self):
        self.conn = sqlite3.connect(os.environ['NBA_DB_PATH'])

    def build_player_log(self, game_date):
        FakeEtl.calls.append(game_date)
        gid = {'2026-12-02': '0022600102', '2026-12-04': '0022600104'}[game_date]
        return pd.DataFrame([{'player_id': 100, 'team_id': int(GSW), 'game_id': gid, 'game_date': game_date, 'min': 25.0, 'pts': 12},
                             {'player_id': 999, 'team_id': int(GSW), 'game_id': gid, 'game_date': game_date, 'min': 10.0, 'pts': 2}])

    def insert_data(self, data, table, verbose=True):
        self.conn.executemany(f"INSERT OR REPLACE INTO {table} VALUES ({','.join('?' * data.shape[1])})", data.values.tolist())
        self.conn.commit()


def test_preview_writes_nothing(db, capsys):
    before = q(db, 'SELECT * FROM plyrLogs'), q(db, 'SELECT * FROM rosters')
    roster_change([{'name': 'lebron james', 'team': 'GSW', 'date': '2026-12-06'}], today=TODAY)
    out = capsys.readouterr().out
    assert db in out and 'player_id 2544' in out and 'LAL -> GSW' in out
    assert '- 2026-12-07 0022600107' in out and '+ 2026-12-06 0022600106' in out and '+ 2026-12-08 0022600108' in out
    assert 'close LAL entry (endDate 2026-12-05)' in out and 'open GSW entry' in out
    assert (q(db, 'SELECT * FROM plyrLogs'), q(db, 'SELECT * FROM rosters')) == before
    assert not os.path.exists(os.path.join(os.path.dirname(db), 'nba_before_roster_change.db'))


def test_normal_trade(db):
    roster_change([{'name': 'LeBron James', 'team': 'gsw', 'date': '2026-12-06'}], apply=True, today=TODAY)
    assert logs(db, '2544') == [('2026-12-01', LAL, 30.0), ('2026-12-03', LAL, 31.0), ('2026-12-05', LAL, None),
                                ('2026-12-06', GSW, None), ('2026-12-08', GSW, None)]
    assert q(db, 'SELECT teamId, startDate, endDate FROM rosters WHERE playerId = ? ORDER BY startDate', '2544') == [
        (LAL, '2026-10-20', '2026-12-05'), (GSW, '2026-12-06', None)]
    assert os.path.exists(os.path.join(os.path.dirname(db), 'nba_before_roster_change.db'))


def test_late_trade_repulls_new_team_box_scores(db, monkeypatch):
    monkeypatch.setattr(nba.NBAetl, 'etl', FakeEtl)
    FakeEtl.calls = []
    plans = roster_change([{'name': 'Late Trader', 'team': 'GSW', 'date': '2026-12-02'}], apply=True, today=TODAY)
    assert [g for _, g in plans[0]['repull']] == ['2026-12-02', '2026-12-04']
    assert FakeEtl.calls == ['2026-12-02', '2026-12-04']
    # old-team placeholders from 12-02 on are gone (incl. the stale 12-03 one), played 12-01 kept,
    # new-team box scores re-pulled for past games and placeholders added from today on
    assert logs(db, '100') == [('2026-12-01', LAL, 30.0), ('2026-12-02', GSW, 25.0), ('2026-12-04', GSW, 25.0),
                               ('2026-12-06', GSW, None), ('2026-12-08', GSW, None)]
    assert q(db, "SELECT COUNT(*) FROM plyrLogs WHERE player_id = '999'") == [(0,)]  # other players untouched
    assert q(db, 'SELECT endDate FROM rosters WHERE playerId = ? AND teamId = ?', '100', LAL) == [('2026-12-01',)]


def test_date_before_played_old_team_game_is_blocked(db):
    before = q(db, 'SELECT * FROM plyrLogs')
    with pytest.raises(ValueError, match='played game'):
        roster_change([{'name': 'LeBron James', 'team': 'GSW', 'date': '2026-12-02'}], apply=True, today=TODAY)
    assert q(db, 'SELECT * FROM plyrLogs') == before


def test_waiver(db):
    plans = roster_change([{'name': 'LeBron James', 'team': None, 'date': '2026-12-06'}], apply=True, today=TODAY)
    assert plans[0]['add'] == [] and plans[0]['repull'] == []
    assert logs(db, '2544') == [('2026-12-01', LAL, 30.0), ('2026-12-03', LAL, 31.0), ('2026-12-05', LAL, None)]
    assert q(db, 'SELECT teamId, endDate FROM rosters WHERE playerId = ?', '2544') == [(LAL, '2026-12-05')]


@pytest.mark.parametrize('name, expected', [
    ('Jalen Williams', ['Jalen Williams (201)', 'Jalen Williams (202)', 'use --player-id']),
    ('Morris', ['no exact name match', 'Marcus Morris (301)', 'Markieff Morris (302)']),
])
def test_ambiguous_name_stops_and_lists_candidates(db, name, expected):
    before = q(db, 'SELECT * FROM rosters')
    with pytest.raises(ValueError) as err:
        roster_change([{'name': name, 'team': 'GSW', 'date': '2026-12-06'}], apply=True, today=TODAY)
    assert all(s in str(err.value) for s in expected)
    assert q(db, 'SELECT * FROM rosters') == before


def test_integer_player_id_matches_and_writes_text(db):
    roster_change([{'player_id': 2544, 'team': 'GSW', 'date': '2026-12-06'}], apply=True, today=TODAY)
    assert q(db, "SELECT DISTINCT typeof(player_id), typeof(team_id), typeof(game_id) FROM plyrLogs") == [('text', 'text', 'text')]
    assert q(db, "SELECT DISTINCT typeof(playerId), typeof(teamId) FROM rosters") == [('text', 'text')]
    assert q(db, 'SELECT COUNT(*) FROM plyrLogs WHERE player_id = ? AND team_id = ?', '2544', GSW) == [(2,)]


def test_rolls_back_if_played_old_team_games_change(db):
    # a trigger deletes a played game mid-transaction: the check must catch it and roll everything back
    c = sqlite3.connect(db)
    c.execute("CREATE TRIGGER bad AFTER INSERT ON rosters BEGIN DELETE FROM plyrLogs WHERE game_date = '2026-12-01'; END")
    c.close()
    before = q(db, 'SELECT * FROM plyrLogs'), q(db, 'SELECT * FROM rosters')
    with pytest.raises(RuntimeError, match='played old-team game counts changed'):
        roster_change([{'name': 'LeBron James', 'team': 'GSW', 'date': '2026-12-06'}], apply=True, today=TODAY)
    assert (q(db, 'SELECT * FROM plyrLogs'), q(db, 'SELECT * FROM rosters')) == before


def test_game_against_old_team_is_kept(db):
    '''A game between the old and new team: the old-team placeholder is replaced by a new-team row, not dropped.'''
    c = sqlite3.connect(db)
    c.execute('INSERT INTO teamLog VALUES (?,?,?)', ('0022600107', '2026-12-07', GSW))
    c.commit()
    c.close()
    roster_change([{'name': 'LeBron James', 'team': 'GSW', 'date': '2026-12-06'}], apply=True, today=TODAY)
    assert ('2026-12-07', GSW, None) in logs(db, '2544')
