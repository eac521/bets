'''odds_map: event -> game matching (team pair, nearest game within +/-2 days) and player aliases.'''
import sqlite3
import pandas as pd
import pytest
from nba import odds_map

TOR, SAS, ATL, IND = '1610612761', '1610612759', '1610612737', '1610612754'


@pytest.fixture
def conn():
    c = sqlite3.connect(':memory:')
    c.executescript('''CREATE TABLE teamLog (game_id TEXT, game_date TEXT, team_id TEXT, home INT);
                       CREATE TABLE plyrLogs (game_id TEXT, player_id TEXT);
                       CREATE TABLE players (player_id TEXT, name TEXT);''')
    odds_map.create_tables(c)
    return c


def add_game(c, game_id, game_date, home, away):
    c.executemany('insert into teamLog values (?,?,?,?)', [(game_id, game_date, home, 1), (game_id, game_date, away, 0)])


def event(event_id, tip, home, away):
    return {'event_id': event_id, 'commence_time_et': pd.Timestamp(tip), 'home_team': home, 'away_team': away}


def test_reschedule_matches_nearest_game_within_two_days(conn):
    add_game(conn, '0022600339', '2026-12-02', SAS, TOR)  # listed by the book for Dec 1, played Dec 2
    add_game(conn, '0022600100', '2026-11-10', SAS, TOR)  # same pair, far away
    matched, unmatched = odds_map.map_events(conn, pd.DataFrame([event('e1', '2026-12-01 20:00', 'San Antonio Spurs', 'Toronto Raptors')]))
    assert unmatched.empty
    assert matched[['game_id', 'game_date', 'matched_by', 'home_team_id']].values.tolist() == [['0022600339', '2026-12-02', 'shift_+1d', SAS]]


def test_unmatched_events_are_kept_with_a_reason(conn):
    add_game(conn, '0022600400', '2026-12-10', ATL, IND)       # 3 days from the event: out of the window
    add_game(conn, '0062600001', '2026-12-16', TOR, SAS)       # Cup final: not regular season
    add_game(conn, '0022600500', '2026-12-19', ATL, TOR)       # two games equally near
    add_game(conn, '0022600501', '2026-12-21', TOR, ATL)
    ev = pd.DataFrame([event('far', '2026-12-07 19:00', 'Atlanta Hawks', 'Indiana Pacers'),
                       event('cup', '2026-12-16 20:30', 'Toronto Raptors', 'San Antonio Spurs'),
                       event('two', '2026-12-20 19:00', 'Atlanta Hawks', 'Toronto Raptors'),
                       event('bad', '2026-12-20 19:00', 'Atlanta Hawks', 'Seattle SuperSonics')])
    matched, unmatched = odds_map.map_events(conn, ev)
    assert matched.empty
    reasons = dict(conn.execute('select event_id, reason from odds_events_unmatched').fetchall())
    assert reasons['far'].startswith('no game')
    assert reasons['cup'].startswith('not regular season')
    assert reasons['two'].startswith('ambiguous')
    assert reasons['bad'] == 'unknown team: Seattle SuperSonics'


def test_rerun_moves_event_from_unmatched_and_keeps_created_at(conn):
    ev = pd.DataFrame([event('e1', '2026-12-04 19:30', 'Atlanta Hawks', 'Indiana Pacers')])
    odds_map.map_events(conn, ev)
    assert conn.execute('select count(*) from odds_events_unmatched').fetchone()[0] == 1
    add_game(conn, '0022601202', '2026-12-04', ATL, IND)
    odds_map.map_events(conn, ev)
    conn.execute("update odds_events set created_at = 'first'")
    odds_map.map_events(conn, ev)
    assert conn.execute('select game_id, created_at from odds_events').fetchall() == [('0022601202', 'first')]
    assert conn.execute('select count(*) from odds_events_unmatched').fetchone()[0] == 0


def test_alias_cascade_and_name_conflict(conn):
    add_game(conn, '0022600001', '2026-10-20', ATL, IND)
    add_game(conn, '0022600002', '2026-10-21', TOR, SAS)
    odds_map.map_events(conn, pd.DataFrame([event('g1', '2026-10-20 19:00', 'Atlanta Hawks', 'Indiana Pacers'),
                                            event('g2', '2026-10-21 19:00', 'Toronto Raptors', 'San Antonio Spurs')]))
    conn.executemany('insert into players values (?,?)', [('1', 'Trae Young'), ('2', 'Nikola Jokić'), ('3', 'Jalen Williams'),
                                                          ('4', 'Jalen Williams')])
    conn.executemany('insert into plyrLogs values (?,?)', [('0022600001', '1'), ('0022600001', '2'), ('0022600001', '3'),
                                                           ('0022600002', '4')])
    names = pd.DataFrame({'event_id': ['g1', 'g1', 'g1', 'g1', 'g2'],
                          'player_name': ['Trae Young', 'Nikola Jokic', 'Jalen Williams', 'Nobody Here', 'Jalen Williams']})
    a = odds_map.alias_players(conn, names)
    got = dict(conn.execute('select player_name, player_id || source from player_alias').fetchall())
    assert got == {'Trae Young': '1exact', 'Nikola Jokic': '2normalized', 'Jalen Williams': '3exact'}
    assert a['unmatched'].player_name.tolist() == ['Nobody Here']
    assert a['conflicts'][['player_name', 'alias_id', 'roster_id']].values.tolist() == [['Jalen Williams', '3', '4']]
    assert a['name_coverage'] == pytest.approx(3 / 4)
