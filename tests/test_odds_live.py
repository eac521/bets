import json
import os
import sqlite3
import datetime as dt
import traceback
import pandas as pd
import pytest
import requests

from betting import funcs
from betting.constants import books, live_markets
from betting.funcs import ET
from betting import odds_live


@pytest.fixture
def od(tmp_path, monkeypatch):
    cfg = tmp_path / 'config.json'
    cfg.write_text(json.dumps({'oddsApi': {'free': 'FREE', 'paid': 'PAID'}}))
    monkeypatch.setenv('ODDS_LIVE_DIR', str(tmp_path / 'odds_live'))
    return funcs.odds(configPath=str(cfg))


@pytest.fixture(autouse=True)
def no_novig(monkeypatch):
    '''Novig's API is never called from the tests.'''
    from betting import novig
    monkeypatch.setattr(novig, 'snapshot', lambda events, seq, ts: pd.DataFrame())


@pytest.fixture(autouse=True)
def built(monkeypatch):
    '''Dates passed to the table builders after a pull; never touches a real database.'''
    from nba import lines
    dates = []
    monkeypatch.setattr(lines, 'refresh', lambda d: (dates.append(d), (pd.DataFrame(), pd.DataFrame()))[1])
    return dates


def outcome(side, player, price, line):
    return {'name': side, 'description': player, 'price': price, 'point': line}


def game(eid, commence, books_markets):
    return {'id': eid, 'commence_time': commence, 'home_team': 'Boston Celtics', 'away_team': 'Philadelphia 76ers',
            'bookmakers': [{'key': bk, 'title': bk, 'markets': [{'key': m, 'last_update': '2026-10-24T13:00:00Z', 'outcomes': o}
                                                                 for m, o in mk.items()]}
                           for bk, mk in books_markets.items()]}


def snap(od, g, seq, ts):
    return od.parse_event(g, seq, pd.Timestamp(ts, tz=ET))


def test_book_and_market_limits():
    assert len(books) == 10
    assert len(live_markets) == 9


def test_slate_window_stops_before_tomorrows_games():
    start, end = funcs.odds.slate_window(dt.datetime(2026, 10, 24, 14, 0, tzinfo=ET))
    assert start == '2026-10-24T18:00:00Z'
    assert end == '2026-10-25T10:00:00Z'


def test_parse_event_long_rows(od):
    g = game('e1', '2026-10-24T23:30:00Z', {'draftkings': {
        'player_threes': [outcome('Over', 'Cam Johnson', -130, 2.5), outcome('Under', 'Cam Johnson', 100, 2.5)],
        'player_points_rebounds_assists': [outcome('Over', 'Cam Johnson', -115, 20.5)]}})
    df = snap(od, g, 'open', '2026-10-24 09:00')
    assert len(df) == 3
    assert df.game_date.iloc[0] == '2026-10-24'
    assert df.commence_time_et.iloc[0] == pd.Timestamp('2026-10-24 19:30')
    assert set(df.market) == {'player_threes', 'player_points_rebounds_assists'}
    assert str(df.price.dtype) == 'Int64'


def test_best_prices_takes_better_payout_never_mean(od):
    g = game('e1', '2026-10-24T23:30:00Z', {'draftkings': {
        'player_threes': [outcome('Over', 'Evan Mobley', -150, 0.5), outcome('Over', 'Cam Johnson', -110, 2.5)],
        'player_threes_alternate': [outcome('Over', 'Evan Mobley', -225, 0.5), outcome('Over', 'Cam Johnson', 110, 2.5)],
        'player_points': [outcome('Over', 'Cam Johnson', -110, 14.5)]}})
    odf = od.best_prices(snap(od, g, 'open', '2026-10-24 09:00'), ['player_threes', 'player_threes_alternate'])
    price = odf.set_index(['name', 'number']).DraftKings
    assert price[('Evan Mobley', 0.5)] == -150
    assert price[('Cam Johnson', 2.5)] == 110
    assert 14.5 not in odf.number.values


def test_best_prices_uses_each_games_latest_snapshot(od):
    early = game('e1', '2026-10-24T23:30:00Z', {'fanduel': {'player_threes': [
        outcome('Over', 'Cam Johnson', 120, 2.5), outcome('Over', 'Tyrese Maxey', 150, 3.5)]}})
    late = game('e1', '2026-10-24T23:30:00Z', {'fanduel': {'player_threes': [outcome('Over', 'Cam Johnson', 105, 2.5)]}})
    other = game('e2', '2026-10-25T02:00:00Z', {'espnbet': {'player_threes': [outcome('Over', 'Jalen Green', 140, 2.5)]}})
    rows = pd.concat([snap(od, early, 'open', '2026-10-24 09:00'), snap(od, other, 'open', '2026-10-24 09:00'),
                      snap(od, late, 'manual', '2026-10-24 13:00')])
    odf = od.best_prices(rows, ['player_threes'])
    assert odf.loc[odf.name == 'Cam Johnson', 'FanDuel'].item() == 105
    assert 'Tyrese Maxey' not in odf.name.values  # pulled by the book in the later snapshot
    assert odf.loc[odf.name == 'Jalen Green', 'theScore_Bet'].item() == 140  # game with no newer pull keeps its open
    assert odf.loc[odf.name == 'Jalen Green', 'as_of'].item() == pd.Timestamp('2026-10-24 09:00')


def test_latest_odds_joins_two_spellings_of_one_player(od, monkeypatch):
    g = game('e1', '2026-10-24T23:30:00Z', {
        'novig': {'player_threes': [outcome('Over', 'Wendell Carter', 150, 1.5)]},
        'fanduel': {'player_threes': [outcome('Over', 'Wendell Carter Jr', 140, 1.5), outcome('Over', 'Not Mapped', 120, 1.5)]}})
    monkeypatch.setattr(od, 'read_snapshots', lambda date: snap(od, g, 'open', '2026-10-24 09:00'))
    conn = sqlite3.connect(':memory:')
    conn.execute('CREATE TABLE player_alias (player_name TEXT, player_id TEXT)')
    conn.executemany('INSERT INTO player_alias VALUES (?, ?)', [('Wendell Carter', '1628976'), ('Wendell Carter Jr', '1628976')])
    odf = od.latest_odds('threes', '2026-10-24', conn)
    assert odf[['player_id', 'Novig', 'FanDuel']].values.tolist() == [['1628976', 150, 140]]
    monkeypatch.setattr(od, 'read_snapshots', lambda date: pd.DataFrame())
    assert od.latest_odds('threes', '2026-10-24', conn).empty


def fake_api(events, odds_by_id, calls, bulk=()):
    class R:
        def __init__(self, body):
            self.body, self.ok, self.status_code = body, True, 200
            self.headers = {'x-requests-remaining': '20000', 'x-requests-last': '6'}
            self.text = ''

        def json(self):
            return self.body

        def raise_for_status(self):
            pass

    def get(url):
        calls.append(url)
        if '/events?' in url:
            return R(events)
        if '/basketball_nba/odds?' in url:   # bulk game lines: every game on the board
            return R(list(bulk))
        eid = url.split('/events/')[1].split('/')[0]
        return R(odds_by_id[eid])
    return get


def test_pull_close_pulls_each_game_once(od, monkeypatch):
    now = pd.Timestamp.now(tz='UTC')
    iso = lambda m: (now + pd.Timedelta(minutes=m)).strftime('%Y-%m-%dT%H:%M:%SZ')
    events = [{'id': 'soon', 'commence_time': iso(20)}, {'id': 'later', 'commence_time': iso(120)},
              {'id': 'started', 'commence_time': iso(5)}]
    odds_by_id = {e['id']: game(e['id'], e['commence_time'], {'fanduel': {'player_threes': [
        outcome('Over', 'Cam Johnson', 120, 2.5)]}}) for e in events}
    calls = []
    monkeypatch.setattr(funcs.requests, 'get', fake_api(events, odds_by_id, calls))
    df = odds_live.pull_close(od)
    assert set(df.event_id) == {'soon'}
    assert set(od.read_snapshots(pull_sequence='close').event_id) == {'soon'}
    odds_calls = [c for c in calls if '/events/' in c]
    assert len(odds_calls) == 1 and 'player_points_rebounds_assists_alternate' in odds_calls[0]
    assert odds_live.pull_close(od).empty  # already pulled


def test_scheduled_pull_adds_game_lines_for_its_games_and_builds_tables(od, monkeypatch, built):
    now = pd.Timestamp.now(tz='UTC')
    iso = lambda m: (now + pd.Timedelta(minutes=m)).strftime('%Y-%m-%dT%H:%M:%SZ')
    events = [{'id': 'soon', 'commence_time': iso(20)}, {'id': 'later', 'commence_time': iso(120)}]
    odds_by_id = {e['id']: game(e['id'], e['commence_time'], {'fanduel': {'player_threes': [
        outcome('Over', 'Cam Johnson', 120, 2.5)]}}) for e in events}
    lines_mk = {'h2h': [{'name': 'Boston Celtics', 'price': -150}, {'name': 'Philadelphia 76ers', 'price': 130}],
                'spreads': [{'name': 'Boston Celtics', 'price': -110, 'point': -3.5},
                            {'name': 'Philadelphia 76ers', 'price': -110, 'point': 3.5}],
                'totals': [{'name': 'Over', 'price': -110, 'point': 224.5}, {'name': 'Under', 'price': -110, 'point': 224.5}]}
    bulk = [game(e['id'], e['commence_time'], {'draftkings': lines_mk}) for e in events]
    calls = []
    monkeypatch.setattr(funcs.requests, 'get', fake_api(events, odds_by_id, calls, bulk))
    df = odds_live.pull_close(od)
    gl = df[df.market.isin(['h2h', 'spreads', 'totals'])]
    assert set(gl.event_id) == {'soon'} and len(gl) == 6          # only the game being closed
    assert gl.player_name.isna().all() and df.snapshot_ts.nunique() == 1
    assert len([c for c in calls if '/basketball_nba/odds?' in c]) == 1
    saved = od.read_snapshots(pull_sequence='close')
    assert set(saved.market) == {'player_threes', 'h2h', 'spreads', 'totals'}
    assert built == [df.game_date.iloc[0]]


def test_manual_pull_has_no_game_lines_call(od, monkeypatch):
    events = [{'id': 'g1', 'commence_time': '2099-01-01T00:00:00Z'}]
    calls = []
    monkeypatch.setattr(funcs.requests, 'get', fake_api(events, {'g1': game('g1', '2099-01-01T00:00:00Z', {
        'fanduel': {'player_threes': [outcome('Over', 'Cam Johnson', 120, 2.5)]}})}, calls))
    od.pull_snapshot('manual')
    assert not [c for c in calls if '/basketball_nba/odds?' in c]


def test_failed_table_build_never_breaks_the_pull(monkeypatch, caplog):
    from nba import lines
    monkeypatch.setattr(lines, 'refresh', lambda d: 1 / 0)
    odds_live.build_tables(pd.DataFrame({'game_date': ['2026-12-03']}))   # logs, doesn't raise
    assert 'build failed' in caplog.text


def test_pull_open_skips_when_today_has_one(od, monkeypatch):
    events = [{'id': 'g1', 'commence_time': '2099-01-01T00:00:00Z'}]
    calls = []
    monkeypatch.setattr(funcs.requests, 'get', fake_api(events, {'g1': game('g1', '2099-01-01T00:00:00Z', {
        'fanduel': {'player_threes': [outcome('Over', 'Cam Johnson', 120, 2.5)]}})}, calls))
    odds_live.pull_open(od)
    n = len(calls)
    assert odds_live.pull_open(od) is None
    assert len(calls) == n


@pytest.fixture
def conn():
    c = sqlite3.connect(':memory:')
    c.execute('CREATE TABLE bets (player_id TEXT, date TEXT, market TEXT, over_under TEXT, number REAL, bet_book TEXT, final_line REAL, '
              'bet_amount REAL, user TEXT, boost REAL DEFAULT 0, free_bet INTEGER DEFAULT 0)')  # prod schema (migrate_bets_v2.sql)
    c.execute('CREATE TABLE plyrLogs (player_id TEXT, game_date TEXT, min FLOAT, lc_fgm INT, rc_fgm INT, abv_fgm INT)')
    c.executemany('INSERT INTO plyrLogs VALUES (?,?,?,?,?,?)', [
        ('1', '2026-10-21', 30, 1, 0, 2),   # 3 threes
        ('2', '2026-10-21', 28, 0, 0, 1),   # 1 three
        ('3', '2026-10-21', 0, None, None, None),  # DNP
        ('1', '2026-10-22', 31, 0, 0, 0),   # 0 threes
    ])
    c.executemany('INSERT INTO bets (player_id, date, market, over_under, number, bet_book, final_line, bet_amount, user) VALUES (?,?,?,?,?,?,?,?,?)', [
        (1, '2026-10-21', 'threes', 'Over', 2.5, 'FanDuel', 150, 10, 'EAC'),    # win +15
        (2, '2026-10-21', 'threes', 'Over', 1.5, 'FanDuel', -120, 12, 'EAC'),   # loss -12
        (3, '2026-10-21', 'threes', 'Under', 1.5, 'FanDuel', -110, 11, 'EAC'),  # void
        (9, '2026-10-21', 'threes', 'Over', 0.5, 'FanDuel', 100, 5, 'larBear'),  # other user
        (1, '2026-10-22', 'threes', 'Over', 0.5, 'DraftKings', -200, 20, 'EAC'),  # loss -20
        (1, '2026-10-23', 'threes', 'Over', 1.5, 'DraftKings', 120, 10, 'EAC'),  # pending
    ])
    return c


def test_settle_bets(conn):
    df = funcs.odds.settle_bets(conn, 'EAC', '2026-10-01').sort_values(['date', 'player_id'])
    assert df.status.tolist() == ['win', 'loss', 'void', 'loss', 'pending']
    assert df.profit.round(2).tolist() == [15.0, -12.0, 0.0, -20.0, 0.0]


def test_settle_boost_and_free_bet(conn):
    conn.execute("INSERT INTO plyrLogs VALUES ('2', '2026-10-24', 25, 0, 1, 0)")  # 1 three
    conn.executemany('INSERT INTO bets VALUES (?,?,?,?,?,?,?,?,?,?,?)', [
        (2, '2026-10-24', 'threes', 'Under', 1.5, 'FanDuel', 100, 10, 'EAC', .25, 0),     # boosted win: 10 x 1.0 x 1.25 = +12.5
        (2, '2026-10-24', 'threes', 'Under', 0.5, 'DraftKings', 150, 10, 'EAC', 0, 1),    # free bet loss: 0
    ])
    df = funcs.odds.settle_bets(conn, 'EAC', '2026-10-24').sort_values('number', ascending=False)
    assert df.status.tolist() == ['win', 'loss']
    assert df.profit.round(2).tolist() == [12.5, 0.0]


def test_scheduled_rows_stay_pending(conn):
    conn.execute("INSERT INTO plyrLogs VALUES ('1', '2026-10-23', NULL, NULL, NULL, NULL)")  # schedule row, game not played yet
    df = funcs.odds.settle_bets(conn, 'EAC', '2026-10-23')
    assert df.status.tolist() == ['pending']


def test_bankroll_sets_aside_share_of_profit_high(od, conn):
    # day 1: +3 (peak) -> 0.6 set aside; day 2: -20 -> cum -17
    br = od.current_bankroll(conn, 'EAC', start=1000, keep=.8, since='2026-10-01')
    assert br.pop('pending_today').empty  # no date given: no pending table
    assert br == {'bankroll': 982.4, 'pnl': -17.0, 'other': 0.0, 'set_aside': 0.6, 'pending': 1}


def test_pending_today_by_book(od, conn):
    conn.execute("INSERT INTO bets VALUES (2, '2026-10-23', 'threes', 'Under', 2.5, 'DraftKings', 150, 7.5, 'EAC', 0, 0)")
    conn.execute("INSERT INTO bets VALUES (3, '2026-10-23', 'threes', 'Over', 0.5, 'FanDuel', -150, 4, 'EAC', 0, 0)")
    pt = od.current_bankroll(conn, 'EAC', since='2026-10-01', today='2026-10-23')['pending_today']
    assert pt.to_dict('records') == [{'book': 'DraftKings', 'bets': 2, 'amount': 17.5}, {'book': 'FanDuel', 'bets': 1, 'amount': 4.0}]
    assert od.current_bankroll(conn, 'EAC', since='2026-10-01', today='2026-10-22')['pending_today'].empty  # settled days drop out


def test_bankroll_losses_count_in_full_below_start(od, conn):
    conn.execute("DELETE FROM bets WHERE date = '2026-10-21'")
    br = od.current_bankroll(conn, 'EAC', start=1000, keep=.8, since='2026-10-01')
    assert br['bankroll'] == 980.0 and br['set_aside'] == 0.0


def test_bankroll_adds_adjustments(od, conn):
    conn.execute(open(os.path.join(os.path.dirname(__file__), '..', 'nba', 'data', 'sql', 'migrate_bankroll_adjustments.sql')).read())
    conn.execute("INSERT INTO bankroll_adjustments VALUES ('x1', '2026-10-22', 'EAC', 'h2h', 50, 'race to 5')")
    # model: day 1 +3, day 2 -20; adjustment day 2 +50 -> cum +3, +33 (new high)
    br = od.current_bankroll(conn, 'EAC', start=1000, keep=.8, since='2026-10-01')
    assert br['pnl'] == -17.0 and br['other'] == 50.0
    assert br['set_aside'] == 6.6 and br['bankroll'] == 1026.4


def test_novig_api_rows_replace_odds_api_novig(od, monkeypatch):
    from betting import novig
    events = [{'id': 'g1', 'commence_time': '2099-01-01T00:00:00Z'}]
    monkeypatch.setattr(funcs.requests, 'get', fake_api(events, {'g1': game('g1', '2099-01-01T00:00:00Z', {
        'fanduel': {'player_threes': [outcome('Over', 'Cam Johnson', 120, 2.5)]},
        'novig': {'player_threes': [outcome('Over', 'Cam Johnson', 130, 2.5)],
                  'player_points': [outcome('Over', 'Cam Johnson', 105, 14.5)]}})}, []))
    nv = lambda ev, seq, ts: pd.DataFrame({'event_id': ['g1'], 'game_date': ['2099-01-01'], 'snapshot_ts': [ts.tz_localize(None)],
                                                'book': ['novig'], 'market': ['player_threes'], 'player_name': ['Cam Johnson'],
                                                'side': ['Over'], 'line': [2.5], 'price': pd.array([140], dtype='Int64')})
    monkeypatch.setattr(novig, 'snapshot', nv)
    df = od.pull_snapshot('manual')
    assert df[(df.book == 'novig') & (df.market == 'player_threes')].price.tolist() == [140] and set(df.book) == {'fanduel', 'novig'}
    assert df[df.market == 'player_points'].price.tolist() == [105]  # markets Novig's API pull doesn't cover are kept
    assert df.snapshot_ts.nunique() == 1   # same pull timestamp, so best_prices keeps both sources


def test_novig_only_games_are_not_saved(od, monkeypatch):
    from betting import novig
    events = [{'id': g, 'commence_time': '2099-01-01T00:00:00Z'} for g in ['g1', 'g2', 'g3']]
    api = {'g1': game('g1', '2099-01-01T00:00:00Z', {'fanduel': {'player_threes': [outcome('Over', 'Cam Johnson', 120, 2.5)]}}),
           'g2': game('g2', '2099-01-01T00:00:00Z', {}),  # nothing back from the Odds API
           'g3': game('g3', '2099-01-01T00:00:00Z', {'fanduel': {'player_points': [outcome('Over', 'Cam Johnson', 105, 14.5)]}})}  # no threes
    monkeypatch.setattr(funcs.requests, 'get', fake_api(events, api, []))
    nv = lambda ev, seq, ts: pd.DataFrame([{'event_id': e['id'], 'game_date': '2099-01-01', 'snapshot_ts': ts.tz_localize(None),
                                                 'book': 'novig', 'market': 'player_threes', 'player_name': 'Cam Johnson',
                                                 'side': 'Over', 'line': 2.5, 'price': 140} for e in ev]).astype({'price': 'Int64'})
    monkeypatch.setattr(novig, 'snapshot', nv)
    df = od.pull_snapshot('manual')
    assert df[df.book == 'novig'].event_id.tolist() == ['g1']
    assert set(df[df.book == 'fanduel'].event_id) == {'g1', 'g3'}
    monkeypatch.setattr(funcs.requests, 'get', fake_api(events, {g: game(g, '2099-01-01T00:00:00Z', {}) for g in api}, []))
    assert od.pull_snapshot('close').empty  # Odds API returned nothing at all: no Novig-only file
    assert od.read_snapshots(pull_sequence='close').empty and not od.read_snapshots(pull_sequence='manual').empty


@pytest.mark.parametrize('fail', ['status', 'connection'])
def test_api_key_hidden_in_request_errors(fail):
    '''A failed pull logs its full traceback, and both the requests and urllib3 errors in it hold the url'''
    key = 'x' * 32
    with pytest.raises(requests.RequestException) as e:
        if fail == 'status':
            r = requests.Response()
            r.status_code, r.url = 502, f'https://api.the-odds-api.com/v4/x?apiKey={key}&date=1'
            r.raise_for_status()
        s = requests.Session()
        s.trust_env = False
        s.get('http://127.0.0.1:1/v4/x', params={'apiKey': key, 'date': '1'})
    text = ''.join(traceback.format_exception(e.type, e.value, e.tb))
    assert key not in text and 'apiKey=***&date=1' in text
