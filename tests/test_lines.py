'''lines: playerLines / teamLines builders (the phase 2 cases in docs/decisions/lines-consolidation.md).'''
import sqlite3
import numpy as np
import pandas as pd
import pytest
from scipy.stats import poisson

from betting.market import implied, poisson_mean
from nba import lines, odds_map

DATE, GAME, EVENT = '2026-12-02', '0022600339', 'ev1'
TIP = '2026-12-02 19:00:00'
SAS, TOR = '1610612759', '1610612761'


@pytest.fixture
def conn():
    c = sqlite3.connect(':memory:')
    c.executescript('''CREATE TABLE teamLog (game_id TEXT, game_date TEXT, team_id TEXT, home INT);
                       CREATE TABLE plyrLogs (game_id TEXT, player_id TEXT, team_id TEXT, game_date TEXT, min REAL,
                                              pts INT, reb INT, ast INT);
                       CREATE TABLE players (player_id TEXT, name TEXT);
                       CREATE TABLE rosters (teamId TEXT, seasonYear TEXT, playerId TEXT, startDate TEXT, endDate TEXT);''')
    odds_map.create_tables(c)
    c.execute("insert into odds_events values (?, ?, ?, ?, ?, ?, 'same_date', 'x')", (EVENT, GAME, DATE, TIP, SAS, TOR))
    for pid, name, team in [('1', 'Player One', SAS), ('2', 'Player Two', TOR), ('3', 'Player Three', SAS)]:
        c.execute("insert into player_alias values (?, ?, 'exact', 'x')", (name, pid))
        c.execute('insert into plyrLogs values (?, ?, ?, ?, NULL, NULL, NULL, NULL)', (GAME, pid, team, DATE))
    c.commit()
    return c


def rows(ts, pull, quotes, market='player_threes'):
    '''quotes: (book, player_name, side, line, price) at one snapshot'''
    return pd.DataFrame([{'event_id': EVENT, 'game_date': DATE, 'commence_time_et': pd.Timestamp(TIP),
                          'home_team': 'San Antonio Spurs', 'away_team': 'Toronto Raptors', 'pull_sequence': pull,
                          'snapshot_ts': pd.Timestamp(f'{DATE} {ts}'), 'book': b, 'market': market, 'player_name': n,
                          'side': s, 'line': l, 'price': p} for b, n, s, l, p in quotes])


def pair_p(over, under):
    io, iu = implied(np.array([over, under], dtype=float))
    return io / (io + iu)


def get(df, **kw):
    m = np.logical_and.reduce([df[k] == v for k, v in kw.items()])
    return df[m].iloc[0]


def test_line_move_uses_fitted_fair_p_at_the_old_number(conn):
    books = ['fanduel', 'draftkings']
    raw = pd.concat([rows('05:30:00', 'open', [(b, 'Player One', s, 2.5, p) for b in books for s, p in [('Over', 120), ('Under', -150)]]),
                     rows('18:40:00', 'close', [(b, 'Player One', s, 1.5, p) for b in books for s, p in [('Over', -150), ('Under', 120)]])])
    df = lines.build_player_lines(DATE, conn=conn, raw=raw)
    lam_open = poisson_mean(2.5, pair_p(120, -150))
    r = get(df, player_id='1', number=1.5, side='over')
    assert r.fair_source_open == 'fitted' and r.fair_source_last == 'quoted'
    assert r.fair_p_open == pytest.approx(poisson.sf(1, lam_open), abs=1e-6)
    assert r.fair_p_last == pytest.approx(pair_p(-150, 120), abs=1e-6)
    assert r.fair_p_change == pytest.approx(r.fair_p_last - r.fair_p_open)
    assert r.book_mean_open == pytest.approx(lam_open, abs=1e-6)
    assert (r.is_main, r.is_final, r.status) == (1, 1, 'ok')
    old = get(df, player_id='1', number=2.5, side='over')
    assert old.fair_source_last == 'fitted' and old.is_main == 0 and np.isnan(old.fanduel)


def test_player_ruled_out_is_void(conn):
    quote = lambda name, line: [('fanduel', name, 'Over', line, -110), ('fanduel', name, 'Under', line, -110)]
    raw = pd.concat([rows('05:30:00', 'open', quote('Player One', 1.5) + quote('Player Two', 2.5)),
                     rows('18:40:00', 'close', quote('Player Two', 2.5))])   # Player One's market pulled before the close
    df = lines.build_player_lines(DATE, conn=conn, raw=raw)
    assert set(df[df.player_id == '1'].status) == {'void'}
    assert set(df[df.player_id == '2'].status) == {'ok'}


def test_two_way_and_one_sided_devig(conn):
    raw = pd.concat([rows('18:40:00', 'close', [('fanduel', 'Player One', 'Over', 1.5, -120), ('fanduel', 'Player One', 'Under', 1.5, 100)]),
                     rows('18:40:00', 'close', [('fanduel', 'Player One', 'Over', 2.5, 250)], market='player_threes_alternate')])
    df = lines.build_player_lines(DATE, conn=conn, raw=raw)
    io, iu = implied(np.array([-120.0, 100.0]))
    assert get(df, number=1.5, side='over').fair_p_last == pytest.approx(io / (io + iu))
    alt = get(df, number=2.5, side='over')
    assert alt.fair_p_last == pytest.approx(implied(np.array([250.0]))[0] / (io + iu))   # implied / (1 + margin)
    assert alt.fair_source_last == 'quoted' and alt.fanduel == 250
    assert df[(df.number == 2.5) & (df.side == 'under')].empty   # no book quoted the under: no row (it's 1 - over)


def test_dispersion_needs_three_books(conn):
    two = [(b, 'Player One', s, 1.5, p) for b, o in [('fanduel', -120), ('draftkings', -110)] for s, p in [('Over', o), ('Under', -o - 20)]]
    three = [(b, 'Player Two', s, 2.5, p) for b, o in [('fanduel', -120), ('draftkings', -105), ('betmgm', 100)]
             for s, p in [('Over', o), ('Under', -100 if o == 100 else -o - 20)]]
    df = lines.build_player_lines(DATE, conn=conn, raw=rows('18:40:00', 'close', two + three))
    assert df[df.player_id == '1'][['logit_sd', 'cv']].isna().all().all()
    p2 = get(df, player_id='2', number=2.5, side='over')
    assert p2.logit_sd > 0 and p2.cv > 0 and p2.n_books == 3


def test_points_sd_uses_this_season_only(conn):
    games = [(f'00225{i:05d}', '1', SAS, '2026-03-01', 30, 40, 0, 0) for i in range(20)]          # last season: wild
    games += [(f'00226{i:05d}', '1', SAS, f'2026-11-{i + 1:02d}', 30, 20 + i % 2, 0, 0) for i in range(12)]
    games += [(f'00226{i:05d}', '2', TOR, f'2026-11-{i + 1:02d}', 30, 10, 0, 0) for i in range(12, 21)]   # 9 games
    conn.executemany('insert into plyrLogs values (?, ?, ?, ?, ?, ?, ?, ?)', games)
    sd = lines.stat_sd(conn, DATE, ['1', '2']).set_index(['player_id', 'stat']).sigma
    assert sd['1', 'points'] == pytest.approx(np.std([20, 21] * 6, ddof=1))
    assert np.isnan(sd['2', 'points'])   # fewer than 10 games this season


def test_ruled_out_player_keeps_his_team_for_first_team_basket(conn):
    conn.execute("insert into player_alias values ('Player Four', '4', 'exact', 'x')")
    conn.execute("insert into plyrLogs values ('0022600300', '4', ?, '2026-11-30', 30, 10, 0, 0)", (SAS,))   # not in GAME's rows
    fb = lambda names: [('fanduel', n, 'Yes', None, 200) for n in names]
    raw = pd.concat([rows('05:30:00', 'open', fb(['Player One', 'Player Three', 'Player Four']), market='player_first_team_basket'),
                     rows('18:40:00', 'close', fb(['Player One', 'Player Three']), market='player_first_team_basket')])
    df = lines.build_player_lines(DATE, conn=conn, raw=raw)
    four = get(df, player_id='4', side='yes')
    assert four.team_id == SAS and four.status == 'void'
    assert four.fair_p_open == pytest.approx(1 / 3)   # in his team's field of three at the open, not a field of one


def test_refresh_maps_new_events_and_names_then_builds(conn):
    conn.execute('delete from odds_events')
    conn.executemany('insert into teamLog values (?, ?, ?, ?)', [(GAME, DATE, SAS, 1), (GAME, DATE, TOR, 0)])
    conn.execute("insert into players values ('5', 'Player Five')")
    conn.execute('insert into plyrLogs values (?, ?, ?, ?, NULL, NULL, NULL, NULL)', (GAME, '5', SAS, DATE))
    raw = rows('18:40:00', 'close', [('fanduel', 'Player Five', s, 1.5, -110) for s in ['Over', 'Under']])
    p, t = lines.refresh(DATE, conn=conn, raw=raw)
    assert conn.execute('select game_id from odds_events where event_id = ?', (EVENT,)).fetchone() == (GAME,)
    assert conn.execute("select player_id from player_alias where player_name = 'Player Five'").fetchone() == ('5',)
    assert set(p.player_id) == {'5'} and t.empty


def test_primary_key_holds_for_first_basket_and_totals(conn):
    fb = rows('18:40:00', 'close', [('fanduel', n, 'Yes', None, p) for n, p in [('Player One', 400), ('Player Two', 500), ('Player Three', 600)]]
              + [('draftkings', n, 'Yes', None, p) for n, p in [('Player One', 400), ('Player Two', 500)]],   # partial field
              market='player_first_basket')
    df = lines.build_player_lines(DATE, conn=conn, raw=fb)
    lines.build_player_lines(DATE, conn=conn, raw=fb)   # rerun: delete-then-insert, no duplicates
    assert conn.execute('select count(*) from playerLines').fetchone()[0] == 3 == len(df)   # yes only: no book quotes "no"
    yes = df[df.side == 'yes']
    assert set(df.number) == {0} and yes.fair_p_last.sum() == pytest.approx(1)   # consensus rescaled over the field

    gl = pd.concat([rows('18:40:00', 'close', [(b, None, s, 224.5, -110) for b in ['fanduel', 'draftkings'] for s in ['Over', 'Under']], market='totals'),
                    rows('18:40:00', 'close', [(b, None, t, x, -110) for b in ['fanduel', 'draftkings']
                                               for t, x in [('San Antonio Spurs', -5.5), ('Toronto Raptors', 5.5)]], market='spreads'),
                    rows('18:40:00', 'close', [('fanduel', None, 'San Antonio Spurs', None, -220), ('fanduel', None, 'Toronto Raptors', None, 180)], market='h2h')])
    t = lines.build_team_lines(DATE, conn=conn, raw=gl)
    lines.build_team_lines(DATE, conn=conn, raw=gl)
    assert conn.execute('select count(*) from teamLines').fetchone()[0] == len(t) == 6
    assert set(t[t.market == 'totals'].team_id) == {'0'} and set(t[t.market == 'totals'].side) == {'over', 'under'}
    assert get(t, market='spreads', team_id=SAS).number == -5.5
    win = t[t.market == 'h2h'].fair_p_last
    assert win.sum() == pytest.approx(1)
    v = pd.read_sql('select * from v_team_game_lines order by team_id', conn)
    assert v.spread.tolist() == [-5.5, 5.5] and v.total.tolist() == [224.5, 224.5]


def test_quote_filed_under_another_game_is_dropped(conn):
    conn.execute("insert into player_alias values ('Player Four', '4', 'exact', 'x')")
    conn.execute("insert into plyrLogs values ('0022600340', '4', '1610612741', ?, NULL, NULL, NULL, NULL)", (DATE,))   # plays in another game
    quote = lambda name: [('fanduel', name, 'Over', 1.5, -110), ('fanduel', name, 'Under', 1.5, -110)]
    df = lines.build_player_lines(DATE, conn=conn, raw=rows('18:40:00', 'close', quote('Player One') + quote('Player Four')))
    assert set(df.player_id) == {'1'}


def test_offseason_move_takes_the_rosters_team(conn):
    # Player Five last played for another team, hasn't played yet for SAS, and is on SAS's roster from the season start
    conn.execute("insert into player_alias values ('Player Five', '5', 'exact', 'x')")
    conn.execute("insert into plyrLogs values ('0022500900', '5', '1610612741', '2026-04-10', 20, NULL, NULL, NULL)")
    conn.execute("insert into rosters values (?, '2026-27', '5', '2026-10-20', NULL)", (SAS,))
    df = lines.build_player_lines(DATE, conn=conn, raw=rows('18:40:00', 'close', [('fanduel', 'Player Five', 'Over', 1.5, -110)]))
    assert set(df.team_id) == {SAS}
