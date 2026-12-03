'''
Odds mapping layer in nba.db (spec: docs/decisions/lines-consolidation.md), shared by the live and historical pulls.
    odds_events            Odds API event_id -> game_id: same two teams, nearest teamLog game within +/-2 days
    odds_events_unmatched  events with no single regular-season game, and why
    player_alias           book player name -> player_id, matched against that game's roster

Writes to NBA_DB_PATH (default nba/data/database/nba.db). Run from the repo root:
    NBA_DB_PATH=~/nba_copy.db python -m nba.odds_map --season 2026-27 --live-dir ~/code/bets/nba/data/odds_live
'''
import os
import glob
import sqlite3
import difflib
import argparse
import datetime as dt

import pandas as pd
from nba_api.stats.static import teams as static_teams

from .NBAdata import data
from .NBAodds import ODDS_DIR, EXTRA_DIR, team_key, normalize_name, season_window
from .constants import _BASE_DIR

SQL = os.path.join(_BASE_DIR, 'data', 'sql', 'createOddsMapping.sql')
LIVE_DIR = os.path.join(_BASE_DIR, 'data', 'odds_live')
MATCH_DAYS = 2
# nba_api's static list, keyed by nickname (teams.teamName matches it since the Dec 3, 2026 fix)
TEAM_IDS = {team_key(t['full_name']): str(t['id']) for t in static_teams.get_teams()}


def now_str():
    return dt.datetime.now().isoformat(timespec='seconds')


def create_tables(conn):
    conn.executescript(open(SQL).read())
    conn.commit()


def team_pair(a, b):
    return '-'.join(sorted([a, b])) if a and b else None


def map_events(conn, events):
    '''
    Matches Odds API events to teamLog games: the same two teams, the nearest game_date within +/-2 days of the ET tip
    date (a reschedule moves the date, not the pair), regular season only (game_id 002...). Upserts odds_events
    (created_at kept on a rerun); events without a single match go to odds_events_unmatched with the reason.
    Inputs: connection, DataFrame with event_id, commence_time_et (naive ET), home_team, away_team (book names)
    Output: (matched, unmatched) DataFrames
    '''
    ev = events.drop_duplicates('event_id')[['event_id', 'commence_time_et', 'home_team', 'away_team']].copy()
    ev['commence_time_et'] = pd.to_datetime(ev.commence_time_et).dt.strftime('%Y-%m-%d %H:%M:%S')
    ev['tip_date'] = pd.to_datetime(ev.commence_time_et).dt.normalize()
    ev['pair'] = [team_pair(TEAM_IDS.get(team_key(h)), TEAM_IDS.get(team_key(a))) for h, a in zip(ev.home_team, ev.away_team)]

    tl = pd.read_sql('select game_id, game_date, team_id, home from teamLog', conn)
    games = tl.groupby(['game_id', 'game_date']).team_id.agg(lambda s: team_pair(*s)).rename('pair').reset_index()
    games = games.merge(tl[tl.home == 1][['game_id', 'team_id']].rename(columns={'team_id': 'home_team_id'}), on='game_id')
    games = games.merge(tl[tl.home == 0][['game_id', 'team_id']].rename(columns={'team_id': 'away_team_id'}), on='game_id')

    cand = ev.merge(games, on='pair')
    cand['shift'] = (pd.to_datetime(cand.game_date) - cand.tip_date).dt.days
    cand = cand[cand['shift'].abs() <= MATCH_DAYS]
    cand = cand[cand['shift'].abs() == cand.groupby('event_id')['shift'].transform(lambda s: s.abs().min())]
    n_games = cand.groupby('event_id').game_id.transform('size')

    reasons = {}
    for e in ev[ev.pair.isna()].itertuples():
        bad = [t for t in (e.home_team, e.away_team) if TEAM_IDS.get(team_key(t)) is None]
        reasons[e.event_id] = 'unknown team: {}'.format(', '.join(bad))
    for e in ev[ev.pair.notna() & ~ev.event_id.isin(cand.event_id)].itertuples():
        reasons[e.event_id] = 'no game for this team pair within {} days'.format(MATCH_DAYS)
    for eid, grp in cand[n_games > 1].groupby('event_id'):
        reasons[eid] = 'ambiguous: games {}'.format(', '.join(grp.game_id))
    for c in cand[(n_games == 1) & ~cand.game_id.str.startswith('002')].itertuples():
        reasons[c.event_id] = 'not regular season (game {})'.format(c.game_id)

    matched = cand[~cand.event_id.isin(reasons)].copy()
    matched['matched_by'] = matched['shift'].map(lambda s: 'same_date' if s == 0 else 'shift_{:+d}d'.format(s))
    unmatched = ev[ev.event_id.isin(reasons)].assign(reason=lambda x: x.event_id.map(reasons))

    ts = now_str()
    with conn:
        conn.executemany('''insert into odds_events values (?,?,?,?,?,?,?,?)
                            on conflict (event_id) do update set game_id = excluded.game_id, game_date = excluded.game_date,
                              commence_time_et = excluded.commence_time_et, home_team_id = excluded.home_team_id,
                              away_team_id = excluded.away_team_id, matched_by = excluded.matched_by''',
                         [(m.event_id, m.game_id, m.game_date, m.commence_time_et, m.home_team_id, m.away_team_id,
                           m.matched_by, ts) for m in matched.itertuples()])
        conn.executemany('''insert into odds_events_unmatched values (?,?,?,?,?,?)
                            on conflict (event_id) do update set reason = excluded.reason''',
                         [(u.event_id, u.commence_time_et, u.home_team, u.away_team, u.reason, ts) for u in unmatched.itertuples()])
        conn.executemany('delete from odds_events_unmatched where event_id = ?', [(e,) for e in matched.event_id])
        conn.executemany('delete from odds_events where event_id = ?', [(e,) for e in unmatched.event_id])
    cols = ['event_id', 'game_id', 'game_date', 'commence_time_et', 'home_team_id', 'away_team_id', 'matched_by']
    return matched[cols].reset_index(drop=True), unmatched[['event_id', 'commence_time_et', 'home_team', 'away_team', 'reason']]


def migrate_aliases(conn, hist_db):
    '''Copies player_alias rows from an odds_hist.db; rows already in nba.db win. Output: rows inserted.'''
    rows = sqlite3.connect(f'file:{hist_db}?mode=ro', uri=True).execute('select player_name, player_id, source from player_alias').fetchall()
    before = conn.total_changes
    ts = now_str()
    with conn:
        conn.executemany('insert or ignore into player_alias values (?,?,?,?)', [(*r, ts) for r in rows])
    return conn.total_changes - before


def alias_players(conn, names, fuzzy_cutoff=0.85):
    '''
    Maps book player names to player_id against each game's roster (plyrLogs, which holds placeholder rows for
    scheduled games), in order: existing alias, exact, standardize_names (NAME_MAP), normalized, fuzzy within the
    roster. New names are inserted into player_alias; existing rows are never changed.
    Inputs: connection, DataFrame of event_id, player_name (events must already be in odds_events)
    Output: dict of name and appearance (name x game) coverage, plus DataFrames:
            unmatched, fuzzy (to review), conflicts (an alias whose id isn't on that game's roster while the roster has
            the same name under another id: two players sharing a name)
    '''
    nm = names.dropna().drop_duplicates(['event_id', 'player_name']).merge(
        pd.read_sql('select event_id, game_id, game_date from odds_events', conn), on='event_id')
    gids = nm.game_id.unique().tolist()
    roster = pd.read_sql('''select distinct l.game_id, l.player_id, p.name from plyrLogs l join players p using (player_id)
                            where l.game_id in ({})'''.format(','.join('?' * len(gids))), conn, params=gids)
    roster['std'] = data.standardize_names(roster.name)
    roster['norm'] = roster.name.map(normalize_name)
    rosters = dict(tuple(roster.groupby('game_id')))
    known = dict(conn.execute('select player_name, player_id from player_alias').fetchall())

    new, unmatched, fuzzy, conflicts = {}, [], [], []
    for n in nm.itertuples():
        r = rosters.get(n.game_id, roster.iloc[:0])
        norm = normalize_name(n.player_name)
        pid = known.get(n.player_name) or new.get(n.player_name, (None,))[0]
        if pid:
            same = r[(r.name == n.player_name) | (r.norm == norm)]
            if not (r.player_id == pid).any() and len(same):
                conflicts.append((n.player_name, pid, same.player_id.iloc[0], n.game_id))
            continue
        hit = None
        for col, val, source in [('name', n.player_name, 'exact'),
                                 ('std', data.standardize_names(pd.Series([n.player_name])).iloc[0], 'name_map'),
                                 ('norm', norm, 'normalized')]:
            if (r[col] == val).any():
                hit = (r.loc[r[col] == val, 'player_id'].iloc[0], source)
                break
        if hit is None:
            close = difflib.get_close_matches(norm, r.norm.tolist(), n=1, cutoff=fuzzy_cutoff)
            if close:
                row = r[r.norm == close[0]].iloc[0]
                hit = (row.player_id, 'fuzzy')
                fuzzy.append((n.player_name, row['name'], n.game_date))
        if hit:
            new[n.player_name] = hit
        else:
            unmatched.append((n.player_name, n.game_id, n.game_date))

    ts = now_str()
    with conn:
        conn.executemany('insert or ignore into player_alias values (?,?,?,?)', [(k, v[0], v[1], ts) for k, v in new.items()])
    alias = set(known) | set(new)
    unmatched = pd.DataFrame(unmatched, columns=['player_name', 'game_id', 'game_date'])
    unmatched = unmatched[~unmatched.player_name.isin(alias)]
    return {'names': nm.player_name.nunique(), 'name_coverage': nm.player_name.drop_duplicates().isin(alias).mean(),
            'appearances': len(nm), 'appearance_coverage': nm.player_name.isin(alias).mean(), 'new': len(new),
            'unmatched': unmatched,
            'fuzzy': pd.DataFrame(fuzzy, columns=['book_name', 'matched_to', 'game_date']),
            'conflicts': pd.DataFrame(conflicts, columns=['player_name', 'alias_id', 'roster_id', 'game_id']).drop_duplicates()}


def season_sources(season, live_dir=LIVE_DIR, hist_dirs=(ODDS_DIR, EXTRA_DIR)):
    '''
    Events and (event_id, player_name) pairs for one season, from the live snapshots and the historical backfill
    (whose parquet has no event_id: joined through its events manifest on game_date and the two team names).
    Output: events (event_id, commence_time_et, home_team, away_team, source), names (event_id, player_name, source)
    '''
    cols = ['event_id', 'commence_time_et', 'home_team', 'away_team', 'player_name']
    live = [pd.read_parquet(f, columns=cols).drop_duplicates() for f in glob.glob(os.path.join(live_dir, season, '*', '*.parquet'))]
    live = pd.concat(live, ignore_index=True).drop_duplicates().assign(source='live') if live else pd.DataFrame(columns=cols + ['source'])
    events, names = [live.drop(columns='player_name').drop_duplicates('event_id')], [live[['event_id', 'player_name', 'source']]]
    for d in hist_dirs:
        db = os.path.join(d, 'odds_hist.db')
        if not os.path.exists(db):
            continue
        e = pd.read_sql('select event_id, game_date, commence_time_et, home_team, away_team from events where season = ?',
                        sqlite3.connect(f'file:{db}?mode=ro', uri=True), params=(season,))
        files = glob.glob(os.path.join(d, season, '*', '*.parquet'))
        if e.empty or not files:
            continue
        p = pd.concat([pd.read_parquet(f, columns=['game_date', 'home_team', 'away_team', 'player_name']).drop_duplicates()
                       for f in files], ignore_index=True).drop_duplicates()
        p['game_date'] = p.game_date.astype(str)
        events.append(e.drop(columns='game_date').assign(source='hist'))
        names.append(p.merge(e, on=['game_date', 'home_team', 'away_team'])[['event_id', 'player_name']].assign(source='hist'))
    return pd.concat(events, ignore_index=True), pd.concat(names, ignore_index=True).drop_duplicates()


def report(conn, season, live_dir=LIVE_DIR, hist_db=os.path.join(ODDS_DIR, 'odds_hist.db')):
    '''Creates the tables, migrates aliases, maps one season's events and names, and prints the match report.'''
    pd.set_option('display.width', 200)
    create_tables(conn)
    print(f'player_alias rows migrated from {hist_db}: {migrate_aliases(conn, hist_db)}')
    events, names = season_sources(season, live_dir)
    matched, unmatched = map_events(conn, events)
    by_src = events.drop_duplicates(['event_id', 'source']).assign(ok=lambda x: x.event_id.isin(matched.event_id))
    print(f'\nEvents {season}: {events.event_id.nunique()} ({by_src.groupby("source").size().to_dict()}), '
          f'matched {len(matched)}, unmatched {len(unmatched)}')
    print('matched_by:', matched.matched_by.value_counts().to_dict())
    if len(unmatched):
        print(unmatched.to_string(index=False))
    multi = matched.groupby('game_id').event_id.nunique()
    print(f'games with more than one event: {(multi > 1).sum()}', multi[multi > 1].to_dict() if (multi > 1).any() else '')

    start, stop = season_window(season)
    today = dt.date.today().isoformat()
    games = pd.read_sql('''select distinct game_id, game_date from teamLog
                           where game_id like '002%' and game_date between ? and ?''', conn, params=(start, min(stop, today)))
    missing = games[~games.game_id.isin(matched.game_id)]
    print(f'\nRegular-season games through {today}: {len(games)}, with an event: {len(games) - len(missing)}')
    if len(missing):
        print(missing.groupby('game_date').game_id.apply(list).to_string())

    hist = pd.read_sql('select event_id, game_id as hist_game_id from events where season = ?',
                       sqlite3.connect(f'file:{hist_db}?mode=ro', uri=True), params=(season,))
    chk = hist.merge(matched, on='event_id')
    print(f'Backfill events re-matched: {len(chk)} of {len(hist)}, same game_id: {(chk.game_id == chk.hist_game_id).sum()}')

    a = alias_players(conn, names)
    print(f'\nplayer_alias: {conn.execute("select count(*) from player_alias").fetchone()[0]} rows ({a["new"]} new). '
          f'Coverage: names {a["name_coverage"]:.2%} of {a["names"]}, appearances {a["appearance_coverage"]:.2%} of {a["appearances"]}')
    print('by source:', pd.read_sql('select source, count(*) n from player_alias group by 1', conn).set_index('source').n.to_dict())
    for k in ['unmatched', 'fuzzy', 'conflicts']:
        df = a[k]
        if k == 'unmatched':
            df = df.groupby('player_name').agg(games=('game_id', 'size'), first=('game_date', 'min'), last=('game_date', 'max')).reset_index()
        print(f'\n{k}: {len(df)}')
        if len(df):
            print(df.to_string(index=False))
    return a


if __name__ == '__main__':
    ap = argparse.ArgumentParser(description='Build the odds mapping layer (odds_events, player_alias) in NBA_DB_PATH')
    ap.add_argument('--season', required=True, help='e.g. 2026-27')
    ap.add_argument('--live-dir', default=LIVE_DIR, help='odds_live root (prod: ~/code/bets/nba/data/odds_live)')
    ap.add_argument('--hist-db', default=os.path.join(ODDS_DIR, 'odds_hist.db'), help='odds_hist.db to migrate aliases from')
    args = ap.parse_args()
    db = os.environ.get('NBA_DB_PATH', os.path.join(_BASE_DIR, 'data', 'database', 'nba.db'))
    print(f'Database: {db}')
    report(sqlite3.connect(db), args.season, os.path.expanduser(args.live_dir), args.hist_db)
