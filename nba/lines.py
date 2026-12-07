'''
playerLines and teamLines (spec: docs/decisions/lines-consolidation.md): per-date summaries of the raw odds
snapshots, wide by book, with an equal-weight consensus fair probability at the open and at the latest snapshot.

    open    the game's earliest pre-tip snapshot (any pull_sequence)
    last    its close snapshot once loaded (is_final = 1), otherwise its latest pre-tip snapshot

Fair probability per book and snapshot: a two-way quote is de-vigged as a pair; a one-sided alternate uses that
book's main-line margin at the same snapshot; a number the book didn't quote is read from its fitted distribution
(threes: Poisson from the main line; points / PRA: normal, mean from the main line, SD from the player's games
this season before the date, 10+ needed). First basket / first team basket are de-vigged across the book's field
and the consensus rescaled to sum to 1 over the field; they and Q1 points are never fitted. Consensus = mean logit across the books that quoted the number, else across their fitted values.
Team lines are quoted only.

The de-vig is an argument (default: market.py's multiplicative method), so changing it means a rebuild, not a code
edit. Builders are idempotent (delete the date, then insert) and write to NBA_DB_PATH. From the repo root:
    ODDS_LIVE_DIR=~/code/bets/nba/data/odds_live NBA_DB_PATH=~/nba_copy.db python -m nba.lines --date 2026-12-02
'''
import os
import glob
import sqlite3
import logging
import argparse
import datetime as dt

import numpy as np
import pandas as pd
from scipy.special import expit, logit
from scipy.stats import norm, poisson

from betting.constants import books, game_markets
from betting.market import implied, poisson_mean
from . import odds_map
from .NBAodds import ODDS_DIR, EXTRA_DIR, team_key, season_window
from .odds_map import TEAM_IDS
from .constants import _BASE_DIR

logger = logging.getLogger(__name__)
SQL = os.path.join(_BASE_DIR, 'data', 'sql', 'createLines.sql')
FEATURED_DIR = os.path.join(_BASE_DIR, 'data', 'odds_hist_featured')
BOOKS = ['fanduel', 'draftkings', 'betmgm', 'espnbet', 'pinnacle', 'williamhill_us', 'fanatics', 'betrivers', 'kalshi', 'novig']
assert set(BOOKS) == set(books), 'playerLines / teamLines book columns must match betting.constants.books'
STAT = {'player_threes': 'threes', 'player_threes_alternate': 'threes',
        'player_points': 'points', 'player_points_alternate': 'points',
        'player_points_rebounds_assists': 'pra', 'player_points_rebounds_assists_alternate': 'pra',
        'player_first_basket': 'first_basket', 'player_first_team_basket': 'first_team_basket',
        'player_points_q1': 'q1_points'}
FIELD = ['first_basket', 'first_team_basket']   # one-sided "yes" markets, de-vigged across the field
FIT = ['threes', 'points', 'pra']
GAME_MARKETS = game_markets
MIN_BOOKS = 3
EPS = 1e-6
RAW_COLS = ['event_id', 'game_date', 'commence_time_et', 'home_team', 'away_team', 'pull_sequence', 'snapshot_ts',
            'book', 'market', 'player_name', 'side', 'line', 'price', 'last_update', 'is_stale', 'source']
PK = ['game_id', 'player_id', 'stat']
TK = ['game_id', 'team_id', 'market', 'number', 'side']


def multiplicative(ip, margin=None):
    '''
    market.py's de-vig. Two-way or k-way (ip: n x k implied probabilities): each over its row's sum.
    One-sided (ip: n, margin: n): implied / (1 + the book's main-line margin).
    '''
    ip = np.asarray(ip, dtype=float)
    if margin is not None:
        return np.clip(ip / (1 + np.asarray(margin, dtype=float)), 0, 1)
    return ip / ip.sum(axis=1, keepdims=True)


def lg(p):
    return logit(np.clip(np.asarray(p, dtype=float), EPS, 1 - EPS))


def consensus(df, keys):
    '''Equal-weight consensus of column p: the mean logit across books, back to a probability.'''
    s = df.dropna(subset=['p']).assign(l=lambda x: lg(x.p)).groupby(keys).l.mean()
    return pd.Series(expit(s.to_numpy()), index=s.index, dtype=float)


def dispersion(df, keys):
    '''SD of logit(p), and SD and mean of p, across books; null below MIN_BOOKS books.'''
    g = df.dropna(subset=['p']).assign(l=lambda x: lg(x.p)).groupby(keys)
    out = pd.DataFrame({'n': g.p.size(), 'logit_sd': g.l.std(), 'p_sd': g.p.std(), 'p_mean': g.p.mean()})
    out.loc[out.n < MIN_BOOKS, ['logit_sd', 'p_sd']] = np.nan
    return out.drop(columns='n')


def connect():
    return sqlite3.connect(os.environ.get('NBA_DB_PATH', os.path.join(_BASE_DIR, 'data', 'database', 'nba.db')), timeout=30)


def create_tables(conn):
    conn.executescript(open(SQL).read())
    conn.commit()


def season_of(date):
    d = pd.Timestamp(date)
    y = d.year if d.month > 9 else d.year - 1
    return f'{y}-{str(y + 1)[2:]}'


def read_files(pattern):
    fs = sorted(glob.glob(pattern))
    return pd.concat([pd.read_parquet(f) for f in fs], ignore_index=True) if fs else pd.DataFrame()


def load_raw(date, live_dir=None, hist_dirs=(ODDS_DIR, EXTRA_DIR), featured_dir=FEATURED_DIR):
    '''
    Raw-layer rows for the games on one date (ET): the live snapshots (ODDS_LIVE_DIR) plus the historical backfill.
    Where both have rows for the same game, pull_sequence and market, only the live rows are kept.
    Output: DataFrame with RAW_COLS
    '''
    live_dir = live_dir or os.environ.get('ODDS_LIVE_DIR', os.path.join(_BASE_DIR, 'data', 'odds_live'))
    season = season_of(date)
    frames = []
    live = read_files(os.path.join(live_dir, season, '*', f'{date}_*.parquet'))
    if len(live):
        frames.append(live.assign(source='live'))
    for d in hist_dirs:  # historical props: no event_id in the parquet, joined through the backfill's events manifest
        h = read_files(os.path.join(d, season, '*', f'{date}_*.parquet'))
        db = os.path.join(d, 'odds_hist.db')
        if h.empty or not os.path.exists(db):
            continue
        ev = pd.read_sql('select event_id, game_date, home_team, away_team from events where game_date = ?',
                         sqlite3.connect(f'file:{db}?mode=ro', uri=True), params=(date,))
        h['game_date'] = h.game_date.astype(str)
        frames.append(h.merge(ev, on=['game_date', 'home_team', 'away_team']).assign(source='hist'))
    f = read_files(os.path.join(featured_dir, season, '*', f'{date}_*.parquet'))
    if len(f):
        frames.append(f.rename(columns={'name': 'side', 'point': 'line'}).assign(player_name=None, source='hist'))
    if not frames:
        return pd.DataFrame(columns=RAW_COLS)
    raw = pd.concat([x.reindex(columns=RAW_COLS) for x in frames], ignore_index=True)
    raw['game_date'] = raw.game_date.astype(str)
    raw = raw[raw.game_date == date]
    live_keys = raw[raw.source == 'live'][['event_id', 'pull_sequence', 'market']].drop_duplicates().assign(live=1)
    raw = raw.merge(live_keys, on=['event_id', 'pull_sequence', 'market'], how='left')
    return raw[(raw.source == 'live') | raw.live.isna()].drop(columns='live').reset_index(drop=True)


def prep(raw, conn, markets):
    '''
    Pre-tip rows of the given markets, mapped to game_id through odds_events, at each game's open and last snapshot.
    Output: rows with snap = open / last (a row is in both when the game has one snapshot), and per-game
            open_ts, last_ts, is_final, commence
    '''
    r = raw[raw.market.isin(markets)].copy()
    r['snapshot_ts'] = pd.to_datetime(r.snapshot_ts)
    r['commence_time_et'] = pd.to_datetime(r.commence_time_et)
    r = r[r.snapshot_ts < r.commence_time_et]
    ev = pd.read_sql('select event_id, game_id, game_date from odds_events', conn)
    r = r.drop(columns='game_date').merge(ev, on='event_id')
    r['price'] = r.price.astype(float)
    g = r.groupby('game_id')
    close = r[r.pull_sequence == 'close'].groupby('game_id').snapshot_ts.max()
    games = pd.DataFrame({'open_ts': g.snapshot_ts.min(), 'latest': g.snapshot_ts.max(),
                          'commence': g.commence_time_et.max(), 'game_date': g.game_date.first()})
    games['last_ts'] = close.reindex(games.index).fillna(games.latest)
    games['is_final'] = games.index.isin(close.index).astype(int)
    q = pd.concat([r[r.snapshot_ts == r.game_id.map(games.open_ts)].assign(snap='open'),
                   r[r.snapshot_ts == r.game_id.map(games.last_ts)].assign(snap='last')], ignore_index=True)
    return q, games


def stat_sd(conn, date, player_ids, min_games=10):
    '''SD of points and PRA per player over this season's regular-season games with minutes before date (decided
    Dec 3, 2026); fewer than min_games -> no SD, so his unquoted numbers aren't fitted.'''
    ids = [str(p) for p in player_ids]
    start = season_window(season_of(date))[0]
    h = pd.read_sql(f'''select player_id, pts as points, pts + reb + ast as pra from plyrLogs
                        where game_id like '002%' and min > 0 and game_date >= ? and game_date < ?
                        and player_id in ({','.join('?' * len(ids))})''', conn, params=[start, date] + ids)
    g = h.groupby('player_id')
    sd = g[['points', 'pra']].std()
    sd.loc[g.size() < min_games] = np.nan
    return sd.reset_index().melt(id_vars='player_id', var_name='stat', value_name='sigma')


def side_p(p, side):
    return np.where(np.isin(side, ['over', 'yes', 'win', 'cover']), p, 1 - p)


def pick_main(counts, keys):
    '''is_main: the number most books list as their main line; ties go to the price nearest even, then the lowest number.'''
    c = counts.assign(dist=(counts.p - .5).abs().fillna(1)).sort_values(['n', 'dist', 'number'], ascending=[False, True, True])
    return c.drop_duplicates(keys)[keys + ['number']].assign(is_main=1)


def player_frame(raw, conn, date, devig=multiplicative, sd_min_games=10, now=None):
    '''playerLines rows for one date from raw-layer rows. Unaliased player names are dropped (attrs['unaliased']).'''
    now = now or pd.Timestamp.now(tz='America/New_York').tz_localize(None)
    q, games = prep(raw, conn, list(STAT))
    if q.empty:
        return pd.DataFrame()
    q = q.merge(pd.read_sql('select player_name, player_id from player_alias', conn), on='player_name', how='left')
    unaliased = sorted(q[q.player_id.isna()].player_name.dropna().unique())
    q = q[q.player_id.notna()].copy()
    gids = list(games.index)
    roster = pd.read_sql(f'''select distinct game_id, player_id, team_id from plyrLogs
                             where game_id in ({','.join('?' * len(gids))})''', conn, params=gids)
    # players with no plyrLogs row for this game (ruled out, or quoted under another game): their rosters team on the date,
    # else their latest plyrLogs team up to the date (rosters covers offseason moves before a player's first new-team game)
    miss = q[['game_id', 'player_id']].drop_duplicates().merge(roster, how='left')
    miss = miss[miss.team_id.isna()].drop(columns='team_id')
    if len(miss):
        ids = miss.player_id.unique().tolist()
        marks = ','.join('?' * len(ids))
        on_roster = pd.read_sql(f'''select playerId as player_id, teamId as team_id from rosters where startDate <= ?
                                    and (endDate is null or endDate >= ?) and playerId in ({marks})''',
                                conn, params=[date, date] + ids).drop_duplicates('player_id')
        last = pd.read_sql(f'''select player_id, team_id from plyrLogs l where game_date <= ? and player_id in ({marks})
                               and game_date = (select max(game_date) from plyrLogs x where x.player_id = l.player_id and x.game_date <= ?)''',
                           conn, params=[date] + ids + [date]).drop_duplicates('player_id')
        last = pd.concat([on_roster, last[~last.player_id.isin(on_roster.player_id)]], ignore_index=True)
        roster = pd.concat([roster, miss.merge(last, on='player_id')], ignore_index=True)
    q = q.merge(roster, on=['game_id', 'player_id'], how='left')
    # the Odds API sometimes files a player's quotes under another game that night (2023-11-17, 2023-11-21, 2024-01-21):
    # drop quotes for a player whose team isn't in the game, and log them (decided Dec 7)
    teams = pd.read_sql(f'''select distinct game_id, home_team_id, away_team_id from odds_events
                            where game_id in ({','.join('?' * len(gids))})''', conn, params=gids)
    teams = pd.concat([teams[['game_id', 'home_team_id']].set_axis(['game_id', 'tid'], axis=1),
                       teams[['game_id', 'away_team_id']].set_axis(['game_id', 'tid'], axis=1)]).assign(in_game=1)
    q = q.merge(teams, left_on=['game_id', 'team_id'], right_on=['game_id', 'tid'], how='left').drop(columns='tid')
    wrong = q.team_id.notna() & q.in_game.isna()
    if wrong.any():
        bad = q[wrong].groupby(['game_id', 'player_name', 'team_id']).agg(books=('book', lambda s: sorted(set(s))),
                                                                         markets=('market', lambda s: sorted(set(s))), rows=('book', 'size'))
        logger.warning(f'{date}: dropped {int(wrong.sum())} quotes filed under a game the player is not in: {bad.reset_index().values.tolist()}')
    q = q[~wrong].drop(columns='in_game')
    q['stat'] = q.market.map(STAT)
    q['alt'] = q.market.str.endswith('_alternate')
    q['side'] = q.side.str.lower()
    q['number'] = np.where(q.stat.isin(FIELD), 0.0, q.line)

    # ---- over/under stats: one fair P(over) per snap x book x number
    ou = q[~q.stat.isin(FIELD)]
    keys = ['snap'] + PK + ['book', 'number']
    BK = ['snap'] + PK + ['book']
    w = ou.pivot_table(index=keys + ['alt'], columns='side', values='price', aggfunc='max').reset_index()
    w = w.reindex(columns=keys + ['alt', 'over', 'under'])
    two = w.over.notna() & w.under.notna()
    w['pref'] = np.where(two, 0, 2) + w.alt.astype(int)      # main two-way, alt two-way, main one-sided, alt one-sided
    w = w.sort_values('pref').drop_duplicates(keys).reset_index(drop=True)
    two = (w.over.notna() & w.under.notna()).to_numpy()
    io, iu = implied(w.over.to_numpy()), implied(w.under.to_numpy())
    w['margin'] = np.where(two, io + iu - 1, np.nan)
    w['p'] = np.nan
    if two.any():
        w.loc[two, 'p'] = devig(np.c_[io[two], iu[two]])[:, 0]
    main = (w[two].assign(dist=lambda x: (x.p - .5).abs()).sort_values(['alt', 'dist'])   # main market first
            .drop_duplicates(BK)[BK + ['number', 'p', 'margin', 'alt']])
    mm = w[BK].merge(main[BK + ['margin']], on=BK, how='left').margin
    mm = mm.fillna(w[['snap', 'book']].merge(main.groupby(['snap', 'book']).margin.median().reset_index(),
                                             on=['snap', 'book'], how='left').margin)
    mm = mm.fillna(main.margin.median()).fillna(.05).to_numpy()
    over_only = ~two & w.over.notna().to_numpy()
    under_only = ~two & w.under.notna().to_numpy()
    if over_only.any():
        w.loc[over_only, 'p'] = devig(io[over_only], margin=mm[over_only])
    if under_only.any():
        w.loc[under_only, 'p'] = 1 - devig(iu[under_only], margin=mm[under_only])

    # ---- fitted distributions from each book's main line
    fm = main[main.stat.isin(FIT)].merge(stat_sd(conn, date, ou.player_id.unique(), sd_min_games),
                                         on=['player_id', 'stat'], how='left')
    pc = np.clip(fm.p.to_numpy(), EPS, 1 - EPS)
    fm['mean'] = np.where(fm.stat == 'threes',
                          [poisson_mean(n, p) if s == 'threes' else np.nan for n, p, s in zip(fm.number, fm.p, fm.stat)],
                          fm.number + fm.sigma * norm.ppf(pc))
    nums = ou[PK + ['number']].drop_duplicates()
    fit = fm.drop(columns=['number', 'p']).merge(nums, on=PK).astype({'number': float, 'mean': float, 'sigma': float})
    fit['p'] = np.where(fit.stat == 'threes', poisson.sf(np.floor(fit.number), fit['mean']),
                        norm.sf(fit.number, fit['mean'], fit.sigma))
    ck = ['snap'] + PK + ['number']
    c = pd.DataFrame({'q': consensus(w, ck), 'f': consensus(fit, ck)})

    # ---- field stats: P(yes) per book, de-vigged across that book's field (game, or team for first team basket)
    yes = q[q.stat.isin(FIELD) & (q.side == 'yes')].groupby(
        ['snap', 'game_id', 'stat', 'book', 'player_id', 'number'], as_index=False).agg(price=('price', 'max'), team_id=('team_id', 'first'))
    if len(yes):
        yes['fkey'] = np.where(yes.stat == 'first_team_basket', yes.team_id.fillna('?'), '')
        yes['ip'] = implied(yes.price.to_numpy())
        yes['p'] = yes.groupby(['snap', 'game_id', 'stat', 'fkey', 'book']).ip.transform(lambda s: devig(s.to_numpy().reshape(1, -1))[0])
        # books listing part of the field inflate their players, so the consensus is rescaled to sum to 1 over the field
        fc = consensus(yes, ck).rename('q').reset_index().merge(
            yes[ck + ['fkey']].drop_duplicates(ck), on=ck)
        fc['q'] = fc.q / fc.groupby(['snap', 'game_id', 'stat', 'fkey']).q.transform('sum')
        c = pd.concat([c, fc.drop(columns='fkey').set_index(ck).assign(f=np.nan)])
    c['p'] = c.q.fillna(c.f)
    c['src'] = np.where(c.q.notna(), 'quoted', np.where(c.f.notna(), 'fitted', None))
    c = c.reset_index()
    fair = (c[c.snap == 'open'].drop(columns=['snap', 'q', 'f']).rename(columns={'p': 'p_open', 'src': 'fair_source_open'})
            .merge(c[c.snap == 'last'].drop(columns=['snap', 'q', 'f']).rename(columns={'p': 'p_last', 'src': 'fair_source_last'}),
                   on=PK + ['number'], how='outer'))

    # ---- row grid: every number and side some book quoted at the open or last snapshot (an unquoted side is 1 - the other)
    grid = q[PK + ['number', 'side']].drop_duplicates()
    prices = (q[q.snap == 'last'].groupby(PK + ['number', 'side', 'book']).price.max().unstack('book')
              .reindex(columns=BOOKS).reset_index())
    out = grid.merge(prices, on=PK + ['number', 'side'], how='left').merge(fair, on=PK + ['number'], how='left')
    out['n_books'] = out[BOOKS].notna().sum(axis=1)
    out['fair_p_open'] = side_p(out.p_open, out.side)
    out['fair_p_last'] = side_p(out.p_last, out.side)
    out['fair_p_change'] = out.fair_p_last - out.fair_p_open

    # ---- dispersion (two-way main-market quotes at the last snapshot) and the books' implied means
    d = dispersion(main[(main.snap == 'last') & ~main.alt], PK + ['number']).reset_index()
    out = out.merge(d, on=PK + ['number'], how='left')
    out['cv'] = np.where(out.side == 'over', out.p_sd / out.p_mean, out.p_sd / (1 - out.p_mean))
    bm = fm.groupby(['snap'] + PK)['mean'].agg(['mean', 'std', 'count'])
    bm['mean_cv'] = np.where(bm['count'] >= MIN_BOOKS, bm['std'] / bm['mean'], np.nan)
    bm = bm.reset_index()
    out = (out.merge(bm[bm.snap == 'open'][PK + ['mean']].rename(columns={'mean': 'book_mean_open'}), on=PK, how='left')
              .merge(bm[bm.snap == 'last'][PK + ['mean', 'mean_cv']].rename(columns={'mean': 'book_mean_last'}), on=PK, how='left'))

    # ---- is_main (at the last snapshot, else the open) and status
    mc = main.groupby(['snap'] + PK + ['number']).agg(n=('book', 'size')).join(c.set_index(ck).p).reset_index()
    has_last = mc[mc.snap == 'last'][PK].drop_duplicates().assign(h=1)
    mc = mc.merge(has_last, on=PK, how='left')
    mc = mc[(mc.snap == 'last') | mc.h.isna()]
    out = out.merge(pick_main(mc, PK), on=PK + ['number'], how='left')
    out['is_main'] = np.where(out.stat.isin(FIELD), 1, out.is_main.fillna(0)).astype(int)
    quoted_last = q[q.snap == 'last'][PK].drop_duplicates().assign(ql=1)
    out = out.merge(quoted_last, on=PK, how='left')
    gm = games.reindex(out.game_id)
    final = gm.is_final.to_numpy() == 1
    out['status'] = np.where(final & out.ql.isna(), 'void', np.where(~final & (gm.commence.to_numpy() <= now), 'no_close', 'ok'))
    out['game_date'] = gm.game_date.to_numpy()
    out['snapshot_ts'] = gm.last_ts.dt.strftime('%Y-%m-%d %H:%M:%S').to_numpy()
    out['is_final'] = gm.is_final.to_numpy()
    out['updated_at'] = dt.datetime.now().isoformat(timespec='seconds')
    out = out.merge(roster, on=['game_id', 'player_id'], how='left')
    cols = ['game_id', 'game_date', 'player_id', 'team_id', 'stat', 'number', 'side', 'is_main', 'status'] + BOOKS + [
        'n_books', 'fair_p_open', 'fair_p_last', 'fair_p_change', 'fair_source_open', 'fair_source_last', 'logit_sd', 'cv',
        'book_mean_open', 'book_mean_last', 'mean_cv', 'snapshot_ts', 'is_final', 'updated_at']
    out = out[cols].sort_values(['game_id', 'player_id', 'stat', 'number', 'side']).reset_index(drop=True)
    out.attrs['unaliased'] = unaliased
    return out


def team_frame(raw, conn, devig=multiplicative):
    '''teamLines rows for one date from raw-layer rows (h2h, spreads, totals; quoted only, no fitting).'''
    q, games = prep(raw, conn, GAME_MARKETS)
    if q.empty:
        return pd.DataFrame()
    q['team_id'] = np.where(q.market == 'totals', '0', q.side.map(lambda s: TEAM_IDS.get(team_key(str(s)))))
    q['number'] = np.where(q.market == 'h2h', 0.0, q.line)
    q['side'] = np.where(q.market == 'totals', q.side.str.lower(), np.where(q.market == 'h2h', 'win', 'cover'))
    best = q.groupby(['snap', 'book'] + TK, as_index=False).price.max()
    best['pair'] = np.where(best.market == 'spreads', best.number.abs(), best.number)
    grp = ['snap', 'book', 'game_id', 'market', 'pair']
    best = best.sort_values(grp + ['team_id', 'side']).reset_index(drop=True)
    two = (best.groupby(grp).price.transform('size') == 2).to_numpy()
    best['p'] = np.nan
    if two.any():
        best.loc[two, 'p'] = devig(implied(best.price.to_numpy()[two]).reshape(-1, 2)).reshape(-1)
    c = consensus(best, ['snap'] + TK).rename('p').reset_index()
    fair = (c[c.snap == 'open'].drop(columns='snap').rename(columns={'p': 'fair_p_open'})
            .merge(c[c.snap == 'last'].drop(columns='snap').rename(columns={'p': 'fair_p_last'}), on=TK, how='outer'))
    grid = q[TK].drop_duplicates()
    prices = best[best.snap == 'last'].pivot_table(index=TK, columns='book', values='price').reindex(columns=BOOKS).reset_index()
    out = grid.merge(prices, on=TK, how='left').merge(fair, on=TK, how='left')
    out['n_books'] = out[BOOKS].notna().sum(axis=1)
    out['fair_p_change'] = out.fair_p_last - out.fair_p_open
    d = dispersion(best[best.snap == 'last'], TK).reset_index()
    out = out.merge(d, on=TK, how='left')
    out['cv'] = out.p_sd / out.p_mean
    mk = ['game_id', 'team_id', 'market']
    mc = best[best.p.notna()].groupby(['snap'] + mk + ['number']).agg(n=('book', 'nunique'), p=('p', 'mean')).reset_index()
    has_last = mc[mc.snap == 'last'][mk].drop_duplicates().assign(h=1)
    mc = mc.merge(has_last, on=mk, how='left')
    out = out.merge(pick_main(mc[(mc.snap == 'last') | mc.h.isna()], mk), on=mk + ['number'], how='left')
    out['is_main'] = out.is_main.fillna(0).astype(int)
    gm = games.reindex(out.game_id)
    out['game_date'] = gm.game_date.to_numpy()
    out['snapshot_ts'] = gm.last_ts.dt.strftime('%Y-%m-%d %H:%M:%S').to_numpy()
    out['is_final'] = gm.is_final.to_numpy()
    out['updated_at'] = dt.datetime.now().isoformat(timespec='seconds')
    cols = ['game_id', 'game_date', 'team_id', 'market', 'number', 'side', 'is_main'] + BOOKS + [
        'n_books', 'fair_p_open', 'fair_p_last', 'fair_p_change', 'logit_sd', 'cv', 'snapshot_ts', 'is_final', 'updated_at']
    return out[cols].sort_values(TK).reset_index(drop=True)


def write(conn, table, date, df):
    '''Replaces one date's rows in one transaction.'''
    rows = df.astype(object).where(df.notna(), None).itertuples(index=False, name=None) if len(df) else []
    with conn:
        conn.execute(f'delete from {table} where game_date = ?', (date,))
        if len(df):
            conn.executemany(f'insert into {table} ({",".join(df.columns)}) values ({",".join("?" * len(df.columns))})', rows)


def build_player_lines(date, devig=multiplicative, conn=None, raw=None, **kw):
    '''Rebuilds playerLines for one date (ET). raw defaults to load_raw(date). Output: the rows written.'''
    conn = conn or connect()
    create_tables(conn)
    df = player_frame(load_raw(date) if raw is None else raw, conn, date, devig, **kw)
    write(conn, 'playerLines', date, df)
    return df


def build_team_lines(date, devig=multiplicative, conn=None, raw=None):
    '''Rebuilds teamLines for one date (ET). raw defaults to load_raw(date). Output: the rows written.'''
    conn = conn or connect()
    create_tables(conn)
    df = team_frame(load_raw(date) if raw is None else raw, conn, devig)
    write(conn, 'teamLines', date, df)
    return df


def refresh(date, conn=None, raw=None):
    '''
    After a live pull: maps the date's events and book player names (odds_events, player_alias; unmatched ones are
    logged), then rebuilds playerLines and teamLines for the date. Output: (playerLines rows, teamLines rows)
    '''
    conn = conn or connect()
    odds_map.create_tables(conn)
    raw = load_raw(date) if raw is None else raw
    if raw.empty:
        return pd.DataFrame(), pd.DataFrame()
    _, unmatched = odds_map.map_events(conn, raw)
    if len(unmatched):
        logger.warning(f'{date}: {len(unmatched)} unmatched events: {unmatched.reason.tolist()}')
    a = odds_map.alias_players(conn, raw[raw.player_name.notna()][['event_id', 'player_name']])
    if len(a['unmatched']) or len(a['fuzzy']):
        logger.warning(f'{date}: unmatched player names {sorted(a["unmatched"].player_name.unique())}, '
                       f'fuzzy aliases to review {a["fuzzy"].values.tolist()}')
    return build_player_lines(date, conn=conn, raw=raw), build_team_lines(date, conn=conn, raw=raw)


if __name__ == '__main__':
    ap = argparse.ArgumentParser(description='Rebuild playerLines and teamLines for game dates (ET)')
    ap.add_argument('--date', nargs='+', required=True, help='YYYY-MM-DD ...')
    args = ap.parse_args()
    conn = connect()
    for d in args.date:
        raw = load_raw(d)
        p, t = build_player_lines(d, conn=conn, raw=raw), build_team_lines(d, conn=conn, raw=raw)
        print(f'{d}: playerLines {len(p):,} rows, teamLines {len(t):,} rows, unaliased names: {p.attrs.get("unaliased", [])}')
