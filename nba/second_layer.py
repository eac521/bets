'''Second layer: who is playing tonight, and what it does to each player's threes.
Functions by notebook section. Rule: df (player_games) is never modified; every function returns a new frame.'''
import os
import re
import sqlite3
import unicodedata

import numpy as np
import pandas as pd
import statsmodels.api as sm

KEYS = ['player_id', 'game_id']
TIER_BINS, TIER_LABELS = [0, 1, 3, 5, np.inf], ['top shooter', '2nd-3rd', '4th-5th', '6th+']


# ---------- 0. Base data ----------
def connect(db=None):
    '''Read-only connection. Path: argument, else NBA_DB_PATH, else ~/data/nba.db.'''
    db = db or os.environ.get('NBA_DB_PATH', os.path.expanduser('~/data/nba.db'))
    return sqlite3.connect(f'file:{db}?mode=ro', uri=True)


def player_games(conn, start='2022-10-01'):
    '''Player-games played (min > 0) with team totals and shares. One row per player-game, sorted by player and date.'''
    pg = pd.read_sql(f"""SELECT p.player_id, p.team_id, p.game_id, p.game_date, t.season, p.min,
                                COALESCE(p.lc_fga, 0) + COALESCE(p.rc_fga, 0) + COALESCE(p.abv_fga, 0) AS fg3a,
                                COALESCE(p.lc_fgm, 0) + COALESCE(p.rc_fgm, 0) + COALESCE(p.abv_fgm, 0) AS fg3m,
                                COALESCE(p.ra_fga, 0) + COALESCE(p.paint_fga, 0) + COALESCE(p.mid_fga, 0)
                                  + COALESCE(p.lc_fga, 0) + COALESCE(p.rc_fga, 0) + COALESCE(p.abv_fga, 0) AS fga,
                                COALESCE(p.fta, 0) AS fta, COALESCE(p.tov, 0) AS tov
                         FROM plyrLogs p JOIN teamLog t USING (game_id, team_id)
                         WHERE p.min > 0 AND p.game_date >= '{start}'""", conn)
    tot = pg.groupby(['game_id', 'team_id'])[['fg3a', 'min']].transform('sum')
    pg['team_fg3a'], pg['team_min'] = tot['fg3a'], tot['min']
    pg['fg3a_share'] = pg.fg3a / pg.team_fg3a.replace(0, np.nan)
    pg['min_share'] = pg['min'] / pg.team_min
    pg = pg.sort_values(['player_id', 'game_date']).reset_index(drop=True)
    on_team = pg.groupby(['player_id', 'team_id']).cumcount()          # games with his current team so far
    pg['new_team'] = (on_team < 10) & (on_team < pg.groupby('player_id').cumcount())
    return pg


def inactive_rows(conn, start='2022-10-01'):
    '''teamLog.inactive ("id,id,...") -> one row per inactive player per team-game.'''
    tl = pd.read_sql(f"""SELECT game_id, team_id, game_date, inactive FROM teamLog
                         WHERE game_date >= '{start}' AND inactive IS NOT NULL AND inactive != ''""", conn)
    out = tl.assign(player_id=tl.inactive.str.split(',')).explode('player_id')
    out['player_id'] = out.player_id.str.strip()
    return out.loc[out.player_id != '', ['game_id', 'team_id', 'game_date', 'player_id']].reset_index(drop=True)


def player_names(conn):
    return pd.read_sql('SELECT CAST(player_id AS TEXT) AS player_id, name FROM players', conn)


def team_games(df):
    '''One row per team-game with tgn (team game number across seasons) and tg_season (1, 2, ... within the season).'''
    tg = df[['team_id', 'game_id', 'game_date', 'season']].drop_duplicates().sort_values(['team_id', 'game_date'])
    tg['tgn'] = tg.groupby('team_id').cumcount()
    tg['tg_season'] = tg.groupby(['team_id', 'season']).cumcount() + 1
    return tg.reset_index(drop=True)


def clustered_mean(d, groups):
    '''Mean of d and its cluster-robust SE (paired-difference tests).'''
    gs = pd.Series(np.asarray(d)).groupby(np.asarray(groups)).agg(['sum', 'size'])
    m, G = gs['sum'].sum() / gs['size'].sum(), len(gs)
    return m, np.sqrt(G / (G - 1) * ((gs['sum'] - gs['size'] * m) ** 2).sum()) / gs['size'].sum()


# ---------- 1. Shares ----------
def ewma_share(pg, halflife, min_periods=3, pregame=True):
    '''Sum-over-sum EWMA of 3PA and minutes share, per player (carries across trades); halflife in games.
    pregame=True: through the previous game. False: through this game.'''
    g = pg.groupby('player_id')

    def ew(col):
        return g[col].transform(lambda s: (s.shift(1) if pregame else s).ewm(halflife=halflife, min_periods=min_periods).mean())

    return pd.DataFrame({'fg3a_share_ewm': ew('fg3a') / ew('team_fg3a'),
                         'min_share_ewm': ew('min') / ew('team_min'),
                         'fg3a_pg_ewm': ew('fg3a')}, index=pg.index)


def tune_halflife(pg, halflives=(3, 4, 5, 6, 7, 8, 9, 10), eval_seasons=None, min_periods=3):
    '''Pregame share x the team's actual 3PA vs actual 3PA, per halflife; paired diffs vs the best, clustered by player.'''
    ev = pg.season.isin(eval_seasons) if eval_seasons else pd.Series(True, index=pg.index)
    sq, rows = {}, []
    for h in halflives:
        s = ewma_share(pg, h, min_periods)
        ok = ev & s.fg3a_share_ewm.notna()
        err3 = (s.fg3a_share_ewm * pg.team_fg3a - pg.fg3a)[ok]
        errm = (s.min_share_ewm - pg.min_share)[ok]
        sq[h] = err3 ** 2
        rows.append({'halflife': h, 'n': int(ok.sum()), 'rmse_3pa': np.sqrt((err3 ** 2).mean()), 'bias_3pa': err3.mean(),
                     'rmse_3pa_new_team': np.sqrt((err3[pg.new_team[ok]] ** 2).mean()),
                     'rmse_min_share': np.sqrt((errm ** 2).mean())})
    out = pd.DataFrame(rows).set_index('halflife')
    best = out.rmse_3pa.idxmin()
    pid = pg.player_id[sq[best].index]
    for h in halflives:
        out.loc[h, ['mse_diff_vs_best', 'se']] = clustered_mean(sq[h] - sq[best], pid)
    return out.round(4)


# ---------- 2. Absences ----------
def missing_from_inactive(pg, inact, halflife, min_periods=3):
    '''(Step 2, superseded by absence_state.) Missing share per team-game: each inactive player's share as of his last game
    for this team x 0.5 ** (games missed / halflife).'''
    thru = pg[['player_id', 'team_id', 'game_date']].join(ewma_share(pg, halflife, min_periods, pregame=False))
    tg = team_games(pg)
    thru = thru.merge(tg[['team_id', 'game_date', 'tgn']], on=['team_id', 'game_date']).rename(columns={'game_date': 'last_date', 'tgn': 'last_tgn'})
    x = inact.merge(tg[['team_id', 'game_id', 'tgn']], on=['team_id', 'game_id'])
    x = pd.merge_asof(x.sort_values('game_date').assign(game_date=lambda d: pd.to_datetime(d.game_date)),
                      thru.sort_values('last_date').assign(last_date=lambda d: pd.to_datetime(d.last_date)),
                      left_on='game_date', right_on='last_date', by=['player_id', 'team_id'], allow_exact_matches=False)
    x['games_missed'] = x.tgn - x.last_tgn - 1
    x['weight'] = 0.5 ** (x.games_missed / halflife)
    x['miss_share'] = (x.fg3a_share_ewm * x.weight).fillna(0)
    x['miss_3pa'] = (x.fg3a_pg_ewm * x.weight).fillna(0)
    team = x.groupby(['game_id', 'team_id']).agg(missing_share=('miss_share', 'sum'), missing_3pa=('miss_3pa', 'sum'),
                                                 n_inactive=('player_id', 'size'), n_counted=('fg3a_share_ewm', 'count')).reset_index()
    return team, x


def absence_state(pg, inact, halflife):
    '''A: share of each player's absence already absorbed by his teammates' EWMAs, going into each team game.
    Stints: a new stint starts when he has appeared for another team in between. A stint that starts after the team's
    first game in the data begins at A = 1 (arrival). A stint runs 4 halflives past his last appearance (departure).'''
    tg = pg[['team_id', 'game_id', 'game_date']].drop_duplicates().sort_values(['team_id', 'game_date'])
    tg['tgn'] = tg.groupby('team_id').cumcount()
    ev = pd.concat([pg[['player_id', 'team_id', 'game_id']].assign(played=1),
                    inact[['player_id', 'team_id', 'game_id']].assign(played=0)])
    ev = ev.merge(tg, on=['team_id', 'game_id']).sort_values(['player_id', 'game_date', 'played'])
    ev['stint'] = (ev.team_id != ev.groupby('player_id').team_id.shift()).groupby(ev.player_id).cumsum()

    span = ev.groupby(['player_id', 'team_id', 'stint']).tgn.agg(['min', 'max'])
    team_last = tg.groupby('team_id').tgn.max()
    span['max'] = np.minimum(span['max'] + int(4 * halflife), span.index.get_level_values('team_id').map(team_last))
    grid = span.apply(lambda r: list(range(r['min'], r['max'] + 1)), axis=1).explode().rename('tgn').reset_index()
    grid = grid.astype({'tgn': int}).merge(tg, on=['team_id', 'tgn'])
    grid = grid.sort_values('stint').drop_duplicates(['player_id', 'team_id', 'tgn'], keep='last')   # a return beats the old tail

    played = ev.loc[ev.played == 1, ['player_id', 'team_id', 'tgn']].drop_duplicates().assign(p=1)
    grid = grid.merge(played, how='left', on=['player_id', 'team_id', 'tgn'])
    grid['absent'] = grid.p.isna().astype(float)
    grid = grid.drop(columns='p').sort_values(['player_id', 'team_id', 'stint', 'tgn'])

    alpha = 1 - 0.5 ** (1 / halflife)

    def run(g):
        x = g.absent.shift(1)
        x.iloc[0] = 1.0 if g.tgn.iloc[0] > 0 else 0.0
        return x.ewm(alpha=alpha, adjust=False).mean()

    grid['A'] = grid.groupby(['player_id', 'team_id', 'stint'], group_keys=False).apply(run)
    return grid


STATE_VERSION = 'v3'   # bump whenever absence_state logic changes


def cached_absence_state(df, inact, halflife, cache_dir, refresh=False):
    '''absence_state from parquet when the file matches halflife and version and covers df's last date; else rebuild.'''
    path = os.path.join(cache_dir, f'absence_state_H{halflife}_{STATE_VERSION}.parquet')
    if os.path.exists(path) and not refresh:
        state = pd.read_parquet(path)
        if pd.to_datetime(state.game_date).max() >= pd.to_datetime(df.game_date).max():
            return state
    state = absence_state(df, inact, halflife)
    os.makedirs(cache_dir, exist_ok=True)
    state.to_parquet(path, index=False)
    return state


def last_share(df, halflife):
    '''Each player's share through each game he played (to look up "his latest share before tonight").'''
    return (df[['player_id', 'team_id', 'game_date']].join(ewma_share(df, halflife, pregame=False))
            .rename(columns={'game_date': 'last_date'}).assign(last_date=lambda x: pd.to_datetime(x.last_date))
            .sort_values('last_date'))


def gaps(state, thru_last, col='fg3a_share_ewm'):
    '''Gap per player-team-game: his latest share anywhere (before tonight) x (absent tonight - A). col: which share
    (fg3a_share_ewm from last_share; fga_share_ewm from last_share_col(df, 'fga', ...)).'''
    right = thru_last[['player_id', 'last_date', col]].rename(columns={col: 'fg3a_share_ewm'})
    s = pd.merge_asof(state.assign(game_date=pd.to_datetime(state.game_date)).sort_values('game_date'), right,
                      left_on='game_date', right_on='last_date', by='player_id', allow_exact_matches=False)
    s['gap'] = (s.fg3a_share_ewm * (s.absent - s.A)).fillna(0)
    return s[['game_id', 'team_id', 'player_id', 'gap']]


def early_season_rmse(df, g, halflife, first_n=10, eval_seasons=('2023-24', '2024-25', '2025-26', '2026-27')):
    '''2c check: first N team games of each season, 3PA from the pregame share with and without the gap adjustment
    (full proportional redistribution of everyone else's gap).'''
    tg = team_games(df)
    x = df[KEYS + ['team_id', 'season', 'fg3a', 'team_fg3a']].join(ewma_share(df, halflife)[['fg3a_share_ewm']]).dropna(subset=['fg3a_share_ewm'])
    x = x.merge(tg[['team_id', 'game_id', 'tg_season']], on=['team_id', 'game_id'])
    x = x[(x.tg_season <= first_n) & x.season.isin(eval_seasons)]
    net = g.groupby(['game_id', 'team_id']).gap.sum().rename('net').reset_index()
    x = x.merge(net, how='left', on=['game_id', 'team_id']).merge(g.rename(columns={'gap': 'own'}), how='left', on=['game_id', 'team_id', 'player_id'])
    others = (x.net.fillna(0) - x.own.fillna(0)).clip(-0.6, 0.6)
    err_none = x.fg3a_share_ewm * x.team_fg3a - x.fg3a
    err_adj = x.fg3a_share_ewm / (1 - others) * x.team_fg3a - x.fg3a
    return pd.Series({'n': len(x), 'rmse_none': np.sqrt((err_none ** 2).mean()), 'rmse_adjusted': np.sqrt((err_adj ** 2).mean()),
                      'mean_others': others.mean()})


# ---------- 3. Redistribution ----------
def redistribution_frame(df, g, halflife):
    '''One row per player-game played with a pregame share: base_3pa (share x the team's actual 3PA), the gaps of
    everyone else tonight (net -> others; split into o_pos absences / o_neg returns), prop_extra, excess, rank, tier.'''
    pre = df[['player_id', 'team_id', 'game_id', 'game_date', 'season', 'min', 'fg3a', 'fg3m', 'team_fg3a']] \
        .join(ewma_share(df, halflife)[['fg3a_share_ewm']])
    gp = g.assign(pos=g.gap.clip(lower=0), neg=g.gap.clip(upper=0))
    team = gp.groupby(['game_id', 'team_id']).agg(net=('gap', 'sum'), pos=('pos', 'sum'), neg=('neg', 'sum')).reset_index()
    own = gp[['game_id', 'team_id', 'player_id', 'gap', 'pos', 'neg']].rename(columns={'gap': 'own', 'pos': 'own_pos', 'neg': 'own_neg'})
    pre = pre.merge(team, how='left', on=['game_id', 'team_id']).merge(own, how='left', on=['game_id', 'team_id', 'player_id'])
    pre = pre.dropna(subset=['fg3a_share_ewm']).fillna({c: 0 for c in ['net', 'pos', 'neg', 'own', 'own_pos', 'own_neg']})
    pre = pre.reset_index(drop=True)

    pre['others'] = (pre.net - pre.own).clip(-0.6, 0.6)                 # everyone else's net gap tonight
    pre['o_pos'] = (pre.pos - pre.own_pos).clip(upper=0.6)               # absences: volume to hand out
    pre['o_neg'] = (pre.neg - pre.own_neg).clip(lower=-0.6)              # returns: volume to give back
    pre['base_3pa'] = pre.fg3a_share_ewm * pre.team_fg3a                 # usual share at tonight's team volume
    pre['prop_extra'] = pre.base_3pa * pre.others / (1 - pre.others)     # his extra if fully proportional
    pre['excess'] = pre.fg3a - pre.base_3pa
    pre['rank'] = pre.groupby(['game_id', 'team_id']).fg3a_share_ewm.rank(ascending=False, method='first')
    pre['tier'] = pd.cut(pre['rank'], TIER_BINS, labels=TIER_LABELS)
    pre['bettable'] = pre.base_3pa >= 1.5
    return pre


def slope(x, col='prop_extra', y='excess', cluster='game_id', label=None, ctrl=None):
    '''Outcome on prediction: slope 1 / intercept 0 means the prediction shows up in full. Clustered SEs.'''
    f = sm.OLS(x[y], sm.add_constant(x[[col] + (ctrl or [])])).fit(cov_type='cluster', cov_kwds={'groups': pd.factorize(x[cluster])[0]})
    return pd.Series({'n': len(x), 'slope': f.params[col], 'se': f.bse[col], 'intercept': f.params['const']}, name=label)


def team_absorption(pre):
    '''Team level: sum of excess over players with a share vs team 3PA x net gap; clustered by team-season.'''
    tm = pre.groupby(['game_id', 'team_id']).agg(excess=('excess', 'sum'), net=('net', 'first'), T=('team_fg3a', 'first'),
                                                 season=('season', 'first')).reset_index()
    tm['x'] = tm['T'] * tm.net
    tm['ts'] = tm.team_id.astype(str) + tm.season
    rows = [slope(tm[m], col='x', cluster='ts', label=label) for label, m in [('absences', tm.net > 0.01), ('returns', tm.net < -0.01)]]
    return pd.concat(rows, axis=1).T


def tier_slopes(pre, col='prop_extra', ctrl=None):
    '''Slope of excess on the proportional cut, by tier, teammates out; all players and bettable.'''
    out = pre.others > 0.02
    rows = [slope(pre[out & (pre.tier == t)], col, label=f'{t} | all', ctrl=ctrl) for t in TIER_LABELS]
    rows += [slope(pre[out & (pre.tier == t) & pre.bettable], col, label=f'{t} | bettable', ctrl=ctrl) for t in TIER_LABELS]
    return pd.concat(rows, axis=1).T


def noise_check(df, pre, long_halflife=30):
    '''3.5: proportional cut from a long-halflife share (independent noise), excess still from halflife 6. Bettable.'''
    s_long = df[KEYS].assign(s_long=ewma_share(df, long_halflife).fg3a_share_ewm)
    x = pre.merge(s_long, on=KEYS, how='left')
    x['prop_extra_long'] = x.s_long * x.team_fg3a * x.others / (1 - x.others)
    ok = (x.others > 0.02) & x.s_long.notna() & x.bettable
    rows = []
    for t in TIER_LABELS:
        d = x[ok & (x.tier == t)]
        rows += [slope(d, 'prop_extra', label=f'{t} | short'), slope(d, 'prop_extra_long', label=f'{t} | h{long_halflife}')]
    return pd.concat(rows, axis=1).T


def dispersion_bands(df, pre, halflife):
    '''3.2-3.3: Pearson residual variance by volume band, given team volume and given his actual minutes (1 = Poisson).'''
    g_ = df.groupby('player_id')
    ew = lambda c: g_[c].transform(lambda s: s.shift(1).ewm(halflife=halflife, min_periods=3).mean())
    x = pre.merge(df[KEYS].assign(rate_ewm=ew('fg3a') / ew('min')), on=KEYS, how='left')
    x['pearson'] = x.excess / np.sqrt(x.base_3pa.clip(lower=0.5))
    base_min = x.rate_ewm * x['min']
    x['pearson_min'] = (x.fg3a - base_min) / np.sqrt(base_min.clip(lower=0.5))
    vol = pd.cut(x.base_3pa, [0, 1, 2, 4, 6, 20], include_lowest=True)
    return x.groupby(vol, observed=True).agg(n=('pearson', 'size'), mean=('pearson', 'mean'),
                                             var_given_team=('pearson', 'var'), var_given_minutes=('pearson_min', 'var'))


def predict_3pa(pre, alpha=0.5):
    '''Predicted 3PA given the team's actual 3PA: usual share, plus absences split by share^alpha,
    minus returns split proportionally.'''
    key = [pre.game_id, pre.team_id]
    w = pre.fg3a_share_ewm ** alpha
    ssum = pre.fg3a_share_ewm.groupby(key).transform('sum')
    return pre.team_fg3a * (pre.fg3a_share_ewm + pre.o_pos * w / w.groupby(key).transform('sum')
                            + pre.o_neg * pre.fg3a_share_ewm / ssum)


def alpha_table(pre, alphas=(0.0, 0.25, 0.5, 0.75, 1.0)):
    '''3.6: paired squared error vs proportional (alpha = 1), bettable players with teammates out, team-season clusters.'''
    m = (pre.o_pos > 0.02) & pre.bettable
    cl = pre.team_id[m].astype(str) + pre.season[m]
    e1 = (predict_3pa(pre, 1.0) - pre.fg3a)[m] ** 2
    rows = []
    for a in alphas:
        e = (predict_3pa(pre, a) - pre.fg3a)[m] ** 2
        mu, se = clustered_mean(e - e1, cl)
        rows.append({'alpha': a, 'rmse': np.sqrt(e.mean()), 'mse_diff_vs_prop': mu, 'se': se})
    return pd.DataFrame(rows).set_index('alpha')


# ---------- 4. Makes ----------
def band_priors(df, bands=(1.5, 3.0), min_att=50):
    '''Empirical-Bayes prior per volume band (attempts per game played) from player-seasons with >= min_att attempts:
    pooled 3P%, true SD between players (observed variance minus binomial noise), K = p(1 - p) / var_true - 1.'''
    ps = df.groupby(['player_id', 'season']).agg(att=('fg3a', 'sum'), mk=('fg3m', 'sum'), gp=('game_id', 'size'))
    ps = ps[ps.att >= min_att].assign(rpg=lambda d: d.att / d.gp, pct=lambda d: d.mk / d.att)
    ps['band'] = pd.cut(ps.rpg, list(bands) + [np.inf], right=False)
    rows = []
    for b, d in list(ps.groupby('band', observed=True)) + [(f'{bands[0]}+ pooled', ps[ps.rpg >= bands[0]])]:
        p = d.mk.sum() / d.att.sum()
        var_true = d.pct.var() - (d.pct * (1 - d.pct) / d.att).mean()
        rows.append({'band': str(b), 'n': len(d), 'prior_mean': p, 'sd_true': np.sqrt(max(var_true, 0)),
                     'K': p * (1 - p) / var_true - 1 if var_true > 0 else np.inf})
    return pd.DataFrame(rows).set_index('band')


def shooting_prior(df, h_pct=30, h_band=30, k_mult=1.0, cut=3.0, priors=None):
    '''Pregame usual 3P% per player-game: EWMA sums of makes and attempts (halflife h_pct) shrunk to his volume band's
    prior with K x k_mult pseudo-attempts. Band from pregame 3PA per game (halflife h_band), never from observed 3P%.
    priors: band_priors() output (row 0 = below cut, row 1 = cut and up); computed from df when None.'''
    priors = band_priors(df, (1.5, cut)) if priors is None else priors
    means, ks = (priors.prior_mean.iloc[0], priors.prior_mean.iloc[1]), (priors.K.iloc[0], priors.K.iloc[1])
    x = df[KEYS + ['game_date', 'fg3a', 'fg3m']].sort_values(['player_id', 'game_date'])
    gx = x.groupby('player_id')
    rpg = gx['fg3a'].transform(lambda s: s.shift(1).ewm(halflife=h_band).mean())
    mk = gx['fg3m'].transform(lambda s: s.shift(1).ewm(halflife=h_pct).sum()).fillna(0)
    at = gx['fg3a'].transform(lambda s: s.shift(1).ewm(halflife=h_pct).sum()).fillna(0)
    shooter = rpg >= cut
    prior = np.where(shooter, means[1], means[0])
    k = np.where(shooter, ks[1], ks[0]) * k_mult
    return x[KEYS + ['fg3a', 'fg3m']].assign(rpg=rpg, mk_ew=mk, at_ew=at, prior_mean=prior, K=k,
                                             pct_usual=(mk + k * prior) / (at + k)).reset_index(drop=True)


def log_loss(p, makes, att):
    '''Binomial log loss per attempt.'''
    p = np.clip(p, 1e-4, 1 - 1e-4)
    return -(makes * np.log(p) + (att - makes) * np.log(1 - p)).sum() / att.sum()


def pooling_table(df, h_pct=30, k_mults=(0.5, 1, 2, 4), min_rpg=1.5, big=200):
    '''Complete vs partial (K multiples) vs no pooling: log loss per attempt, all and players with >= big attempts in window.'''
    sp = shooting_prior(df, h_pct=h_pct)
    m = (sp.fg3a > 0) & (sp.rpg >= min_rpg)
    m_big = m & (sp.at_ew >= big)
    preds = {'complete (band only)': sp.prior_mean}
    preds.update({f'partial K x{k}': (sp.mk_ew + k * sp.K * sp.prior_mean) / (sp.at_ew + k * sp.K) for k in k_mults})
    preds['no pooling'] = (sp.mk_ew / sp.at_ew).fillna(sp.prior_mean)
    return pd.DataFrame({n: {'all': log_loss(p[m], sp.fg3m[m], sp.fg3a[m]),
                             f'{big}+ att': log_loss(p[m_big], sp.fg3m[m_big], sp.fg3a[m_big])} for n, p in preds.items()}).T


def makes_efficiency(pre, sp, alpha=0.5):
    '''Step 4: by tier, bettable players with teammates out. Attempts realized = slope of actual extra 3PA on predicted
    extra; makes realized = slope of extra makes on predicted extra x usual 3P%; efficiency = makes / attempts.'''
    x = pre.merge(sp[KEYS + ['pct_usual']], on=KEYS, how='left')
    x['extra_pred'] = predict_3pa(x, alpha) - x.base_3pa
    x['att_excess'] = x.fg3a - x.base_3pa
    x['mk_excess'] = x.fg3m - x.base_3pa * x.pct_usual
    x['extra_pred_mk'] = x.extra_pred * x.pct_usual
    m = (x.o_pos > 0.02) & x.bettable & x.pct_usual.notna()
    rows = []
    for t in TIER_LABELS:
        d = x[m & (x.tier == t)]
        a = slope(d, 'extra_pred', 'att_excess', 'player_id')
        k = slope(d, 'extra_pred_mk', 'mk_excess', 'player_id')
        rows.append({'tier': t, 'n': len(d), 'players': d.player_id.nunique(), 'att_realized': a.slope, 'att_se': a.se,
                     'mk_realized': k.slope, 'mk_se': k.se, 'efficiency': k.slope / a.slope})
    return pd.DataFrame(rows).set_index('tier')

# ---------- 5. Returns ----------
def return_tier_slopes(pre, g, big=-0.10, ctrl=None):
    '''5.1: who gives shots back when someone returns. Slope of excess on the proportional cut (negative here), by tier
    among teammates not returning themselves (ranked without the returner), bettable; all returns vs nights with a big
    returner (one player's gap <= big). Slope 1 = gives back his proportional part; > 1 = gives back more.'''
    big_tg = g.loc[g.gap <= big, ['game_id', 'team_id']].drop_duplicates().assign(big=True)
    x = pre.merge(big_tg, how='left', on=['game_id', 'team_id'])
    x['big'] = x['big'].eq(True)
    stay = x.own > -0.02                                                   # not returning tonight himself
    x['rank_ex'] = x[stay].groupby(['game_id', 'team_id']).fg3a_share_ewm.rank(ascending=False, method='first')
    x['tier_ex'] = pd.cut(x.rank_ex, TIER_BINS, labels=TIER_LABELS)
    back = stay & (x.others < -0.02) & x.bettable
    rows = []
    for t in TIER_LABELS:
        rows += [slope(x[back & (x.tier_ex == t)], label=f'{t} | all returns', ctrl=ctrl),
                 slope(x[back & x.big & (x.tier_ex == t)], label=f'{t} | big returner', ctrl=ctrl)]
    return pd.concat(rows, axis=1).T

def return_ramp(df, state, halflife, follow=10, min_out=1, in_season=True, inact=None):
    '''5.2: each return (first game played after an absent run within a stint) and his games 1..follow back, stopping at
    his next absence. Expectations use his FROZEN pre-absence values (pregame EWMA at game 1 back): share x the team's
    actual 3PA, minutes share x team minutes, and 3PA per minute.
    in_season: keep only absences that started in the season he returns (drops offseason recoveries, end-of-season
    shutdowns, and baselines from last season's role). inact: if given (inactive_rows), keep only absences where every
    missed game was on the inactive list (drops coach's decisions / DNP-CD).'''
    k3 = ['player_id', 'team_id', 'stint']
    s = state.sort_values(k3 + ['tgn']).reset_index(drop=True)
    s = s.merge(team_games(df)[['team_id', 'game_id', 'season']], how='left', on=['team_id', 'game_id'])
    if inact is not None:
        s = s.merge(inact[['player_id', 'team_id', 'game_id']].drop_duplicates().assign(listed=1.0), how='left',
                    on=['player_id', 'team_id', 'game_id']).fillna({'listed': 0.0})
    else:
        s['listed'] = 1.0
    s['run'] = (s.absent != s.groupby(k3).absent.shift()).groupby([s[c] for c in k3]).cumsum()
    runs = s.groupby(k3 + ['run']).agg(absent=('absent', 'first'), length=('tgn', 'size'), season=('season', 'first'),
                                       listed=('listed', 'min')).reset_index()
    prev = runs.groupby(k3)[['absent', 'length', 'season', 'listed']].shift()
    runs['out_len'] = prev.length.where(prev.absent == 1)
    keep = (runs.absent == 0) & (runs.out_len >= min_out)
    if in_season:
        keep &= prev.season == runs.season
    if inact is not None:
        keep &= prev.listed == 1
    ret = runs.loc[keep, k3 + ['run', 'out_len']]
    r = s.merge(ret, on=k3 + ['run'])
    r['k'] = r.groupby(k3 + ['run']).cumcount() + 1
    r = r[r.k <= follow]

    g_ = df.groupby('player_id')
    ew = lambda c: g_[c].transform(lambda x: x.shift(1).ewm(halflife=halflife, min_periods=3).mean())
    base = df[['player_id', 'team_id', 'game_id', 'fg3a', 'min', 'team_fg3a', 'team_min']].join(
        ewma_share(df, halflife)[['fg3a_share_ewm', 'min_share_ewm', 'fg3a_pg_ewm']]).assign(rate_ewm=ew('fg3a') / ew('min'))
    r = r.merge(base, on=['player_id', 'team_id', 'game_id'])
    ev = k3 + ['run']
    for c in ['fg3a_share_ewm', 'min_share_ewm', 'fg3a_pg_ewm', 'rate_ewm']:   # freeze at game 1 back
        r[c] = r.groupby(ev)[c].transform('first')
    r = r.dropna(subset=['fg3a_share_ewm', 'min_share_ewm', 'rate_ewm'])
    r['exp_3pa'] = r.fg3a_share_ewm * r.team_fg3a
    r['exp_min'] = r.min_share_ewm * r.team_min
    r['out_band'] = pd.cut(r.out_len, [0, 1, 4, 14, np.inf], labels=['1 game', '2-4', '5-14', '15+'])
    return r.reset_index(drop=True)


def ramp_table(r, by=('out_band', 'k'), min_3pa=0):
    '''5.2-5.3: returner vs his frozen pre-absence role. Ratios are sums (actual / expected); diff = mean actual - expected
    3PA with SE clustered by player. rate_ratio = 3PA per minute vs before (fg3a_ratio / min_ratio).'''
    x = r[r.fg3a_pg_ewm >= min_3pa]
    rows = []
    for key, d in x.groupby(list(by), observed=True):
        m, se = clustered_mean(d.fg3a - d.exp_3pa, d.player_id) if d.player_id.nunique() > 1 else (np.nan, np.nan)
        fr, mr = d.fg3a.sum() / d.exp_3pa.sum(), d['min'].sum() / d.exp_min.sum()
        rows.append(dict(zip(by, key if isinstance(key, tuple) else (key,))) |
                    {'n': len(d), 'players': d.player_id.nunique(), 'fg3a_ratio': fr, 'min_ratio': mr,
                     'rate_ratio': fr / mr, 'diff': m, 'diff_se': se})
    return pd.DataFrame(rows).set_index(list(by))


OTHERS_BINS = [-np.inf, -0.10, -0.02, 0.02, 0.10, np.inf]
OTHERS_LABELS = ['big return (<= -0.10)', 'return (-0.10, -0.02]', 'full strength', 'absence (0.02, 0.10]', 'big absence (> 0.10)']


def mix_shift(df, pre, halflife=6, rate_halflife=30):
    '''Usage test: 3PA = FGA x 3PA rate. Pregame usual FGA share (halflife) and 3PA rate (3PA / FGA, rate_halflife: a stable
    trait), sum-over-sum EWMAs. By tier and by everyone else's NET gap tonight (others, binned), bettable players:
    fga_ratio = actual FGA / (usual FGA share x team's actual FGA): does he get more shots?
    mix_ratio = actual 3PA / (actual FGA x usual 3PA rate): are his shots in his usual mix?
    fg3a_ratio = actual 3PA / base_3pa. Read each tier across the bins against its full-strength column.
    usual_3pa_rate is pregame (who is in the cell), not a response to tonight.'''
    x = df[['player_id', 'game_id', 'game_date', 'fga', 'fg3a']].copy()
    x['team_fga'] = df.groupby(['game_id', 'team_id']).fga.transform('sum')
    g_ = x.groupby('player_id')
    ew = lambda c, h: g_[c].transform(lambda s: s.shift(1).ewm(halflife=h, min_periods=3).mean())
    x['fga_share_ewm'] = ew('fga', halflife) / ew('team_fga', halflife)
    x['rate3_ewm'] = ew('fg3a', rate_halflife) / ew('fga', rate_halflife)
    y = pre.merge(x[KEYS + ['fga', 'team_fga', 'fga_share_ewm', 'rate3_ewm']], on=KEYS, how='left')
    y = y[y.bettable & y.fga_share_ewm.notna() & y.rate3_ewm.notna()]
    y['state'] = pd.cut(y.others, OTHERS_BINS, labels=OTHERS_LABELS)
    rows = []
    for (t, st), d in y.groupby(['tier', 'state'], observed=True):
        rows.append({'tier': t, 'state': st, 'n': len(d),
                     'fga_ratio': d.fga.sum() / (d.fga_share_ewm * d.team_fga).sum(),
                     'mix_ratio': d.fg3a.sum() / (d.fga * d.rate3_ewm).sum(),
                     'fg3a_ratio': d.fg3a.sum() / d.base_3pa.sum(),
                     'usual_3pa_rate': (d.rate3_ewm * d.fga).sum() / d.fga.sum()})
    return pd.DataFrame(rows).set_index(['tier', 'state'])



# ---------- 6. Usage: allocate FGA, convert with each player's 3PA rate ----------
def share_ewm(df, col, halflife, pregame=True, min_periods=3):
    '''Sum-over-sum EWMA share of any count column (his col / team's col in games he played), per player.'''
    x = df[['player_id', col]].assign(_team=df.groupby(['game_id', 'team_id'])[col].transform('sum'))
    g_ = x.groupby('player_id')
    f = lambda s: (s.shift(1) if pregame else s).ewm(halflife=halflife, min_periods=min_periods).mean()
    return g_[col].transform(f) / g_['_team'].transform(f)


def last_share_col(df, col, halflife):
    '''Like last_share, for any count column: share through each game he played, for the as-of lookup in gaps().'''
    return (df[['player_id', 'team_id', 'game_date']].assign(**{f'{col}_share_ewm': share_ewm(df, col, halflife, pregame=False)})
            .rename(columns={'game_date': 'last_date'}).assign(last_date=lambda x: pd.to_datetime(x.last_date))
            .sort_values('last_date'))


def _team_gap_parts(g, tag, clip=0.6):
    gp = g.assign(pos=g.gap.clip(lower=0), neg=g.gap.clip(upper=0))
    team = gp.groupby(['game_id', 'team_id']).agg(**{f'net{tag}': ('gap', 'sum'), f'pos{tag}': ('pos', 'sum'), f'neg{tag}': ('neg', 'sum')}).reset_index()
    own = gp[['game_id', 'team_id', 'player_id', 'gap', 'pos', 'neg']].rename(
        columns={'gap': f'own{tag}', 'pos': f'own_pos{tag}', 'neg': f'own_neg{tag}'})
    return team, own


def volume_frame(df, state, halflife=6, rate_halflife=30, team_halflife=10, clip=0.6):
    '''One row per player-game played with both shares: 3PA share (s3) and FGA share (sf), pregame; usual 3PA rate
    (rate3, 3PA / FGA, rate_halflife); absence gaps in both units (o_pos3 / o_neg3 / net3 and o_posf / o_negf / netf,
    everyone else's, from the same absence state A); team's actual 3PA / FGA and their pregame EWMAs (team_halflife).'''
    x = df[['player_id', 'team_id', 'game_id', 'game_date', 'season', 'fga', 'fg3a', 'team_fg3a']].copy()
    x['team_fga'] = df.groupby(['game_id', 'team_id']).fga.transform('sum')
    x['s3'] = ewma_share(df, halflife).fg3a_share_ewm
    x['sf'] = share_ewm(df, 'fga', halflife)
    g_ = df.groupby('player_id')
    ewr = lambda c: g_[c].transform(lambda s: s.shift(1).ewm(halflife=rate_halflife, min_periods=3).mean())
    x['rate3'] = ewr('fg3a') / ewr('fga')
    g3 = gaps(state, last_share(df, halflife))
    gf = gaps(state, last_share_col(df, 'fga', halflife), col='fga_share_ewm')
    for tag, gg in [('3', g3), ('f', gf)]:
        team, own = _team_gap_parts(gg, tag)
        x = x.merge(team, how='left', on=['game_id', 'team_id']).merge(own, how='left', on=['game_id', 'team_id', 'player_id'])
        x = x.fillna({c: 0 for c in [f'net{tag}', f'pos{tag}', f'neg{tag}', f'own{tag}', f'own_pos{tag}', f'own_neg{tag}']})
        x[f'o_pos{tag}'] = (x[f'pos{tag}'] - x[f'own_pos{tag}']).clip(upper=clip)
        x[f'o_neg{tag}'] = (x[f'neg{tag}'] - x[f'own_neg{tag}']).clip(lower=-clip)
    both = g3.rename(columns={'gap': 'gap3'}).merge(gf.rename(columns={'gap': 'gapf'}), on=['game_id', 'team_id', 'player_id'])
    ev = both.assign(shooter_out=both.gap3 >= 0.15, nonshooter_out=(both.gapf >= 0.08) & (both.gap3 <= 0.02),
                     shooter_back=both.gap3 <= -0.15)
    ev = ev.groupby(['game_id', 'team_id'])[['shooter_out', 'nonshooter_out', 'shooter_back']].any().reset_index()
    x = x.merge(ev, how='left', on=['game_id', 'team_id']).fillna({'shooter_out': False, 'nonshooter_out': False, 'shooter_back': False})
    tg = x[['team_id', 'game_id', 'game_date', 'team_fg3a', 'team_fga']].drop_duplicates(['team_id', 'game_id']).sort_values(['team_id', 'game_date'])
    for c in ['team_fg3a', 'team_fga']:
        tg[f'{c}_ewm'] = tg.groupby('team_id')[c].transform(lambda s: s.shift(1).ewm(halflife=team_halflife, min_periods=3).mean())
    x = x.merge(tg[['team_id', 'game_id', 'team_fg3a_ewm', 'team_fga_ewm']], on=['team_id', 'game_id'])
    x = x.dropna(subset=['s3', 'sf', 'rate3', 'team_fg3a_ewm', 'team_fga_ewm']).reset_index(drop=True)
    x['base_3pa'] = x.s3 * x.team_fg3a
    x['bettable'] = x.base_3pa >= 1.5
    return x


def allocate(x, s, o_pos, o_neg, alpha=0.5):
    '''Share tonight: usual share + absences handed out by share^alpha + returns taken back proportionally (within team-game).'''
    key = [x.game_id, x.team_id]
    w = x[s] ** alpha
    return x[s] + x[o_pos] * w / w.groupby(key).transform('sum') + x[o_neg] * x[s] / x[s].groupby(key).transform('sum')


def volume_predictions(x, alpha3=0.5, alphas_f=(0.25, 0.5, 1.0), team_slope=-0.11):
    '''Predicted 3PA per row.
    Given the team's actual volume (allocation only): 3PA rule = actual team 3PA x 3PA allocation; FGA rule = actual team FGA
    x FGA allocation x rate3, rescaled within the team-game to the team's actual 3PA (same total as the 3PA rule).
    Pregame (what we'd price): 3PA rule = team 3PA EWMA x (1 + team_slope x net3 gap) x 3PA allocation;
    FGA rule = team FGA EWMA x FGA allocation x rate3 (team 3PA change falls out of who takes the shots).
    Hybrid: usual 3PA share for the baseline, FGA gaps (alpha 0.5) x team FGA x his 3PA rate for the redistributed part.'''
    key = [x.game_id, x.team_id]
    a3 = allocate(x, 's3', 'o_pos3', 'o_neg3', alpha3)
    out = pd.DataFrame(index=x.index)
    out['3pa rule | actual team'] = x.team_fg3a * a3
    out['3pa rule | pregame'] = x.team_fg3a_ewm * (1 + team_slope * x.net3) * a3
    gapf = allocate(x, 'sf', 'o_posf', 'o_negf', 0.5) - x.sf          # FGA share handed out / taken back tonight
    out['hybrid | actual team'] = x.team_fg3a * x.s3 + x.team_fga * gapf * x.rate3
    out['hybrid | pregame'] = x.team_fg3a_ewm * x.s3 + x.team_fga_ewm * gapf * x.rate3
    for a in alphas_f:
        raw = x.team_fga * allocate(x, 'sf', 'o_posf', 'o_negf', a) * x.rate3
        out[f'fga rule a{a} | actual team'] = raw * x.team_fg3a / raw.groupby(key).transform('sum')
        out[f'fga rule a{a} | pregame'] = x.team_fga_ewm * allocate(x, 'sf', 'o_posf', 'o_negf', a) * x.rate3
    return out


def volume_horse_race(x, preds, ref='3pa rule'):
    '''Paired squared error of each prediction vs the 3PA rule under the same team-volume condition, bettable players,
    by situation. Clusters: team-season. Negative mse_diff = better than the 3PA rule.'''
    sits = {'all bettable': x.bettable,
            'shooter out (a teammate 3PA gap >= 0.15)': x.bettable & x.shooter_out,
            'non-shooter out (FGA gap >= 0.08, 3PA gap <= 0.02)': x.bettable & x.nonshooter_out & ~x.shooter_out,
            'shooter back (3PA gap <= -0.15)': x.bettable & x.shooter_back,
            'quiet (no event, |net3| < 0.02)': x.bettable & ~(x.shooter_out | x.nonshooter_out | x.shooter_back) & (x.net3.abs() < 0.02)}
    cl = x.team_id.astype(str) + x.season
    rows = []
    for sit, m in sits.items():
        for cond in ['actual team', 'pregame']:
            e_ref = (preds[f'{ref} | {cond}'] - x.fg3a)[m] ** 2
            for c in [c for c in preds if c.endswith(cond)]:
                e = (preds[c] - x.fg3a)[m] ** 2
                mu, se = clustered_mean(e - e_ref, cl[m]) if c != f'{ref} | {cond}' else (0.0, 0.0)
                rows.append({'situation': sit, 'prediction': c, 'n': int(m.sum()), 'rmse': np.sqrt(e.mean()),
                             'bias': (preds[c] - x.fg3a)[m].mean(), 'mse_diff_vs_3pa_rule': mu, 'se': se})
    return pd.DataFrame(rows).set_index(['situation', 'prediction'])


def team_volume_check(x, preds, cond='pregame'):
    '''Team level: sum of predicted 3PA over players in the frame vs the same players' actual 3PA, by situation.'''
    key = ['game_id', 'team_id']
    cols = [c for c in preds if c.endswith(cond)]
    t = x[key + ['fg3a', 'shooter_out', 'nonshooter_out', 'shooter_back']].join(preds[cols])
    agg = t.groupby(key).agg({**{c: 'sum' for c in ['fg3a'] + cols}, 'shooter_out': 'first', 'nonshooter_out': 'first', 'shooter_back': 'first'})
    quiet = ~(agg.shooter_out | agg.nonshooter_out | agg.shooter_back)
    sits = {'all': agg.fg3a.notna(), 'shooter out': agg.shooter_out, 'non-shooter out': agg.nonshooter_out & ~agg.shooter_out,
            'shooter back': agg.shooter_back, 'quiet': quiet}
    rows = []
    for sit, m in sits.items():
        for c in cols:
            err = (agg[c] - agg.fg3a)[m]
            rows.append({'situation': sit, 'prediction': c, 'team-games': int(m.sum()), 'bias': err.mean(), 'rmse': np.sqrt((err ** 2).mean())})
    return pd.DataFrame(rows).set_index(['situation', 'prediction'])


def dispersion_by_situation(df, x, preds, sp=None, halflife=6):
    '''Spread of a player's outcome by tier x situation (quiet, shooter out, non-shooter out, shooter back), bettable.
    Pearson residual variance (1 = Poisson) of 3PA around the 3PA rule given the team's actual 3PA (allocation spread)
    and pregame (total spread we'd price); of 3PM around pregame 3PA x usual 3P%; and minutes: mean and SD of minutes /
    (usual minutes share x team minutes). Variance is around each cell's own mean, so a biased mean isn't counted as
    spread. ratio columns = cell / the same tier's quiet cell.'''
    y = x.join(preds[['3pa rule | actual team', '3pa rule | pregame']])
    extra = df[['player_id', 'game_id', 'min', 'fg3m', 'team_min']].assign(min_share_ewm=ewma_share(df, halflife).min_share_ewm)
    y = y.merge(extra, on=KEYS, how='left')
    sp = shooting_prior(df) if sp is None else sp
    y = y.merge(sp[KEYS + ['pct_usual']], on=KEYS, how='left')
    y['tier'] = pd.cut(y.groupby(['game_id', 'team_id']).s3.rank(ascending=False, method='first'), TIER_BINS, labels=TIER_LABELS)
    y['situation'] = np.select([y.shooter_out, y.nonshooter_out, y.shooter_back], ['shooter out', 'non-shooter out', 'shooter back'], 'other')
    y.loc[(y.situation == 'other') & (y.net3.abs() < 0.02), 'situation'] = 'quiet'
    y = y[y.bettable & (y.situation != 'other')].copy()
    for c, p in [('p_team', '3pa rule | actual team'), ('p_pre', '3pa rule | pregame')]:
        y[c] = (y.fg3a - y[p]) / np.sqrt(y[p].clip(lower=0.5))
    mk = y['3pa rule | pregame'] * y.pct_usual
    y['p_mk'] = (y.fg3m - mk) / np.sqrt(mk.clip(lower=0.3))
    y['min_ratio'] = y['min'] / (y.min_share_ewm * y.team_min)
    out = y.groupby(['tier', 'situation'], observed=True).agg(
        n=('p_pre', 'size'), var_3pa_given_team=('p_team', 'var'), var_3pa_pregame=('p_pre', 'var'),
        var_3pm_pregame=('p_mk', 'var'), min_mean=('min_ratio', 'mean'), min_sd=('min_ratio', 'std'))
    quiet = out.xs('quiet', level='situation')
    for c in ['var_3pa_pregame', 'var_3pm_pregame', 'min_sd']:
        out[f'{c}_vs_quiet'] = out[c] / out.index.get_level_values('tier').map(quiet[c]).to_numpy()
    order = ['quiet', 'shooter out', 'non-shooter out', 'shooter back']
    return out.reindex(pd.MultiIndex.from_product([TIER_LABELS, order], names=['tier', 'situation'])).dropna(how='all')


# ---------- 7. Bet-time layer (ported from second_layer_final.ipynb: cells 40, 48, 50, 54; same logic, globals now arguments) ----------
LR_STATS = ['Out', 'Doubtful', 'Questionable', 'Probable', 'Available', 'team not submitted']   # reference: not listed


def tilt(P, X, beta, gamma):
    '''log p'_k = log p_k + k * (X beta) + gamma * k^2 - log normalizer, k = 0..P.shape[1] - 1. (cell 40)'''
    K = np.arange(P.shape[1])
    eta = X @ beta if X.shape[1] else np.zeros(len(P))
    lw = np.log(np.clip(P, 1e-300, None)) + np.outer(eta, K) + gamma * K ** 2
    lw -= lw.max(axis=1, keepdims=True)
    W = np.exp(lw)
    return W / W.sum(axis=1, keepdims=True)


def norm_name(s):
    '''Name key for matching the injury report to the players table. (cell 48)'''
    s = unicodedata.normalize('NFKD', str(s)).encode('ascii', 'ignore').decode()
    if ',' in s:
        last, first = s.split(',', 1)
        s = f'{first} {last}'
    s = re.sub(r'[^a-z ]', '', s.lower())
    return ' '.join(w for w in s.split() if w not in {'jr', 'sr', 'ii', 'iii', 'iv', 'v'})


def carry_forward(state):
    '''1 when he missed the previous team game of the stint; a stint starting after the team's first game starts at 1. (cell 46)'''
    s = state.sort_values(['player_id', 'team_id', 'stint', 'tgn'])
    prev = s.groupby(['player_id', 'team_id', 'stint']).absent.shift(1)
    return prev.where(prev.notna(), (s.tgn > 0).astype(float)).reindex(state.index)


def report_status(grid, rep):
    '''Status st of every teammate row (grid: game_id, team_id, player_id, nm) on one report
    (rep: game_id, team_id, nm, status, unsubmitted). (cell 54, status_frame, for a single report)'''
    submitted = rep[~rep.unsubmitted].groupby(['game_id', 'team_id']).size().rename('n_listed').reset_index()
    unsub = rep[rep.unsubmitted][['game_id', 'team_id']].drop_duplicates().assign(unsub=True)
    lst = rep[~rep.unsubmitted][['game_id', 'team_id', 'nm', 'status']].drop_duplicates(['game_id', 'team_id', 'nm'])
    x = grid.merge(lst, on=['game_id', 'team_id', 'nm'], how='left')
    x = x.merge(submitted, on=['game_id', 'team_id'], how='left').merge(unsub, on=['game_id', 'team_id'], how='left')
    x['st'] = np.select([x.status.notna(), x.unsub.eq(True) & x.n_listed.isna()], [x.status, 'team not submitted'], 'not listed')
    return x


def lr_X(d):
    '''Inputs of the P(plays) logistic, in the frozen coefficient order. (cell 50)'''
    X = pd.DataFrame({f'st_{s}': (d.st == s).astype(float) for s in LR_STATS}, index=d.index)
    X['missed_prev'] = d.missed_prev
    X['A'] = d.A
    X['log_share'] = np.log(d.sh + 0.01)
    X['not_listed_x_A'] = (d.st == 'not listed') * d.A
    return X


def d3pa_bettime(stt, priced, e):
    '''d3pa from expected absences e (one per stt row: game_id, team_id, player_id, sh, A) for the priced players
    (game_id, team_id, player_id, s3, team_fg3a_ewm), each taken as playing. (cells 50 and 54, prep38 + core38)'''
    stt = stt.reset_index(drop=True)
    key, uniq = pd.factorize(stt.game_id + '_' + stt.team_id)
    pk = pd.Index(uniq).get_indexer(priced.game_id + '_' + priced.team_id)
    own = pd.MultiIndex.from_frame(stt[['game_id', 'team_id', 'player_id']]).get_indexer(
        pd.MultiIndex.from_frame(priced[['game_id', 'team_id', 'player_id']]))
    sh, A = stt.sh.to_numpy(), stt.A.to_numpy()
    gap, q = sh * (e - A), 1 - e
    T = {n: np.bincount(key, v, minlength=len(uniq)) for n, v in
         [('gap', gap), ('pos', gap.clip(min=0)), ('neg', gap.clip(max=0)), ('w', q * np.sqrt(sh)), ('ws', q * sh)]}
    tk = lambda n: np.where(pk >= 0, T[n][pk.clip(min=0)], 0.0)
    ow = lambda v, fill: np.where(own >= 0, v[own.clip(min=0)], fill)
    g_o, q_o, sh_o, A_o = ow(gap, 0.0), ow(q, 1.0), ow(sh, 0.0), ow(A, 0.0)
    s3, tf = priced.s3.to_numpy(), priced.team_fg3a_ewm.to_numpy()
    o_pos = (tk('pos') - g_o.clip(min=0)).clip(max=0.6)
    o_neg = (tk('neg') - g_o.clip(max=0)).clip(min=-0.6)
    net = tk('gap') - g_o + sh_o * (0 - A_o)
    W = tk('w') - q_o * np.sqrt(sh_o) + np.sqrt(s3)
    Ss = tk('ws') - q_o * sh_o + s3
    alloc = s3 + o_pos * np.sqrt(s3) / W + o_neg * s3 / Ss
    return tf * (1 - 0.11 * net) * alloc - tf * s3                       # NaN (no share yet) stays NaN; the notebook set it to 0
