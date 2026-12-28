"""
NBA Betting Dashboard
Entry point for the Streamlit app. Handles basicConfig, sidebar, and dashboard display.

Run with: streamlit run app.py
"""
import logging
import os
os.makedirs('logs', exist_ok=True)

import re
import datetime as dt
from urllib.parse import quote
import pandas as pd
import streamlit as st



from nba import NBAetl, NBAdata
from nba.run import data_pull

etl = NBAetl.etl()
data = NBAdata.data()
from betting import funcs, odds_live, market, pikkit
from betting.constants import books as BOOK_META
import player_view
import tracking_view
import parlay_view
import query_view
import injury_view
od = funcs.odds()


# Logging setup
logger = logging.getLogger(__name__)

# ── Config ──
USERS = ['EAC', 'larBear']
PRIMARY = ['Novig', 'FanDuel', 'BetMGM']  # best book is always one of these; a tie goes to the first
SECONDARY = ['DraftKings', 'Fanatics']  # extras: never the best book, each behind its own Book filter choice
BOOKS = PRIMARY + SECONDARY
PREFIX = {v['odds_col']: v['col_prefix'] for v in BOOK_META.values()}
START_BANKROLL = 1000
KEEP_SHARE = .8  # share of profits that goes back into the bankroll
SEASON_START = '2026-10-01'
MODEL_NAME = 'threes'
PARTIAL_DIR = 'nba/data/partials'  # one file per date and user: lines saved with Partial ticked, still open for more


st.set_page_config(page_title='NBA Betting Dashboard', layout='wide')


# ── Sidebar ──
test_mode = st.sidebar.checkbox('Test Mode',value=False)
test_date = None
if test_mode:
    test_date = st.sidebar.date_input('Test Date', value=dt.date(2026, 3, 23))
run_date = str(test_date) if test_mode else dt.datetime.today().strftime('%Y-%m-%d')
st.sidebar.title('Settings')
active_user = st.sidebar.selectbox('User', USERS)
@st.cache_data(ttl=300)
def load_bankroll(user, date):
    return od.current_bankroll(etl.conn, user, start=START_BANKROLL, keep=KEEP_SHARE, since=SEASON_START, today=date)

bankroll_box = st.sidebar.container()  # drawn after the refresh button runs, so a data pull shows up at once

# ── Override refresh for when data still hasnt loaded ──
if st.sidebar.button('Refresh Data (Override)'):
    with st.spinner('Running data update...'):
        data_pull()
        st.cache_data.clear()  # new box scores and predictions: every cached query is stale
        st.sidebar.success('Data update complete')
        logger.info('Manual data update refresh triggered by {}'.format(active_user))

br = load_bankroll(active_user, run_date)
bankroll = bankroll_box.number_input(
    'Current Bankroll ($)',
    value = float(br['bankroll']),
    format='%.2f'
)
od.budget = bankroll
bankroll_box.markdown('**Pending today**')
pend = br['pending_today']
if pend.empty:
    bankroll_box.caption('No bets pending today')
else:
    pend = pd.concat([pend, pd.DataFrame([{'book': 'Total', 'bets': pend.bets.sum(), 'amount': pend.amount.sum()}])], ignore_index=True)
    bankroll_box.dataframe(pend.rename(columns={'book': 'Book', 'bets': 'Bets', 'amount': 'Amount'}),
                         column_config={'Amount': st.column_config.NumberColumn(format='$%.2f')}, hide_index=True)


# ── Bets tab data: cached so a rerun reads the same table until the cache expires or Refresh Lines / Save clears it ──
def get_preds(MODEL_NAME,date,pivot=False):
   df =  pd.read_sql('''SELECT name,team,p.player_id,number,model_prob FROM predictions p
        LEFT JOIN pgames on pgames.player_id = p.player_id and date = game_date WHERE date = '{}' 
        AND market = '{}' '''.format(date, MODEL_NAME), etl.conn)
   if pivot:
       wide = df.pivot_table(index=['name','team','player_id'],columns = 'number',values='model_prob').reset_index()
       return wide
   else:
       return df

@st.cache_data(ttl=300)
def create_todays_bets(MODEL_NAME,date=None,value=0,test=False,bankroll=1000):
    """
    This will go through the process of running the model
    """
    od.budget = bankroll
    date = date or dt.datetime.today().strftime('%Y-%m-%d')
    wide = get_preds(MODEL_NAME,date,pivot=True)
    preds = od.oddsTable(wide)
    if test:
        odf = pd.read_sql('''SELECT player_id, CASE side WHEN 'over' THEN 'Over' ELSE 'Under' END AS over_under, number,
                                    novig AS Novig, fanduel AS FanDuel, betmgm AS BetMGM, draftkings AS DraftKings, espnbet AS theScore_Bet
        FROM playerLines
        WHERE game_date = ? AND stat = 'threes' AND status = 'ok' ''', etl.conn, params=[date]).astype({b: float for b in ['Novig', 'BetMGM']})  # all NULL on older dates
    else:
        odf = od.latest_odds(MODEL_NAME, date, etl.conn)
        if odf.empty:
            return pd.DataFrame()
    df = od.bet_table(preds, odf)
    amts = [col for col in df.columns if re.search('Amount$', col) != None]
    final = df[(df[amts]>value).any(axis=1)]
    return final


@st.cache_data(ttl=300)
def load_current_plays(user, date):
    """Load bets already placed today so they drop off the active list (or, for a partial, come off its wager)."""
    query = """
        SELECT player_id, over_under, number, bet_book, bet_amount
        FROM bets
        WHERE date = ?
        AND user = ?
        AND bet_amount is not Null
    """
    df = pd.read_sql(query, etl.conn, params=[date, user])
    return df



@st.cache_data(ttl=300)
def data_complete(date):
    '''
    Teams playing on the date, split by whether the model's inputs are complete. Complete = the team's own last game has
    a box score, and its opponent's last game has a box score plus the wide-open / open shots allowed counts
    (wide_interaction and mvGood3Rate are built from the opponent's defense, and that tracking feed posts late).
    Output: (complete, incomplete) lists of team abbreviations
    '''
    today = pd.read_sql("""SELECT t.game_id, CAST(t.team_id AS INTEGER) AS team_id, tms.teamAbrv AS team
                           FROM teamLog t LEFT JOIN teams tms USING (team_id) WHERE t.game_date = ?""", etl.conn, params=[date])
    if today.empty:
        return [], []
    last = pd.read_sql("""
        SELECT CAST(p.team_id AS INTEGER) AS team_id, p.game_id, p.game_date, COALESCE(MAX(p.min > 0), 0) AS box,
               MAX(sa.wide_fg3a IS NOT NULL AND sa.open_fg3a IS NOT NULL) AS tracking
        FROM plyrLogs p
        LEFT JOIN shotsAllowed sa ON sa.game_id = p.game_id AND CAST(sa.team_id AS INTEGER) = CAST(p.team_id AS INTEGER)
        WHERE p.game_date < ? AND p.game_date >= date(?, '-30 day') AND p.game_id LIKE '002%'
        GROUP BY 1, 2, 3 ORDER BY p.game_date""", etl.conn, params=[date, date]).groupby('team_id').tail(1).set_index('team_id')
    own_ok = today.team_id.map(last.box).fillna(1) == 1  # no game in the window (season opener): nothing to be missing
    opp = today.merge(today, on='game_id', suffixes=('', '_opp'))
    opp = opp[opp.team_id != opp.team_id_opp].set_index('team_id').team_id_opp
    opp_id = today.team_id.map(opp)
    opp_ok = (opp_id.map(last.box).fillna(1) == 1) & (opp_id.map(last.tracking).fillna(1) == 1)
    ok = (own_ok & opp_ok).values
    return sorted(today.team[ok]), sorted(today.team[~ok])


# ── Line refresh: one manual snapshot of every game, then the table reads from it ──
if not test_mode and st.sidebar.button('Refresh Lines'):
    with st.spinner('Pulling lines...'):
        snap = od.pull_snapshot('manual')
    with st.spinner('Updating playerLines...'):
        odds_live.build_tables(snap)
    create_todays_bets.clear()
    st.sidebar.success('Pulled {} games'.format(snap.event_id.nunique() if not snap.empty else 0))
    with st.spinner('Pulling injury report...'):
        st.sidebar.caption(injury_view.refresh(run_date))


@st.cache_data
def run_game_leaders(game_filter, special_market):
    df = special_market[special_market['team'].isin(game_filter.split(' @ '))]
    return od.game_leaders(df)


@st.fragment
def bets_section(plays, games):
    '''The bets table, filters and save form. A fragment: its widgets rerun only this function, not the other tabs.'''
    edited = None
    notes = []
    if not plays.empty and 'as_of' in plays.columns and plays.as_of.notna().any():
        notes.append('Prices as of {:%I:%M %p} (oldest game: {:%I:%M %p})'.format(plays.as_of.max(), plays.as_of.min()))
    complete, incomplete = data_complete(run_date)
    if complete or incomplete:
        notes.append('Complete data: {}'.format(', '.join(complete) if incomplete and complete else 'no teams' if incomplete else 'all {} teams'.format(len(complete))))
    if notes:
        st.caption(' - '.join(notes), help=('Missing a box score or the opponent\'s wide-open / open shots allowed from their last game: {}. '
                                            'Their predictions use the games before it.'.format(', '.join(incomplete))) if incomplete else None)
    if plays.empty:
        st.info('No predictions or no lines for today yet. Data may not have been refreshed, or use Refresh Lines.')
    else:
        # Filter out bets already placed by this user; a line saved as a partial stays, with its wager net of what is already bet
        open_bets = load_current_plays(active_user, run_date)
        partial_path = f'{PARTIAL_DIR}/{run_date}_{active_user}.parquet'
        partial_keys = set(pd.read_parquet(partial_path).itertuples(index=False, name=None)) if os.path.exists(partial_path) else set()
        if not open_bets.empty:
            placed_keys = set(zip(open_bets['player_id'], open_bets['over_under'], open_bets['number'])) - partial_keys  # a new line on a bet player still shows
            predictions = plays[
                ~plays.apply(
                    lambda row: (row['player_id'], row['over_under'], row['number']) in placed_keys,
                    axis=1
                )
            ]
            line_bet = open_bets.groupby(['player_id', 'over_under', 'number']).bet_amount.sum()  # every book together
            held = line_bet.reset_index()
            held = held.assign(held=[f'{s[0]}{n} ${a:.2f}' for s, n, a in zip(held.over_under, held.number, held.bet_amount)]).groupby('player_id').held.agg(', '.join).reset_index()
            predictions = predictions.merge(held, how='left', on='player_id')  # lines already bet on this player, e.g. U0.5 $7.44
            predictions['line_bet'] = [line_bet.get(k, 0.0) for k in zip(predictions['player_id'], predictions['over_under'], predictions['number'])]
            line_books = open_bets.groupby(['player_id', 'over_under', 'number']).bet_book.agg(', '.join)
            predictions['line_books'] = [line_books.get(k, '') for k in zip(predictions['player_id'], predictions['over_under'], predictions['number'])]
        else:
            predictions = plays.assign(held=None, line_bet=0.0, line_books='')

        if predictions.empty:
            st.success('All bets placed for today!')
        else:
            # Display table — hide player_id, show what matters
            display_cols =['name', 'over_under', 'number', 'prob'] + [b for b in BOOKS if b in predictions.columns]
            # Add filter controls
            col_f1, col_f2 = st.columns(2)

            with col_f1:
                game_filter = st.selectbox('Game', ['All'] + games.game_label.tolist())
            filtered = predictions.copy()
            if game_filter != 'All':
                filtered = filtered[filtered['team'].isin(game_filter.split(' @ '))]
            with col_f2:
                team_filter = st.selectbox('Team', ['All'] + sorted(predictions['team'].unique().tolist()))
            prim = [b for b in PRIMARY if b in filtered.columns]
            book_cols = [b for b in BOOKS if b in filtered.columns]
            left = filtered[book_cols].mask(pd.DataFrame({b: filtered['line_books'].str.contains(b) for b in book_cols}))  # a partial's leftover goes to a book not bet yet on that line
            best_price = left[prim].max(axis=1)
            best_book = left[prim].fillna(-100000).idxmax(axis=1).where(best_price.notna())
            book_filter = st.selectbox('Book', ['All'] + prim + [b for b in SECONDARY if b in book_cols])  # rows where this book has the best price; an extra = its +EV lines that are not +EV at any primary book
            odds_range = st.slider('Odds Range', min_value=-1000, max_value=2000, value=(-200, 1000), step=50)
            if team_filter != 'All':
                injury_view.render([team_filter], run_date)
            elif game_filter != 'All':
                injury_view.render(game_filter.split(' @ '), run_date)
            else:
                injury_view.render(games.game_label.str.split(' @ ').explode().tolist(), run_date)
            if team_filter != 'All':
                filtered = filtered[filtered['team'] == team_filter]

            # Each row is priced at its best primary book; the Book filter keeps the rows where that is the chosen book
            filtered.insert(0, 'bet', False)
            filtered['page'] = [f'?name={quote(n)}&player={p}' for n, p in zip(filtered['name'], filtered['player_id'])]  # opens the Player tab on him in a new tab
            filtered['line'] = best_price
            filtered['book'] = best_book.fillna('None')
            if book_filter in SECONDARY:  # lines not +EV at any primary book, priced at the extra
                extra_only = left[book_filter].notna() & ~(filtered[[f'{PREFIX[b]}Amount' for b in prim]] > 0).any(axis=1)
                filtered = filtered[extra_only].assign(book=book_filter, line=filtered[book_filter])
            elif book_filter != 'All':
                filtered = filtered[filtered['book'] == book_filter]
            book_price, book_amt, book_ev = (pd.Series(float('nan'), index=filtered.index) for _ in range(3))
            for b in book_cols:
                at_book = filtered['book'] == b
                book_price = book_price.mask(at_book, filtered[b])
                book_amt = book_amt.mask(at_book, filtered['{}Amount'.format(PREFIX[b])])
                book_ev = book_ev.mask(at_book, filtered['{}EV'.format(PREFIX[b])])
            filtered['book_price'] = book_price
            filtered['wager'] = ((book_amt - filtered['line_bet']).clip(lower=0) / 0.25).round() * 0.25
            filtered['ev'] = book_ev
            filtered['price'] = float('nan')  # price actually taken; blank = the chosen book's line
            filtered['boost'] = 0.0  # profit boost %, e.g. 25 for a 25% boost
            filtered['free_bet'] = False
            filtered['partial'] = False  # ticked = keep the line in the table after saving
            filtered = filtered[filtered['book_price'].between(odds_range[0], odds_range[1])]  # the price the wager is sized on
            filtered = filtered[filtered['wager'] > 0]  # no price at a primary book (lines only the extras post) or a $0 Kelly wager

            if filtered.empty:
                st.success('No open bets with a positive wager (filters applied).')
            else:
                # Inline editing inside a form: ticks and wagers rerun nothing until Save
                with st.form('bet_form', border=False):
                    ev_config = {col: st.column_config.NumberColumn(col, format='percent') for col in filtered.columns if col.endswith('EV')}
                    ev_config.update({col: st.column_config.NumberColumn(col, format='dollar') for col in filtered.columns if col.endswith('Amount')})
                    edited = st.data_editor(
                        filtered.style.set_properties(subset=['page'], color='#FAFAFA' if st.context.theme.type == 'dark' else '#31333F'),  # player names as plain text, still clickable
                        column_order=['bet', 'page', 'team', 'over_under', 'number', 'held', 'model_line', 'line', 'wager', 'partial', 'ev',
                                      'book', 'price', 'boost', 'free_bet'],  # everything else stays in the frame, hidden
                        disabled=['page', 'name', 'team', 'over_under', 'number', 'held', 'model_line', 'book_price', 'line', 'ev'],
                        column_config={
                            'bet': st.column_config.CheckboxColumn('Bet?'),
                            'page': st.column_config.LinkColumn('Player', display_text=r'name=([^&]*)', help='Opens his player page in a new tab'),
                            'over_under': st.column_config.TextColumn('O/U'),
                            'number': st.column_config.NumberColumn('Line', format='%.1f'),
                            'held': st.column_config.TextColumn('Held', help='Lines already bet on this player today, with the amount across all books'),
                            'model_line': st.column_config.NumberColumn('Model', format='%d'),
                            'line': st.column_config.NumberColumn('Best', format='%d', help='Best price across Novig, FanDuel and BetMGM, leaving out books already bet on this line'),
                            'ev': st.column_config.NumberColumn('EV', format='percent'),
                            'book': st.column_config.SelectboxColumn('Book', options=BOOKS + ['None']),
                            'price': st.column_config.NumberColumn('Price taken', help="Blank = the chosen book's line", format='%d', step=1),
                            'boost': st.column_config.NumberColumn('Boost %', min_value=0, max_value=100, step=5, format='%d%%',
                                                                   help='Profit boost; settlement applies it to the price taken. Leave Price taken at the '
                                                                        "book's price before the boost, or enter the boosted price and leave this at 0: not both"),
                            'free_bet': st.column_config.CheckboxColumn('Free bet'),
                            'wager': st.column_config.NumberColumn('Wager ($)', min_value=0.0, step=.25, format='$%.2f',
                                                                   help='Kelly at the Best price, less what is already bet on this line'),
                            'partial': st.column_config.CheckboxColumn('Partial', help='Keep this line in the table after saving, with the wager reduced by what is already bet. '
                                                                                       'Leave it off on the last bet and the line drops off. To close a line without betting more, save it with a $0 wager'),
                            **ev_config,
                        },
                        width = 'content',
                        hide_index=True,
                    )
                    submitted = st.form_submit_button('Save Bets', type='primary')
                with st.expander('All book prices'):
                    odds_cols = book_cols + [v['odds_col'] for v in BOOK_META.values() if v['odds_col'] in filtered.columns and v['odds_col'] not in book_cols]
                    beats = filtered['DraftKings'] > filtered[prim].max(axis=1)  # DraftKings better than the best primary price
                    novig_x = market.decimal(filtered['Novig'])  # Novig's payout multiple, stake included
                    st.dataframe(filtered[['name', 'over_under', 'number', 'model_line', 'Novig']].assign(**{'Novig x': novig_x})
                                 .join(filtered[odds_cols[1:]]).style
                                 .apply(lambda c: ['background-color: #9AE6B4' if c.name == 'DraftKings' and beats[i] else '' for i in c.index])
                                 .format('{:.0f}', subset=['model_line'] + odds_cols, na_rep='').format('{:.1f}', subset=['number'])
                                 .format('{:.2f}x', subset=['Novig x'], na_rep=''),
                                 hide_index=True, width='content')
                if submitted:
                    selected = edited[edited['bet'] == True]
                    placed = pd.read_sql('SELECT player_id, over_under, number, bet_book, final_line, bet_amount, COALESCE(boost, 0) AS boost, COALESCE(free_bet, 0) AS free_bet FROM bets '
                                         'WHERE date = ? AND user = ? AND bet_amount IS NOT NULL', etl.conn, params=[run_date, active_user])
                    same_bet = selected.reset_index().merge(placed, left_on=['player_id', 'over_under', 'number', 'book'],
                                                            right_on=['player_id', 'over_under', 'number', 'bet_book'], suffixes=('', '_old')).set_index('index')
                    if selected.empty:
                        st.warning('No bets selected.')
                    elif (selected['book'] == 'None').any():
                        st.error('Select a book for all checked bets.')
                    elif selected.apply(lambda r: pd.isna(r['price']) and pd.isna(r.get(r['book'])), axis=1).any():
                        st.error("Enter the price taken where the chosen book has no line.")
                    elif (same_bet['free_bet'].fillna(False).astype(int) != same_bet['free_bet_old'])[same_bet['wager'] > 0].any():
                        st.error("A free bet and a cash bet on the same line at the same book can't be combined into one row.")
                    else:
                        bet_date = run_date
                        save_df = pd.DataFrame({
                            'player_id': selected['player_id'].values,
                            'date': bet_date,
                            'market': MODEL_NAME,
                            'over_under': selected['over_under'].values,
                            'number': selected['number'].values,
                            'bet_book': selected['book'].values,
                            'final_line': selected.apply(lambda r: r['price'] if pd.notna(r['price']) else r.get(r['book']), axis=1).values,
                            'bet_amount': selected['wager'].values,
                            'user': active_user,
                            'boost': (selected['boost'].fillna(0) / 100).values,
                            'free_bet': selected['free_bet'].fillna(False).astype(int).values,
                        }, index=selected.index)
                        for i, old in same_bet.iterrows():  # bets holds one row per line and book: stakes add, price = what pays the same in total (as in the Pikkit reconcile)
                            new = save_df.loc[i]
                            if new.bet_amount > 0:
                                total = old.bet_amount + new.bet_amount
                                win = (old.bet_amount * (market.decimal(old.final_line) - 1) * (1 + old.boost_old)
                                       + new.bet_amount * (market.decimal(new.final_line) - 1) * (1 + new.boost))
                                save_df.loc[i, ['final_line', 'bet_amount', 'boost']] = [pikkit.american(1 + win / total), round(total, 2), 0.0]
                        save_df = save_df[(selected['wager'] > 0) | (selected['line_bet'] == 0)]  # $0 on a line already bet only closes it
                        etl.insert_data(save_df, 'bets')
                        keys = list(zip(selected['player_id'], selected['over_under'], selected['number'].astype(float)))
                        still_open = (partial_keys - set(keys)) | {k for k, p in zip(keys, selected['partial']) if p}
                        os.makedirs(PARTIAL_DIR, exist_ok=True)
                        pd.DataFrame(sorted(still_open), columns=['player_id', 'over_under', 'number']).to_parquet(partial_path, index=False)
                        load_current_plays.clear()
                        create_todays_bets.clear()
                        load_bankroll.clear()
                        st.session_state['saved_msg'] = 'Saved {} bet{}'.format(len(save_df), '' if len(save_df) == 1 else 's')
                        st.rerun()


@st.fragment
def special_markets(games):
    '''Game leader, make-X, combined / either and H2H calculators for one game. A fragment, like bets_section.'''
    st.divider()
    st.header('Odds Kelly Calculator')
    col1, col2, col3, col4 = st.columns(4)
    pred_val = col1.number_input('Predicted Odds', value=100)
    market_val = col2.number_input('Market Odds', value=100.0, format='%g',
                                   help='American odds, or a payout multiple with the stake included (Novig: 2.4 = +140)')
    if 1 < market_val < 100:  # a multiple, not American odds
        market_val = (market_val - 1) * 100 if market_val >= 2 else -100 / (market_val - 1)
        col2.caption(f'= {market_val:+.0f}')

    if pred_val and market_val:
        ev = od.ev(pred_val, market_val)
        bet = od.kellyCrit(pred_val, market_val)
        col3.metric('EV', '{:.1%}'.format(ev))
        col4.metric('Bet Amount', '${:.2f}'.format(bet))

    ## special markets
    st.divider()
    st.header('Special Markets')
    game_filter = st.selectbox('Select Game', ['All'] + games.game_label.tolist())
    all_preds = get_preds(MODEL_NAME, run_date, pivot = True)
    if all_preds.empty:
        st.info('No predictions for {}.'.format(run_date))
        return
    special_market = all_preds[all_preds['team'].isin(game_filter.split(' @ '))]

    if game_filter != 'All':
        excluded = st.multiselect('Exclude players', sorted(special_market['name'].unique()),
                                  help="Use for players who are out (or voided by the book). Leaving out a player who will play "
                                       "overstates everyone else's chances.")
        gl, makeX = run_game_leaders(game_filter, special_market[~special_market['name'].isin(excluded)])
        col1, col2 = st.columns(2)
        col1.subheader('Game Leader')
        col1.dataframe(gl.style.format({'Win Rate': '{:.1%}'}))

        col2.subheader('Make X Threes')
        col2.dataframe(makeX.style.format({'Prob': '{:.1%}'}))

        st.subheader('Combined / Either / Both')
        nums = sorted(c for c in special_market.columns if isinstance(c, (int, float)))
        pool = special_market[~special_market['name'].isin(excluded)].copy()
        pmfs = pool[nums].fillna(0)
        pool['exp'] = (pmfs * nums).sum(axis=1) / pmfs.sum(axis=1)
        pool = pool.nlargest(8, 'exp').set_index('player_id')  # the 8 highest expected makes in the game
        label = lambda pid: '{} ({}, {:.1f})'.format(pool.loc[pid, 'name'], pool.loc[pid, 'team'], pool.loc[pid, 'exp'])
        if len(pool) < 2:
            st.info('Fewer than two predicted players in this game.')
        else:
            c1, c2, c3 = st.columns(3)
            pa = c1.selectbox('Player A', pool.index.tolist(), index=0, format_func=label, key='combo_a')
            pb = c2.selectbox('Player B', pool.index.tolist(), index=1, format_func=label, key='combo_b')
            mode = c3.radio('Market', ['Combined', 'Either', 'Both'], horizontal=True, key='combo_mode')
            if pa == pb:
                st.warning('Pick two different players.')
            else:
                thresholds = {'Combined': range(5, 10), 'Either': range(3, 8), 'Both': range(2, 7)}[mode]
                combo = od.combo_threes(pool.loc[pa, nums].fillna(0).values, pool.loc[pb, nums].fillna(0).values,
                                        thresholds, mode=mode.lower())
                exp_a, exp_b = pool.loc[pa, 'exp'], pool.loc[pb, 'exp']
                exp_total = exp_a + exp_b
                if mode == 'Combined':
                    combo['vs expected'] = ['above' if int(m[:-1]) > exp_total else 'at or below' for m in combo.Makes]
                elif mode == 'Both':
                    combo['vs expected'] = ['above both' if int(m[:-1]) > max(exp_a, exp_b) else
                                            'at or below both' if int(m[:-1]) <= min(exp_a, exp_b) else 'mixed' for m in combo.Makes]
                st.dataframe(combo.drop(columns='Prob').style.format({'Fair odds': '{:+d}'}), hide_index=True, width='content')
                if mode == 'Either':
                    st.caption('Either = at least one of the two makes that many. Fair odds with the two players independent. '
                               f'Expected makes: {exp_a:.1f} and {exp_b:.1f}.')
                elif mode == 'Both':
                    st.caption('Both = each of the two makes at least that many. Fair odds with the two players independent. '
                               f'Expected makes: {exp_a:.1f} and {exp_b:.1f}. The model\'s distributions run narrow, so a count above '
                               'both players\' expected makes comes out too long (safe side), at or below both too short (distrust those), '
                               'and mixed rows partly offset.')
                else:
                    st.caption('Combined = the two players\' makes added together. Fair odds with the two players independent. '
                               'Expected combined makes: {:.1f}. The model\'s distributions run narrow, so prices above the expected total '
                               'come out too long (safe side) and prices at or below it too short (distrust those).'.format(exp_total))

        st.subheader('H2H')
        if len(pool) >= 2:
            col1, col2 = st.columns(2)
            fav = col1.selectbox('Favorite', pool.index.tolist(), index=0, format_func=label, key='h2h_fav')
            udog = col2.selectbox('Underdog', pool.index.tolist(), index=1, format_func=label, key='h2h_udog')
            spread = st.number_input('Spread', value=0.5,step=1.0)
            ovrLine = st.number_input('Over/Under Line', value=5.5,step=1.0)
            if fav == udog:
                st.warning('Pick two different players.')
            elif st.button('Calculate H2H'):
                result = od.h2h(special_market, pool.loc[fav, 'name'], pool.loc[udog, 'name'], spread, ovrLine)
                st.dataframe(result)
    else:
        st.caption('Pick a game to see Game Leader, Combined / Either / Both and H2H.')






# ── Tabs: Bets, Parlays, Player, Tracking, Query. Each tab is a fragment: a widget in one tab reruns only that tab. ──
bets_tab, parlays_tab, player_tab, tracking_tab, query_tab = st.tabs(['Bets', 'Parlays', 'Player', 'Tracking', 'Query'],
                                                                     default='Player' if 'player' in st.query_params else None)  # a player link from the Bets table
with player_tab:
    player_view.render(run_date, active_user, SEASON_START)
with tracking_tab:
    tracking_view.render(active_user, START_BANKROLL, KEEP_SHARE, SEASON_START)
with query_tab:
    query_view.render()

with bets_tab:
    st.title('Bets to Place')
    if 'saved_msg' in st.session_state:
        st.toast(st.session_state.pop('saved_msg'))
    # ── Display predictions and bet recording form ──
    if test_mode:
        plays = create_todays_bets(MODEL_NAME,date=str(test_date), test=True,bankroll=bankroll)
    else:
        plays = create_todays_bets(MODEL_NAME,bankroll=bankroll)

    games = pd.read_sql("""
        SELECT t.game_id, GROUP_CONCAT(teamAbrv) as teams,
               MAX(CASE WHEN t.home = 0 THEN tms.teamAbrv END) || ' @ ' ||
               MAX(CASE WHEN t.home = 1 THEN tms.teamAbrv END) AS game_label
        FROM teamLog t
        LEFT JOIN teams tms USING (team_id)
        WHERE t.game_date = ?
        GROUP BY t.game_id
    """, etl.conn, params=[run_date])
    bets_section(plays, games)
    special_markets(games)

with parlays_tab:
    parlay_view.render(plays, games, get_preds(MODEL_NAME, run_date, pivot=True), od, active_user, run_date, PRIMARY + ['DraftKings'])  # no Fanatics for now: limited stakes
