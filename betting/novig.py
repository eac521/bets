'''
Novig exchange prices straight from Novig's own API (docs.novig.com, v3), pulled next to The Odds API in every live
snapshot (funcs.odds.pull_snapshot) and saved in the same snapshot file, so playerLines / the app see one combined set.
The Odds API dropped Novig on Dec 21 2026; when this pull returns rows they replace the Odds API's Novig rows.

Uses Novig's public catalog (no key, no account; throttled per IP, cached 10 seconds).

Price = what you'd pay taking the best resting order, fee included: ask = 1 - the other side's best bid, cost per $1
of payout = ask + fee * ask * (1 - ask), American from the payout multiple 1 / cost (stake included, as the Novig app shows).
The fee coefficient is read from each market's preGame rate (0.03 for NBA props in Dec 2026).

avail_usd = dollars you can stake at that price, fee included: contracts resting on the other side's best bid x cost.
Novig contracts pay 1 cent each (docs.novig.com, orders), so qty 10,000 at a 0.40 cost is $40. Other books have no avail_usd.
'''
import logging

import pandas as pd
import requests

logger = logging.getLogger(__name__)

CATALOG = 'https://api.novig.com/v3/public/catalog/'
MARKET_TYPES = {'THREE_POINTERS_MADE': 'player_threes'}  # Novig marketType -> our market key (names from GET /v3/public/types/markets)
SIDES = {'OVER': 'Over', 'UNDER': 'Under'}


def get(path, params):
    '''Public catalog GET, following the `next` cursor until the last page. Output: list of items.'''
    items, params = [], dict(params, league='NBA', limit=5000)
    while True:
        r = requests.get(CATALOG + path, params=params, timeout=30)
        r.raise_for_status()
        page = r.json()
        items += page['items']
        if not page.get('next'):
            return items
        params['after'] = page['next']


def american(cost):
    dec = 1 / cost
    return round((dec - 1) * 100) if dec >= 2 else round(-100 / (dec - 1))


def snapshot(events, pull_sequence, snapshot_ts):
    '''
    Novig threes prices for the Odds API events being pulled, as parse_event rows (book 'novig') keyed to their event_id.
    Never raises: a failed Novig pull logs and returns no rows, and the Odds API rows are saved as before.
    Inputs: Odds API event dicts, pull label, snapshot time (tz-aware ET)
    Output: DataFrame
    '''
    if not events:
        return pd.DataFrame()
    try:
        start = min(pd.Timestamp(e['commence_time']) for e in events) - pd.Timedelta(hours=1)
        nv_events = get('events', {'startsAfter': int(start.timestamp() * 1000)})
        # Odds API game -> Novig event: same tip (within 15 minutes) and the home team's nickname in Novig's description
        match = {}
        for e in events:
            tip = pd.Timestamp(e['commence_time'])
            hit = [n for n in nv_events if abs(pd.Timestamp(n['startsTs'], unit='ms', tz='UTC') - tip) <= pd.Timedelta(minutes=15)
                   and e.get('home_team', '').split()[-1].lower() in n['description'].lower()]
            if hit:
                match[hit[0]['eventId']] = e
        markets = get('markets', {'marketType': ','.join(MARKET_TYPES), 'eventStatus': 'OPEN_PREGAME'})
        rows = []
        for m in markets:
            e = match.get(m['eventId'])
            bids = {o['side']: float(o['bid']['price']) for o in m.get('outcomes', []) if o.get('bid')}
            qty = {o['side']: o['bid'].get('qty') for o in m.get('outcomes', []) if o.get('bid')}  # contracts resting at the best bid
            # the public catalog names the player only in the description: 'Tyrese Maxey 3.5 THREE_POINTERS_MADE'
            player, tail, _ = m['description'].rpartition(' {} {}'.format(m.get('strike'), m['marketType']))
            if e is None or not tail or m['status'] != 'OPEN':
                continue
            commence = pd.Timestamp(e['commence_time']).tz_convert(snapshot_ts.tz)
            fee = float((m['fee'].get('preGame') or {}).get('coefficient', 0))
            for o in m.get('outcomes', []):
                other = [s for s in bids if s != o['side']]  # taking this side = buying at 1 - the other side's best bid
                if o['side'] not in SIDES or not other:
                    continue
                ask = 1 - bids[other[0]]
                cost = ask + fee * ask * (1 - ask)
                contracts = qty[other[0]]
                rows.append({'event_id': e['id'], 'game_date': commence.strftime('%Y-%m-%d'), 'commence_time_et': commence.tz_localize(None),
                             'home_team': e.get('home_team'), 'away_team': e.get('away_team'),
                             'pull_sequence': pull_sequence, 'snapshot_ts': snapshot_ts.tz_localize(None),
                             'book': 'novig', 'market': MARKET_TYPES[m['marketType']], 'player_name': player,
                             'side': SIDES[o['side']], 'line': float(m['strike']),
                             'price': american(cost), 'last_update': snapshot_ts.tz_localize(None),
                             'avail_usd': float('nan') if contracts is None else round(contracts * .01 * cost, 2)})
        df = pd.DataFrame(rows)
        if not df.empty:
            df['price'] = df['price'].astype('Int64')
            df['is_stale'] = False
        logger.info('Novig API: {} of {} games matched, {:,} rows'.format(len(match), len(events), len(df)))
        return df
    except Exception:
        logger.exception('Novig API pull failed; keeping the Odds API rows')
        return pd.DataFrame()
