import pandas as pd

from betting import novig
from betting.funcs import ET

EVENTS = [{'id': 'oa1', 'commence_time': '2026-12-22T00:10:00Z', 'home_team': 'Charlotte Hornets', 'away_team': 'Philadelphia 76ers'}]
FEE = {'preGame': {'coefficient': '0.03'}, 'live': {'coefficient': '0.06'}}


def market(strike, over, under, qty=(50, 50), **kw):  # shapes from GET /v3/public/catalog/markets
    return {'eventId': 'nv1', 'marketType': 'THREE_POINTERS_MADE', 'strike': strike, 'status': 'OPEN', 'fee': FEE,
            'description': 'Tyrese Maxey {} THREE_POINTERS_MADE'.format(strike),
            'outcomes': [{'side': s, **({'bid': {'price': b, 'qty': q}} if b else {})} for s, b, q in [('OVER', over, qty[0]), ('UNDER', under, qty[1])]], **kw}


NV = {
    'events': [{'eventId': 'nv1', 'description': 'Philadelphia 76ers @ Charlotte Hornets', 'startsTs': 1797898200000}],
    'markets': [market('3.5', '0.38', '0.60', qty=(5000, 10000)),
                market('5.5', '0.10', None),                      # no Under bid: no Over price
                market('1.5', '0.70', '0.25', status='CLOSED'),   # not open
                market('2.5', '0.50', '0.45', eventId='other')],  # game not in the pull
}
TS = pd.Timestamp('2026-12-21 14:00', tz=ET)


def test_american_from_cost():
    assert novig.american(0.4) == 150
    assert novig.american(0.6) == -150


def test_snapshot_prices_take_the_other_sides_bid_plus_fee(monkeypatch):
    monkeypatch.setattr(novig, 'get', lambda path, params: NV[path])
    df = novig.snapshot(EVENTS, 'midday', TS)
    assert set(df.event_id) == {'oa1'} and set(df.book) == {'novig'} and set(df.market) == {'player_threes'}
    assert set(df.player_name) == {'Tyrese Maxey'}
    p = df.set_index(['line', 'side']).price
    assert set(p.index) == {(3.5, 'Over'), (3.5, 'Under'), (5.5, 'Under')}
    assert p[(3.5, 'Over')] == 146   # buy at 1 - .60 = .40, fee .03 * .4 * .6 = .0072 -> 1 / .4072 = 2.456x
    assert str(df.price.dtype) == 'Int64'
    a = df.set_index(['line', 'side']).avail_usd
    assert a[(3.5, 'Over')] == 40.72   # the Under bid's 10,000 contracts x 1 cent x .4072
    assert a[(3.5, 'Under')] == 31.35  # the Over bid's 5,000 contracts x 1 cent x (.62 + .03 * .62 * .38)


def test_snapshot_never_raises(monkeypatch):
    monkeypatch.setattr(novig, 'get', lambda *a: 1 / 0)
    assert novig.snapshot(EVENTS, 'midday', TS).empty
    assert novig.snapshot([], 'midday', TS).empty
