'''
One-off: rebuild predictions with player_id TEXT, matching every other player_id column (players, plyrLogs, bets, ...).
Same columns and primary key; values are unchanged except player_id's storage type. Runs in one transaction and
rolls back if any player_id isn't a clean integer, a row count differs, or any row changed.
Usage (back up the DB first, per CLAUDE.md):
    python scripts/predictions_player_id_text.py --db <path to nba.db>
'''
import argparse
import sqlite3

ap = argparse.ArgumentParser()
ap.add_argument('--db', required=True)
db = ap.parse_args().db

con = sqlite3.connect(db, isolation_level=None)
cur = con.cursor()
cur.execute('BEGIN IMMEDIATE')
try:
    types = dict(cur.execute('SELECT typeof(player_id), count(*) FROM predictions GROUP BY 1').fetchall())
    print(f'before: {types}')
    if set(types) == {'text'}:
        raise SystemExit('predictions.player_id is already TEXT, nothing to do')
    bad = cur.execute("SELECT count(*) FROM predictions WHERE typeof(player_id) <> 'integer' AND CAST(CAST(player_id AS INTEGER) AS TEXT) <> player_id").fetchone()[0]
    if bad:
        raise SystemExit(f'{bad} player_id values are not clean integers; nothing changed')
    n = cur.execute('SELECT count(*) FROM predictions').fetchone()[0]

    cur.execute('''CREATE TABLE predictions_new (
player_id TEXT,
date TEXT,
market TEXT,
number FLOAT,
model_prob FLOAT,
PRIMARY KEY (player_id, date, number)
)''')
    cur.execute('''INSERT INTO predictions_new SELECT CAST(player_id AS TEXT), date, market, number, model_prob FROM predictions''')

    n_new = cur.execute('SELECT count(*) FROM predictions_new').fetchone()[0]
    diff = cur.execute('''SELECT count(*) FROM (
        SELECT CAST(player_id AS TEXT), date, market, number, model_prob FROM predictions
        EXCEPT SELECT player_id, date, market, number, model_prob FROM predictions_new)''').fetchone()[0]
    if n_new != n or diff:
        raise SystemExit(f'rows {n} -> {n_new}, {diff} rows differ; nothing changed')

    cur.execute('DROP TABLE predictions')
    cur.execute('ALTER TABLE predictions_new RENAME TO predictions')
    print(f'after: {dict(cur.execute("SELECT typeof(player_id), count(*) FROM predictions GROUP BY 1").fetchall())}, {n:,} rows, 0 changed')
    cur.execute('COMMIT')
except BaseException:
    cur.execute('ROLLBACK')
    raise
