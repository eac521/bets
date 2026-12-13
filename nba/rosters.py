'''Roster changes: trades, signings, waivers (replaces Notebooks/roster_changes.ipynb).

    python -m nba.rosters --player NAME (or --player-id ID) --team ABBR --date YYYY-MM-DD [--apply]

--date is the player's first game with the new team; omit --team for a waiver or release.
Preview only unless --apply. On apply:
  - snapshots the DB to nba_before_roster_change.db next to it (overwritten each run),
  - in one transaction: deletes the player's unplayed (min IS NULL) old-team plyrLogs rows from --date on, closes the
    old rosters entry (endDate = day before --date), opens the new one, and adds plyrLogs placeholder rows for the new
    team's teamLog games from max(--date, today) on; rolls back if the player's played old-team game count changes,
  - after commit, re-pulls the player's box scores for new-team games between --date and yesterday (fill_missing checks
    whole games, so it never sees one player missing from a game that has box scores).
Undo: with the app and scheduled jobs stopped, copy nba_before_roster_change.db over nba.db.
'''
import argparse
import datetime as dt
import logging
import os
import sqlite3

from .constants import _BASE_DIR

logger = logging.getLogger(__name__)


def roster_change(changes, apply=False, today=None):
    '''Preview (default) or apply roster changes.
    Inputs: changes, list of dicts with 'name' or 'player_id', 'team' (abbreviation, None for a waiver), 'date'
            (YYYY-MM-DD, first game with the new team); apply; today (YYYY-MM-DD, for testing)
    Output: list of plan dicts (one per change); raises ValueError if any change can't be resolved or is blocked
    '''
    db_path = os.environ.get('NBA_DB_PATH', os.path.join(_BASE_DIR, 'data', 'database', 'nba.db'))
    today = today or dt.date.today().isoformat()
    conn = sqlite3.connect(db_path, isolation_level=None)
    print(f'database: {db_path}')
    abbr = dict(conn.execute('SELECT team_id, teamAbrv FROM teams').fetchall())
    team_ids = {v: k for k, v in abbr.items()}

    plans, problems = [], []
    for ch in changes:
        # player: by id, or by exact (case-insensitive) name; anything else stops with the candidates
        if ch.get('player_id') is not None:
            found = conn.execute('SELECT player_id, name FROM players WHERE player_id = ?', (str(ch['player_id']),)).fetchall()
        else:
            found = conn.execute('SELECT player_id, name FROM players WHERE name = ? COLLATE NOCASE', (ch['name'],)).fetchall()
            if not found:
                found = conn.execute("SELECT player_id, name FROM players WHERE name LIKE ? ORDER BY name",
                                     (f"%{ch['name']}%",)).fetchall()
                cands = '; '.join(f'{n} ({pid})' for pid, n in found) or 'none'
                problems.append(f"{ch['name']}: no exact name match. Candidates: {cands}")
                continue
        label = ch.get('name') or ch.get('player_id')
        if len(found) != 1:
            cands = '; '.join(f'{n} ({pid})' for pid, n in found) or 'none'
            problems.append(f'{label}: {len(found)} players match ({cands}); use --player-id')
            continue
        pid, name = found[0]
        date = ch['date']
        new_team = ch.get('team').upper() if ch.get('team') else None
        new_id = team_ids.get(new_team) if new_team else None
        if new_team and new_id is None:
            problems.append(f'{name}: unknown team abbreviation {new_team}')
            continue
        open_rows = conn.execute('SELECT teamId, seasonYear, startDate FROM rosters WHERE playerId = ? AND endDate IS NULL',
                                 (pid,)).fetchall()
        if len(open_rows) > 1:
            problems.append(f'{name}: {len(open_rows)} open roster entries ({open_rows}); fix rosters first')
            continue
        old_id = open_rows[0][0] if open_rows else None
        if old_id is None and new_id is None:
            problems.append(f'{name}: no open roster entry and no new team; nothing to do')
            continue
        if old_id is not None and old_id == new_id:
            problems.append(f'{name}: already on {new_team}')
            continue
        d = dt.date.fromisoformat(date)
        y = d.year if d.month >= 10 else d.year - 1
        plan = {'player_id': pid, 'name': name, 'old_team_id': old_id, 'old_team': abbr.get(old_id), 'new_team_id': new_id,
                'new_team': new_team, 'date': date, 'end': (d - dt.timedelta(days=1)).isoformat(),
                'season': f'{y}-{(y + 1) % 100:02d}'}
        plan['played_old_after'] = conn.execute(
            'SELECT COUNT(*) FROM plyrLogs WHERE player_id = ? AND team_id = ? AND game_date >= ? AND min IS NOT NULL',
            (pid, old_id, date)).fetchone()[0]
        plan['delete'] = conn.execute(
            'SELECT game_id, game_date FROM plyrLogs WHERE player_id = ? AND team_id = ? AND game_date >= ? AND min IS NULL '
            'ORDER BY game_date', (pid, old_id, date)).fetchall()
        plan['add'] = conn.execute(
            'SELECT game_id, game_date FROM teamLog t WHERE team_id = ? AND game_date >= ? '
            'AND NOT EXISTS (SELECT 1 FROM plyrLogs p WHERE p.player_id = ? AND p.game_id = t.game_id '
            # an old-team placeholder for the same game (old vs new team) is deleted above, so it still needs adding
            'AND NOT (p.team_id IS ? AND p.min IS NULL AND p.game_date >= ?)) ORDER BY game_date',
            (new_id, max(date, today), pid, old_id, date)).fetchall()
        plan['repull'] = conn.execute(
            'SELECT game_id, game_date FROM teamLog WHERE team_id = ? AND game_date >= ? AND game_date < ? ORDER BY game_date',
            (new_id, date, today)).fetchall()
        if plan['played_old_after']:
            problems.append(f"{name}: {plan['played_old_after']} played game(s) for {plan['old_team']} on or after {date}; "
                            'the date is wrong')
        plans.append(plan)

    for p in plans:
        print(f"\n== {p['name']} (player_id {p['player_id']}): {p['old_team'] or 'no team'} -> {p['new_team'] or 'released'}"
              f", effective {p['date']}")
        print(f"plyrLogs rows to delete ({p['old_team']}, min IS NULL): {len(p['delete'])}")
        for gid, gdate in p['delete']:
            print(f'  - {gdate} {gid}')
        print(f"plyrLogs rows to add ({p['new_team']}): {len(p['add'])}")
        for gid, gdate in p['add']:
            print(f'  + {gdate} {gid}')
        if p['old_team_id'] is not None:
            print(f"rosters: close {p['old_team']} entry (endDate {p['end']})")
        if p['new_team_id'] is not None:
            print(f"rosters: open {p['new_team']} entry (seasonYear {p['season']}, startDate {p['date']})")
        if p['repull']:
            print(f"box scores to re-pull after apply: {', '.join(g for _, g in p['repull'])}")
    if problems:
        conn.close()
        raise ValueError('Not resolved, nothing written:\n' + '\n'.join(problems))
    if len({p['player_id'] for p in plans}) != len(plans):
        conn.close()
        raise ValueError('a player appears more than once; enter one change per player per run')
    if not apply:
        print('\nPreview only: rerun with --apply to write these changes.')
        conn.close()
        return plans

    snapshot = os.path.join(os.path.dirname(db_path), 'nba_before_roster_change.db')
    if os.path.exists(snapshot):
        os.remove(snapshot)
    conn.execute('VACUUM INTO ?', (snapshot,))
    print(f'\nsnapshot written: {snapshot} ({os.path.getsize(snapshot) / 1e6:,.0f} MB)')

    pcols = [c[1] for c in conn.execute('PRAGMA table_info(plyrLogs)')]
    played_q = 'SELECT COUNT(*) FROM plyrLogs WHERE player_id = ? AND team_id = ? AND min IS NOT NULL'
    conn.execute('BEGIN IMMEDIATE')
    try:
        before = [conn.execute(played_q, (p['player_id'], p['old_team_id'])).fetchone()[0] for p in plans]
        for p in plans:
            pid = p['player_id']
            if p['old_team_id'] is not None:
                conn.execute('DELETE FROM plyrLogs WHERE player_id = ? AND team_id = ? AND game_date >= ? AND min IS NULL',
                             (pid, p['old_team_id'], p['date']))
                conn.execute('UPDATE rosters SET endDate = ? WHERE teamId = ? AND playerId = ? AND endDate IS NULL',
                             (p['end'], p['old_team_id'], pid))
            if p['new_team_id'] is not None:
                conn.execute('INSERT OR REPLACE INTO rosters (teamId, seasonYear, playerId, startDate, endDate) '
                             'VALUES (?, ?, ?, ?, NULL)', (p['new_team_id'], p['season'], pid, p['date']))
                for gid, gdate in p['add']:
                    row = dict.fromkeys(pcols)
                    row.update({'player_id': pid, 'team_id': p['new_team_id'], 'game_id': gid, 'game_date': gdate})
                    conn.execute(f"INSERT OR IGNORE INTO plyrLogs ({','.join(pcols)}) VALUES ({','.join('?' * len(pcols))})",
                                 [row[c] for c in pcols])
        after = [conn.execute(played_q, (p['player_id'], p['old_team_id'])).fetchone()[0] for p in plans]
        if before != after:
            raise RuntimeError(f'played old-team game counts changed: before {before} after {after}')
        conn.execute('COMMIT')
    except Exception:
        conn.execute('ROLLBACK')
        conn.close()
        logger.exception('Roster change rolled back, nothing was saved')
        raise
    conn.close()
    print(f'Applied {len(plans)} change(s); played old-team game counts unchanged.')

    for p in [p for p in plans if p['repull']]:
        from .NBAetl import etl
        e = etl()
        gids = {gid for gid, _ in p['repull']}
        for gdate in sorted({g for _, g in p['repull']}):
            final = e.build_player_log(gdate)
            final = final[(final.player_id.astype(str) == p['player_id']) & final.game_id.astype(str).isin(gids)]
            if final.empty:
                print(f"{p['name']}: no box score row on {gdate} (did not play?)")
                continue
            e.insert_data(final, 'plyrLogs', verbose=False)
            print(f"{p['name']}: re-pulled box score for {gdate}")
    return plans


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description='Preview or apply a roster change (trade, signing, waiver).')
    who = parser.add_mutually_exclusive_group(required=True)
    who.add_argument('--player', help='player name, exact (case-insensitive)')
    who.add_argument('--player-id')
    parser.add_argument('--team', help='new team abbreviation; omit for a waiver or release')
    parser.add_argument('--date', required=True, help="YYYY-MM-DD, the player's first game with the new team")
    parser.add_argument('--apply', action='store_true', help='write the change (default is preview only)')
    args = parser.parse_args()
    logging.basicConfig(level=logging.INFO)
    try:
        roster_change([{'name': args.player, 'player_id': args.player_id, 'team': args.team, 'date': args.date}], apply=args.apply)
    except ValueError as err:
        raise SystemExit(str(err))
