#!/bin/zsh
set -o pipefail
DB=/Users/ericcoxon/code/bets/nba/data/database/nba.db
LOCAL=/Users/ericcoxon/code/bets/nba/data/database/nba.sql.gz
DEST=/Users/ericcoxon/Dropbox/backups/database
# one file, overwritten nightly; Dropbox version history keeps the older copies
# dump and check locally first so a failed dump never replaces the last good backup, then copy into Dropbox
# cp, not mv: macOS refuses a rename over an existing file in the Dropbox folder (Dec 24 2026)
{ /usr/bin/sqlite3 "$DB" .dump | /usr/bin/gzip > "$LOCAL.tmp" && /usr/bin/gzip -t "$LOCAL.tmp" && mv "$LOCAL.tmp" "$LOCAL" && cp "$LOCAL" "$DEST/nba.sql.gz"; } || { echo "backup FAILED $(date)" >&2; exit 1; }
echo "backup completed $(date)"
