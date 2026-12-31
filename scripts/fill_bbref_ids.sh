#!/usr/bin/env bash
# Add bbref_player_id to the committed player crosswalks (`--fill-bbref`, offline), publish them to the
# nba_crosswalk release and commit them. Every other column stays as committed. The nightly build
# (scripts/cron_crosswalks.sh) adds the column by itself: this is for past seasons, and again after
# python/nba_data_build/data/nba_bbref_player_ids.csv is refreshed.
#
#   bash scripts/fill_bbref_ids.sh -s 2002 -e 2026        # from daily_nba.yml: only = player_ids
set -uo pipefail
cd "$(dirname "$0")/.." || exit 1
START="" END=""
while getopts s:e: flag; do
  case "$flag" in s) START=$OPTARG;; e) END=$OPTARG;; *) echo "usage: $0 -s YYYY [-e YYYY]" >&2; exit 2;; esac
done
[ -n "$START" ] || { echo "usage: $0 -s YYYY [-e YYYY]" >&2; exit 2; }
END=${END:-$START}
[[ "$START" =~ ^[0-9]{4}$ && "$END" =~ ^[0-9]{4}$ ]] || exit 2
(( 10#$END >= 10#$START )) || exit 2
export PYTHONUNBUFFERED=1 PYTHONIOENCODING=utf-8

(cd python && uv run python -m nba_data_build --dataset player_crosswalk -s "$START" -e "$END" \
   --fill-bbref --base ../nba --publish) || {
     rc=$?
     echo "::error ::player ID publication incomplete, no commit or push. Retry $START-$END."
     exit "$rc"
   }

git add -- nba/crosswalk/parquet/nba_player_crosswalk_*.parquet nba/crosswalk/nba_player_crosswalk_in_data_repo.csv
if git diff --cached --quiet; then echo "crosswalks unchanged"; exit 0; fi
git -c user.name="Github Action" -c user.email="action@github.com" \
  commit -q -m "NBA Data Updated (Start: $START End: $END)" || { echo "::error ::commit failed"; exit 1; }
for _ in 1 2 3; do   # another job may push meanwhile; rebase --merge (parquet blobs)
  git push -q origin HEAD && { echo "pushed player crosswalks $START-$END"; exit 0; }
  git fetch -q origin main || { echo "::error ::could not fetch main"; exit 1; }
  git -c user.name="Github Action" -c user.email="action@github.com" rebase -q --merge origin/main \
    || { git rebase --abort 2>/dev/null; echo "::error ::cannot rebase onto origin/main"; exit 1; }
done
echo "::error ::push rejected 3 times"
exit 1
