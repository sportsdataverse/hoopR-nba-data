#!/usr/bin/env bash
# Droplet cron entry for the current-season NBA crosswalks (stages 11-13) -- their only
# automatic producer since 2026-10-11. stats.nba.com times out from GitHub-hosted runners,
# so daily_nba.yml skips the crosswalks (SDV_SKIP_CROSSWALKS=1) and this builds them
# OFFLINE (--from-archive): the committed ESPN schedule + game-roster parquet, joined to the
# droplet's hoopR-nba-stats-raw box-score archive (its daily_refresh cron runs at 08:00).
# The archive path adds the Fox team/player ids live (current season); Yahoo player ids stay null.
#
#   bash scripts/cron_crosswalks.sh [-s YYYY] [-n]    # -n = dry run into a temp tree, no commit
#
# Exit 0 without building when the season's ESPN game rosters do not exist yet (preseason).
set -uo pipefail
cd "$(dirname "$0")/.." || exit 1
echo "=== cron_crosswalks $(date -u +%FT%TZ)"
LG=nba; PREFIX=NBA
M=$((10#$(date +%m))); YR=$(date +%Y); [ "$M" -ge 10 ] && YR=$((YR + 1)); DRY=0   # END year: 2027 = 2026-27
while getopts s:n flag; do
  case "$flag" in s) YR=$OPTARG;; n) DRY=1;; *) echo "usage: $0 [-s YYYY] [-n]" >&2; exit 2;; esac
done
[[ "$YR" =~ ^[0-9]{4}$ ]] || exit 2
bad=
fail() { echo "::error ::$*${bad:+ [$bad]}"; echo "EXIT=1"; exit 1; }

# The git_pull sweep runs `pull --rebase --autostash` over every repo; holding its lock makes
# it skip a round instead of stashing this build's outputs. git children get 9>&- so a
# daemonized gc / credential cache cannot keep the lock after this exits.
if [ "$DRY" = 0 ]; then
exec 9>/tmp/git_pull_sdv.lock
flock -w 3600 9 || fail "git_pull sweep held its lock for 1h"
branch=$(git rev-parse --abbrev-ref HEAD)
if [ "$branch" != main ] || [ -n "$(git status --porcelain --untracked-files=no)" ]; then
  git status --short --untracked-files=no | head -20
  fail "checkout is on '$branch' or has tracked changes; refusing to build"
fi
git pull -q --ff-only 9>&- || fail "git pull --ff-only failed"
fi

[ -f "$LG/game_rosters/parquet/game_rosters_$YR.parquet" ] \
  || { echo "no ESPN game rosters for $YR yet; nothing to build"; echo "EXIT=0"; exit 0; }

base="../$LG"; mode=--publish
if [ "$DRY" = 1 ]; then
  base=$(mktemp -d) || fail "cannot create dry-run directory"
  trap 'rm -rf -- "$base"' EXIT
  mode=--dry-run
fi
export PYTHONUNBUFFERED=1 PYTHONIOENCODING=utf-8
# On a failed dataset, stop there but still commit the ones before it, already published (a
# dirty tree makes every later run refuse), then exit 1. The failed one's own outputs are
# restored first: a gate failure writes nothing, but a failed upload leaves a fresh parquet.
for ds in team_crosswalk schedule_crosswalk player_crosswalk; do
  (cd python && uv run --quiet python -m ${LG}_data_build --dataset "$ds" -s "$YR" -e "$YR" \
     --from-archive --archive-root "../$LG" --base "$base" "$mode") 9>&- && continue
  bad="$ds $YR failed"
  [ "$DRY" = 1 ] || for f in "$LG/crosswalk/parquet/${LG}_${ds}_$YR.parquet" \
      "$LG/crosswalk/${LG}_${ds}_in_data_repo.csv"; do   # restore, or drop a first-ever file
    if git ls-files --error-unmatch -- "$f" >/dev/null 2>&1; then
      git checkout -q -- "$f" 9>&- || fail "cannot restore $f; not committing"
    else
      rm -f -- "$f"
    fi
  done
  break
done
finish() { [ -z "$bad" ] || fail "$*"; echo "EXIT=0"; exit 0; }
[ "$DRY" = 1 ] && { echo "dry run: wrote $base/crosswalk, no commit"; finish "dry run"; }

# .rds is gitignored and unmatched/ stays local: commit the parquet + manifests only.
git add -- "$LG/crosswalk/parquet" "$LG"/crosswalk/*_in_data_repo.csv
git diff --cached --quiet && { echo "crosswalks unchanged"; finish "nothing else changed"; }
git commit -q -m "$PREFIX Data Updated (Start: $YR End: $YR)" 9>&- || fail "commit failed"
for _ in 1 2 3; do   # daily_nba.yml may push meanwhile; rebase --merge (parquet blobs)
  git push -q origin HEAD 9>&- && { echo "pushed $PREFIX $YR crosswalks"; finish "pushed the ones before it"; }
  git fetch -q origin main 9>&- || fail "could not fetch main"
  git rebase -q --merge origin/main 9>&- \
    || { git rebase --abort 2>/dev/null; fail "cannot rebase onto origin/main"; }
done
fail "push rejected 3 times"
