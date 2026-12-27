#!/bin/bash
# Compile hoopR-nba-data datasets, per season (Python-first cutover).
#
# The 13 raw-derived datasets are built by `nba_data_build` (parity-validated
# port of espn_nba_01..10). Build order matters: shots project the built pbp
# parquet; schedules stamp flags from the built pbp/team_box/player_box
# parquets; player_season_stats reads the built player_box for identity.
# NBA has a draft dataset (MBB does not). All three crosswalks (nba_11-13)
# build in Python; `-l R` still runs their .R originals (see PY_CROSSWALKS).
# `.rds` is written natively by io.write_dataset in the same pass as the
# parquet, so there is no separate serialize step.
#
# Usage: bash scripts/daily_nba_data_processor.sh -s 2026 -e 2026 [-l python|R|team_box|draft|derived]
#
# Three partial modes for past seasons. All publish, and all leave every other dataset alone:
#   -l team_box  rebuilds team_box from the raw repo, with the pbp in the committed tree
#   -l draft     rebuilds draft from the raw repo
#   -l derived   builds percentiles from the committed tree
set -uo pipefail

# -l selects the language for the raw-derived datasets. Python is the
# production default; `-l R` is the rollback path that used to live in a
# separate daily_nba_R_processor.sh. One script, so the two paths cannot drift
# in season handling, logging or the load-bearing commit format.
# The R path does not compute the second-chance columns (pbp possession_number ..
# sc_play_pts, team_box sc_* / opp_sc_*, player_box sc_*; added in Python for
# ACC-2026-0080), so a `-l R` run ships those datasets without them.
while getopts s:e:l: flag; do
  case "${flag}" in
    s) START_YEAR=${OPTARG};;
    e) END_YEAR=${OPTARG};;
    l) LANG_MODE=${OPTARG};;
    *) echo "usage: $0 -s <start> [-e <end>] [-l python|R|team_box|draft|derived]" >&2; exit 2;;
  esac
done
START_YEAR=${START_YEAR:-}
END_YEAR=${END_YEAR:-$START_YEAR}
LANG_MODE=${LANG_MODE:-python}
if [ -z "$START_YEAR" ]; then
  echo "usage: $0 -s <start_year> [-e <end_year>] [-l python|R|team_box|draft|derived]" >&2
  exit 1
fi
case "$LANG_MODE" in
  python|R) ;;
  team_box|draft) SDV_PUBLISH_DERIVED=0;;
  # Somebody asked for these by name, so they build whatever SDV_PUBLISH_DERIVED says.
  derived) SDV_PUBLISH_DERIVED=1;;
  *) echo "::error ::unknown -l '$LANG_MODE' (expected python, R, team_box, draft or derived)" >&2; exit 2;;
esac

# CI has no local hoopR-nba-raw checkout -- read raw over HTTP (the reason the
# python builders are dual-mode Path|str). Override with HOOPR_NBA_RAW_ROOT.
RAW_ROOT="${HOOPR_NBA_RAW_ROOT:-https://raw.githubusercontent.com/sportsdataverse/hoopR-nba-raw/main}"

# Scrape-log conventions: unbuffered + utf-8 so nba_data_build's timestamped
# log lines land in the Actions console AND the tee'd season logfile live.
export PYTHONUNBUFFERED=1
export PYTHONIOENCODING=utf-8

# The crosswalk builders' stats.nba.com / stats.wnba.com fetches raise on a
# refused or throttled request (sportsdataverse-py #522) instead of emitting
# null ids, and sdv-py retries nothing by default. Retry transient throttles
# first: 3 retries, linear backoff 5s/10s/15s. Override either from the env.
export SDV_PY_NBA_STATS_RETRIES="${SDV_PY_NBA_STATS_RETRIES:-3}"
export SDV_PY_NBA_STATS_BACKOFF="${SDV_PY_NBA_STATS_BACKOFF:-5}"

# Dependency order: pbp/team_box/player_box first (schedules reads their
# game-id sets; shots read the pbp parquet), then the rest. rosters come after game_rosters:
# a season whose team pages were captured later is built from them.
PY_DATASETS=(
    pbp
    team_box
    player_box
    player_core
    schedules
    shots
    player_season_stats
    team_season_stats
    standings
    game_rosters
    rosters
    officials
    draft
)
# The `-l R` rollback path. R has no counterpart for player_core, schedules or
# shots (espn_nba_01 writes the schedules + shots subsets inline) -- hence the
# gaps, which are deliberate. Draft (08) is annual cadence but cheap to re-run,
# and stays last to match the python dataset order.
R_DATASETS=(
    R/espn_nba_01_pbp_creation.R
    R/espn_nba_02_team_box_creation.R
    R/espn_nba_03_player_box_creation.R
    R/espn_nba_04_rosters_creation.R
    R/espn_nba_05_player_season_stats_creation.R
    R/espn_nba_06_team_season_stats_creation.R
    R/espn_nba_07_standings_creation.R
    R/espn_nba_09_game_rosters_creation.R
    R/espn_nba_10_officials_creation.R
    R/espn_nba_08_draft_creation.R
)
# Crosswalks (stages 11-13). All three now build in Python. 11 (team) and 13
# (player) were held back until sdv-py grew `fox_nba_teams` and populated
# `nba_team_abbreviation` from leaguegamelog (sdv-py #349); both then re-ran
# live-parity-clean against the R goldens in nba/crosswalk/parquet/:
#
#   team    30 rows, 30/30 on every one of the 21 columns; fox_team_id +
#           fox_team_name + nba_team_abbreviation populated 30/30.
#   player  548 live / 544 R, 536 joined, 529/536 (98.69%) on nba_player_id,
#           match_method and espn_team_id. The 7 are mid-season ESPN team
#           moves (Dort, Nembhard, Risacher, Broome, Caldwell-Pope, Tonje,
#           Jemison) whose ESPN team id moved after the golden was cut, so
#           the (team, name) key misses -- provider drift, not a port defect.
#
# `-l R` still runs ALL THREE R scripts unchanged (design D20 rollback).
PY_CROSSWALKS=(
    team_crosswalk
    schedule_crosswalk
    player_crosswalk
)
R_CROSSWALKS=(
    R/nba_11_team_crosswalk_creation.R
    R/nba_12_schedule_crosswalk_creation.R
    R/nba_13_player_crosswalk_creation.R
)
# stats.nba.com times out from GitHub runners: daily_nba.yml sets SDV_SKIP_CROSSWALKS=1 and the
# droplet builds them from the stats archive instead (scripts/cron_crosswalks.sh, 2026-10-11).
[ "${SDV_SKIP_CROSSWALKS:-0}" = "1" ] && { PY_CROSSWALKS=(); R_CROSSWALKS=(); }

# Derived dataset (ACC-2026-0365) and what it reads out of THIS run's tree. The daily workflow sets
# SDV_PUBLISH_DERIVED to "1" unless the repo variable of that name is "0".
PY_DERIVED=(
    percentiles
)
declare -A DERIVED_DEPENDS_ON=(
    [percentiles]="team_box schedules"
)
# First season (nba_data_build.config.FIRST_SEASON): an older one is not a failure.
declare -A DERIVED_FIRST_SEASON=(
    [percentiles]=1994
)

# The partial modes build no crosswalk, and -l team_box and -l draft only the one dataset they name.
case "$LANG_MODE" in
  team_box|draft) PY_DATASETS=("$LANG_MODE"); PY_CROSSWALKS=();;
  derived) PY_DATASETS=(); PY_CROSSWALKS=();;
esac

mkdir -p logs
ANY_FAILED=0

# Commit + push, surviving a remote that moved while the build was running.
#
# The previous form pulled BEFORE staging, which can only ever abort: the build
# has just rewritten the tracked parquet/csv files, so `git pull` refuses with
# "Your local changes would be overwritten by merge". It then committed anyway,
# pushed into a non-fast-forward rejection, and swallowed all of it -- a GREEN
# job that published nothing. Observed on hoopR-nba-data run 32204419012
# (2026-08-19), and on wehoop-wnba-data runs 32192069433 + 32192069566.
#
# Order matters: stage and commit FIRST so the tree is clean, and only then
# reconcile with origin. `rebase --merge` rather than `pull --rebase` because
# git's default am backend base64-encodes every parquet blob it replays.
sdv_commit_push() {
  local msg="$1"; shift
  # Rotate any tracked *.log over 50 MiB before staging: GitHub's pre-receive hook rejects a
  # push carrying a blob over 100 MiB, and every later push then carries it too (2026-09-30,
  # cfb_player_stats_logfile_2026.log at 105 MB). A no-op where the droplet helper is absent.
  [ -x "${SDV_ROTATE_LOGS:-/mnt/sdv_repos/bin/rotate_tracked_logs.sh}" ] && "${SDV_ROTATE_LOGS:-/mnt/sdv_repos/bin/rotate_tracked_logs.sh}" -- "$@"
  git add -- "$@" >/dev/null 2>&1 || true
  if git diff --cached --quiet; then
    echo "nothing to commit for: $msg"
    return 0
  fi
  git commit -m "$msg" >/dev/null || { echo "::warning ::commit failed: $msg"; return 1; }
  local attempt
  for attempt in 1 2 3; do
    if git push origin HEAD >/dev/null 2>&1; then
      echo "pushed: $msg (attempt $attempt)"
      return 0
    fi
    echo "push rejected (attempt $attempt); syncing with origin"
    git fetch --quiet origin main || true
    if ! git rebase --merge origin/main >/dev/null 2>&1; then
      git rebase --abort >/dev/null 2>&1 || true
      echo "::error ::cannot rebase onto origin/main for: $msg"
      return 1
    fi
  done
  echo "::error ::push still rejected after 3 attempts: $msg"
  return 1
}

# A failed pbp build can leave this season's pbp files in the working tree (written before a failed
# publish), and the commit below would push them next to boxes that were skipped for want of that pbp.
# Put the tree back to the last commit so the repo keeps the pbp that matches the published boxes.
discard_local() {
  git restore --staged --worktree -- "$1" >/dev/null 2>&1 || true
  git clean -fdq -- "$1" >/dev/null 2>&1 || true
}

# The R stages 01 to 03 hand the season's schedule on through the tree, so a failed one can leave it without its
# flags, and the commit below would push it. git cannot put it back alone (the rds copies are ignored), hence a copy.
# keep_schedule fails when the copy is not complete.
keep_schedule() {
  local f
  [ -d "$2" ] || return 1
  for f in nba/schedules/*/nba_schedule_"$1".*; do
    if [ -f "$f" ]; then
      mkdir -p "$2/$(dirname "$f")" && cp -p "$f" "$2/$f" || return 1
    fi
  done
}
# The copy sits under .git, on the tree's own disk and never staged, so putting it back is a rename: it needs no free
# space and never leaves half a file.
put_schedule_back() {
  local f
  for f in nba/schedules/*/nba_schedule_"$1".*; do
    [ -f "$2/$f" ] || rm -f "$f"
  done
  for f in "$2"/nba/schedules/*/nba_schedule_"$1".*; do
    if [ -f "$f" ]; then
      mv -f "$f" "${f#"$2"/}" || return 1
    fi
  done
}

for i in $(seq "${START_YEAR}" "${END_YEAR}")
do
    LOGFILE="logs/hoopR_nba_data_logfile_${i}.log"
    TMPLOG=$(mktemp "/tmp/hoopR_nba_data_logfile_${i}.XXXXXX.log")
    echo "=== Processing NBA data ($LANG_MODE) for season $i ==="
    # Tee inside the block writes to /tmp (untracked) so the `git pull` calls
    # don't trip over their own log output being written to a tracked file.
    # The block records the worst exit code (RSCRIPT_RC) so a failed compile
    # is surfaced to the workflow rather than masked by a successful git push.
    {
        # main only: a bare pull in CI's one-commit checkout fetches every other branch with its history
        # (11 minutes a run, 2026-12-21)
        git pull origin main >/dev/null
        git config --local user.email "action@github.com"
        git config --local user.name "Github Action"
        SEASON_RC=0
        R_CHAIN_FAILED=0
        if [ "$LANG_MODE" = "R" ]; then
            if ! SCHEDULE_KEPT=$(mktemp -d "$(git rev-parse --git-dir)/schedule_kept.XXXXXX") || ! keep_schedule "$i" "$SCHEDULE_KEPT"; then
                echo "::warning ::season $i: could not copy the schedule aside, so stages 01 to 03, which change it, do not run"
                SEASON_RC=1; R_CHAIN_FAILED=1
            fi
        fi
        PBP_FAILED=0
        DS_FAILED=""
        BUILD_MARK=$(mktemp)

        # ::group:: markers collapse each dataset in the Actions UI; in the
        # tee'd season logfile they read as plain section headers.
        run_py() {
            local ds="$1"
            # team_box / player_box count their second-chance columns from the pbp
            # built in this run, shots read it, and schedules flag its games: after
            # a failed pbp build they would publish from a stale or missing pbp.
            case "$ds" in
                team_box|player_box|shots|schedules)
                    if [ "$PBP_FAILED" = "1" ]; then
                        echo "::warning ::skipping nba_data_build $ds for season $i: the pbp build failed"
                        DS_FAILED="${DS_FAILED:-} $ds"
                        return 0
                    fi
                    ;;
            esac
            echo "::group::nba_data_build $ds $i"
            # Run inside python/ so the flat nba_data_build package is importable
            # (it is not pip-installed; found via CWD/pythonpath). --base ../nba
            # writes into the repo-root nba/ tree. --allow-empty: the cron starts
            # before opening night, when the season has no game_json games yet
            # (a failed game or a 0-game reshape still fails the dataset).
            # pbp: --allow-v3-fallback (owner 2026-12-11, NM-0127): nightly v3 placement; a game that falls
            # back to ESPN's array order logs one line instead of failing the season.
            local v3_fallback=""
            [ "$ds" = "pbp" ] && v3_fallback="--allow-v3-fallback"
            ( cd python && uv run python -m nba_data_build \
                --dataset "$ds" -s "$i" -e "$i" --base ../nba --raw-root "$RAW_ROOT" --publish --allow-empty \
                $v3_fallback ) || {
                rc=$?
                echo "::warning ::nba_data_build $ds for season $i exited with code $rc"
                SEASON_RC=$rc
                # exit 3 (cli.EXIT_PUBLISHED_GAP) = built and published, then the release has a season gap:
                # that pbp is out, so keep its local files and let the datasets that read it run
                if [ "$ds" = "pbp" ] && [ "$rc" != "3" ]; then PBP_FAILED=1; discard_local nba/pbp; fi
                if [ "$rc" != "3" ]; then DS_FAILED="${DS_FAILED:-} $ds"; fi
            }
            echo "::endgroup::"
        }
        # Derived datasets read the finished tree, so nothing depends on them. In the daily run a
        # failure warns and never fails the run (the core datasets are the deliverable); a backfill
        # asked for exactly these, so there it does.
        run_py_derived() {
            local ds="$1"
            local dep
            if [ "$i" -lt "${DERIVED_FIRST_SEASON[$ds]}" ]; then
                echo "::notice ::nba_data_build $ds starts in ${DERIVED_FIRST_SEASON[$ds]}; season $i skipped"
                return
            fi
            # A builder that finds no rows (a raw file it could not fetch) exits 0 and leaves the last file in
            # place, so the daily run also wants a parquet newer than the season's start. A backfill reads the
            # committed tree on purpose.
            local fresh f
            for dep in ${DERIVED_DEPENDS_ON[$ds]:-}; do
                fresh=0
                if [ "$LANG_MODE" = "derived" ]; then fresh=1; fi
                for f in nba/"$dep"/parquet/*_"$i".parquet; do
                    if [ "$f" -nt "$BUILD_MARK" ]; then fresh=1; fi
                done
                case " ${DS_FAILED:-} " in *" $dep "*) fresh=0;; esac
                if [ "$fresh" = "0" ]; then
                    echo "::notice ::nba_data_build $ds for season $i skipped: $dep was not rebuilt this run and $ds reads its tree output"
                    return
                fi
            done
            echo "::group::nba_data_build $ds $i"
            # --allow-gaps in a backfill only, which publishes season by season. The daily run checks
            # that the release has every season, so a hole a backfill left behind is reported.
            local gaps=""
            if [ "$LANG_MODE" = "derived" ]; then gaps="--allow-gaps"; fi
            # shellcheck disable=SC2086
            ( cd python && uv run python -m nba_data_build \
                --dataset "$ds" -s "$i" -e "$i" --base ../nba --raw-root "$RAW_ROOT" $gaps --publish ) || {
                rc=$?
                echo "::warning ::nba_data_build $ds for season $i exited with code $rc (derived dataset; non-fatal in the daily run)"
                if [ "$LANG_MODE" = "derived" ]; then SEASON_RC=$rc; fi
            }
            echo "::endgroup::"
        }
        run_r() {
            local script="$1"
            # 01, 02 and 03 pass the season's schedule on through the tree, each adding its flag, and 03
            # publishes it: after a failed 01 or 02 it would go out without that flag.
            case "$script" in
                *_01_pbp*|*_02_team_box*|*_03_player_box*)
                    if [ "$R_CHAIN_FAILED" = "1" ]; then
                        echo "::warning ::skipping $script for season $i: the season's schedule was not kept, or an earlier stage that passes it on failed"
                        return 0
                    fi
                    ;;
            esac
            local started
            started=$(mktemp)
            echo "::group::$script $i"
            Rscript "$script" -s "$i" -e "$i" || {
                rc=$?
                echo "::warning ::$script for season $i exited with code $rc"
                SEASON_RC=$rc
                case "$script" in
                    *_01_pbp*|*_02_team_box*|*_03_player_box*)
                        R_CHAIN_FAILED=1
                        # 03 writes the season's schedule after publishing it and before the all-season files. If it
                        # got that far the schedule is complete; otherwise put the previous one back.
                        if [[ "$script" != *_03_player_box* ]] \
                            || [ -z "$started" ] \
                            || [ ! "nba/schedules/parquet/nba_schedule_$i.parquet" -nt "$started" ]; then
                            put_schedule_back "$i" "$SCHEDULE_KEPT" \
                              || echo "::error ::season $i: its earlier schedule could not be put back; check nba/schedules before the next run"
                        fi
                        ;;
                esac
            }
            rm -f "$started"
            echo "::endgroup::"
        }

        if [ "$LANG_MODE" = "R" ]; then
            for SCRIPT in "${R_DATASETS[@]}"; do run_r "$SCRIPT"; done
            rm -rf "$SCHEDULE_KEPT"
        else
            for DS in "${PY_DATASETS[@]}"; do run_py "$DS"; done
        fi

        # Crosswalks mostly build from LIVE ESPN+NBA Stats+Fox sources (the R player
        # crosswalk builds from the archive) and are known-fragile (timeouts on external flakiness). Best-effort in both
        # modes: a crosswalk failure warns but does NOT fail the run -- the
        # core datasets are the daily deliverable and publish independently
        # above.
        if [ "$LANG_MODE" = "R" ]; then
            for SCRIPT in "${R_CROSSWALKS[@]}"
            do
                echo "::group::$SCRIPT $i"
                # the R player crosswalk builds offline; team + schedule still call live endpoints
                case "$SCRIPT" in
                    *player_crosswalk*) SRC="built from the ESPN parquet + stats.nba JSON archive" ;;
                    *) SRC="live external source" ;;
                esac
                Rscript "$SCRIPT" -s "$i" -e "$i" || echo "::warning ::$SCRIPT for season $i exited with code $? (crosswalk; non-fatal, $SRC)"
                echo "::endgroup::"
            done
        else
            for DS in "${PY_CROSSWALKS[@]}"
            do
                echo "::group::nba_data_build $DS $i"
                ( cd python && uv run python -m nba_data_build \
                    --dataset "$DS" -s "$i" -e "$i" --base ../nba --raw-root "$RAW_ROOT" --publish ) \
                    || echo "::warning ::nba_data_build $DS for season $i exited with code $? (crosswalk; non-fatal, live external source)"
                echo "::endgroup::"
            done
        fi

        # Stale-schedule gate (#39): if the raw schedules scrape failed upstream, the
        # build above republished the old schedule and every step still exited 0.
        # Fail the season when games tipped off 30h+ ago (one missed daily raw
        # refresh) but are still "pre". It runs inside the log block so the
        # ::error line and EXIT code land in the season log and run summary; the
        # data still commits below. Python mode only: an R run does not write
        # nba/schedules/parquet unless SDV_R_UPLOAD_PBP=1, so the file there is
        # not this run's output. The partial modes build no schedule.
        if [ "$LANG_MODE" = "python" ]; then
            echo "::group::freshness $i"
            ( cd python && uv run python -m nba_data_build.freshness --base ../nba -s "$i" -e "$i" ) || {
                rc=$?
                if [ "$SEASON_RC" = "0" ]; then SEASON_RC=$rc; fi
                DS_FAILED="${DS_FAILED:-} schedules"  # stale: nothing derived is built from it
            }
            echo "::endgroup::"
        fi

        # Last, so an optional dataset never holds the core ones back.
        if [ "${SDV_PUBLISH_DERIVED:-}" = "1" ] && [ "$LANG_MODE" != "R" ]; then
            for DS in "${PY_DERIVED[@]}"; do run_py_derived "$DS"; done
        fi

        rm -f "$BUILD_MARK"
        echo "RSCRIPT_RC=$SEASON_RC" > "/tmp/_rscript_rc_${i}"
        # Grep-able terminal line for the season logfile (scrape-log convention).
        echo "season $i EXIT=$SEASON_RC"
        # Commit whatever datasets succeeded even if one step errored -- the
        # per-dataset error handling keeps partial output usable.
        # Load-bearing subject: downstream tooling parses the years out of it.
        sdv_commit_push "NBA Data Updated (Start: $i End: $i)" nba . || PUSH_RC=1
    } 2>&1 | tee "$TMPLOG"
    RSCRIPT_RC=$(sed 's/RSCRIPT_RC=//' "/tmp/_rscript_rc_${i}" 2>/dev/null)
    rm -f "/tmp/_rscript_rc_${i}"

    # Block is finished and pushed; tee has closed $TMPLOG. Now copy the log
    # into its tracked location and commit/push it on its own.
    cp "$TMPLOG" "$LOGFILE"
    git stash -u --quiet 2>/dev/null || true
    git stash pop --quiet 2>/dev/null || true
    sdv_commit_push "NBA Data log update (Start: $i End: $i)" "$LOGFILE" || PUSH_RC=1
    rm -f "$TMPLOG"

    # Propagate any non-zero exit code so the workflow reports failure.
    # Don't `exit` immediately -- iterate the rest of the requested seasons.
    if [ "${RSCRIPT_RC:-0}" != "0" ]; then
        echo "::error ::At least one creation step for season $i exited with code $RSCRIPT_RC"
        ANY_FAILED=1
    fi
done

# ---- Run summary: updated releases + remaining warnings/errors ----
# Prints a cli summary to the Action log and (when set) writes markdown to
# $GITHUB_STEP_SUMMARY so the run's Summary tab shows what landed and what didn't.
if [ "$LANG_MODE" = "R" ]; then
    Rscript R/run_summary.R -s "$START_YEAR" -e "$END_YEAR" || true
else
    ( cd python && uv run python -m nba_data_build.summary --logs ../logs -s "$START_YEAR" -e "$END_YEAR" ) || true
fi

if [ "${ANY_FAILED:-0}" != "0" ]; then
    echo "::error ::At least one season's creation step exited non-zero. See per-season logs."
    exit 1
fi

# A rejected push is a FAILED run, not a green one. Release assets upload on a
# separate path and can succeed while the repo mirror is left stale.
if [ "${PUSH_RC:-0}" != "0" ]; then
  echo "::error ::At least one commit failed to reach origin; the repo mirror is stale."
  exit 1
fi
