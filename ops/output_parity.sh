#!/usr/bin/env bash
# R <-> Python OUTPUT parity for one dataset/season.
#
# Port of wehoop-wnba-data/ops/output_parity.sh. tests/test_r_python_parity.py is the
# CONTRACT gate: do both languages declare the same datasets under the same stage
# numbers. It never opens the data. This is the other half -- do the two pipelines
# produce the same VALUES. Run it before merging a change to either language's box
# score or play-by-play code. It is not part of CI: the R side is not cheap (below).
#
# It never publishes. Every R stage goes through ops/_r_no_publish.R, the Python build
# runs without --publish, and both write to a temporary folder that is removed at the end.
#
# Why both sides are rebuilt into temp dirs rather than read from the repo: the two
# chains write to the SAME `nba/<dataset>/{rds,parquet}/` path and clobber each other,
# so the checked-in tree only ever holds whichever ran last. Comparing it against the
# release asset compares a build to itself.
#
# Why the R side runs a chain and not one stage: espn_nba_02_team_box and
# espn_nba_03_player_box read `nba/schedules/rds/nba_schedule_{y}.rds`, which stage 01
# writes. So every stage up to and including the target runs, in order.
#
# Neither pipeline is authoritative. A divergence is a review item: decide which side is
# right, then fix the other. Do not "fix" it by editing one to match.
#
# Usage:
#   ops/output_parity.sh -d team_box -s 2025
#   RSCRIPT="/c/Program Files/R/R-4.6.1/bin/Rscript.exe" ops/output_parity.sh -d team_box -s 2025
#
# Env:
#   RSCRIPT              R interpreter (default: Rscript on PATH). It needs hoopR,
#                        sportsdataversedata and the packages in DESCRIPTION.
#   SDV_PY_DIR           sportsdataverse-py checkout that holds the comparison tool (default:
#                        ../sportsdataverse-py). Check out the commit uv.lock pins.
#   HOOPR_NBA_RAW_ROOT   raw store for the PYTHON side (default: hoopR-nba-raw's main on
#                        raw.githubusercontent.com, which is where the R stages always read).
#   PARITY_KEEP          a folder outside this repo to copy both parquets and the findings to.
#
# Exit: 0 the two agree, 1 they differ, 2 the check itself could not run.
set -uo pipefail

DATASET=""
SEASON=""
while getopts "d:s:" flag; do
  case "${flag}" in
    d) DATASET=${OPTARG} ;;
    s) SEASON=${OPTARG} ;;
    *) echo "Usage: $0 -d <dataset> -s <season>" >&2; exit 2 ;;
  esac
done
if [ -z "${DATASET}" ] || [ -z "${SEASON}" ]; then
  echo "Usage: $0 -d <dataset> -s <season>" >&2
  exit 2
fi

REPO_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
RSCRIPT="${RSCRIPT:-Rscript}"
PYTHON="$(command -v python || command -v python3)" || { echo "::error ::no python on PATH" >&2; exit 2; }
export HOOPR_NBA_RAW_ROOT="${HOOPR_NBA_RAW_ROOT:-https://raw.githubusercontent.com/sportsdataverse/hoopR-nba-raw/main}"

# Join keys are MEASURED, not assumed: a key that does not identify a row fans the
# comparison join into a cross product. All three were unique on the published files
# (2026-12-26): team_box 2002-2027, player_box 2002-2027, pbp 2003, 2012, 2014, 2025 and 2026.
case "${DATASET}" in
  team_box)   JOIN_KEYS="game_id team_id" ;;
  player_box) JOIN_KEYS="game_id athlete_id" ;;
  # Not `id`: R/jsonlite reads it as Float64 (no int64) and Python as Int64, so the compare
  # aborts on the dtype check, and a cast would collide above 2^53.
  pbp)        JOIN_KEYS="game_id game_play_number" ;;
  *)
    echo "::error ::no verified join key for '${DATASET}'." >&2
    echo "Add one only after confirming it is unique on a real season -- do not guess." >&2
    exit 2
    ;;
esac
# The output file STEM can differ from the dataset key (pbp -> play_by_play).
case "${DATASET}" in
  pbp) STEM="play_by_play" ;;
  *)   STEM="${DATASET}" ;;
esac

# `tools.validation` lives in sportsdataverse-py's REPO, not in its wheel. Checked first,
# because the two builds below take minutes.
SDV_PY_DIR="${SDV_PY_DIR:-${REPO_DIR}/../sportsdataverse-py}"
if [ ! -d "${SDV_PY_DIR}/tools/validation" ]; then
  echo "::error ::comparison tool not found -- set SDV_PY_DIR to a sportsdataverse-py checkout" >&2
  echo "looked in: ${SDV_PY_DIR}/tools/validation" >&2
  exit 2
fi
SDV_PY_DIR="$(cd "${SDV_PY_DIR}" && pwd)"   # absolute, because the script changes folder below

if [ -n "${PARITY_KEEP:-}" ]; then
  mkdir -p "${PARITY_KEEP}" && PARITY_KEEP="$(cd "${PARITY_KEEP}" && pwd)" || exit 2
fi

STAGE_FILE="$(ls "${REPO_DIR}"/R/espn_nba_[0-9][0-9]_"${DATASET}"_creation.R 2>/dev/null | head -1)"
if [ -z "${STAGE_FILE}" ]; then
  echo "::error ::no R stage found for dataset '${DATASET}'" >&2
  exit 2
fi
TARGET_NN="$(basename "${STAGE_FILE}" | sed -E 's/^espn_nba_([0-9]{2})_.*/\1/')"

WORK="$(mktemp -d)" || exit 2
trap 'rm -rf "${WORK}"' EXIT
PY_OUT="${WORK}/py"
R_OUT="${WORK}/r"
mkdir -p "${PY_OUT}" "${R_OUT}"

# Both pbp builds fill missing spreads from a committed file under nba/ (hoopR#140), and both skip
# the step when it is absent. Give each temp tree a copy, or neither side runs it.
LINES="nba/betting_lines/closing_lines_odds_api.parquet"
mkdir -p "${R_OUT}/nba/betting_lines" "${PY_OUT}/betting_lines"
if ! cp "${REPO_DIR}/${LINES}" "${R_OUT}/nba/betting_lines/" ||
   ! cp "${REPO_DIR}/${LINES}" "${PY_OUT}/betting_lines/"; then
  echo "::error ::could not copy ${LINES}: is it checked out?" >&2
  exit 2
fi

echo "=== python build: ${DATASET} ${SEASON} ==="
# SDV_PBP_EVENT_ORDER=0: the R chain keeps ESPN's array order, and the Python event order is on by
# default, so the Python side builds in array order too.
# HOOPR_NBA_CACHE: the build caches payloads under its cwd; a copy left by an older run would be
# compared with the R side's fresh read, so each run starts with an empty cache.
( cd "${REPO_DIR}/python" && SDV_PBP_EVENT_ORDER=0 HOOPR_NBA_CACHE="${WORK}/cache" \
    uv run --frozen python -m nba_data_build \
    --dataset "${DATASET}" --base "${PY_OUT}" -s "${SEASON}" -e "${SEASON}" \
    --allow-blank-second-chance ) || {
  echo "::error ::python build failed for ${DATASET} ${SEASON}" >&2; exit 2; }

echo "=== R chain: stages 01..${TARGET_NN} (they feed each other) ==="
# The R stages call dir.create() one level at a time, which is NOT recursive, so
# `nba/pbp` fails outright when `nba/` is absent. In the repo that dir is tracked and
# always present; in a clean temp tree it is not. Seed it.
mkdir -p "${R_OUT}/nba" "${R_OUT}/R"
# The stages source R/raw_download_helper.R relative to the working directory.
cp "${REPO_DIR}/R/raw_download_helper.R" "${R_OUT}/R/" || exit 2
cd "${R_OUT}" || exit 2
for f in "${REPO_DIR}"/R/espn_nba_[0-9][0-9]_*_creation.R; do
  nn="$(basename "$f" | sed -E 's/^espn_nba_([0-9]{2})_.*/\1/')"
  # 10#: force base-10 so a leading zero is not read as octal.
  if [ "$((10#${nn}))" -le "$((10#${TARGET_NN}))" ]; then
    echo "--- Rscript $(basename "$f")"
    # NEVER invoke the stage directly: it publishes to the live release. The wrapper replaces
    # the publisher before sourcing it and aborts if that swap fails, so this fails closed.
    # SDV_R_UPLOAD_PBP=1: without it stages 01-03 neither upload nor WRITE, so there is no R
    # parquet to compare. Set for this one command only: the publisher is already replaced and
    # the cwd is a temp tree, so the writes land in ${R_OUT} and nothing uploads.
    SDV_R_UPLOAD_PBP=1 SDV_PARITY_STAGE="$f" "${RSCRIPT}" "${REPO_DIR}/ops/_r_no_publish.R" \
      -s "${SEASON}" -e "${SEASON}" || {
      echo "::error ::R stage $(basename "$f") failed" >&2; exit 2; }
  fi
done
cd "${REPO_DIR}" || exit 2

R_PARQUET="${R_OUT}/nba/${DATASET}/parquet/${STEM}_${SEASON}.parquet"
PY_PARQUET="${PY_OUT}/${DATASET}/parquet/${STEM}_${SEASON}.parquet"
for p in "${R_PARQUET}" "${PY_PARQUET}"; do
  [ -f "$p" ] || { echo "::error ::expected artifact missing: $p" >&2; exit 2; }
done

echo "=== compare ==="
# ESPN lists some players with no athlete_id (33 rows of 2025-26). A null key matches nothing in a
# join, so those rows would read as "only in R" and "only in Python". Set them aside and
# compare them as whole rows instead.
# JOIN_KEYS is an intentional multi-word list, so it must stay unquoted here and below.
# shellcheck disable=SC2086
( cd "${REPO_DIR}/python" && uv run --frozen python "${REPO_DIR}/ops/_keyed_rows.py" \
    "${R_PARQUET}" "${PY_PARQUET}" "${WORK}/r_keyed.parquet" "${WORK}/py_keyed.parquet" ${JOIN_KEYS} )
blank_rc=$?
case "${blank_rc}" in
  0|3) ;;
  *) echo "::error ::could not read the two builds" >&2; exit 2 ;;
esac

# Expose only `tools` out of the checkout: a symlink in an otherwise-empty dir rather than
# PYTHONPATH="${SDV_PY_DIR}", because sdv-py is flat-layout, so its root on the path would
# ALSO shadow the installed, LOCKED `sportsdataverse` with that checkout's.
HARNESS="${WORK}/harness"
mkdir -p "${HARNESS}"
ln -s "${SDV_PY_DIR}/tools" "${HARNESS}/tools"

# --json, then parse. The CLI exits 1 for "findings were reported" AND python exits 1 for
# "the tool blew up", so the exit code alone cannot tell a real divergence from a crash.
FINDINGS="${WORK}/findings.json"
# shellcheck disable=SC2086
( cd "${REPO_DIR}/python" && PYTHONPATH="${HARNESS}" uv run --frozen python -m tools.validation.cli compare \
    --dataset "nba_${DATASET}" --domain nba \
    --r-parquet "${WORK}/r_keyed.parquet" --py-parquet "${WORK}/py_keyed.parquet" \
    --join-keys ${JOIN_KEYS} --json ) > "${FINDINGS}" 2> "${WORK}/compare.err"
rc=$?

if [ -n "${PARITY_KEEP:-}" ]; then
  cp "${R_PARQUET}" "${PARITY_KEEP}/r_${STEM}_${SEASON}.parquet" &&
    cp "${PY_PARQUET}" "${PARITY_KEEP}/py_${STEM}_${SEASON}.parquet" &&
    cp "${FINDINGS}" "${PARITY_KEEP}/findings_${STEM}_${SEASON}.json" || {
    echo "::error ::could not copy the two builds to ${PARITY_KEEP}" >&2; exit 2; }
fi

# The tool only warns about a column on one side or of another type, and skips its values. Those
# expected are in ops/parity_known_differences.json; any other one fails.
"${PYTHON}" "${REPO_DIR}/ops/_parity_verdict.py" "${FINDINGS}" \
  "${REPO_DIR}/ops/parity_known_differences.json" "${DATASET}" "${rc}"
verdict=$?
if [ "${verdict}" -ne 0 ] && [ "${verdict}" -ne 3 ]; then
  echo "::error ::the parity CHECK ITSELF failed to run -- this is a tooling problem, not a data divergence"
  sed -n '1,25p' "${WORK}/compare.err" >&2
  exit 2
fi
if [ "${verdict}" -eq 0 ] && [ "${blank_rc}" -eq 0 ]; then
  echo "R and Python agree on ${DATASET} ${SEASON}."
  exit 0
fi

echo "::error ::R and Python disagree on ${DATASET} ${SEASON} -- neither side is automatically right; decide which pipeline is correct, then fix the other"
exit 1
