"""``ops/output_parity.sh``: what it reports, and that it cannot publish.

The first tests run the real script with stand-ins for ``Rscript`` and ``uv``. The R stand-in writes its
file only with ``SDV_R_UPLOAD_PBP=1``, as the stages do, and both sides copy real published rows (``fixtures/output_parity``).
"""

from __future__ import annotations

import importlib.util
import json
import os
import re
import shutil
import subprocess
import sys
from pathlib import Path

import polars as pl
import pytest

REPO = Path(__file__).resolve().parents[1]
OPS = REPO / "ops"
BASH = shutil.which("bash")
#: every row of one 2025-26 game; ESPN gave one of them no ``athlete_id``
GAME = REPO / "tests" / "fixtures" / "output_parity" / "player_box_401810126.parquet"
PLAYER_KEYS = ["game_id", "athlete_id"]

needs_bash = pytest.mark.skipif(BASH is None or os.name == "nt", reason="needs a POSIX bash")

#: ``Rscript <wrapper> -s Y -e Y``: log the call, then write the stage's parquet.
RSCRIPT = """#!/bin/sh
stage=$(basename "$SDV_PARITY_STAGE" _creation.R)
[ "$stage" = "espn_nba_${R_FAILS:-}" ] && exit 1
[ -f R/raw_download_helper.R ] || exit 1  # every stage sources it from the working directory
echo "$stage wrapper=$1 gate=${SDV_R_UPLOAD_PBP:-unset} cwd=$PWD" >> "$CALLS"
[ "${SDV_R_UPLOAD_PBP:-}" = 1 ] || exit 0
[ -f nba/betting_lines/closing_lines_odds_api.parquet ] || exit 1
key=${stage#espn_nba_??_}; stem=$key; [ "$key" = pbp ] && stem=play_by_play
mkdir -p "nba/$key/parquet" && cp "$R_ROWS" "nba/$key/parquet/${stem}_$3.parquet"
"""

#: ``uv run --frozen python -m nba_data_build --dataset D --base B ...``, the row splitter (run for real), and
#: ``... -m tools.validation.cli compare ...``.
UV = """#!/bin/sh
[ "$1 $2 $3" = "run --frozen python" ] || { echo "unexpected: uv $*" >&2; exit 9; }
shift 3
echo "uv $2 gate=${SDV_R_UPLOAD_PBP:-unset} order=${SDV_PBP_EVENT_ORDER:-unset}" >> "$CALLS"
echo "$HOOPR_NBA_CACHE" >> "$CALLS.cache"
echo "$*" >> "$CALLS.uv"
case "$*" in
  *tools.validation.cli*) [ -d "$PYTHONPATH/tools/validation" ] && [ ! -e "$PYTHONPATH/sportsdataverse" ] ||
       { echo "no tools" >&2; exit 1; }
     [ -z "$COMPARE_OUT" ] && { echo boom >&2; exit 1; }
     echo "$COMPARE_OUT"; [ "$COMPARE_OUT" = "[]" ] && [ -z "${COMPARE_FAILS:-}" ] ;;
  *_keyed_rows.py*) exec "$PY" "$@" ;;
  *) [ -n "${PY_FAILS:-}" ] && exit 1
     [ -n "${PY_WRITES_NOTHING:-}" ] && exit 0
     [ -f "$6/betting_lines/closing_lines_odds_api.parquet" ] || exit 1
     stem=$4; [ "$4" = pbp ] && stem=play_by_play
     mkdir -p "$6/$4/parquet" && cp "$PY_ROWS" "$6/$4/parquet/${stem}_$8.parquet" ;;
esac
"""


def _ops_module(name):
    spec = importlib.util.spec_from_file_location(name, OPS / f"{name}.py")
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


def _run(tmp_path, dataset, *, r_rows=GAME, py_rows=GAME, compare="[]", harness=True, **extra):
    bin_dir = tmp_path / "bin"
    bin_dir.mkdir()
    for name, body in (("Rscript", RSCRIPT), ("uv", UV)):
        (bin_dir / name).write_text(body, encoding="utf-8")
        (bin_dir / name).chmod(0o755)
    if harness:
        (tmp_path / "sdv-py" / "tools" / "validation").mkdir(parents=True)
    calls = tmp_path / "calls"
    env = {k: v for k, v in os.environ.items() if k not in ("SDV_R_UPLOAD_PBP", "RSCRIPT")}
    env |= {
        "PATH": f"{bin_dir}{os.pathsep}{env['PATH']}",
        "CALLS": str(calls),
        "PY": sys.executable,
        "R_ROWS": str(r_rows),
        "PY_ROWS": str(py_rows),
        "COMPARE_OUT": compare,
        "SDV_PY_DIR": str(tmp_path / "sdv-py"),
        "PARITY_KEEP": str(tmp_path / "keep"),
        **extra,
    }
    r = subprocess.run(
        [BASH, str(OPS / "output_parity.sh"), "-d", dataset, "-s", "2026"],
        capture_output=True,
        text=True,
        env=env,
        cwd=tmp_path,
        timeout=120,
    )
    return r, calls.read_text(encoding="utf-8").splitlines() if calls.exists() else []


@needs_bash
@pytest.mark.parametrize(
    ("dataset", "stages"),
    [
        ("pbp", ["01_pbp"]),
        ("team_box", ["01_pbp", "02_team_box"]),
        ("player_box", ["01_pbp", "02_team_box", "03_player_box"]),
    ],
)
def test_each_dataset_runs_its_r_chain_behind_the_wrapper(tmp_path, dataset, stages):
    # the fixture has no game_play_number: give the pbp run a key it can split on
    rows = tmp_path / "rows.parquet"
    pl.read_parquet(GAME).with_row_index("game_play_number").write_parquet(rows)
    r, logged = _run(tmp_path, dataset, r_rows=rows, py_rows=rows)
    assert r.returncode == 0, r.stdout + r.stderr
    assert f"R and Python agree on {dataset} 2026." in r.stdout

    ran = [line for line in logged if line.startswith("espn_nba_")]
    assert [line.split()[0] for line in ran] == [f"espn_nba_{s}" for s in stages]
    for line in ran:
        # Every stage uploads when run directly: it must go through the wrapper that replaces the
        # publisher, and must run outside the repo tree.
        assert f"wrapper={REPO}/ops/_r_no_publish.R" in line, line
        assert f"cwd={REPO}" not in line, line
    # The write gate is set for the R stages alone, and the Python build keeps ESPN's play order.
    uv = [line for line in logged if line.startswith("uv ")]
    assert {re.search(r"gate=(\S+)", line)[1] for line in uv} == {"unset"}
    assert "uv nba_data_build gate=unset order=0" in uv
    cache = Path((tmp_path / "calls.cache").read_text(encoding="utf-8").splitlines()[0])
    assert cache.is_absolute() and REPO not in cache.parents and not cache.exists()
    commands = (tmp_path / "calls.uv").read_text(encoding="utf-8")
    assert "--publish" not in commands
    # Each side is compared with the other, through its keyed copy.
    compare = commands.splitlines()[-1]
    assert re.search(r"--r-parquet \S+/r_keyed.parquet --py-parquet \S+/py_keyed.parquet ", compare)
    assert sorted(p.suffix for p in (tmp_path / "keep").iterdir()) == [
        ".json",
        ".parquet",
        ".parquet",
    ]


@needs_bash
def test_builds_that_could_not_be_kept_are_not_reported_as_agreement(tmp_path):
    keep = tmp_path / "keep"
    keep.mkdir()
    (keep / "py_player_box_2026.parquet").symlink_to(tmp_path / "gone" / "x.parquet")
    r, _ = _run(tmp_path, "player_box")
    assert r.returncode == 2, r.stdout + r.stderr
    assert "could not copy the two builds" in r.stderr
    assert "agree" not in r.stdout


@needs_bash
def test_a_reported_difference_exits_1_and_a_crash_exits_2(tmp_path):
    (tmp_path / "a").mkdir()
    (tmp_path / "b").mkdir()
    (tmp_path / "c").mkdir()
    (tmp_path / "d").mkdir()
    found, _ = _run(
        tmp_path / "a", "player_box", compare='[{"severity": "error", "message": "points"}]'
    )
    assert found.returncode == 1, found.stdout + found.stderr
    assert "ERROR points" in found.stdout and "R and Python disagree" in found.stdout
    crashed, _ = _run(tmp_path / "b", "player_box", compare="")
    assert crashed.returncode == 2, crashed.stdout + crashed.stderr
    assert "CHECK ITSELF failed" in crashed.stdout and "boom" in crashed.stderr
    silent, _ = _run(tmp_path / "c", "player_box", COMPARE_FAILS="1")
    assert silent.returncode == 2, silent.stdout + silent.stderr
    not_parquet = tmp_path / "rows.parquet"
    not_parquet.write_text("not a parquet file", encoding="utf-8")
    unreadable, _ = _run(tmp_path / "d", "player_box", r_rows=not_parquet)
    assert unreadable.returncode == 2, unreadable.stdout + unreadable.stderr


@needs_bash
def test_a_row_with_no_athlete_id_on_one_side_only_is_a_difference(tmp_path):
    fewer = tmp_path / "fewer.parquet"
    pl.read_parquet(GAME).filter(pl.col("athlete_id").is_not_null()).write_parquet(fewer)
    r, _ = _run(tmp_path, "player_box", r_rows=fewer)
    assert r.returncode == 1, r.stdout + r.stderr
    assert "1 only in Python at" in r.stdout


@needs_bash
@pytest.mark.parametrize(
    "broken",
    [
        {"PY_FAILS": "1"},
        {"PY_WRITES_NOTHING": "1"},
        {"R_FAILS": "01_pbp"},
        {"R_FAILS": "03_player_box"},
    ],
    ids=lambda b: "-".join(b) + "-" + "".join(b.values()),
)
def test_a_build_that_fails_or_writes_nothing_exits_2(tmp_path, broken):
    r, _ = _run(tmp_path, "player_box", **broken)
    assert r.returncode == 2, r.stdout + r.stderr
    assert "agree" not in r.stdout


@needs_bash
def test_relative_folders_are_read_from_where_the_script_is_called(tmp_path):
    r, _ = _run(tmp_path, "player_box", SDV_PY_DIR="sdv-py", PARITY_KEEP="kept")
    assert r.returncode == 0, r.stdout + r.stderr
    assert len(list((tmp_path / "kept").iterdir())) == 3
    assert not (REPO / "kept").exists()


@needs_bash
def test_a_missing_comparison_tool_stops_before_any_build(tmp_path):
    r, logged = _run(tmp_path, "player_box", harness=False)
    assert r.returncode == 2 and "comparison tool not found" in r.stderr
    assert logged == []


def test_rows_with_no_athlete_id_are_compared_apart(tmp_path, capsys):
    mod = _ops_module("_keyed_rows")
    df = pl.read_parquet(GAME)
    out = [str(tmp_path / "r.parquet"), str(tmp_path / "py.parquet")]
    assert mod.main([str(GAME), str(GAME), *out, *PLAYER_KEYS]) == 0
    assert "R 1, Python 1" in capsys.readouterr().out
    renamed = tmp_path / "renamed.parquet"
    name = (
        pl.when(pl.col("athlete_id").is_null()).then(pl.lit("x")).otherwise("athlete_display_name")
    )
    df.with_columns(name.alias("athlete_display_name")).write_parquet(renamed)
    assert mod.main([str(GAME), str(renamed), *out, *PLAYER_KEYS]) == mod.DIFFERENT
    assert mod.main([str(GAME), str(GAME), *out, *PLAYER_KEYS]) == 0
    keyed = pl.read_parquet(out[0])
    assert keyed.height == df.height - 1
    assert keyed.select(PLAYER_KEYS).null_count().sum_horizontal().item() == 0
    assert keyed.select(PLAYER_KEYS).is_unique().all()


@needs_bash
def test_a_game_only_one_side_has_is_named(tmp_path):
    # the comparison only counts its rows, so the report has to say which game to look at
    empty = tmp_path / "empty.parquet"
    pl.read_parquet(GAME).clear().write_parquet(empty)
    (tmp_path / "a").mkdir()
    lost = '[{"severity": "error", "message": "26 rows only in Python"}]'
    r, _ = _run(tmp_path / "a", "player_box", r_rows=empty, compare=lost)
    assert r.returncode == 1, r.stdout + r.stderr
    assert "R has no rows for 1 game(s): 401810126" in r.stdout
    assert "Python has no rows" not in r.stdout


def test_the_games_named_are_the_ones_missing_whole():
    mod = _ops_module("_keyed_rows")
    df = pl.read_parquet(GAME)
    # half a game is not a missing game, and an id read as text is still the same game
    assert mod.missing_games(df.head(3), df.with_columns(pl.col("game_id").cast(pl.Utf8))) == []
    many = pl.DataFrame({"game_id": range(mod.NAMED + 5)})
    [line] = mod.missing_games(many, many.clear())
    assert line.startswith("Python has no rows for 25 game(s): 0, 1, ")
    assert line.endswith(", 19 and 5 more")


def _column_finding(**locator):
    return {"severity": "warn", "message": "column sets differ", "locator": locator}


@pytest.mark.parametrize("dataset", ["pbp", "team_box", "player_box"])
def test_only_the_known_uncompared_columns_pass(dataset):
    mod = _ops_module("_parity_verdict")
    known = json.loads((OPS / "parity_known_differences.json").read_text(encoding="utf-8"))[dataset]
    expected = [_column_finding(**{k: v}) for k, v in known.items() if v]
    assert expected and mod.verdict(expected, known, 0)[0] == mod.AGREE
    for field in ("r_only", "python_only", "columns"):
        code, lines = mod.verdict([_column_finding(**{field: [*known[field], "points"]})], known, 0)
        assert code == mod.DIFFER, field
        assert "not on the known list: points" in "\n".join(lines)
    # A warning of a kind the list doesn't cover, and a tool that failed without saying why.
    assert mod.verdict([_column_finding(other=1)], known, 0)[0] == mod.DIFFER
    assert mod.verdict(expected, known, 1)[0] == mod.BROKEN


def test_the_known_list_is_read_for_the_dataset_compared(tmp_path):
    mod = _ops_module("_parity_verdict")
    findings, known = tmp_path / "f.json", tmp_path / "k.json"
    findings.write_text(json.dumps([_column_finding(r_only=["play_id"])]), encoding="utf-8")
    none = {"r_only": [], "python_only": [], "columns": []}
    known.write_text(
        json.dumps({"pbp": {**none, "r_only": ["play_id"]}, "team_box": none}), encoding="utf-8"
    )
    assert mod.main([str(findings), str(known), "pbp", "0"]) == mod.AGREE
    assert mod.main([str(findings), str(known), "team_box", "0"]) == mod.DIFFER
    assert mod.main([str(findings), str(known), "pbp", "1"]) == mod.BROKEN


def _code(path: Path) -> str:
    lines = path.read_text(encoding="utf-8").splitlines()
    return "\n".join(line for line in lines if not line.lstrip().startswith("#"))


def test_the_wrapper_replaces_the_publisher_before_it_sources_the_stage():
    code = _code(OPS / "_r_no_publish.R")
    swap = re.search(r'assignInNamespace\(\s*"sportsdataverse_save",\s*\.parity_blocked_save', code)
    check = code.index('stop("failed to suppress sportsdataverse_save')
    assert swap and swap.start() < check < code.index("source(stage")
    body = code[code.index(".parity_blocked_save <- function") : swap.start()]
    assert "::" not in body and "return" not in body and "invisible(NULL)" in body


def test_the_stages_have_no_publisher_the_wrapper_does_not_replace():
    # The wrapper replaces sportsdataverse_save alone, so a stage must not reach a release another way.
    other = re.compile(
        r"sportsdataverse_upload|gh_cli_|pb_upload|pb_new_release|\bsystem2?\(|processx::"
    )
    stages = sorted((REPO / "R").glob("espn_nba_0[123]_*_creation.R"))
    assert len(stages) == 3
    for script in [*stages, REPO / "R" / "manifest_upload_helper.R"]:
        assert not other.search(_code(script)), script


def test_the_stand_in_gate_is_the_one_the_stages_use():
    for script in sorted((REPO / "R").glob("espn_nba_0[123]_*_creation.R")):
        text = script.read_text(encoding="utf-8")
        assert 'r_upload_pbp <- identical(Sys.getenv("SDV_R_UPLOAD_PBP"), "1")' in text, script


def test_both_builds_read_the_spread_file_the_script_copies():
    # Without it both sides skip the spread fill and agree on a build neither publishes.
    lines = "nba/betting_lines/closing_lines_odds_api.parquet"
    assert f'LINES="{lines}"' in _code(OPS / "output_parity.sh")
    assert f'"{lines}"' in (REPO / "R" / "espn_nba_01_pbp_creation.R").read_text(encoding="utf-8")
    repairs = (REPO / "python" / "nba_data_build" / "repairs.py").read_text(encoding="utf-8")
    assert 'Path("betting_lines") / "closing_lines_odds_api.parquet"' in repairs
