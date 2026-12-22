"""ESPN's doubled turnovers (2002-2012) and shifted rebounds (2007-08), undone at build time.

Real released rows (fixtures/derived/team_box_totals_slices.parquet) beside the sums of the same games'
player boxes, which carry neither fault. The R stage runs the same rows and must give the same frame.
"""

from __future__ import annotations

import shutil
import subprocess
from pathlib import Path

import polars as pl
import pytest
from nba_data_build.repairs import repair_team_box_totals
from nba_data_build.reshapers import team_box_season_postprocess
from polars.testing import assert_frame_equal

REPO = Path(__file__).resolve().parents[2]
ROWS = pl.read_parquet(REPO / "tests/fixtures/derived/team_box_totals_slices.parquet")
OLD = ROWS.select(pl.exclude("^player_.*$"))
PLAYERS = ROWS.select("^player_.*$")
FIXED = repair_team_box_totals(OLD)
TOTALS = ["total_turnovers", "offensive_rebounds", "defensive_rebounds", "total_rebounds"]
DOUBLED = pl.col("season").is_between(2002, 2012)


def test_the_doubled_turnovers_become_the_team_count():
    was, now = OLD.filter(DOUBLED), FIXED.filter(DOUBLED)
    assert was.height == 200
    assert (was["total_turnovers"] == 2 * was["team_turnovers"]).all()  # the fault, in every row
    assert (now["total_turnovers"] == now["team_turnovers"]).all()
    # the players' own turnovers plus a few team ones, as in the seasons around them
    extra = now["total_turnovers"] - ROWS.filter(DOUBLED)["player_turnovers"]
    assert extra.min() >= 0 and extra.mean() < 1.5
    sound = OLD.filter(pl.col("season").is_in([1994, 2001, 2013, 2021]))
    assert (sound["total_turnovers"] - sound["turnovers"]).mean() < 1.5


def test_the_2008_rebounds_match_the_player_boxes():
    season = pl.concat([FIXED, PLAYERS], how="horizontal").filter(pl.col("season") == 2008)
    assert season.height == 120
    assert (season["offensive_rebounds"] - season["player_oreb"]).abs().max() <= 1
    assert (season["defensive_rebounds"] - season["player_dreb"]).abs().max() <= 1
    team = pl.col("total_rebounds") - pl.col("offensive_rebounds") - pl.col("defensive_rebounds")
    assert season.select(team.is_between(1, 19).all()).item()  # team rebounds, as in other seasons
    raw = OLD.filter(pl.col("season") == 2008)
    moved = (raw["offensive_rebounds"] != season["offensive_rebounds"]) | (
        raw["defensive_rebounds"] != season["defensive_rebounds"]
    )
    assert moved.sum() == 80  # the 40 regular-season games; the 20 playoff games were right


def test_every_other_value_stays():
    keep = [c for c in OLD.columns if c not in TOTALS]
    assert_frame_equal(FIXED.select(keep), OLD.select(keep))
    assert FIXED.schema == OLD.schema
    other = ~DOUBLED
    assert_frame_equal(FIXED.filter(other), OLD.filter(other))
    assert FIXED.filter(pl.col("season") == 2018)["total_turnovers"].null_count() == 40
    assert_frame_equal(repair_team_box_totals(FIXED), FIXED)  # running it twice changes nothing


def test_the_build_applies_it(tmp_path):
    out = team_box_season_postprocess(OLD.filter(pl.col("season") == 2008), base=tmp_path)
    assert_frame_equal(out.select(OLD.columns), FIXED.filter(pl.col("season") == 2008))


def test_a_frame_without_the_columns_passes_through():
    for frame in (OLD.drop("season"), OLD.select("season", "game_id", "team_id")):
        assert_frame_equal(repair_team_box_totals(frame), frame)


# Only the function under test: sourcing the stage script runs it.
_R = r"""
args <- commandArgs(trailingOnly = TRUE)
for (e in parse(args[[1]])) {
  if (is.call(e) && identical(e[[1]], as.name("<-")) &&
      identical(e[[2]], as.name("nba_repair_team_box_totals"))) eval(e)
}
df <- as.data.frame(arrow::read_parquet(args[[2]]))
arrow::write_parquet(nba_repair_team_box_totals(df), args[[3]])
"""


@pytest.mark.parametrize("dtype", [pl.Int32, pl.Utf8])
def test_r_gives_the_same_rows(tmp_path, dtype):
    rscript = shutil.which("Rscript")
    if rscript is None:
        pytest.skip("Rscript is not on PATH; the R stage's correction is unchecked")
    probe = 'quit(status = !requireNamespace("arrow", quietly = TRUE))'
    if subprocess.run([rscript, "--vanilla", "-e", probe], check=False, timeout=120).returncode:
        pytest.skip("R lacks arrow; the R stage's correction is unchecked")
    src, out, script = tmp_path / "in.parquet", tmp_path / "out.parquet", tmp_path / "repair.R"
    number = pl.col("turnovers", "team_turnovers", *TOTALS)
    OLD.with_columns(number.cast(dtype)).write_parquet(src)
    script.write_text(_R, encoding="utf-8")
    stage = REPO / "R" / "espn_nba_02_team_box_creation.R"
    subprocess.run(
        [rscript, "--vanilla", str(script), str(stage), str(src), str(out)], check=True, timeout=300
    )
    assert_frame_equal(pl.read_parquet(out).cast(dict(OLD.schema)), FIXED, check_column_order=True)
