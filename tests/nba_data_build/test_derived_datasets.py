"""percentiles, built from real files (fixtures/derived).

The definitions are sdv-py's and tested there. What this repo owns is tested here: which files the
builder reads, that a missing one stops the build, and what reaches the release files. Expected
numbers are counted from the raw rows in the test, not read off the builder.
"""

from __future__ import annotations

import shutil
from pathlib import Path

import polars as pl
import pytest
from nba_data_build import publish, reshapers
from nba_data_build.build import BuildError, build_season
from nba_data_build.config import FIRST_SEASON, REGISTRY
from polars.testing import assert_frame_equal
from sportsdataverse.analytics import basketball_percentiles as pct

FX = Path(__file__).parent.parent / "fixtures" / "derived"


@pytest.fixture
def tree(tmp_path):
    """A tree holding the 2007-08 team boxes and schedule as ESPN shipped them."""
    shutil.copytree(FX, tmp_path / "nba")
    return tmp_path / "nba"


def test_percentiles_from_team_box_and_schedules(tree):
    df = build_season("percentiles", 2008, base=tree)
    assert df.schema == pl.Schema(pct.PERCENTILES_SCHEMA)
    assert df["pctile"].to_list() == pytest.approx([i / 100 for i in range(1, 100)])
    # 1,230 regular-season and 86 playoff games; the All-Star game is the 1,317th on the schedule
    schedule = pl.read_parquet(tree / "schedules/parquet/nba_schedule_2008.parquet")
    counted = schedule.filter(pl.col("type_abbreviation") != "ALLSTAR")["game_id"]
    assert (schedule.height, counted.len()) == (1317, 1316)
    box = pl.read_parquet(tree / "team_box/parquet/team_box_2008.parquet")
    rows = box.filter(pl.col("game_id").is_in(counted.cast(box.schema["game_id"]).implode()))
    assert df["team_games"].unique().to_list() == [rows.height] == [2632]
    efg = pl.col("field_goals_made") + 0.5 * pl.col("three_point_field_goals_made")
    # rebounds from the raw rows: a regular-season one has them a column over
    late = pl.col("season_type") == 3
    team, orb = pl.col("offensive_rebounds"), pl.col("defensive_rebounds")
    real = pl.when(late).then(team + orb).otherwise(pl.col("total_rebounds") - team - orb)
    for col, raw in (
        ("pts", rows["team_score"]),
        ("efg_pct", rows.select(efg / pl.col("field_goals_attempted")).to_series()),
        ("reb", rows.select(real).to_series()),
        ("tov", rows["team_turnovers"]),
    ):
        expected = [raw.quantile(p, interpolation="linear") for p in (0.1, 0.5, 0.9)]
        assert df[col].gather([9, 49, 89]).to_list() == pytest.approx(expected), col
    assert sum(df.null_count().row(0)) == 0


def test_the_corrected_team_box_gives_the_same_percentiles(tree):
    """The daily run reads corrected files, a backfill may meet old ones: both must agree."""
    before = build_season("percentiles", 2008, base=tree)
    path = tree / "team_box/parquet/team_box_2008.parquet"
    old = pl.read_parquet(path)
    new = reshapers.repairs.repair_team_box_totals(old)
    assert not new.equals(old)
    new.write_parquet(path)
    assert_frame_equal(build_season("percentiles", 2008, base=tree), before)


@pytest.mark.parametrize("gone", ["team_box/parquet/team_box", "schedules/parquet/nba_schedule"])
def test_a_missing_input_stops_the_build(tree, gone):
    (tree / f"{gone}_2008.parquet").unlink()
    with pytest.raises(BuildError, match=f"{gone.split('/')[0]} 2008"):
        build_season("percentiles", 2008, base=tree)
    assert not (tree / "percentiles").exists()


def test_the_release_files_say_the_same(tree):
    df = build_season("percentiles", 2008, base=tree)
    spec = REGISTRY["percentiles"]
    calls = []
    out = publish.publish_dataset(
        spec, 2008, base=tree, runner=calls.append, exists_check=lambda tag, repo: True
    )
    assert {Path(f).suffix for f in out["files"]} == {".parquet", ".rds", ".csv"}
    uploads = [c for c in calls if c[1] == "upload"]
    assert uploads and all(c[2] == "espn_nba_percentiles" for c in uploads)
    files = {Path(f).suffix: Path(f) for f in out["files"]}
    assert_frame_equal(pl.read_parquet(files[".parquet"]), df)
    assert_frame_equal(pl.read_csv(files[".csv"], schema_overrides=df.schema), df)


def test_percentiles_never_opens_the_raw_repo_and_starts_in_1994():
    assert "percentiles" in reshapers.NO_RAW_INPUT
    assert "percentiles" not in reshapers.CROSSWALKS
    assert FIRST_SEASON["percentiles"] == 1994
    with pytest.raises(BuildError, match="floor"):
        build_season("percentiles", 1993, base="unused")
