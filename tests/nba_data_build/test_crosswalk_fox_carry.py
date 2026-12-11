"""A past-season archive rebuild of the schedule crosswalk keeps the committed season's Fox game legs.

Fixtures are real 2021 files (provenance: fixtures/crosswalk_carry/README.md): the published crosswalk,
and the plain archive rebuild that nulled the Fox team ids on 32 of its games.
"""

from __future__ import annotations

import shutil
from pathlib import Path

import polars as pl
from nba_data_build import reshapers

FIX = Path(__file__).resolve().parent / "fixtures" / "crosswalk_carry"
COMMITTED = FIX / "nba_schedule_crosswalk_2021_committed.parquet"
REBUILD = FIX / "nba_schedule_crosswalk_2021_archive_rebuild.parquet"
LEGS = list(reshapers.FOX_GAME_LEGS)


def _tree(tmp_path: Path) -> Path:
    root = tmp_path / "nba"
    (root / "crosswalk" / "parquet").mkdir(parents=True)
    shutil.copy(COMMITTED, root / "crosswalk" / "parquet" / "nba_schedule_crosswalk_2021.parquet")
    return root


def _lost(out: pl.DataFrame) -> dict[str, int]:
    """Fox legs the committed file has and ``out`` nulls, per column."""
    j = (
        pl.read_parquet(COMMITTED)
        .filter(pl.col("espn_game_id").is_not_null())
        .join(out, on="espn_game_id", how="left", suffix="_out")
    )
    return {
        c: j.filter(pl.col(c).is_not_null() & pl.col(f"{c}_out").is_null()).height for c in LEGS
    }


def test_the_plain_rebuild_drops_fox_ids() -> None:
    """The seed: without the carry, 2021 loses 32 games' Fox team ids."""
    assert _lost(pl.read_parquet(REBUILD)) == {
        "fox_game_id": 0,
        "fox_home_team_id": 32,
        "fox_away_team_id": 32,
    }


def test_carry_restores_every_committed_fox_leg_and_touches_nothing_else(tmp_path: Path) -> None:
    rebuild = pl.read_parquet(REBUILD)
    out = reshapers.carry_fox_game_legs(rebuild, _tree(tmp_path), 2021)
    assert _lost(out) == dict.fromkeys(LEGS, 0)
    assert (
        out.columns == rebuild.columns
        and out.schema == rebuild.schema
        and out.height == rebuild.height
    )
    others = [c for c in rebuild.columns if c not in LEGS]
    assert out.select(others).equals(
        rebuild.select(others)
    )  # row order and every other column as built


def test_a_rebuilt_value_wins_over_the_committed_one(tmp_path: Path) -> None:
    rebuild = pl.read_parquet(REBUILD)
    gid = rebuild.filter(pl.col("fox_home_team_id").is_not_null())["espn_game_id"][0]
    dtype = rebuild.schema["fox_home_team_id"]
    rebuild = rebuild.with_columns(
        pl.when(pl.col("espn_game_id") == gid)
        .then(pl.lit("999").cast(dtype))
        .otherwise("fox_home_team_id")
        .alias("fox_home_team_id")
    )
    out = reshapers.carry_fox_game_legs(rebuild, _tree(tmp_path), 2021)
    assert (
        out.filter(pl.col("espn_game_id") == gid)["fox_home_team_id"].cast(pl.Utf8).item() == "999"
    )


def test_no_committed_season_leaves_the_rebuild_as_built(tmp_path: Path) -> None:
    rebuild = pl.read_parquet(REBUILD)
    assert reshapers.carry_fox_game_legs(rebuild, tmp_path / "empty", 2021).equals(rebuild)


def test_crosswalk_from_archive_applies_the_carry(tmp_path: Path, monkeypatch) -> None:
    """The --from-archive schedule path runs the carry for a past season (sdv-py's build stubbed with the real rebuild)."""
    assert _lost(_archive_build(tmp_path, monkeypatch, current=2027)) == dict.fromkeys(LEGS, 0)


def test_a_committed_file_without_fox_legs_leaves_the_rebuild_as_built(tmp_path: Path) -> None:
    root = tmp_path / "nba" / "crosswalk" / "parquet"
    root.mkdir(parents=True)
    pl.read_parquet(COMMITTED).drop(LEGS).write_parquet(
        root / "nba_schedule_crosswalk_2021.parquet"
    )
    rebuild = pl.read_parquet(REBUILD)
    assert reshapers.carry_fox_game_legs(rebuild, tmp_path / "nba", 2021).equals(rebuild)


def _archive_build(tmp_path: Path, monkeypatch, current: int) -> pl.DataFrame:
    import sportsdataverse.nba as nba

    root = _tree(tmp_path)
    for rel in (
        "schedules/parquet/nba_schedule_2021.parquet",
        "game_rosters/parquet/game_rosters_2021.parquet",
    ):
        (root / rel).parent.mkdir(parents=True, exist_ok=True)
        pl.DataFrame({"x": [1]}).write_parquet(root / rel)
    monkeypatch.setattr(
        nba, "nba_crosswalks_from_archive", lambda *a, **k: {"schedule": pl.read_parquet(REBUILD)}
    )
    monkeypatch.setattr(nba, "most_recent_nba_season", lambda: current)
    monkeypatch.setenv("HOOPR_NBA_ALT_DATA_ROOT", str(tmp_path / "no-alt"))
    return reshapers.crosswalk_from_archive(
        "schedule", 2021, archive_root=root, stats_root=tmp_path
    )


def test_the_current_season_is_not_carried(tmp_path: Path, monkeypatch) -> None:
    """The current season refetches Fox live, so what it returns stands."""
    assert _archive_build(tmp_path, monkeypatch, current=2021).equals(pl.read_parquet(REBUILD))
