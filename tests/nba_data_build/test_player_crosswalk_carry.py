"""The player crosswalk carries a season's unmatched ESPN athletes from their other seasons, and gates the rest.

Fixtures are the real published 2009-2011 player crosswalks (provenance:
fixtures/player_crosswalk_carry/README.md). Without the carry 2010 publishes 31/546 rows with no
nba_player_id (5.7%); carrying from 2009 and 2011 alone leaves 11.
"""

from __future__ import annotations

import shutil
from pathlib import Path

import polars as pl
import pytest
from nba_data_build import build, reshapers

FIX = Path(__file__).resolve().parent / "fixtures" / "player_crosswalk_carry"
REPO_TREE = Path(__file__).resolve().parents[2] / "nba"


def _tree(tmp_path: Path, seasons=(2009, 2010, 2011)) -> Path:
    root = tmp_path / "nba"
    (root / "crosswalk" / "parquet").mkdir(parents=True)
    for s in seasons:
        name = f"nba_player_crosswalk_{s}.parquet"
        shutil.copy(FIX / name, root / "crosswalk" / "parquet" / name)
    return root


def _season(s: int) -> pl.DataFrame:
    return pl.read_parquet(FIX / f"nba_player_crosswalk_{s}.parquet")


def test_carry_fills_2010_from_its_neighbors_and_touches_no_matched_row(tmp_path: Path) -> None:
    d = _season(2010)
    out = reshapers.carry_player_ids(d, _tree(tmp_path), 2010)
    assert (d["nba_player_id"].null_count(), out["nba_player_id"].null_count()) == (31, 11)
    assert out.schema == d.schema and out.height == d.height
    carried = out.filter(pl.col("match_method") == "espn_id_carry")
    assert carried.height == 20
    assert set(carried["match_keys"]) == {"espn_athlete_id"}
    # every row that was matched is byte-identical
    matched = d["nba_player_id"].is_not_null()
    assert out.filter(matched).equals(d.filter(matched))
    # a carried id is the one that ESPN athlete holds in 2009 or 2011
    ref = pl.concat([_season(2009), _season(2011)]).filter(pl.col("nba_player_id").is_not_null())
    pairs = ref.select("espn_athlete_id", "nba_player_id").unique()
    assert carried.join(pairs, on=["espn_athlete_id", "nba_player_id"], how="anti").height == 0


def test_carry_is_a_no_op_without_other_seasons(tmp_path: Path) -> None:
    d = _season(2010)
    assert reshapers.carry_player_ids(d, _tree(tmp_path, seasons=(2010,)), 2010).equals(d)


def _row(espn: str, nba: str | None, season: int = 2010) -> dict:
    return {
        "season": season,
        "espn_athlete_id": espn,
        "espn_full_name": f"p{espn}",
        "nba_player_id": nba,
        "nba_player_name": None if nba is None else f"p{espn}",
        "match_method": "unmatched" if nba is None else "exact_name",
        "match_confidence": None if nba is None else 1.0,
        "match_keys": None if nba is None else "game_id+team+name+jersey",
    }


def _write(root: Path, season: int, rows: list[dict]) -> None:
    pl.DataFrame(rows, schema_overrides={"season": pl.Int32}).write_parquet(
        root / "crosswalk" / "parquet" / f"nba_player_crosswalk_{season}.parquet"
    )


def test_carry_skips_an_espn_id_the_seasons_disagree_on_and_a_stats_id_held_by_someone_else(
    tmp_path: Path,
) -> None:
    root = tmp_path / "nba"
    (root / "crosswalk" / "parquet").mkdir(parents=True)
    _write(root, 2009, [_row("1", "100", 2009), _row("2", "200", 2009), _row("3", "300", 2009)])
    _write(root, 2011, [_row("1", "101", 2011), _row("4", "400", 2011)])
    d = pl.DataFrame(
        [
            _row("1", None),
            _row("2", None),
            _row("3", None),
            _row("9", "300"),
            _row("4", None),
            _row("4", "400"),
        ],
        schema_overrides={"season": pl.Int32},
    )
    out = reshapers.carry_player_ids(d, root, 2010)
    got = dict(out.select("espn_athlete_id", "nba_player_id").unique().iter_rows())
    # 1: 2009 says 100, 2011 says 101 -> nothing; 3: 300 is already ESPN 9's in 2010 -> nothing;
    # 2: carried; 4: its own other stint holds 400 in 2010 -> the open stint takes it too
    assert out.filter(pl.col("espn_athlete_id") == "1")["nba_player_id"].to_list() == [None]
    assert out.filter(pl.col("espn_athlete_id") == "3")["nba_player_id"].to_list() == [None]
    assert got["2"] == "200"
    assert out.filter(pl.col("espn_athlete_id") == "4")["nba_player_id"].to_list() == ["400", "400"]


def test_gate_passes_the_carried_season_and_fails_a_regressed_one(tmp_path: Path) -> None:
    d = _season(2010)
    reshapers.check_player_match_rate(reshapers.carry_player_ids(d, _tree(tmp_path), 2010), 2010)
    with pytest.raises(ValueError, match="2010: 31/546"):
        reshapers.check_player_match_rate(d, 2010)  # 5.7% uncarried


def test_build_season_raises_before_writing_a_season_over_the_ceiling(
    tmp_path, monkeypatch
) -> None:
    base = _tree(tmp_path, seasons=())
    bad = _season(2010).with_columns(pl.lit(None, pl.String).alias("nba_player_id"))
    monkeypatch.setattr(reshapers, "crosswalk_from_archive", lambda *a, **k: bad)
    with pytest.raises(build.BuildError, match="player_crosswalk 2010"):
        build.build_season(
            "player_crosswalk", 2010, base=base, from_archive=True, archive_root=base
        )
    assert not list((base / "crosswalk" / "parquet").glob("*.parquet"))


@pytest.mark.archive
def test_every_committed_season_passes_the_gate_after_the_carry() -> None:
    paths = sorted((REPO_TREE / "crosswalk" / "parquet").glob("nba_player_crosswalk_*.parquet"))
    assert paths
    for p in paths:
        s = int(p.stem.rsplit("_", 1)[1])
        reshapers.check_player_match_rate(
            reshapers.carry_player_ids(pl.read_parquet(p), REPO_TREE, s), s
        )
