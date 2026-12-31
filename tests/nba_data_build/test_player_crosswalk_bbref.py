"""bbref_player_id on the player crosswalk: joined from the committed list, changing nothing else."""

from __future__ import annotations

import hashlib
from pathlib import Path

import polars as pl
import pytest
from nba_data_build import build, reshapers

XWALK = Path(__file__).resolve().parents[2] / "nba" / "crosswalk" / "parquet"


def _committed(season: int) -> pl.DataFrame:
    path = XWALK / f"nba_player_crosswalk_{season}.parquet"
    if not path.exists():
        pytest.skip(f"{path.name} not in this checkout")
    return pl.read_parquet(path).drop("bbref_player_id", strict=False)


def test_the_list_is_the_documented_copy():
    digest = hashlib.sha256(reshapers.BBREF_IDS_CSV.read_bytes()).hexdigest()
    assert digest in (reshapers.BBREF_IDS_CSV.parent / "README.md").read_text(encoding="utf-8")


@pytest.mark.parametrize("season", [2003, 2024])
def test_ids_are_added_last_and_nothing_else_changes(season):
    before = _committed(season)
    out = reshapers.add_bbref_ids(before)
    assert out.columns == [*before.columns, "bbref_player_id"]
    assert out.schema["bbref_player_id"] == pl.Utf8
    assert out.drop("bbref_player_id").equals(before)
    assert reshapers.add_bbref_ids(out).equals(out)  # a second pass replaces the column
    assert out.filter(pl.col("nba_player_id").is_null())["bbref_player_id"].null_count() == (
        out["nba_player_id"].null_count()
    )
    pairs = out.drop_nulls("bbref_player_id").select("nba_player_id", "bbref_player_id").unique()
    assert pairs["bbref_player_id"].is_unique().all() and pairs["nba_player_id"].is_unique().all()


def test_known_players():
    out = reshapers.add_bbref_ids(_committed(2003))
    ids = dict(
        out.drop_nulls("nba_player_id").select("nba_player_id", "bbref_player_id").iter_rows()
    )
    assert ids["977"] == "bryanko01"  # Kobe Bryant
    assert ids["893"] == "jordami01"  # Michael Jordan


def test_an_integer_id_is_refused():
    with pytest.raises(TypeError, match="nba_player_id"):
        reshapers.add_bbref_ids(pl.DataFrame({"nba_player_id": [977]}))


def test_fill_writes_the_season_and_only_the_player_crosswalk(tmp_path):
    before = _committed(2003)
    pq = tmp_path / "crosswalk" / "parquet"
    pq.mkdir(parents=True)
    before.write_parquet(pq / "nba_player_crosswalk_2003.parquet")
    build.build_season("player_crosswalk", 2003, base=tmp_path, fill_bbref=True)
    got = pl.read_parquet(pq / "nba_player_crosswalk_2003.parquet")
    assert got.drop("bbref_player_id").equals(before)
    assert got["bbref_player_id"].is_not_null().sum() > 400
    with pytest.raises(ValueError, match="player_crosswalk only"):
        build.build_season("team_crosswalk", 2003, base=tmp_path, fill_bbref=True)


def test_partial_release_requires_readback_before_success(tmp_path, monkeypatch):
    from nba_data_build import publish
    from nba_data_build.config import REGISTRY

    spec = REGISTRY["player_crosswalk"]
    pq = tmp_path / "crosswalk/parquet/nba_player_crosswalk_2021.parquet"
    pq.parent.mkdir(parents=True)
    _committed(2021).write_parquet(pq)
    build.build_season("player_crosswalk", 2021, base=tmp_path, fill_bbref=True)
    files = publish._dataset_files(spec, 2021, tmp_path)
    remote = {p.name: publish._sha256(p) for p in files if p != pq}
    monkeypatch.setattr(publish, "_release_digests", lambda tag, repo: remote.copy())
    calls = []

    def run():
        return publish.publish_dataset(spec, 2021, base=tmp_path, runner=calls.append)

    with pytest.raises(RuntimeError, match="unverified release"):
        run()
    assert [Path(call[3]).name for call in calls] == [pq.name]
    remote[pq.name] = publish._sha256(pq)
    assert run()["uploaded"] == 0
