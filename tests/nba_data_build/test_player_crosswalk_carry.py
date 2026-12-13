"""The player crosswalk carries a season's unmatched ESPN athletes from their other seasons, and gates the rest.

Fixtures are the real published 2009-2011 player crosswalks (provenance:
fixtures/player_crosswalk_carry/README.md). Without the carry 2010 publishes 31/546 rows with no
nba_player_id (5.7%); carrying from 2009 and 2011 alone leaves 11.
"""

from __future__ import annotations

import datetime
import functools
import re
import shutil
import subprocess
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


SCHEMA = {
    "season": pl.Int32,
    "espn_athlete_id": pl.String,
    "nba_player_id": pl.String,
    "nba_player_name": pl.String,
    "match_method": pl.String,
    "match_confidence": pl.Float64,
    "match_keys": pl.String,
}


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
    pl.DataFrame(rows, schema_overrides=SCHEMA).write_parquet(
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
        schema_overrides=SCHEMA,
    )
    out = reshapers.carry_player_ids(d, root, 2010)
    got = dict(out.select("espn_athlete_id", "nba_player_id").unique().iter_rows())
    # 1: 2009 says 100, 2011 says 101 -> nothing; 3: 300 is already ESPN 9's in 2010 -> nothing;
    # 2: carried; 4: its own other stint holds 400 in 2010 -> the open stint takes it too
    assert out.filter(pl.col("espn_athlete_id") == "1")["nba_player_id"].to_list() == [None]
    assert out.filter(pl.col("espn_athlete_id") == "3")["nba_player_id"].to_list() == [None]
    assert got["2"] == "200"
    assert out.filter(pl.col("espn_athlete_id") == "4")["nba_player_id"].to_list() == ["400", "400"]


def _carried(row: dict) -> dict:
    return {**row, "match_method": "espn_id_carry", "match_keys": "espn_athlete_id"}


def test_carry_never_sources_a_carried_row_two_open_athletes_never_share_an_id_and_a_stint_keeps_its_id(
    tmp_path: Path,
) -> None:
    root = tmp_path / "nba"
    (root / "crosswalk" / "parquet").mkdir(parents=True)
    _write(
        root,
        2009,
        [
            _carried(_row("5", "500", 2009)),  # only evidence for 5 is a carry: not a source
            _row("6", "600", 2009),
            _row("8", "801", 2009),
        ],
    )
    _write(root, 2011, [_row("7", "600", 2011)])  # 6 and 7 both point at 600
    d = pl.DataFrame(
        [_row("5", None), _row("6", None), _row("7", None), _row("8", None), _row("8", "800")],
        schema_overrides=SCHEMA,
    )
    out = reshapers.carry_player_ids(d, root, 2010)
    ids = {
        e: out.filter(pl.col("espn_athlete_id") == e)["nba_player_id"].to_list()
        for e in ("5", "6", "7", "8")
    }
    # 5: self-supported only; 6/7: would share 600; 8: holds 800 in 2010, a carried 801 would split it
    assert ids == {"5": [None], "6": [None], "7": [None], "8": [None, "800"]}
    assert out.equals(d)


def test_carry_takes_the_last_non_null_name_and_the_lowest_confidence(tmp_path: Path) -> None:
    root = tmp_path / "nba"
    (root / "crosswalk" / "parquet").mkdir(parents=True)
    _write(
        root,
        2008,
        [{**_row("1", "100", 2008), "nba_player_name": "Old Name", "match_confidence": 0.95}],
    )
    _write(
        root,
        2009,
        [{**_row("1", "100", 2009), "nba_player_name": "New Name", "match_confidence": 0.9}],
    )
    _write(
        root, 2011, [{**_row("1", "100", 2011), "nba_player_name": None, "match_confidence": 1.0}]
    )
    d = pl.DataFrame([_row("1", None)], schema_overrides=SCHEMA)
    got = reshapers.carry_player_ids(d, root, 2010).row(0, named=True)
    assert (got["nba_player_id"], got["nba_player_name"], got["match_confidence"]) == (
        "100",
        "New Name",
        0.9,
    )
    # the real 2010 fixture: Yao Ming's stats name is "Ming Yao" in 2009 and 2011
    yao = reshapers.carry_player_ids(_season(2010), _tree(tmp_path / "t"), 2010).filter(
        pl.col("espn_athlete_id") == "1722"
    )
    assert yao.select("nba_player_id", "nba_player_name", "match_method").rows() == [
        ("2397", "Ming Yao", "espn_id_carry")
    ]


R_HELPERS = Path(__file__).resolve().parents[2] / "R" / "nba_player_crosswalk_helpers.R"


def test_r_and_python_ceilings_agree() -> None:
    text = R_HELPERS.read_text()
    for r_name, py in (
        ("xw_max_unmatched_share", reshapers.MAX_PLAYER_UNMATCHED_SHARE),
        ("xw_max_unmatched_share_opening", reshapers.MAX_PLAYER_UNMATCHED_SHARE_OPENING),
    ):
        m = re.search(rf"^{r_name} <- ([0-9.]+)$", text, re.M)
        assert m and float(m.group(1)) == py, r_name
    month, day = reshapers.OPENING_WEEKS_END
    assert f'xw_opening_weeks_end <- "{month:02d}-{day:02d}"' in text


@functools.cache
def _r_ready() -> bool:
    """Rscript with arrow + dplyr installed (a bare runner may have R without them)."""
    if shutil.which("Rscript") is None:
        return False
    probe = ["Rscript", "-e", "library(arrow); library(dplyr)"]
    return subprocess.run(probe, capture_output=True).returncode == 0


R_DRIVER = """
a <- commandArgs(trailingOnly = TRUE)
suppressPackageStartupMessages(library(dplyr))
source(a[1])
d <- as.data.frame(arrow::read_parquet(a[2]))
arrow::write_parquet(xw_carry_player_ids(d, as.integer(a[3]), xw_dir = a[4]), a[5])
"""


def _r_carry(tmp_path: Path, d: pl.DataFrame, season: int, xw_dir: Path) -> pl.DataFrame:
    src, dst = tmp_path / f"in_{season}.parquet", tmp_path / f"r_{season}.parquet"
    d.write_parquet(src)
    driver = tmp_path / "driver.R"
    driver.write_text(R_DRIVER)
    subprocess.run(
        ["Rscript", str(driver), str(R_HELPERS), str(src), str(season), str(xw_dir), str(dst)],
        check=True,
        capture_output=True,
    )
    return pl.read_parquet(dst)


def test_r_twin_matches_python_on_the_real_fixtures_and_the_rule_cases(tmp_path: Path) -> None:
    if not _r_ready():
        pytest.skip("needs Rscript with dplyr + arrow")
    cols = [
        "espn_athlete_id",
        "nba_player_id",
        "nba_player_name",
        "match_method",
        "match_confidence",
        "match_keys",
    ]
    xw = _tree(tmp_path)
    cases = [(_season(s), s, xw) for s in (2009, 2010, 2011)]
    rule = tmp_path / "rule" / "nba"
    (rule / "crosswalk" / "parquet").mkdir(parents=True)
    _write(
        rule,
        2009,
        [
            _carried(_row("5", "500", 2009)),
            _row("6", "600", 2009),
            _row("8", "801", 2009),
            _row("2", "200", 2009),
        ],
    )
    _write(rule, 2011, [_row("7", "600", 2011), _row("1", "101", 2011)])
    d = pl.DataFrame(
        [_row(e, None) for e in ("1", "2", "5", "6", "7", "8")]
        + [_row("8", "800"), _row("9", "300")],
        schema_overrides=SCHEMA,
    )
    cases.append((d, 2010, rule))
    for frame, season, root in cases:
        py = reshapers.carry_player_ids(frame, root, season).select(cols)
        r = _r_carry(tmp_path, frame, season, root / "crosswalk" / "parquet").select(cols)
        assert r.schema == py.schema
        assert r.equals(py), season


def test_gate_passes_the_carried_season_and_fails_a_regressed_one(tmp_path: Path) -> None:
    d = _season(2010)
    reshapers.check_player_match_rate(reshapers.carry_player_ids(d, _tree(tmp_path), 2010), 2010)
    with pytest.raises(ValueError, match="2010: 31/546"):
        reshapers.check_player_match_rate(d, 2010)  # 5.7% uncarried


def test_gate_loosens_only_for_the_opening_weeks() -> None:
    d = _season(2010)  # 31/546 = 5.7%: over 3%, under the opening 15%
    reshapers.check_player_match_rate(d, 2010, today=datetime.date(2009, 11, 14))
    with pytest.raises(ValueError, match="over the 3% ceiling"):
        reshapers.check_player_match_rate(d, 2010, today=datetime.date(2009, 11, 15))
    empty_leg = d.with_columns(pl.lit(None, pl.String).alias("nba_player_id"))
    with pytest.raises(ValueError, match="opening-weeks ceiling"):
        reshapers.check_player_match_rate(empty_leg, 2010, today=datetime.date(2009, 10, 21))


def test_carry_treats_a_stats_id_held_by_a_null_espn_row_as_taken(tmp_path: Path) -> None:
    root = tmp_path / "nba"
    (root / "crosswalk" / "parquet").mkdir(parents=True)
    _write(root, 2009, [_row("1", "100", 2009)])
    d = pl.DataFrame(
        [_row("1", None), {**_row("x", "100"), "espn_athlete_id": None}], schema_overrides=SCHEMA
    )
    assert reshapers.carry_player_ids(d, root, 2010).equals(d)


@pytest.mark.parametrize("from_archive", [True, False])
def test_build_season_raises_before_writing_a_season_over_the_ceiling(
    tmp_path, monkeypatch, from_archive
) -> None:
    base = _tree(tmp_path, seasons=())
    bad = _season(2010).with_columns(pl.lit(None, pl.String).alias("nba_player_id"))
    monkeypatch.setattr(reshapers, "crosswalk_from_archive", lambda *a, **k: bad)
    monkeypatch.setitem(reshapers.SEASON_BUILDERS, "player_crosswalk", lambda *a, **k: bad)
    with pytest.raises(build.BuildError, match="player_crosswalk 2010"):
        build.build_season(
            "player_crosswalk", 2010, base=base, from_archive=from_archive, archive_root=base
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
