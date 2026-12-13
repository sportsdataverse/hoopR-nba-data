"""The R archive player crosswalk (R/nba_player_crosswalk_helpers.R) agrees with sdv-py's.

The Python half of the synthetic tests runs in CI; the R half is local-only, because the CI
runner has no R (``_r_ready()`` is false there and those tests skip after the Python
asserts). The archive tests rebuild real seasons in R and compare every column with the
committed Python-built parquet; they also need the local stats archive.
"""

from __future__ import annotations

import functools
import os
import shutil
import subprocess
from pathlib import Path

import polars as pl
import pytest

archive = pytest.importorskip("sportsdataverse._crosswalk_basketball_archive")
common = pytest.importorskip("sportsdataverse._common_crosswalk_basketball")

REPO = Path(__file__).resolve().parents[2]
R_HELPERS = REPO / "R" / "nba_player_crosswalk_helpers.R"
R_PKGS = (
    "arrow",
    "dplyr",
    "purrr",
    "tibble",
    "glue",
    "cli",
    "jsonlite",
    "data.table",
    "stringi",
    "optparse",
    "rlang",
    "tictoc",
)


@functools.cache
def _r_ready() -> bool:
    """Rscript with every package the helpers use (a bare runner may have R without them)."""
    if shutil.which("Rscript") is None:
        return False
    probe = ["Rscript", "-e", "; ".join(f"library({p})" for p in R_PKGS)]
    return subprocess.run(probe, capture_output=True).returncode == 0


R_DRIVER = """
args <- commandArgs(trailingOnly = TRUE)
suppressPackageStartupMessages(library(dplyr))
source(args[1])
left <- as.data.frame(arrow::read_parquet(args[2]))
right <- as.data.frame(arrow::read_parquet(args[3]))
arrow::write_parquet(xw_vote_block_matches(left, right), args[4])
names <- arrow::read_parquet(args[5])
pairs <- arrow::read_parquet(args[6])
arrow::write_parquet(tibble::tibble(key = xw_normalize_name(names$name)), args[7])
arrow::write_parquet(tibble::tibble(jw = mapply(xw_jaro_winkler, pairs$a, pairs$b)), args[8])
"""

L = {
    "block": pl.String,
    "espn_team_id": pl.Int32,
    "id": pl.String,
    "name_key": pl.String,
    "jersey": pl.String,
}
R = {"block": pl.String, "id": pl.String, "name_key": pl.String, "jersey": pl.String}

# a1 matches s1 in g1 and s9 in g2 exactly: a tie, left unmatched. a2 is "yang hansen" against
# "hansen yang" (name_order). a3 is one of two "chris johnson" rows, picked by jersey 8 over s7
# (exact-name tie-break). a4 pairs on Jaro-Winkler. a5 has a blank key; b1's block has no stats
# side. b2 ties two "jon smith" rows on Jaro-Winkler, broken by jersey 4.
LEFT = pl.DataFrame(
    [
        ("g1|1", 1, "a1", "john smith", "1"),
        ("g1|1", 1, "a2", "yang hansen", "2"),
        ("g1|1", 1, "a3", "chris johnson", "8"),
        ("g1|1", 1, "a4", "nicolas batum", "5"),
        ("g1|1", 1, "a5", "", None),
        ("g2|1", 1, "a1", "john smith", "1"),
        ("g2|1", 1, "a3", "chris johnson", "8"),
        ("g3|2", 2, "b1", "kevin durant", "35"),
        ("g4|2", 2, "b2", "jon smyth", "4"),
    ],
    schema=L,
    orient="row",
)
RIGHT = pl.DataFrame(
    [
        ("g1|1", "s1", "john smith", "1"),
        ("g1|1", "s2", "hansen yang", "2"),
        ("g1|1", "s7", "chris johnson", "7"),
        ("g1|1", "s8", "chris johnson", "8"),
        ("g1|1", "s4", "nicholas batum", "5"),
        ("g2|1", "s9", "john smith", "1"),
        ("g2|1", "s8", "chris johnson", "8"),
        ("g4|2", "t3", "jon smith", "3"),
        ("g4|2", "t4", "jon smith", "4"),
    ],
    schema=R,
    orient="row",
)
NAMES = [
    "Nikola Jokić",
    "Đorđe Pavlović",  # Đ, ø and ı have no NFKD decomposition: dropped, not transliterated
    "Søren Ørsted",
    "Sertaç Şanlı",
    "Kelly Oubre Jr.",
    "Shaquille O'Neal",
    "D’Angelo Russell",
    "Karl-Anthony Towns",
    "J.J. Redick",
    "Gary Payton II",
    "  Mo   Bamba ",
    "",
    None,
]
JW_PAIRS = [
    ("nicolas batum", "nicholas batum"),
    ("jon smyth", "jon smith"),
    ("dwayne", "duane"),
    ("martha", "marhta"),
    ("abcdef", "badcfe"),
    ("ab", "ba"),
    ("abc", ""),
    ("same", "same"),
]


def test_r_vote_block_matches_and_normalizer_agree_with_python(tmp_path: Path) -> None:
    py = archive.vote_block_matches(LEFT, RIGHT).sort("espn_team_id", "espn_athlete_id")
    got = {
        r["espn_athlete_id"]: (r["right_id"], r["match_method"]) for r in py.iter_rows(named=True)
    }
    # the cases are live in Python, so agreement below is not vacuous
    assert got == {
        "a2": ("s2", "name_order"),
        "a3": ("s8", "exact_name"),
        "a4": ("s4", "fuzzy_jw"),
        "b2": ("t4", "fuzzy_jw"),
    }
    if not _r_ready():
        pytest.skip("needs Rscript with " + ", ".join(R_PKGS))
    paths = {
        k: tmp_path / f"{k}.parquet"
        for k in ("left", "right", "out", "names", "pairs", "keys", "jw")
    }
    LEFT.write_parquet(paths["left"])
    RIGHT.write_parquet(paths["right"])
    pl.DataFrame({"name": NAMES}, schema={"name": pl.String}).write_parquet(paths["names"])
    pl.DataFrame(JW_PAIRS, schema=["a", "b"], orient="row").write_parquet(paths["pairs"])
    driver = tmp_path / "driver.R"
    driver.write_text(R_DRIVER)
    args = [str(paths[k]) for k in ("left", "right", "out", "names", "pairs", "keys", "jw")]
    subprocess.run(["Rscript", str(driver), str(R_HELPERS), *args], check=True, capture_output=True)

    r = pl.read_parquet(paths["out"]).sort("espn_team_id", "espn_athlete_id")
    assert r.schema == py.schema
    assert r.equals(py)
    assert pl.read_parquet(paths["keys"])["key"].to_list() == [
        common.normalize_name(n) for n in NAMES
    ]
    assert pl.read_parquet(paths["jw"])["jw"].to_list() == [
        common.jaro_winkler(a, b) for a, b in JW_PAIRS
    ]


STATS_ROOT = Path(
    os.environ.get("HOOPR_NBA_STATS_RAW_ROOT") or REPO.parent / "hoopR-nba-stats-raw/nba_stats/json"
)


FILL_DRIVER = """
args <- commandArgs(trailingOnly = TRUE)
suppressPackageStartupMessages(library(dplyr))
source(args[1])
built <- as.data.frame(arrow::read_parquet(args[2]))
arrow::write_parquet(xw_fill_alt_legs(built, 2027L, xw_dir = args[3]), args[4])
arrow::write_parquet(xw_fill_alt_legs(built, 2026L, xw_dir = args[3]), args[5])
"""
ALT = [
    "fox_athlete_id",
    "fox_player",
    "fox_jersey",
    "fox_position_group",
    "yahoo_player_id",
    "yahoo_player_name",
]


def test_r_fill_alt_legs_keeps_the_committed_fox_and_yahoo_legs(tmp_path: Path) -> None:
    """A built NA takes the committed value, a built value wins, an unknown key stays NA."""
    if not _r_ready():
        pytest.skip("needs Rscript with " + ", ".join(R_PKGS))
    key_schema = {"espn_team_id": pl.Int32, "espn_athlete_id": pl.String}
    built = (
        pl.DataFrame(
            {
                "espn_team_id": [1, 1, 2],
                "espn_athlete_id": ["10", "11", "12"],
                "season": [2027] * 3,
            },
            schema={**key_schema, "season": pl.Int32},
        )
        .with_columns(*[pl.lit(None, pl.String).alias(c) for c in ALT])
        .with_columns(
            pl.when(pl.col("espn_athlete_id") == "11")
            .then(pl.lit("r11"))
            .otherwise(None)
            .alias("fox_player")
        )
    )
    committed = pl.DataFrame(
        {"espn_team_id": [1, 1, 3], "espn_athlete_id": ["10", "11", "12"]}, schema=key_schema
    ).with_columns(*[(pl.lit(c + "_") + pl.col("espn_athlete_id")).alias(c) for c in ALT])
    paths = {k: tmp_path / f"{k}.parquet" for k in ("built", "filled", "nofile")}
    built.write_parquet(paths["built"])
    committed.write_parquet(tmp_path / "nba_player_crosswalk_2027.parquet")
    driver = tmp_path / "fill.R"
    driver.write_text(FILL_DRIVER)
    subprocess.run(
        [
            "Rscript",
            str(driver),
            str(R_HELPERS),
            str(paths["built"]),
            str(tmp_path),
            str(paths["filled"]),
            str(paths["nofile"]),
        ],
        check=True,
        capture_output=True,
    )
    got = pl.read_parquet(paths["filled"])
    assert got["fox_athlete_id"].to_list() == ["fox_athlete_id_10", "fox_athlete_id_11", None]
    assert got["yahoo_player_name"].to_list() == [
        "yahoo_player_name_10",
        "yahoo_player_name_11",
        None,
    ]
    assert got["fox_player"].to_list() == ["fox_player_10", "r11", None]
    assert got.drop(ALT).equals(built.drop(ALT))
    # no committed file for the season: the columns stay as built
    assert pl.read_parquet(paths["nofile"]).equals(built)


MANIFEST_DRIVER = """
args <- commandArgs(trailingOnly = TRUE)
suppressPackageStartupMessages(library(dplyr))
source(args[1])
xw_upsert_manifest(args[2], 2011L, 30L)
xw_upsert_manifest(args[2], 2009L, 10L)
xw_upsert_manifest(args[2], 2010L, 20L)
xw_upsert_manifest(args[2], 2011L, 31L)
"""


def test_r_upsert_manifest_keeps_one_row_per_season_sorted(tmp_path: Path) -> None:
    """Insert when absent, replace a season's row, keep the column types, sort by season."""
    if not _r_ready():
        pytest.skip("needs Rscript with " + ", ".join(R_PKGS))
    driver = tmp_path / "manifest.R"
    driver.write_text(MANIFEST_DRIVER)
    manifest = tmp_path / "nba_player_crosswalk_in_data_repo.csv"
    subprocess.run(
        ["Rscript", str(driver), str(R_HELPERS), str(manifest)], check=True, capture_output=True
    )
    got = pl.read_csv(manifest)
    assert got.columns == ["season", "row_count", "generated_at_utc", "source_endpoint"]
    assert got["season"].to_list() == [2009, 2010, 2011]
    assert got["row_count"].to_list() == [10, 20, 31]
    assert got.schema["season"] == pl.Int64 and got.schema["row_count"] == pl.Int64
    assert got["source_endpoint"].unique().to_list() == ["hoopR::nba_player_crosswalk()"]


STAGE = "R/nba_13_player_crosswalk_creation.R"


def _git_status() -> str:
    return subprocess.run(
        ["git", "status", "--porcelain"], cwd=REPO, capture_output=True, text=True, check=True
    ).stdout


def _run_stage(*args: str) -> subprocess.CompletedProcess[str]:
    return subprocess.run(["Rscript", STAGE, *args], cwd=REPO, capture_output=True, text=True)


@pytest.mark.parametrize(
    ("args", "code", "says"),
    [
        (["-s", "2028", "--no_publish"], 0, "preseason"),
        (["-s", "2010", "--no_publish", "--stats_root", "no/such/archive"], 1, "failed"),
        (["-s", "2027", "-e", "2026", "--no_publish"], 1, "start_year <= end_year"),
    ],
    ids=["no-espn-parquet-skips", "missing-archive-fails", "start-after-end-fails"],
)
def test_r_stage_exit_codes(args: list[str], code: int, says: str) -> None:
    """Local-only (needs R): no build reaches the stats archive, and the tree stays as it was."""
    if not _r_ready():
        pytest.skip("needs Rscript with " + ", ".join(R_PKGS))
    before = _git_status()
    res = _run_stage(*args)
    assert res.returncode == code, res.stdout + res.stderr
    assert says in res.stdout + res.stderr
    assert _git_status() == before


def test_r_stage_refuses_out_dir_without_no_publish(tmp_path: Path) -> None:
    """--out_dir on a publish run would upload a partial manifest: stop before any build."""
    if not _r_ready():
        pytest.skip("needs Rscript with " + ", ".join(R_PKGS))
    before = _git_status()
    res = _run_stage("-s", "2010", "--out_dir", str(tmp_path / "out"))
    assert res.returncode == 1 and "--out_dir needs --no_publish" in res.stderr, res.stderr
    assert "Compiling" not in res.stdout + res.stderr
    assert not (tmp_path / "out").exists()
    res = _run_stage("-s", "2010", "--no_publish", "--out_dir", "nba/crosswalk")
    assert res.returncode == 1 and "must not be the tracked" in res.stderr, res.stderr
    assert _git_status() == before


def _parity(*args: str) -> subprocess.CompletedProcess[str]:
    res = subprocess.run(
        ["Rscript", "tests/r/player_crosswalk_parity.R", "--stats_root", str(STATS_ROOT), *args],
        cwd=REPO,
        capture_output=True,
        text=True,
    )
    print(res.stdout)  # the per-season parity table, shown with pytest -s
    return res


@pytest.mark.archive
@pytest.mark.parametrize("season", [2010, 2019])
def test_r_archive_build_matches_the_committed_python_season(season: int) -> None:
    """The season rebuilt through xw_stage_season (build, carry, Fox / Yahoo fill, gate)
    equals the polars-written parquet committed in the working tree, in every column and in
    row order."""
    if not _r_ready():
        pytest.skip("needs Rscript with " + ", ".join(R_PKGS))
    if not (STATS_ROOT / "boxscoretraditionalv3" / str(season)).is_dir():
        pytest.skip(f"needs the stats archive at {STATS_ROOT}")
    res = _parity("--seasons", str(season))
    assert res.returncode == 0 and "PARITY OK" in res.stdout, res.stdout + res.stderr


@pytest.mark.archive
def test_r_stage_script_output_matches_the_committed_season(tmp_path: Path) -> None:
    """The stage script itself (-s 2010 --no_publish --out_dir tmp) writes a parquet equal to
    the committed one, and leaves the tree as it was."""
    if not _r_ready():
        pytest.skip("needs Rscript with " + ", ".join(R_PKGS))
    if not (STATS_ROOT / "boxscoretraditionalv3" / "2010").is_dir():
        pytest.skip(f"needs the stats archive at {STATS_ROOT}")
    before = _git_status()
    out = tmp_path / "out"
    res = _run_stage(
        "-s", "2010", "--no_publish", "--out_dir", str(out), "--stats_root", str(STATS_ROOT)
    )
    assert res.returncode == 0, res.stdout + res.stderr
    assert _git_status() == before
    assert not (out / "nba_player_crosswalk_in_data_repo.csv").exists()
    cand = out / "parquet" / "nba_player_crosswalk_2010.parquet"
    res = _parity("--seasons", "2010", "--candidate", str(cand))
    assert res.returncode == 0 and "PARITY OK" in res.stdout, res.stdout + res.stderr
