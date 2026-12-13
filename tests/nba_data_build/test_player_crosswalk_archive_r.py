"""The R archive player crosswalk (R/nba_player_crosswalk_helpers.R) agrees with sdv-py's.

The synthetic test runs in CI (skipped without Rscript and the R packages); the archive test
rebuilds one real season in R and compares it to the committed Python-built parquet.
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
R_PKGS = ("arrow", "dplyr", "purrr", "tibble", "glue", "cli", "jsonlite", "data.table", "stringi")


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


@pytest.mark.archive
def test_r_archive_build_matches_the_committed_python_season() -> None:
    """2010 rebuilt in R from the archive (then carried) equals the committed parquet (commit 83d1522b)."""
    if not _r_ready():
        pytest.skip("needs Rscript with " + ", ".join(R_PKGS))
    if not (STATS_ROOT / "boxscoretraditionalv3" / "2010").is_dir():
        pytest.skip(f"needs the stats archive at {STATS_ROOT}")
    res = subprocess.run(
        [
            "Rscript",
            "tests/r/player_crosswalk_parity.R",
            "--seasons",
            "2010",
            "--stats_root",
            str(STATS_ROOT),
        ],
        cwd=REPO,
        capture_output=True,
        text=True,
    )
    assert res.returncode == 0 and "PARITY OK" in res.stdout, res.stdout + res.stderr
