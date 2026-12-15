"""Offline parity: the R chain's ``repair_nba_pbp()`` vs ``nba_data_build.repairs.repair_pbp_season`` on the spread.

ACC-0214: ``game_spread`` is ESPN's signed home line (negative = home favored) on every row, the negation of
``home_team_spread``. Both pipelines inject the committed Odds API closing line and then sign every row; this
runs the R function itself on the same frames (two real lookup games, 401224686 home favored and 401224688 away
favored, plus a game with no lookup row stored the old unsigned way) and compares the spread columns.
"""

from __future__ import annotations

import shutil
import subprocess
from pathlib import Path

import polars as pl
import pytest
from nba_data_build.repairs import repair_pbp_season

from tests.nba_data_build.test_repairs import REAL_LOOKUP_ROWS, _game

REPO = Path(__file__).resolve().parents[1]

# Evaluate only the script's function definitions and UPPER_CASE constants: sourcing the whole stage script runs it.
_R = r"""
args <- commandArgs(trailingOnly = TRUE)
for (e in parse(args[[1]])) {
  if (is.call(e) && identical(e[[1]], as.name("<-")) && is.name(e[[2]]) &&
      ((is.call(e[[3]]) && identical(e[[3]][[1]], as.name("function"))) ||
       grepl("^[A-Z][A-Z0-9_]*$", as.character(e[[2]])))) eval(e)
}
stopifnot(exists("repair_nba_pbp"))
`%>%` <- dplyr::`%>%`
df <- as.data.frame(arrow::read_parquet(args[[2]]))
setwd(args[[4]])  # repair_nba_pbp reads nba/betting_lines/... relative to the working directory
out <- repair_nba_pbp(df)
arrow::write_parquet(out, args[[3]])
"""


def test_r_repair_signs_the_spread_like_python(tmp_path):
    rscript = shutil.which("Rscript")
    if rscript is None:
        pytest.skip("Rscript is not on PATH; the R chain's spread repair is unchecked")
    have = subprocess.run(
        [
            rscript,
            "--vanilla",
            "-e",
            'quit(status = !all(sapply(c("arrow", "dplyr", "cli"), requireNamespace, quietly = TRUE)))',
        ],
        check=False,
        timeout=120,
    )
    if have.returncode != 0:
        pytest.skip("R lacks arrow, dplyr or cli; the R chain's spread repair is unchecked")
    base = tmp_path / "base"
    (base / "nba" / "betting_lines").mkdir(parents=True)
    pl.DataFrame(REAL_LOOKUP_ROWS, schema_overrides={"game_id": pl.Int64}).write_parquet(
        base / "nba" / "betting_lines" / "closing_lines_odds_api.parquet"
    )
    games = pl.concat(
        [_game(gid, [(1, 1, 700, 0, 0), (2, 1, 650, 2, 0)]) for gid in (401224686, 401224688)]
        + [
            _game(9, [(1, 1, 700, 0, 0)]).with_columns(
                pl.lit(2.5).alias("game_spread"), pl.lit(True).alias("game_spread_available")
            )
        ]
    )
    src, out, script = tmp_path / "in.parquet", tmp_path / "out.parquet", tmp_path / "repair.R"
    games.write_parquet(src)
    script.write_text(_R, encoding="utf-8")
    subprocess.run(
        [
            rscript,
            "--vanilla",
            str(script),
            str(REPO / "R" / "espn_nba_01_pbp_creation.R"),
            str(src),
            str(out),
            str(base),
        ],
        check=True,
        timeout=300,
    )
    cols = ["game_id", "game_spread", "home_team_spread", "home_favorite", "game_spread_available"]
    got = (
        pl.read_parquet(out)
        .select(cols)
        .with_columns(pl.col("game_id").cast(pl.Int64))
        .unique()
        .sort("game_id")
    )
    want = (
        repair_pbp_season(games, base=base / "nba")
        .select(cols)
        .with_columns(pl.col("game_id").cast(pl.Int64))
        .unique()
        .sort("game_id")
    )
    assert want["game_spread"].to_list() == [
        -2.5,
        -2.5,
        7.5,
    ]  # game 9 (unsigned 2.5, home favored), then the lookup
    assert got.rows() == want.rows()
