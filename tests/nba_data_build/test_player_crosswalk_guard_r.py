"""The R player crosswalk's publish guard (``xw_check_publish``) says what the Python one says.

Both judge the same real builds of the 2027 crosswalk, one of which lost 526 of its 610 players
and every NBA id. The R halves skip where R is missing, as the CI runner is.
"""

from __future__ import annotations

import os
import subprocess
from pathlib import Path

import polars as pl
import pytest
from nba_data_build import publish_guard

from .test_player_crosswalk_archive_r import R_HELPERS, REPO, _r_ready

FIXTURES = Path(__file__).parent / "fixtures" / "player_crosswalk_guard"
STAGE = REPO / "R" / "nba_13_player_crosswalk_creation.R"

needs_r = pytest.mark.skipif(not _r_ready(), reason="Rscript or its packages are missing")

PROBLEMS = """
args <- commandArgs(trailingOnly = TRUE)
source(args[1])
rd <- function(p) as.data.frame(arrow::read_parquet(p))
writeLines(xw_publish_problems(rd(args[2]), rd(args[3])))
"""

CHECK = """
args <- commandArgs(trailingOnly = TRUE)
source(args[1])
rd <- function(p) as.data.frame(arrow::read_parquet(p))
published <- switch(args[3],
  none = function(y) NULL,
  fails = function(y) stop("HTTP 503"),
  function(y) rd(args[3])
)
xw_check_publish(rd(args[2]), 2027, published = published)
"""


def _rscript(code: str, *args, **env) -> subprocess.CompletedProcess[str]:
    return subprocess.run(
        ["Rscript", "-e", code, *map(str, args)],
        capture_output=True,
        text=True,
        encoding="utf-8",
        env={**os.environ, publish_guard.SKIP_ENV: "", **env},
    )


def _pairs(tmp_path: Path) -> list[tuple[Path, Path]]:
    """(new, published) pairs: the committed builds, and the good one cut at each limit."""
    before, lost, after = (FIXTURES / f"2027_{n}.parquet" for n in ("before", "lost", "next"))
    pairs = [(lost, before), (after, lost), (after, before), (before, before)]
    df = pl.read_parquet(before)
    for name, frame in {
        "six_players_fewer": df.head(df.height - 6),  # 1% of 610 is 6.1
        "seven_players_fewer": df.head(df.height - 7),
        "column_gone": df.drop("fox_player"),
        "ids_nulled": df.with_columns(nba_player_id=pl.lit(None, dtype=pl.String)),
        "extra_column": df.with_columns(new_col=pl.lit("x")),
    }.items():
        frame.write_parquet(tmp_path / f"{name}.parquet")
        pairs.append((tmp_path / f"{name}.parquet", before))
    return pairs


def test_python_refuses_the_lost_build_and_takes_the_next():
    before, lost, after = (FIXTURES / f"2027_{n}.parquet" for n in ("before", "lost", "next"))
    assert "distinct espn_athlete_id fell from 610 to 84" in publish_guard._compare(
        "player_crosswalk", lost, before
    )
    assert publish_guard._compare("player_crosswalk", after, lost) == []


@needs_r
def test_r_finds_the_same_problems_as_python(tmp_path):
    seen = {}
    for new, old in _pairs(tmp_path):
        want = publish_guard._compare("player_crosswalk", new, old)
        done = _rscript(PROBLEMS, R_HELPERS, new, old)
        assert done.returncode == 0, done.stderr
        assert done.stdout.splitlines() == want, (new.name, old.name)
        seen[new.stem] = len(want)
    # Both answers occur, so an R guard that never (or always) objects fails here.
    assert seen["six_players_fewer"] == seen["2027_before"] == seen["extra_column"] == 0
    assert min(seen[k] for k in ("seven_players_fewer", "column_gone", "ids_nulled")) > 0


@needs_r
@pytest.mark.parametrize(
    ("new", "published", "skip", "ok", "says"),
    [
        ("lost", "2027_before", "", False, "distinct espn_athlete_id fell from 610 to 84"),
        ("lost", "2027_before", "0", False, "Not published"),
        ("lost", "2027_before", "1", True, "publishing anyway"),
        ("next", "2027_lost", "", True, "publish guard ok"),
        ("next", "none", "", True, "publish guard ok"),
        ("next", "fails", "", False, "could not compare with the published file: HTTP 503"),
    ],
)
def test_r_check_stops_only_a_loss(new, published, skip, ok, says):
    old = FIXTURES / f"{published}.parquet"
    done = _rscript(
        CHECK,
        R_HELPERS,
        FIXTURES / f"2027_{new}.parquet",
        old if old.exists() else published,
        **{publish_guard.SKIP_ENV: skip},
    )
    assert (done.returncode == 0) is ok, done.stderr
    # cli wraps a long message to the console width
    assert says in " ".join((done.stdout + done.stderr).split())


def test_the_stage_checks_before_its_first_write():
    code = STAGE.read_text(encoding="utf-8")
    check = code.index("if (!no_publish) xw_check_publish(xwalk, y)")
    for write in ("saveRDS(", "write_parquet(", "sportsdataverse_save", "xw_upsert_manifest("):
        assert check < code.index(write), write


# Runs only the stage's manifest-upload statements, with a stand-in for the uploader.
MANIFEST = """
args <- commandArgs(trailingOnly = TRUE)
blocks <- Filter(
  function(e) grepl("upload_nba_manifest|manifest not uploaded", paste(deparse(e), collapse = " ")),
  as.list(parse(args[1]))
)
stopifnot(length(blocks) > 0)
env <- new.env()
env$source <- function(...) NULL
env$upload_nba_manifest <- function(...) cat("UPLOADED")
env$manifest_path <- "unused.csv"
env$no_publish <- args[2] == "TRUE"
env$failed <- if (args[3] == "none") integer() else as.integer(args[3])
for (b in blocks) eval(b, env)
"""


@needs_r
@pytest.mark.parametrize(
    ("no_publish", "failed", "uploads"),
    [("FALSE", "none", True), ("FALSE", "2027", False), ("TRUE", "none", False)],
)
def test_a_refused_season_leaves_the_published_manifest(no_publish, failed, uploads):
    done = _rscript(MANIFEST, STAGE, no_publish, failed)
    assert done.returncode == 0, done.stderr
    assert ("UPLOADED" in done.stdout) is uploads
    assert ("manifest not uploaded" in done.stderr) is (failed != "none")
