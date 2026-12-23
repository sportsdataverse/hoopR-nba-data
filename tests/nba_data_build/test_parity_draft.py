"""Parity: Python draft vs the R script's own output on the same capture.

Port provenance: ``parse_one_pick`` in ``R/espn_nba_08_draft_creation.R``. The
capture and the oracle are committed (``tests/fixtures/draft/README.md``), so
this runs in CI. It is not compared with the published 2025 file, which was
built from the 2026 draft.
"""

import json
import shutil
from pathlib import Path

import polars as pl
import pytest
from nba_data_build import reshapers

from tests.nba_data_build._parity_helpers import assert_parquet_parity

FX = Path(__file__).resolve().parents[1] / "fixtures" / "draft"
RAW = FX / "raw"
ORACLE = FX / "r_output" / "draft_2025.parquet"


@pytest.fixture(scope="module")
def draft(tmp_path_factory) -> pl.DataFrame:
    return reshapers.SEASON_BUILDERS["draft"](2025, raw_root=RAW, base=tmp_path_factory.mktemp("draft"))


def test_draft_parity_full_2025(draft):
    keys = ["overall_pick", "round", "pick"]
    sample = [c for c in pl.read_parquet_schema(str(ORACLE)) if c not in keys]
    assert_parquet_parity(draft, ORACLE, keys=keys, sample_cols=sample)


def test_draft_row_order_is_r_arrange_order(draft):
    # assert_parquet_parity sorts both sides, so it cannot see row order. R
    # ends in arrange(overall_pick, round, pick) -- pin it unsorted.
    oracle = pl.read_parquet(ORACLE)
    assert draft["overall_pick"].to_list() == oracle["overall_pick"].to_list()
    assert draft["athlete_id"].to_list() == oracle["athlete_id"].to_list()


def test_every_row_is_the_player_and_team_picked(draft):
    raw = json.loads((RAW / "nba/draft/json/2025.json").read_text(encoding="utf-8"))
    teams = {str(t["id"]): t for t in raw["teams"]}
    built = {row["overall_pick"]: row for row in draft.iter_rows(named=True)}
    assert len(built) == len(raw["picks"]) == 59
    for pick in raw["picks"]:
        row = built[pick["overall"]]
        assert str(row["athlete_id"]) == pick["athlete"]["id"]
        assert row["athlete_display_name"] == pick["athlete"]["displayName"]
        assert row["team_abbreviation"] == teams[str(row["team_id"])]["abbreviation"]


def test_a_capture_of_another_years_draft_is_refused(tmp_path):
    raw_root = tmp_path / "raw"
    target = raw_root / "nba/draft/json/2026.json"
    target.parent.mkdir(parents=True)
    shutil.copy(RAW / "nba/draft/json/2025.json", target)
    with pytest.raises(ValueError, match="2025"):
        reshapers.SEASON_BUILDERS["draft"](2026, raw_root=raw_root, base=tmp_path / "out")
