"""Parity: Python play_by_play vs the R-released parquet oracle, FULL 2025 season.

Port provenance: ``hoopR:::helper_espn_nba_pbp``
(``hoopR-nba-data/R/espn_nba_01_pbp_creation.R``). Oracle:
``hoopR-nba-data/nba/pbp/parquet/play_by_play_2025.parquet`` -- the full
committed season asset (624,997 rows), built from the real sibling
``hoopR-nba-raw`` checkout (not a 3-game fixture).

Known divergence (xfail, not swallowed): game 401703391 play 443 carries a
literal ``type.abbreviation: "NA"`` string in the raw payload; the Python
build surfaces it (payload-faithful), the R oracle shows it as null for that
one row. 624,996/624,997 rows match exactly including that column. This is
the same class of caveat the WNBA template documents for pbp column order --
the raw repo may have been re-scraped since the R oracle was compiled.
"""

import polars as pl
import pytest
from nba_data_build.reshapers import second_chance_columns
from sportsdataverse._basketball_pbp_flags import DESCRIPTOR_SCHEMA
from sportsdataverse._espn_basketball_roles import ROLE_COLUMNS

from tests.nba_data_build._parity_helpers import assert_parquet_parity
from tests.nba_data_build.conftest import oracle_path

KEYS = ["game_id", "game_play_number"]

NAME_COLS = ("athlete_name_1", "athlete_name_2", "athlete_name_3")

# sdv-py enrich_release_pbp (#1524): labeled actor roles, shot_distance and the play-text flags
ENRICH_COLS = (*ROLE_COLUMNS, *DESCRIPTOR_SCHEMA)
# sdv-py >= the score-repair PR rebuilds home_score/away_score from the scoring plays and adds
# score_source; sdv-py's tests/test_basketball_score_repair.py owns that contract, so the two
# score columns leave the oracle comparison and score_source is an allowed additive column.
SCORE_COLS = ("home_score", "away_score")
# sportsdataverse-py #1412: the second-chance play flags the pbp build appends (test_second_chance.py
# checks their values against a hand count).
# sportsdataverse-py #1491: with the event order on (the default) the build places the rows by the v3
# event order and appends these five (test_event_order.py checks the order); with SDV_PBP_EVENT_ORDER=0,
# as built_base builds for the R oracle, the build carries none.
ORDER_COLS = ("order_index", "order_repair", "order_source", "v3_game_id", "v3_action_number")
ADDITIVE_COLS = (*NAME_COLS, "score_source", *second_chance_columns()["pbp"], *ENRICH_COLS, *ORDER_COLS)


@pytest.mark.xfail(
    reason=(
        "one row (game 401703391, play 443) carries a real payload "
        "type_abbreviation='NA' where the R oracle shows null -- see module "
        "docstring; 624996/624997 rows match exactly"
    ),
    strict=True,
)
def test_pbp_parity_full_2025(built_base):
    py = pl.read_parquet(built_base / "pbp" / "parquet" / "play_by_play_2025.parquet")
    # Additive name columns (2026-07): joined per game from boxscore.players.
    # The only legitimate misses are non-players (e.g. coach technicals).
    has_id = py.filter(pl.col("athlete_id_1").is_not_null())
    matched = has_id.filter(pl.col("athlete_name_1").is_not_null()).height
    assert matched >= 0.99 * has_id.height, (
        f"athlete_name_1 resolved on {matched}/{has_id.height} id-bearing rows"
    )
    oracle = oracle_path("pbp", "play_by_play")
    sample = [
        c for c in pl.read_parquet_schema(str(oracle)) if c not in KEYS and c not in SCORE_COLS
    ]
    for c in SCORE_COLS:  # left the value comparison; keep the dtype contract
        assert py.schema[c] == pl.read_parquet_schema(str(oracle))[c], c
    assert_parquet_parity(
        py,
        oracle,
        keys=KEYS,
        sample_cols=sample,
        py_only_additive=ADDITIVE_COLS,
        # pbp column order is payload-first-seen; matches the WNBA template's
        # rationale (raw repo re-scraped since the oracle was compiled).
        require_order=False,
        # Deliberate improvement: R/jsonlite has no int64, so the released
        # `id` is Float64; the Python producer emits exact Int64.
        dtype_upgrades={"id": (pl.Int64(), pl.Float64())},
    )


def test_pbp_row_and_column_count_match_oracle(built_base):
    # Cheap, always-green sanity check independent of the one-row xfail above.
    py = pl.read_parquet(built_base / "pbp" / "parquet" / "play_by_play_2025.parquet")
    r = pl.read_parquet(oracle_path("pbp", "play_by_play"))
    assert py.shape[0] == r.shape[0]
    # built_base builds with SDV_PBP_EVENT_ORDER=0 (the oracle's array order): no order columns
    assert set(py.columns) == set(r.columns) | (set(ADDITIVE_COLS) - set(ORDER_COLS))
