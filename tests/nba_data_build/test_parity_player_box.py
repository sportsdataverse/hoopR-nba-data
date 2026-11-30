"""Parity: Python player_box vs the R-released parquet oracle, FULL 2025 season.

Port provenance: ``hoopR:::helper_espn_nba_player_box``. Oracle:
``hoopR-nba-data/nba/player_box/parquet/player_box_2025.parquet`` (35,250
rows, 1,324 games incl. DNP athletes), built from the real sibling
``hoopR-nba-raw`` checkout.
"""

import polars as pl
from nba_data_build.reshapers import second_chance_columns

from tests.nba_data_build._parity_helpers import assert_parquet_parity
from tests.nba_data_build.conftest import oracle_path

#: sportsdataverse-py #1412: the second-chance columns the player_box build appends (test_second_chance.py
#: checks their values against a hand count); every oracle column keeps full parity.
SC_COLS = second_chance_columns()["player_box"]
KEYS = ["game_id", "athlete_id"]


def test_player_box_parity_full_2025(built_base):
    py = pl.read_parquet(built_base / "player_box" / "parquet" / "player_box_2025.parquet")
    oracle = oracle_path("player_box", "player_box")
    sample = [c for c in pl.read_parquet_schema(str(oracle)) if c not in KEYS]
    assert_parquet_parity(py, oracle, keys=KEYS, sample_cols=sample, py_only_additive=SC_COLS)
