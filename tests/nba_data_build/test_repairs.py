"""Unit checks for the pbp upstream-defect repairs (hoopR #178 / #146 / #140)."""

import polars as pl
import pytest
from nba_data_build.repairs import repair_pbp_season


def _game(game_id, rows):
    """rows: (seq, period, clock_secs, home, away)."""
    return pl.DataFrame(
        {
            "game_id": pl.Series([game_id] * len(rows), dtype=pl.Int32),
            "sequence_number": pl.Series([r[0] for r in rows], dtype=pl.Int32),
            "period_number": pl.Series([r[1] for r in rows], dtype=pl.Int32),
            "period": pl.Series([r[1] for r in rows], dtype=pl.Int32),
            "qtr": pl.Series([r[1] for r in rows], dtype=pl.Int32),
            "period_display_value": [f"{r[1]}th Quarter" for r in rows],
            "half": pl.Series([1 if r[1] <= 2 else 2 for r in rows], dtype=pl.Int32),
            "game_half": pl.Series([1 if r[1] <= 2 else 2 for r in rows], dtype=pl.Int32),
            "start_quarter_seconds_remaining": pl.Series([r[2] for r in rows], dtype=pl.Float64),
            "start_half_seconds_remaining": pl.Series(
                [r[2] + (720 if r[1] in (1, 3) else 0) for r in rows], dtype=pl.Float64
            ),
            "start_game_seconds_remaining": pl.Series(
                [r[2] + (4 - min(r[1], 4)) * 720 for r in rows], dtype=pl.Float64
            ),
            "end_quarter_seconds_remaining": pl.Series([r[2] for r in rows], dtype=pl.Float64),
            "end_half_seconds_remaining": pl.Series([r[2] for r in rows], dtype=pl.Float64),
            "end_game_seconds_remaining": pl.Series([r[2] for r in rows], dtype=pl.Float64),
            "clock_minutes": pl.Series([r[2] // 60 for r in rows], dtype=pl.Int32),
            "clock_seconds": pl.Series([r[2] % 60 for r in rows], dtype=pl.Float64),
            "home_score": pl.Series([r[3] for r in rows], dtype=pl.Int32),
            "away_score": pl.Series([r[4] for r in rows], dtype=pl.Int32),
            "game_play_number": pl.Series(range(1, len(rows) + 1), dtype=pl.Int32),
            "lag_qtr": pl.Series([None] + [r[1] for r in rows[:-1]], dtype=pl.Int32),
            "lead_qtr": pl.Series([r[1] for r in rows[1:]] + [None], dtype=pl.Int32),
            "game_spread": pl.Series(
                [-2.5] * len(rows), dtype=pl.Float64
            ),  # ESPN home line: home favored
            "home_team_spread": pl.Series([2.5] * len(rows), dtype=pl.Float64),
            "home_favorite": pl.Series([True] * len(rows), dtype=pl.Boolean),
            "game_spread_available": pl.Series([False] * len(rows), dtype=pl.Boolean),
        }
    )


def test_impossible_period_repaired_from_neighbours(tmp_path):
    g = _game(1, [(1, 1, 700, 0, 0), (2, 1, 650, 2, 0), (3, 1, 600, 2, 2), (4, 2, 700, 4, 2)])
    # corrupt row 2 to a "25OT" period with garbage seconds
    g = g.with_columns(
        pl.when(pl.col("sequence_number") == 3)
        .then(pl.lit(29, dtype=pl.Int32))
        .otherwise(pl.col("period_number"))
        .alias("period_number")
    )
    out = repair_pbp_season(g, base=tmp_path)
    assert out["period_number"].max() <= 8
    fixed = out.filter(pl.col("sequence_number") == 3)
    assert fixed["period_number"][0] == 1
    assert fixed["start_game_seconds_remaining"][0] == 600 + 3 * 720


def test_disordered_game_resequenced(tmp_path):
    # a period-1 play misplaced at the end of the game (score bounces back)
    g = _game(
        2,
        [(1, 1, 700, 0, 0), (2, 1, 650, 2, 0), (3, 2, 700, 4, 2), (4, 1, 660, 2, 0)],
    )
    out = repair_pbp_season(g, base=tmp_path)
    assert out["sequence_number"].to_list() == [1, 4, 2, 3]
    hs = out["home_score"].to_list()
    assert all(b >= a for a, b in zip(hs, hs[1:]))
    assert out["game_play_number"].to_list() == [1, 2, 3, 4]
    assert out["lag_qtr"].to_list() == [None, 1, 1, 1]
    assert out["lead_qtr"].to_list() == [1, 1, 2, None]


def test_scores_are_never_rewritten(tmp_path):
    # 401616465 pattern (stale-score duplicate row, already clock-ordered): the resequencer
    # finds nothing to move and no step rewrites scores -- sportsdataverse owns them
    # (score_source), and the retired running-max clamp worsened 128 games in 2024.
    g = _game(7, [(1, 1, 700, 0, 0), (2, 1, 650, 10, 13), (3, 1, 640, 3, 4), (4, 1, 600, 12, 13)])
    out = repair_pbp_season(g, base=tmp_path)
    assert out["sequence_number"].to_list() == [1, 2, 3, 4]
    assert out["home_score"].to_list() == [0, 10, 3, 12]
    assert out["away_score"].to_list() == [0, 13, 4, 13]


def test_ordered_game_untouched(tmp_path):
    g = _game(3, [(1, 1, 700, 0, 0), (2, 1, 650, 2, 0), (3, 2, 700, 4, 2)])
    out = repair_pbp_season(g, base=tmp_path)
    assert out.equals(g)


def test_spread_injection_from_lookup(tmp_path):
    g = _game(4, [(1, 1, 700, 0, 0), (2, 1, 650, 2, 0)])
    (tmp_path / "betting_lines").mkdir(parents=True)
    pl.DataFrame(
        {
            "game_id": pl.Series([4], dtype=pl.Int64),
            "game_spread": [7.5],
            "home_team_spread": [-7.5],
            "home_favorite": [False],
        }
    ).write_parquet(tmp_path / "betting_lines" / "closing_lines_odds_api.parquet")
    out = repair_pbp_season(g, base=tmp_path)
    assert out["game_spread"].to_list() == [7.5, 7.5]  # away favored: ESPN's home line is +7.5
    assert out["home_team_spread"].to_list() == [-7.5, -7.5]
    assert out["home_favorite"].to_list() == [False, False]
    assert out["game_spread_available"].to_list() == [True, True]


#: Two real rows of the committed nba/betting_lines/closing_lines_odds_api.parquet (read 2026-12-15): PR CI
#: does not check out nba/, so they are copied here; test_real_lookup_rows_match_the_copy pins the copy.
REAL_LOOKUP_ROWS = {
    "game_id": [401224686, 401224688],  # home favored by 2.5; away favored by 7.5
    "game_spread": [2.5, 7.5],  # the lookup's own column: unsigned
    "home_team_spread": [2.5, -7.5],
    "home_favorite": [True, False],
    "home_point": [-2.5, 7.5],  # the books' home line
}


@pytest.mark.archive
def test_real_lookup_rows_match_the_copy():
    from pathlib import Path

    real = (
        Path(__file__).resolve().parents[2]
        / "nba"
        / "betting_lines"
        / "closing_lines_odds_api.parquet"
    )
    rows = (
        pl.read_parquet(real)
        .filter(pl.col("game_id").is_in(REAL_LOOKUP_ROWS["game_id"]))
        .sort("game_id")
    )
    assert rows.select(list(REAL_LOOKUP_ROWS)).to_dict(as_series=False) == REAL_LOOKUP_ROWS


def test_spread_injection_signs_the_line_from_the_real_lookup(tmp_path):
    """ACC-0214: the injected game_spread is ESPN's signed home line, -home_team_spread, which is the
    lookup's own home_point; the lookup's game_spread column is unsigned."""
    rows = pl.DataFrame(REAL_LOOKUP_ROWS, schema_overrides={"game_id": pl.Int64})
    (tmp_path / "betting_lines").mkdir(parents=True)
    rows.write_parquet(tmp_path / "betting_lines" / "closing_lines_odds_api.parquet")
    games = pl.concat([_game(gid, [(1, 1, 700, 0, 0)]) for gid in REAL_LOOKUP_ROWS["game_id"]])
    out = repair_pbp_season(games, base=tmp_path).group_by("game_id").first().sort("game_id")
    assert out["game_spread"].to_list() == REAL_LOOKUP_ROWS["home_point"] == [-2.5, 7.5]
    assert out["home_team_spread"].to_list() == [2.5, -7.5]
    assert out["home_favorite"].to_list() == [True, False]


def test_every_row_gets_the_signed_line(tmp_path):
    """ACC-0214: a real line an older processor stored unsigned (2.5, home favored) is published as ESPN's
    signed home line, -home_team_spread, with or without an injection."""
    g = _game(8, [(1, 1, 700, 0, 0)]).with_columns(
        pl.lit(2.5).alias("game_spread"), pl.lit(True).alias("game_spread_available")
    )
    assert repair_pbp_season(g, base=tmp_path)["game_spread"].to_list() == [-2.5]


def test_spread_untouched_when_available_or_unmatched(tmp_path):
    g = _game(5, [(1, 1, 700, 0, 0)]).with_columns(
        pl.lit(True).alias("game_spread_available"),
        pl.lit(-9.0).alias("game_spread"),
        pl.lit(9.0).alias("home_team_spread"),
    )
    g2 = _game(6, [(1, 1, 700, 0, 0)])
    both = pl.concat([g, g2])
    (tmp_path / "betting_lines").mkdir(parents=True)
    pl.DataFrame(
        {
            "game_id": pl.Series([5], dtype=pl.Int64),
            "game_spread": [1.0],
            "home_team_spread": [1.0],
            "home_favorite": [True],
        }
    ).write_parquet(tmp_path / "betting_lines" / "closing_lines_odds_api.parquet")
    out = repair_pbp_season(both, base=tmp_path)
    # game 5 already had a real line -> untouched; game 6 has no lookup row -> default kept
    assert out.filter(pl.col("game_id") == 5)["game_spread"].to_list() == [-9.0]
    assert out.filter(pl.col("game_id") == 6)["game_spread"].to_list() == [-2.5]
    assert out.filter(pl.col("game_id") == 6)["game_spread_available"].to_list() == [False]


def test_period_repaired_rebuilt_game_400579076(tmp_path):
    # hoopR-nba-data#23 on the real game: ESPN appends sequence 30 ("Joey Dorsey makes
    # layup", Q1 9:18 putback) at the END of the feed with period 29, so the rebuilt running
    # score puts the layup's 2 points on the last row (118-127). The fixture is the
    # pre-repair per-game frame from hoopR-nba-raw's final.json (pbp reshaper output).
    from pathlib import Path

    g = pl.read_parquet(Path(__file__).parent / "fixtures" / "pbp_400579076_prerepair.parquet")
    assert g["score_source"].unique().to_list() == ["rebuilt"]
    out = repair_pbp_season(g, base=tmp_path)
    assert out.height == g.height
    # placed by sequence order: period 1, right after its own Q1 9:18 offensive rebound
    rows = out.with_row_index("i")
    lay = rows.filter(pl.col("text") == "Joey Dorsey makes layup")
    assert lay["period_number"].to_list() == [1]
    i = lay["i"][0]
    assert out["sequence_number"][i - 1 : i + 2].to_list() == [30, 30, 31]
    # seconds offsets borrowed from that rebound row, not from Q4's "End of Game"
    for c in ("start_half_seconds_remaining", "start_game_seconds_remaining"):
        assert out[c][i] == out[c][i - 1], c
    # the running score is re-accumulated in the new order: monotone, layup scores 2 for
    # the away side at that point, official final unchanged
    for c in ("home_score", "away_score"):
        s = out[c].to_list()
        assert all(b >= a for a, b in zip(s, s[1:])), c
    assert out["away_score"][i] == out["away_score"][i - 1] + 2
    assert out.select(pl.col("home_score", "away_score").last()).row(0) == (118, 127)


def _with_context(g: pl.DataFrame) -> pl.DataFrame:
    # what pbp_reshaper's enrich_release_pbp adds per game: the roles, the descriptor flags, the possession context
    from sportsdataverse._basketball_pbp_flags import espn_descriptor_flags
    from sportsdataverse._basketball_possession_context import espn_possession_context
    from sportsdataverse._espn_basketball_roles import add_roles

    return espn_possession_context(espn_descriptor_flags(add_roles(g, {})), pro=True)


def test_repairs_recount_the_possession_context_of_the_games_they_move(tmp_path):
    from pathlib import Path

    from nba_data_build import reshapers
    from sportsdataverse._basketball_possession_context import (
        ESPN_CONTEXT_SCHEMA,
        espn_possession_context,
    )

    fx = Path(__file__).parent / "fixtures"
    moved = _with_context(pl.read_parquet(fx / "pbp_400579076_prerepair.parquet"))
    # a well-ordered game the repairs leave alone, with a context value no recount would give
    kept = _with_context(pl.read_parquet(fx / "second_chance_401703371_pbp.parquet")).with_columns(
        pl.lit(-7.0)
        .cast(ESPN_CONTEXT_SCHEMA["seconds_into_possession"])
        .alias("seconds_into_possession")
    )
    cols = [c for c in moved.columns if c in kept.columns]
    before = pl.concat([kept.select(cols), moved.select(cols)], how="vertical_relaxed")
    after = repair_pbp_season(before, base=tmp_path)
    out = reshapers._refresh_possession_context(before, after)
    ctx = list(ESPN_CONTEXT_SCHEMA)
    assert out.height == after.height
    assert out.drop(ctx).equals(
        after.drop(ctx)
    )  # only the context columns change, rows keep their order
    hit = pl.col("game_id") == 400579076
    want = espn_possession_context(after.filter(hit), pro=True).select(ctx)
    assert out.filter(hit).select(ctx).equals(want)
    assert not after.filter(hit).select(ctx).equals(want)  # the stale context really was stale
    assert out.filter(hit.not_()).equals(after.filter(hit.not_()))
    assert out.filter(hit.not_())["seconds_into_possession"].unique().to_list() == [-7.0]


@pytest.mark.parametrize(
    "key", ["id", "period_number", "game_play_number", "home_score", "away_score"]
)
def test_any_fingerprint_change_recounts_only_that_game(key):
    from pathlib import Path

    from nba_data_build import reshapers
    from sportsdataverse._basketball_possession_context import ESPN_CONTEXT_SCHEMA

    fx = Path(__file__).parent / "fixtures"
    sentinel = (
        pl.lit(-7.0)
        .cast(ESPN_CONTEXT_SCHEMA["seconds_into_possession"])
        .alias("seconds_into_possession")
    )
    a = _with_context(pl.read_parquet(fx / "second_chance_401703371_pbp.parquet")).with_columns(
        sentinel
    )
    b = _with_context(pl.read_parquet(fx / "pbp_400579076_prerepair.parquet")).with_columns(
        sentinel
    )
    cols = [c for c in a.columns if c in b.columns]
    before = pl.concat([a.select(cols), b.select(cols)], how="vertical_relaxed")
    # one row of game 401703371 moves on this key alone; game 400579076 is untouched
    row = 10
    after = before.with_columns(
        pl.when(pl.int_range(pl.len()) == row)
        .then(pl.col(key) + 1)
        .otherwise(pl.col(key))
        .alias(key)
    )
    out = reshapers._refresh_possession_context(before, after)
    moved = out.filter(pl.col("game_id") == 401703371)["seconds_into_possession"]
    assert -7.0 not in moved.to_list()  # recounted
    assert out.filter(pl.col("game_id") == 400579076).equals(
        after.filter(pl.col("game_id") == 400579076)
    )
    assert out.drop(list(ESPN_CONTEXT_SCHEMA)).equals(after.drop(list(ESPN_CONTEXT_SCHEMA)))


def test_refresh_keeps_a_row_without_a_game_id():
    from pathlib import Path

    from nba_data_build import reshapers

    fx = Path(__file__).parent / "fixtures"
    g = _with_context(pl.read_parquet(fx / "pbp_400579076_prerepair.parquet"))
    before = g.with_columns(
        pl.when(pl.int_range(pl.len()) == 0)
        .then(None)
        .otherwise(pl.col("game_id"))
        .alias("game_id")
    )
    after = before.with_columns(
        pl.when(pl.int_range(pl.len()) == 5)
        .then(pl.col("home_score") + 1)
        .otherwise(pl.col("home_score"))
    )
    out = reshapers._refresh_possession_context(before, after)
    assert out.height == after.height
    assert out["game_id"].null_count() == 1
