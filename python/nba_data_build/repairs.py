"""Season-level pbp and team box repairs for upstream ESPN data defects.

Three published-data defects tracked on sportsdataverse/hoopR are repaired
here at compile time (the raw ``final.json`` payloads are stored as-scraped
and are NOT rewritten -- the repair is a build step, mirrored in
``R/espn_nba_01_pbp_creation.R``):

* **#178 -- impossible period values.** ESPN occasionally ships a play with a
  garbage period (e.g. game 400579076 carries a period-29 "25OT" row that
  belongs in period 1, appended at the END of the feed). Any row with
  ``period_number > _PERIOD_MAX`` borrows its period columns from the nearest
  valid row in the same game by ``sequence_number`` (not by feed position,
  which for 400579076 is the Q4 "End of Game" row) and has its half/game
  seconds-remaining re-derived from that row's offsets (the row's own
  clock-derived quarter seconds are kept).
* **#146 -- plays out of order / stale duplicate rows.** Some games (e.g.
  401616465) ship plays out of chronological order upstream, and some carry
  stale-score duplicate rows (ESPN double-recorded a stretch of the feed
  with earlier-game scores). Games whose scores are not monotone
  non-decreasing in stored order are stable-sorted within (game, period) by
  descending game clock (existing order kept for ties) and their
  order-dependent columns (``game_play_number``, ``lag_*``/``lead_*``)
  recomputed. Scores are never rewritten here: sportsdataverse rebuilds them
  from the scoring plays when that reproduces the official final
  (``score_source``), and a running-max clamp would rewrite the games it
  flags as ESPN's (it also worsened 128 games in 2024). A rebuilt game's
  score never falls, so the resequencer's trigger now fires only on
  ``score_source == "espn"`` games and period-repaired ones. A rebuilt
  score is a running sum in feed order, so when a ``"rebuilt"`` game is
  reordered each row keeps its own points and the running sum is
  re-accumulated in the new order (hoopR-nba-data#23); ``"espn"`` scores are
  left as ESPN shipped them.
* **#140 -- pickcenter default spreads.** ESPN's pickcenter went empty for
  2024+ seasons so every game baked the ``(2.5, home favorite, unavailable)``
  default. Games with ``game_spread_available == False`` get the real
  consensus closing line joined from the committed
  ``nba/betting_lines/closing_lines_odds_api.parquet`` lookup (built by
  ``ops/oneoff/2026-08-26_build_nba_closing_lines.py`` from The Odds API
  historical backfill; ``game_spread_available`` flips to True ONLY when a
  real book line was injected). Games with no line keep the honest default.
* **ACC-0214 -- signed spread.** ``game_spread`` is ESPN's signed home line
  (negative = home favored), ``-home_team_spread``, on every row: sdv-py before
  ACC-0214 and the lookup's own ``game_spread`` column are unsigned.

The team box repair (:func:`repair_team_box_totals`) is mirrored in
``R/espn_nba_02_team_box_creation.R``.
"""

from __future__ import annotations

from pathlib import Path

import polars as pl
from sportsdataverse.nba.nba_game_page import _repair_shifted_rebounds, _team_tov

from nba_data_build import event_order
from nba_data_build._logging import get_logger

log = get_logger()

# NBA regulation is 4 periods; the longest game ever played reached 6 OTs
# (period 10, 1951). Anything above this is upstream garbage (#178's "25OT").
_PERIOD_MAX = 10

_SPREAD_LOOKUP = Path("betting_lines") / "closing_lines_odds_api.parquet"
#: ``order_repair`` of a row the #146 resequencer moves (event order on), and the suffix its game's
#: ``order_source`` gains.
REPAIR_RESEQUENCED = "pbp_resequence_146"
SOURCE_RESEQUENCED_SUFFIX = "+resequenced"

# Period-identity columns borrowed wholesale from the donor neighbour row.
_PERIOD_COLS = ("period_number", "period", "qtr", "period_display_value", "half", "game_half")

# (lag/lead column, source column) pairs recomputed after a reorder.
_ORDER_COLS = (
    ("lag_qtr", "qtr", 1),
    ("lead_qtr", "qtr", -1),
    ("lag_half", "half", 1),
    ("lead_half", "half", -1),
    ("lag_game_half", "game_half", 1),
    ("lead_game_half", "game_half", -1),
)


def repair_pbp_season(out: pl.DataFrame, *, base: str | Path = "nba") -> pl.DataFrame:
    """Apply the three pbp repairs (period sanity, resequencing, spreads)."""
    if out.height == 0:
        return out
    out, period_games = _repair_impossible_periods(out)
    out = _resequence_disordered_games(out, force_games=period_games)
    out = _inject_closing_spreads(out, base=Path(base))
    return _sign_game_spread(out)


def _sign_game_spread(out: pl.DataFrame) -> pl.DataFrame:
    """ACC-0214: ``game_spread`` is ESPN's signed home line (negative = home favored) on every row.

    It is the negation of ``home_team_spread`` (the expected home margin), whichever sdv-py version
    processed the row: versions before ACC-0214 stored it unsigned. Mirrors the R chain's
    ``repair_nba_pbp``.
    """
    if not {"game_spread", "home_team_spread"}.issubset(out.columns):
        return out
    hts = pl.col("home_team_spread")
    return out.with_columns(
        pl.when(hts.is_not_null())
        .then((-hts).cast(out.schema["game_spread"]))
        .otherwise(pl.col("game_spread"))
        .alias("game_spread")
    )


def _bad_period() -> pl.Expr:
    return pl.col("period_number") > _PERIOD_MAX


def _repair_impossible_periods(out: pl.DataFrame) -> tuple[pl.DataFrame, list[int]]:
    """#178: borrow period identity + seconds offsets from the nearest valid row."""
    if "period_number" not in out.columns:
        return out, []
    bad = _bad_period()
    bad_rows = out.filter(bad)
    if bad_rows.height == 0:
        return out, []
    games = bad_rows["game_id"].unique().to_list()
    log.warning(
        "pbp repair (#178): %d impossible-period row(s) in game(s) %s -- repairing from neighbours",
        bad_rows.height,
        games,
    )
    # Fill from the nearest valid row in sequence order (ties keep feed order):
    # ESPN appends a re-keyed play at the end of the feed, so its feed
    # neighbour is the "End of Game" row, not the play it belongs next to.
    seq_order = "sequence_number" in out.columns
    out = out.with_row_index("_ri")
    if seq_order:
        out = out.sort(["game_id", "sequence_number", "_ri"], nulls_last=True)
    fixes = [
        pl.when(bad)
        .then(None)
        .otherwise(pl.col(c))
        .forward_fill()
        .backward_fill()
        .over("game_id")
        .alias(f"_fix_{c}")
        for c in _PERIOD_COLS
        if c in out.columns
    ]
    sec_cols = (
        "start_quarter_seconds_remaining",
        "start_half_seconds_remaining",
        "start_game_seconds_remaining",
    )
    have_secs = all(c in out.columns for c in sec_cols)
    if have_secs:
        sq = pl.col("start_quarter_seconds_remaining").cast(pl.Float64)
        for tgt in ("start_half_seconds_remaining", "start_game_seconds_remaining"):
            fixes.append(
                pl.when(bad)
                .then(None)
                .otherwise(pl.col(tgt).cast(pl.Float64) - sq)
                .forward_fill()
                .backward_fill()
                .over("game_id")
                .alias(f"_off_{tgt}")
            )
    out = out.with_columns(fixes)
    repl = [
        pl.when(bad).then(pl.col(f"_fix_{c}")).otherwise(pl.col(c)).alias(c)
        for c in _PERIOD_COLS
        if c in out.columns
    ]
    if have_secs:
        sq = pl.col("start_quarter_seconds_remaining").cast(pl.Float64)
        for tgt in ("start_half_seconds_remaining", "start_game_seconds_remaining"):
            repl.append(
                pl.when(bad)
                .then((sq + pl.col(f"_off_{tgt}")).cast(out.schema[tgt]))
                .otherwise(pl.col(tgt))
                .alias(tgt)
            )
        # The garbage row's end_* trio is garbage too (0/0/0); pin it to the
        # repaired start_* values (a zero-duration play) rather than invent one.
        for end_c, start_c in (
            ("end_quarter_seconds_remaining", "start_quarter_seconds_remaining"),
            ("end_half_seconds_remaining", "start_half_seconds_remaining"),
            ("end_game_seconds_remaining", "start_game_seconds_remaining"),
        ):
            if end_c in out.columns:
                repl.append(
                    pl.when(bad)
                    .then(pl.col(start_c).cast(out.schema[end_c]))
                    .otherwise(pl.col(end_c))
                    .alias(end_c)
                )
    out = (
        out.with_columns(repl)
        .sort("_ri")
        .drop([c for c in out.columns if c.startswith("_fix_") or c.startswith("_off_")])
        .drop("_ri")
    )
    return out, games


def _resequence_disordered_games(
    out: pl.DataFrame, *, force_games: list[int] | None = None
) -> pl.DataFrame:
    """#146: stable-sort disordered games by (period, clock desc), recompute order cols.

    Only games whose cumulative scores are NOT monotone non-decreasing in
    stored order (plus any period-repaired games, whose repaired row is
    misplaced by construction) are touched -- well-ordered games keep ESPN's
    original order, so legitimate clock corrections elsewhere are never
    reshuffled.

    The sort is stable on the stored order, so rows that share a period and a
    clock keep the order they came in: with the event order on (the default) that is
    the v3-placed order inside each tick. With the switch on and an
    ``order_index`` column, ``game_play_number`` stays ESPN's array position
    (sportsdataverse-py's contract) and ``order_index`` is rewritten to each
    row's new 0-based position in its game, so ``order_index`` keeps equal to
    the file order. A row whose ``order_index`` changes is marked in
    ``order_repair`` (:data:`REPAIR_RESEQUENCED`, joined with ``+`` to any
    sdv-py repair already there) and its game's ``order_source`` gains
    :data:`SOURCE_RESEQUENCED_SUFFIX` (``"v3_placement+resequenced"``), so a
    placed game the repair reorders no longer reads as placed in sdv-py's order
    alone. With the switch off, ``game_play_number`` is renumbered as before.
    """
    needed = {"game_id", "period_number", "home_score", "away_score"}
    if not needed.issubset(out.columns):
        return out
    viol = (pl.col("home_score").cast(pl.Int64).diff().over("game_id") < 0) | (
        pl.col("away_score").cast(pl.Int64).diff().over("game_id") < 0
    )
    games = set(out.filter(viol)["game_id"].unique().to_list()) | set(force_games or [])
    if not games:
        return out
    log.warning(
        "pbp repair (#146): %d game(s) with non-chronological plays -- resequencing %s",
        len(games),
        sorted(games)[:10],
    )
    # Per-row points of each running score, taken in the stored (feed) order a
    # "rebuilt" score was summed in, so it can be re-accumulated after the sort.
    out = out.with_row_index("_ri").with_columns(
        pl.col(c)
        .cast(pl.Int64)
        .diff()
        .fill_null(pl.col(c).cast(pl.Int64))
        .over("game_id")
        .alias(f"_pts_{c}")
        for c in ("home_score", "away_score")
    )
    affected = pl.col("game_id").is_in(sorted(games))
    aff = out.filter(affected)
    rest = out.filter(affected.not_())

    # Clock sort key: quarter seconds remaining, falling back to the raw clock;
    # rows with no clock inherit a neighbour's key so the stable sort keeps
    # them in place.
    ck = pl.col("start_quarter_seconds_remaining").cast(pl.Float64, strict=False)
    if "start_quarter_seconds_remaining" not in aff.columns:
        ck = pl.lit(None, dtype=pl.Float64)
    if "clock_minutes" in aff.columns and "clock_seconds" in aff.columns:
        ck = pl.coalesce(
            ck,
            pl.col("clock_minutes").cast(pl.Float64, strict=False) * 60
            + pl.col("clock_seconds").cast(pl.Float64, strict=False),
        )
    aff = aff.sort("_ri").with_columns(
        ck.forward_fill().backward_fill().over(["game_id", "period_number"]).alias("_ck"),
        pl.col("_ri").min().over("game_id").alias("_gmin"),
    )
    aff = aff.sort(
        ["_gmin", "period_number", "_ck", "_ri"],
        descending=[False, False, True, False],
        nulls_last=True,
    )
    # Each game block re-occupies its original _ri range so the season frame's
    # game order (game_date desc) is untouched.
    aff = aff.with_columns(
        (pl.col("_gmin") + pl.int_range(pl.len()).over("_gmin")).cast(pl.UInt32).alias("_ri")
    ).drop(["_ck", "_gmin"])
    out = pl.concat([rest, aff], how="vertical").sort("_ri")

    # Recompute the order-dependent columns for the affected games only.
    repl = []
    marks: list[str] = []
    if event_order.enabled() and "order_index" in out.columns:
        new_oi = pl.int_range(pl.len()).over("game_id").cast(out.schema["order_index"])
        out = out.with_columns(
            (affected & new_oi.ne_missing(pl.col("order_index"))).alias("_moved")
        ).with_columns(pl.col("_moved").any().over("game_id").alias("_game_moved"))
        marks = ["_moved", "_game_moved"]
        repl.append(
            pl.when(affected).then(new_oi).otherwise(pl.col("order_index")).alias("order_index")
        )
        if "order_repair" in out.columns:
            repl.append(
                pl.when(pl.col("_moved"))
                .then(
                    pl.when(pl.col("order_repair").is_null())
                    .then(pl.lit(REPAIR_RESEQUENCED))
                    .otherwise(pl.col("order_repair") + "+" + REPAIR_RESEQUENCED)
                )
                .otherwise(pl.col("order_repair"))
                .cast(out.schema["order_repair"])
                .alias("order_repair")
            )
        if "order_source" in out.columns:
            repl.append(
                pl.when(pl.col("_game_moved") & pl.col("order_source").is_not_null())
                .then(pl.col("order_source") + SOURCE_RESEQUENCED_SUFFIX)
                .otherwise(pl.col("order_source"))
                .cast(out.schema["order_source"])
                .alias("order_source")
            )
    elif "game_play_number" in out.columns:
        repl.append(
            pl.when(affected)
            .then((pl.int_range(pl.len()).over("game_id") + 1).cast(out.schema["game_play_number"]))
            .otherwise(pl.col("game_play_number"))
            .alias("game_play_number")
        )
    for col, src, shift in _ORDER_COLS:
        if col in out.columns and src in out.columns:
            repl.append(
                pl.when(affected)
                .then(pl.col(src).shift(shift).over("game_id").cast(out.schema[col], strict=False))
                .otherwise(pl.col(col))
                .alias(col)
            )
    if "score_source" in out.columns:
        rebuilt = affected & (pl.col("score_source") == "rebuilt")
        for c in ("home_score", "away_score"):
            repl.append(
                pl.when(rebuilt)
                .then(pl.col(f"_pts_{c}").cum_sum().over("game_id").cast(out.schema[c]))
                .otherwise(pl.col(c))
                .alias(c)
            )
    return out.with_columns(repl).drop("_ri", "_pts_home_score", "_pts_away_score", *marks)


def _inject_closing_spreads(out: pl.DataFrame, *, base: Path) -> pl.DataFrame:
    """#140: replace pickcenter-default spreads with real consensus closing lines."""
    lookup_path = base / _SPREAD_LOOKUP
    cols = {"game_id", "game_spread", "home_team_spread", "home_favorite", "game_spread_available"}
    if not cols.issubset(out.columns):
        return out
    if not lookup_path.exists():
        log.warning("pbp repair (#140): %s missing -- spread injection skipped", lookup_path)
        return out
    need = (pl.col("game_spread_available") == False) | pl.col(  # noqa: E712
        "game_spread_available"
    ).is_null()
    if out.filter(need).height == 0:
        return out
    lk = (
        pl.read_parquet(lookup_path)
        .select("game_id", "game_spread", "home_team_spread", "home_favorite")
        .unique(subset=["game_id"], keep="first")
        .rename(
            {
                "game_spread": "_inj_gs",
                "home_team_spread": "_inj_hts",
                "home_favorite": "_inj_hf",
            }
        )
        .with_columns(pl.col("game_id").cast(out.schema["game_id"], strict=False))
    )
    # the row order is the play order (and, switch on, the placed order), and the possession-context refresh
    # compares rows by position: the join must not move a row
    out = out.join(lk, on="game_id", how="left", maintain_order="left")
    hit = need & pl.col("_inj_hts").is_not_null()
    n_games = out.filter(hit)["game_id"].n_unique()
    if n_games:
        log.info("pbp repair (#140): injected real closing spreads for %d game(s)", n_games)
    out = out.with_columns(
        # game_spread is ESPN's signed home line (negative = home favored, sdv-py ACC-0214): the
        # negation of the lookup's home_team_spread (the lookup's own game_spread is unsigned)
        pl.when(hit)
        .then((-pl.col("_inj_hts")).cast(out.schema["game_spread"]))
        .otherwise(pl.col("game_spread"))
        .alias("game_spread"),
        pl.when(hit)
        .then(pl.col("_inj_hts").cast(out.schema["home_team_spread"]))
        .otherwise(pl.col("home_team_spread"))
        .alias("home_team_spread"),
        pl.when(hit)
        .then(pl.col("_inj_hf").cast(out.schema["home_favorite"]))
        .otherwise(pl.col("home_favorite"))
        .alias("home_favorite"),
        pl.when(hit)
        .then(pl.lit(True))
        .otherwise(pl.col("game_spread_available"))
        .alias("game_spread_available"),
    )
    return out.drop(["_inj_gs", "_inj_hts", "_inj_hf"])


def repair_team_box_totals(out: pl.DataFrame) -> pl.DataFrame:
    """Undo two faults in ESPN's NBA team boxes, with sdv-py's own rules (sportsdataverse-py #1786).

    * **2002 to 2012:** ``total_turnovers`` is twice the team's count on every row. It becomes
      ``team_turnovers``, which in these seasons (as in 1994 to 2001) already is the whole count,
      players plus team.
    * **2007-08 regular season:** the rebounds sit one column over. ``offensive_rebounds`` and
      ``defensive_rebounds`` get their own values back, and ``total_rebounds`` is team + offensive +
      defensive, as in every other season before 2021.

    Every other row comes back unchanged, and so does a repaired one. A null total stays null (2018).
    """
    if "season" not in out.columns:
        return out
    out = _repair_shifted_rebounds(out)
    if not {"turnovers", "team_turnovers", "total_turnovers"} <= set(out.columns):
        return out
    total = pl.col("total_turnovers")
    return out.with_columns(
        pl.when(total.is_not_null())
        .then(_team_tov(out.columns))
        .cast(out.schema["total_turnovers"])
        .alias("total_turnovers")
    )
