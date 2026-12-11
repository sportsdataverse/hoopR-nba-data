"""The SDV_PBP_EVENT_ORDER switch, and the fail-loudly guards of the per-game build.

The order checks run on real placed games (tests/fixtures/event_order/README.md); the guard checks
drive ``build_season`` through its control flow with a stand-in reshaper.
"""

from pathlib import Path

import polars as pl
import pytest
from nba_data_build import build, cli, event_order, reshapers
from nba_data_build.build import BuildError, build_season
from nba_data_build.repairs import repair_pbp_season
from sportsdataverse.basketball.espn_v3_placement import PLACEMENT_COLUMNS
from sportsdataverse.nba.nba_second_chance import player_second_chance_box, second_chance_plays

FIXTURES = Path(__file__).resolve().parents[1] / "fixtures" / "event_order"
#: The five columns v3 placement appends (sportsdataverse-py 5c82945c).
ORDER_COLS = ("order_index", "order_repair", "order_source", "v3_game_id", "v3_action_number")
SC_COLS = (
    "possession_number",
    "offense_team_id",
    "chance_number",
    "is_second_chance_play",
    "sc_play_pts",
)


@pytest.fixture
def order_on(monkeypatch):
    monkeypatch.setenv(event_order.ENV, "1")


@pytest.fixture
def order_off(monkeypatch):
    monkeypatch.setenv(event_order.ENV, "0")


def _fixture(game_id: int) -> pl.DataFrame:
    return pl.read_parquet(FIXTURES / f"nba_pbp_{game_id}_placed.parquet")


# --- the switch ----------------------------------------------------------------------------------


@pytest.mark.parametrize(
    ("value", "on"),
    [
        (None, True),  # unset: on by default
        ("", True),  # an unset repo variable reaches the workflow as the empty string
        ("1", True),
        (" 1 ", True),
        ("true", True),
        ("0", False),
        (" 0 ", False),
        ("false", False),
        ("OFF", False),
        ("No", False),
    ],
)
def test_switch_is_on_unless_explicitly_off(monkeypatch, value, on):
    if value is None:
        monkeypatch.delenv(event_order.ENV, raising=False)
    else:
        monkeypatch.setenv(event_order.ENV, value)
    assert event_order.enabled() is on


def test_placement_columns_are_the_documented_five():
    assert tuple(PLACEMENT_COLUMNS) == ORDER_COLS


@pytest.mark.parametrize(
    ("flag", "kwargs"), [("1", {"v3_placement": True}), (None, {"v3_placement": True}), ("0", {})]
)
def test_pbp_reshaper_passes_v3_placement_only_with_the_switch(monkeypatch, flag, kwargs):
    if flag is None:
        monkeypatch.delenv(event_order.ENV, raising=False)
    else:
        monkeypatch.setenv(event_order.ENV, flag)
    seen = []

    def spy(final, **kw):
        seen.append(kw)
        return pl.DataFrame()

    monkeypatch.setattr(reshapers, "helper_nba_play_by_play", spy)
    reshapers.pbp_reshaper({}, season=2027, game_id=1)
    assert seen == [kwargs]


def test_fixtures_are_placed():
    for gid in (400579076, 401909851):
        g = _fixture(gid)
        assert set(ORDER_COLS) <= set(g.columns)
        assert g["order_source"].unique().to_list() == ["v3_placement"]
        assert g["order_index"].to_list() == list(range(g.height))  # file order is the placed order
        # placement moved rows: the placed order is not ESPN's array order
        assert g["game_play_number"].to_list() != sorted(g["game_play_number"].to_list())


# --- the resequencing repair (#146) --------------------------------------------------------------


def _tick_order(df: pl.DataFrame, ids: set[int]) -> dict[tuple, list[int]]:
    """Each tick's play ids, in frame order (rows outside ``ids`` left out)."""
    rows = df.filter(pl.col("id").is_in(sorted(ids))).select(
        "period_number", "clock_display_value", "id"
    )
    out: dict[tuple, list[int]] = {}
    for p, c, i in rows.iter_rows():
        out.setdefault((p, c), []).append(i)
    return out


def test_resequence_keeps_the_placed_order_inside_each_tick(order_on, tmp_path):
    g = _fixture(400579076)
    bad = set(g.filter(pl.col("period_number") > 10)["id"].to_list())
    assert len(bad) == 1  # the #178 row the repair moves
    out = repair_pbp_season(g, base=tmp_path)
    assert out.height == g.height
    # the repaired row moved back into its period
    assert out["id"].to_list() != g["id"].to_list()
    keep = set(g["id"].to_list()) - bad
    # every tick keeps the v3-placed order of its rows (a stable sort on the placed frame)
    assert _tick_order(out, keep) == _tick_order(g, keep)
    # order_index follows the new file order; game_play_number stays ESPN's array position
    assert out["order_index"].to_list() == list(range(out.height))
    before = dict(zip(g["id"].to_list(), g["game_play_number"].to_list()))
    assert dict(zip(out["id"].to_list(), out["game_play_number"].to_list())) == before


def test_resequence_without_the_switch_renumbers_as_before(order_off, tmp_path):
    g = _fixture(400579076)
    out = repair_pbp_season(g, base=tmp_path)
    assert out["game_play_number"].to_list() == list(range(1, out.height + 1))
    # order_index is left as the builder wrote it (a pre-switch build has no such column)
    before = dict(zip(g["id"].to_list(), g["order_index"].to_list()))
    assert dict(zip(out["id"].to_list(), out["order_index"].to_list())) == before


# --- the second-chance flags ---------------------------------------------------------------------


def _flags_in_order_index_order(g: pl.DataFrame) -> pl.DataFrame:
    """The second-chance flags of ``g`` counted in ``order_index`` order, keyed by play id."""
    renumbered = g.with_columns(
        (pl.col("order_index") + 1).cast(g.schema["game_play_number"]).alias("game_play_number")
    )
    return second_chance_plays(renumbered, league="nba").select("id", *SC_COLS)


def test_second_chance_counts_in_order_index_order(order_on):
    g = _fixture(401909851)
    out = reshapers.pbp_with_second_chance(g)
    # rows, their order and game_play_number are unchanged
    assert out["id"].to_list() == g["id"].to_list()
    assert out["game_play_number"].to_list() == g["game_play_number"].to_list()
    want = _flags_in_order_index_order(g)
    got = out.select("id", *SC_COLS).join(
        want, on="id", how="left", suffix="_want", maintain_order="left"
    )
    for c in SC_COLS:
        assert got[c].equals(got[f"{c}_want"], null_equal=True), c
    # ESPN's array order counts this game differently: the test would fail on array order
    assert out["sc_play_pts"].sum() == 23
    # sdv-py reads order_index itself (sdv-py #1553), so its count agrees; array order still differs
    assert second_chance_plays(g, league="nba")["sc_play_pts"].sum() == 23
    assert second_chance_plays(g.drop(*ORDER_COLS), league="nba")["sc_play_pts"].sum() == 26


def test_second_chance_box_counts_in_order_index_order(order_on):
    g = reshapers.pbp_with_second_chance(_fixture(401909851))
    box = g.select("game_id", "team_id").unique().drop_nulls()
    team = reshapers.team_box_with_second_chance(box, g)
    assert int(team["sc_pts"].sum()) == int(g["sc_play_pts"].sum()) == 23


def test_second_chance_without_order_columns_is_unchanged(order_off):
    # a pbp built without v3_placement (no order columns) counts in game_play_number order with the switch off
    g = _fixture(401909851).drop(*ORDER_COLS)
    out = reshapers.pbp_with_second_chance(g)
    want = second_chance_plays(g, league="nba").with_columns(
        pl.col("offense_team_id").cast(g.schema["team_id"])
    )
    assert out.equals(want)
    assert out["sc_play_pts"].sum() == 26
    assert reshapers._in_play_order(g) is g


def test_second_chance_follows_the_pbp_data_not_the_switch(order_off):
    # the box is built in its own run: a placed pbp counts in order_index order with the switch unset
    g = reshapers.pbp_with_second_chance(_fixture(401909851))
    assert int(g["sc_play_pts"].sum()) == 23
    box = g.select("game_id", "team_id").unique().drop_nulls()
    assert int(reshapers.team_box_with_second_chance(box, g)["sc_pts"].sum()) == 23
    # a game whose order_source is null keeps ESPN's numbering
    unplaced = _fixture(401909851).with_columns(pl.lit(None, pl.String).alias("order_source"))
    assert reshapers._in_play_order(unplaced) is unplaced
    # ...and is counted in that numbering: sdv-py never sees its order_index (#1553 would sort by it)
    arr = second_chance_plays(unplaced.drop(*ORDER_COLS), league="nba")["sc_play_pts"].sum()
    assert reshapers.pbp_with_second_chance(unplaced)["sc_play_pts"].sum() == arr
    ubox = unplaced.select("game_id", "team_id").unique().drop_nulls()
    assert int(reshapers.team_box_with_second_chance(ubox, unplaced)["sc_pts"].sum()) == arr
    # the player box too: its sc_pts follow the same ESPN numbering, not order_index
    pbox = (
        unplaced.select("game_id", "team_id", pl.col("athlete_id_1").alias("athlete_id"))
        .drop_nulls()
        .unique()
    )
    want = player_second_chance_box(unplaced.drop(*ORDER_COLS), pbox, league="nba")["sc_pts"].sum()
    placed = player_second_chance_box(unplaced, pbox, league="nba")["sc_pts"].sum()
    assert want != placed  # the fixture tells the two orders apart
    assert int(reshapers.player_box_with_second_chance(pbox, unplaced)["sc_pts"].sum()) == want


# --- the v3 placement check ----------------------------------------------------------------------


def test_v3_check_passes_a_placed_season():
    build._check_v3_placement(_fixture(401909851), 2027, allow_fallback=False)


def test_v3_check_fails_a_v3_season_that_placed_nothing():
    g = _fixture(401909851).with_columns(pl.lit("espn_array").alias("order_source"))
    with pytest.raises(BuildError, match="no game placed"):
        build._check_v3_placement(g, 2027, allow_fallback=False)
    build._check_v3_placement(g, 2027, allow_fallback=True)
    build._check_v3_placement(g, 2012, allow_fallback=False)  # before v3: R1/R2 is the rule


def test_v3_check_fails_when_placement_did_not_run():
    g = _fixture(401909851).drop(*ORDER_COLS)
    with pytest.raises(BuildError, match="v3_placement did not run"):
        build._check_v3_placement(g, 2027, allow_fallback=True)


# --- the fail-loudly guards ----------------------------------------------------------------------


#: A start no test clock reaches: the season has not started.
FUTURE = "2099-10-20T23:30Z"


def _raw(
    tmp_path: Path,
    games: dict[int, bool],
    payloads: tuple[int, ...],
    starts: dict[int, str | None] | None = None,
) -> Path:
    sched = tmp_path / "raw" / "nba" / "schedules" / "parquet"
    sched.mkdir(parents=True)
    starts = starts or {}
    pl.DataFrame(
        {
            "game_id": list(games),
            "game_json": list(games.values()),
            "date": [starts.get(g, FUTURE) for g in games],
        },
        schema_overrides={"date": pl.String},
    ).write_parquet(sched / "nba_schedule_2027.parquet")
    final = tmp_path / "raw" / "nba" / "json" / "final"
    final.mkdir(parents=True)
    for gid in payloads:
        (final / f"{gid}.json").write_text("{}", encoding="utf-8")
    return tmp_path / "raw"


def _one_row(final, *, season, game_id):
    return pl.DataFrame({"game_id": [game_id], "season": [season]})


@pytest.fixture
def no_postprocess(monkeypatch):
    monkeypatch.setitem(reshapers.SEASON_POSTPROCESS, "team_box", lambda out, base: out)


def test_a_failed_game_fails_the_season(monkeypatch, no_postprocess, tmp_path):
    raw = _raw(tmp_path, {1: True, 2: True}, (1, 2))

    def reshape(final, *, season, game_id):
        if game_id == 2:
            raise TypeError("helper_nba_team_box() got an unexpected keyword argument")
        return _one_row(final, season=season, game_id=game_id)

    monkeypatch.setitem(reshapers.RESHAPERS, "team_box", reshape)
    with pytest.raises(BuildError, match=r"1 failed reshape\(s\) of 2.*2 \(TypeError"):
        build_season("team_box", 2027, base=tmp_path / "out", raw_root=raw)
    assert not (tmp_path / "out").exists()  # nothing written


def test_a_missing_payload_fails_the_season(monkeypatch, no_postprocess, tmp_path):
    raw = _raw(tmp_path, {1: True, 2: True}, (1,))
    monkeypatch.setitem(reshapers.RESHAPERS, "team_box", _one_row)
    with pytest.raises(BuildError, match="1 game\\(s\\) with no readable payload"):
        build_season("team_box", 2027, base=tmp_path / "out", raw_root=raw)
    assert not (tmp_path / "out").exists()


def test_zero_games_reshaped_fails_the_season(monkeypatch, no_postprocess, tmp_path):
    raw = _raw(tmp_path, {1: True, 2: True}, (1, 2))
    monkeypatch.setitem(reshapers.RESHAPERS, "team_box", lambda final, **kw: pl.DataFrame())
    with pytest.raises(BuildError, match="0 of 2 games reshaped"):
        build_season("team_box", 2027, base=tmp_path / "out", raw_root=raw, allow_empty=True)


def test_all_games_ok_writes_the_season(monkeypatch, no_postprocess, tmp_path):
    raw = _raw(tmp_path, {1: True, 2: True, 3: False}, (1, 2))
    monkeypatch.setitem(reshapers.RESHAPERS, "team_box", _one_row)
    out = build_season("team_box", 2027, base=tmp_path / "out", raw_root=raw)
    assert sorted(out["game_id"].to_list()) == [1, 2]
    assert (tmp_path / "out").exists()


def test_a_season_without_games_needs_allow_empty(tmp_path):
    raw = _raw(tmp_path, {1: False, 2: False}, ())
    with pytest.raises(BuildError, match="--allow-empty"):
        build_season("team_box", 2027, base=tmp_path / "out", raw_root=raw)
    assert (
        build_season("team_box", 2027, base=tmp_path / "out", raw_root=raw, allow_empty=True).height
        == 0
    )


@pytest.mark.parametrize(
    "start", ["2026-10-20T23:30Z", None, "not a time"], ids=["started", "no-start", "unparseable"]
)
def test_allow_empty_refuses_a_season_whose_games_have_started(tmp_path, start):
    raw = _raw(tmp_path, {1: False, 2: False}, (), starts={2: start})
    with pytest.raises(
        BuildError, match=r"1 scheduled game\(s\) started more than 12 h before.*First: 2 "
    ):
        build_season("team_box", 2027, base=tmp_path / "out", raw_root=raw, allow_empty=True)
    assert not (tmp_path / "out").exists()


def test_allow_empty_boundary_is_the_start_time():
    import datetime as dt

    sched = pl.DataFrame(
        {"game_id": [7], "game_json": [False], "start": ["2026-10-20T23:30Z"]}
    ).with_columns(pl.col("start").str.to_datetime(time_zone="UTC"))
    at = dt.datetime(2026, 10, 20, 23, 30, tzinfo=dt.timezone.utc)
    build._check_not_started("pbp", 2027, sched, now=at - dt.timedelta(seconds=1), grace_hours=0)
    with pytest.raises(BuildError, match="started more than"):
        build._check_not_started("pbp", 2027, sched, now=at, grace_hours=0)


def test_a_missing_schedule_is_never_an_empty_season(tmp_path):
    (tmp_path / "raw" / "nba").mkdir(parents=True)
    with pytest.raises(BuildError, match="cannot read the raw season schedule"):
        build_season(
            "team_box", 2027, base=tmp_path / "out", raw_root=tmp_path / "raw", allow_empty=True
        )


def test_cli_exits_non_zero_on_a_failed_season(monkeypatch, tmp_path):
    raw = _raw(tmp_path, {1: False}, ())
    rc = cli.main(
        [
            "--dataset",
            "team_box",
            "-s",
            "2027",
            "-e",
            "2027",
            "--base",
            str(tmp_path / "o"),
            "--raw-root",
            str(raw),
        ]
    )
    assert rc == 1
    rc = cli.main(
        [
            "--dataset",
            "team_box",
            "-s",
            "2027",
            "-e",
            "2027",
            "--base",
            str(tmp_path / "o"),
            "--raw-root",
            str(raw),
            "--allow-empty",
        ]
    )
    assert rc == 0


# --- round 2: opt-in per-game escape, schedule not there yet, start grace, per-game order ---------


def _game_set(monkeypatch, tmp_path, *, bad=(2, 3)):
    """Games 1..3 with a payload for 1 and 3 only; 3's reshape raises: 2 is unreadable, 3 fails."""
    raw = _raw(tmp_path, {1: True, 2: True, 3: True}, (1, 3))

    def reshape(final, *, season, game_id):
        if game_id == 3:
            raise TypeError("boom")
        return _one_row(final, season=season, game_id=game_id)

    monkeypatch.setitem(reshapers.SEASON_POSTPROCESS, "team_box", lambda out, base: out)
    monkeypatch.setitem(reshapers.RESHAPERS, "team_box", reshape)
    return raw


def test_allow_failed_games_is_off_by_default_and_leaves_only_the_named_games_out(
    monkeypatch, tmp_path
):
    raw = _game_set(monkeypatch, tmp_path)
    warned: list[str] = []
    monkeypatch.setattr(build.log, "warning", lambda msg, *a: warned.append(msg % a))
    out_dir = tmp_path / "out"
    with pytest.raises(BuildError, match=r"1 game\(s\) with no readable payload and 1 failed"):
        build_season("team_box", 2027, base=out_dir, raw_root=raw)
    # naming one of the two still fails the season, and names the other
    with pytest.raises(
        BuildError, match=r"0 game\(s\) with no readable payload and 1 failed.*3 \(TypeError"
    ):
        build_season("team_box", 2027, base=out_dir, raw_root=raw, allow_failed_games=[2])
    assert not out_dir.exists()
    out = build_season("team_box", 2027, base=out_dir, raw_root=raw, allow_failed_games=[2, 3])
    assert out["game_id"].to_list() == [1]
    assert any("game 2 failed" in w for w in warned) and any("game 3 failed" in w for w in warned)


def test_the_cli_flag_and_env_name_the_games(monkeypatch, tmp_path):
    raw = _game_set(monkeypatch, tmp_path)
    argv = ["--dataset", "team_box", "-s", "2027", "-e", "2027", "--raw-root", str(raw)]
    assert cli.main([*argv, "--base", str(tmp_path / "a")]) == 1
    assert cli.main([*argv, "--base", str(tmp_path / "b"), "--allow-failed-games", "2,3"]) == 0
    monkeypatch.setenv(cli.ALLOW_FAILED_ENV, "2 3")
    assert cli.main([*argv, "--base", str(tmp_path / "c")]) == 0
    monkeypatch.setenv(cli.ALLOW_FAILED_ENV, "two")
    with pytest.raises(SystemExit):
        cli.main([*argv, "--base", str(tmp_path / "d")])
    assert cli.parse_game_ids(None) == [] and cli.parse_game_ids("1, 2,3") == [1, 2, 3]


def test_the_start_grace_covers_a_game_night():
    import datetime as dt

    start = dt.datetime(2026, 10, 20, 23, 30, tzinfo=dt.timezone.utc)
    sched = pl.DataFrame({"game_id": [7], "game_json": [False], "start": [start]})
    hour = dt.timedelta(hours=1)
    # the ~07:00 UTC daily after a 23:30 UTC start (7.5 h): final.json may not be scraped yet
    build._check_not_started("pbp", 2027, sched, now=start + 7 * hour + dt.timedelta(minutes=30))
    build._check_not_started("pbp", 2027, sched, now=start + 12 * hour - dt.timedelta(seconds=1))
    with pytest.raises(BuildError, match="started more than 12 h before"):
        build._check_not_started("pbp", 2027, sched, now=start + 12 * hour)
    # a game with no start time never gets the grace
    nostart = pl.DataFrame(
        {"game_id": [8], "game_json": [False], "start": [None]},
        schema_overrides={"start": pl.Datetime("us", "UTC")},
    )
    with pytest.raises(BuildError, match="no start time"):
        build._check_not_started("pbp", 2027, nostart, now=start)


def test_the_start_grace_follows_the_env(monkeypatch):
    import datetime as dt

    start = dt.datetime(2026, 10, 20, 23, 30, tzinfo=dt.timezone.utc)
    sched = pl.DataFrame({"game_id": [7], "game_json": [False], "start": [start]})
    monkeypatch.setenv(build.START_GRACE_ENV, "1")
    with pytest.raises(BuildError, match="started more than 1 h before"):
        build._check_not_started("pbp", 2027, sched, now=start + dt.timedelta(hours=2))


def _many_games():
    placed = _fixture(401909851)
    gid = placed.schema["game_id"]
    return placed, [
        placed.with_columns((pl.col("game_id").cast(pl.Int64) + k).cast(gid).alias("game_id"))
        for k in (0, 1, 2, 3)
    ]


def test_in_play_order_is_decided_per_game():
    placed, (ok, partial, dup, nulled) = _many_games()
    assert placed["order_index"].n_unique() == placed.height  # the fixture is a fully placed game
    partial = partial.with_columns(
        pl.when(pl.int_range(pl.len()) == 0)
        .then(None)
        .otherwise(pl.col("order_source"))
        .alias("order_source")
    )
    dup = dup.with_columns(
        pl.when(pl.int_range(pl.len()) == 1)
        .then(pl.col("order_index").first())
        .otherwise(pl.col("order_index"))
        .alias("order_index")
    )
    nulled = nulled.with_columns(
        pl.when(pl.int_range(pl.len()) == 2)
        .then(None)
        .otherwise(pl.col("order_index"))
        .alias("order_index")
    )
    frame = pl.concat([ok, partial, dup, nulled])
    out = reshapers._in_play_order(frame)
    n = placed.height
    assert out.height == frame.height and out["id"].to_list() == frame["id"].to_list()
    got = out["game_play_number"].to_list()
    assert got[:n] == [i + 1 for i in ok["order_index"].to_list()]  # the whole game is placed
    # a null order_source, a duplicated index and a null index each keep ESPN's numbering for their game
    assert got[n:] == frame["game_play_number"].to_list()[n:]
    assert out.schema == frame.schema


def test_in_play_order_returns_the_frame_when_no_game_qualifies():
    _, (a, b, _c, _d) = _many_games()
    frame = pl.concat(
        [
            a.with_columns(pl.lit(None, pl.String).alias("order_source")),
            b.with_columns(
                pl.lit(None, pl.Int64).cast(a.schema["order_index"]).alias("order_index")
            ),
        ]
    )
    assert reshapers._in_play_order(frame) is frame


def test_a_box_built_with_the_switch_on_refuses_a_pbp_without_order_columns(order_on):
    # a stale pbp (built with the switch off) would silently give array-order second-chance counts
    g = _fixture(401909851).drop(*ORDER_COLS)
    box = g.select("game_id", "team_id").unique().drop_nulls()
    with pytest.raises(ValueError, match="EVENT_ORDER is on but the pbp has no order_index"):
        reshapers.team_box_with_second_chance(box, g)
    with pytest.raises(ValueError, match="no order_index"):
        reshapers.pbp_with_second_chance(g)
    assert reshapers._in_play_order(g.clear()).height == 0  # an empty pbp has nothing to count
