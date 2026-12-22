"""Past-season rosters come from the season's game rosters, not from today's team pages.

ESPN's roster endpoint ignores the season, so the captures filed under 2025 (June 2026) list 2026 players.
Fixtures: slices of the published 2025 and 2026 files, and two of those raw captures.
"""

import json
import shutil
from pathlib import Path

import polars as pl
import pytest
from nba_data_build import build, io, reshapers
from nba_data_build.config import REGISTRY

BASE = Path(__file__).parent.parent / "fixtures/season_rosters"
RAW = BASE / "raw"
CAPTURES = "nba/team_rosters/json"
KEYS = ["team_id", "athlete_id"]
MAVERICKS, LAKERS = 6, 13
DAVIS, DONCIC, FLAGG, IRVING, LEN = 6583, 3945274, 5041939, 6442, 2596107
#: What ESPN only knows as of today, so a past season has none.
TODAY_ONLY = ["age", "experience_years", "status_id", "status_name", "status_type"]


def _pairs(frame: pl.DataFrame) -> set[tuple[int, int]]:
    return set(frame.select(pl.col(KEYS).cast(pl.Int64)).unique().rows())


@pytest.fixture(scope="module")
def built_2025() -> pl.DataFrame:
    return reshapers.rosters_builder(2025, raw_root=RAW, base=BASE)


@pytest.fixture
def raw_2026(tmp_path) -> Path:
    """The same two captures, filed under the season they describe."""
    root = tmp_path / "raw"
    shutil.copytree(RAW / CAPTURES / "2025", root / CAPTURES / "2026")
    return root


def test_captures_from_a_later_season_are_not_used(built_2025):
    """Cooper Flagg is on the captured Dallas page; he was drafted after the 2025 season."""
    games = pl.read_parquet(BASE / "game_rosters/parquet/game_rosters_2025.parquet")
    franchises = games.filter(
        pl.col("team_id").is_in([MAVERICKS, LAKERS]), pl.col("athlete_id").is_not_null()
    )
    assert _pairs(built_2025) == _pairs(franchises)
    assert built_2025.select(KEYS).is_duplicated().sum() == 0
    assert str(FLAGG) in (RAW / CAPTURES / "2025/6.json").read_text()
    assert (MAVERICKS, FLAGG) not in _pairs(built_2025)


def test_a_traded_player_has_a_row_for_each_team(built_2025):
    """Luka Doncic and Anthony Davis were traded for each other in February 2025."""
    assert {(t, p) for t in (MAVERICKS, LAKERS) for p in (DONCIC, DAVIS)} <= _pairs(built_2025)


def test_the_latest_game_decides_the_jersey(built_2025, tmp_path):
    """Alex Len was listed at 27, then at 25 for his first weeks as a Laker, then at 27 again."""

    def jersey(rosters: pl.DataFrame) -> list[str]:
        row = rosters.filter(pl.col("athlete_id") == str(LEN), pl.col("team_id") == LAKERS)
        return row["jersey"].to_list()

    assert jersey(built_2025) == ["27"]
    # the season as it stood on March 4, 2025
    shutil.copytree(BASE, tmp_path / "nba", ignore=shutil.ignore_patterns("raw"))
    box = tmp_path / "nba/player_box/parquet/player_box_2025.parquet"
    so_far = pl.read_parquet(box).filter(pl.col("game_date") <= pl.date(2025, 3, 4))
    so_far.write_parquet(box)
    games = tmp_path / "nba/game_rosters/parquet/game_rosters_2025.parquet"
    played = so_far["game_id"].cast(pl.Int64).unique().implode()
    pl.read_parquet(games).filter(pl.col("game_id").cast(pl.Int64).is_in(played)).write_parquet(
        games
    )
    assert jersey(reshapers._rosters_from_games(2025, tmp_path / "nba")) == ["25"]


def test_a_game_without_a_box_score_keeps_its_place_in_the_season(built_2025, tmp_path):
    """The box scores stop on March 4, the game rosters don't: the later games still come last."""
    shutil.copytree(BASE, tmp_path / "nba", ignore=shutil.ignore_patterns("raw"))
    box = tmp_path / "nba/player_box/parquet/player_box_2025.parquet"
    pl.read_parquet(box).filter(pl.col("game_date") <= pl.date(2025, 3, 4)).write_parquet(box)
    row = reshapers._rosters_from_games(2025, tmp_path / "nba").filter(
        pl.col("athlete_id") == str(LEN), pl.col("team_id") == LAKERS
    )
    assert row["jersey"].to_list() == ["27"]


def test_game_rosters_left_from_an_earlier_build_are_refused(tmp_path):
    shutil.copytree(BASE, tmp_path / "nba", ignore=shutil.ignore_patterns("raw"))
    games = tmp_path / "nba/game_rosters/parquet/game_rosters_2025.parquet"
    kept = pl.read_parquet(games)
    ids = kept["game_id"].cast(pl.Int64).unique().sort()
    kept.filter(
        pl.col("game_id").cast(pl.Int64).is_in(ids.head(ids.len() // 2).implode())
    ).write_parquet(games)
    (tmp_path / "no_captures/nba").mkdir(parents=True)
    # refused with or without captures: the season would lack its later signings
    for raw_root in (RAW, tmp_path / "no_captures"):
        with pytest.raises(build.BuildError, match="rebuild game_rosters first"):
            build.build_season("rosters", 2025, base=tmp_path / "nba", raw_root=raw_root)


def test_all_star_sides_are_left_out(built_2025):
    games = pl.read_parquet(BASE / "game_rosters/parquet/game_rosters_2025.parquet")
    assert {130579, 130580, 130581, 130754} <= set(games["team_id"])
    assert set(built_2025["team_id"]) == {MAVERICKS, LAKERS}


def test_today_only_columns_are_null(built_2025):
    assert built_2025.select(TODAY_ONLY).null_count().row(0) == (built_2025.height,) * 5


def test_team_names_are_filled(built_2025):
    teams = built_2025.select("team_id", "team_slug", "team_short_display_name").unique()
    assert set(teams.rows()) == {
        (MAVERICKS, "dallas-mavericks", "Mavericks"),
        (LAKERS, "los-angeles-lakers", "Lakers"),
    }


def test_same_columns_and_values_as_the_captured_rosters():
    """2026 has both sources: the published captures and its game rosters."""
    published = pl.read_parquet(BASE / "rosters/parquet/rosters_2026.parquet")
    built = reshapers._rosters_from_games(2026, BASE)
    assert built.schema == published.schema
    # Kyrie Irving was injured all season: on the team page, never on a game roster
    assert _pairs(published) - _pairs(built) == {(MAVERICKS, IRVING)}
    # ESPN's team pages leave these three out, so every published file has them null; the games have them.
    games_only = ["team_slug", "team_short_display_name", "team_alternate_color"]
    assert published.select(games_only).null_count().row(0) == (published.height,) * 3
    assert built.select(games_only).null_count().row(0) == (0, 0, 0)
    cols = [c for c in published.columns if c not in [*TODAY_ONLY, *games_only]]
    left = published.join(built, on=KEYS, how="semi").sort(KEYS).select(cols)
    right = built.join(published, on=KEYS, how="semi").sort(KEYS).select(cols)
    assert left.equals(right)


def test_captures_of_the_season_itself_are_still_used(raw_2026):
    """The published 2026 file came from the same endpoint; the build from captures reproduces it."""
    built = reshapers.rosters_builder(2026, raw_root=raw_2026, base=BASE)
    published = pl.read_parquet(BASE / "rosters/parquet/rosters_2026.parquet")
    assert built["status_id"].null_count() == 0
    assert _pairs(built) == _pairs(published)
    cols = [c for c in published.columns if c in built.columns]
    assert set(TODAY_ONLY) <= set(cols)
    left = built.sort(KEYS).select(pl.col(cols).cast(pl.String))
    assert left.equals(published.sort(KEYS).select(pl.col(cols).cast(pl.String)))


def _captures(root: Path, years: dict[int, int]) -> Path:
    """The two real captures filed under 2026, each saying the year given for its team."""
    folder = root / CAPTURES / "2026"
    folder.mkdir(parents=True)
    for team_id, year in years.items():
        payload = json.loads((RAW / CAPTURES / f"2025/{team_id}.json").read_text())
        payload["season"]["year"] = year
        (folder / f"{team_id}.json").write_text(json.dumps(payload))
    return root


def test_a_team_that_moved_on_early_comes_from_the_games(tmp_path):
    """ESPN does not move every team on at once."""
    raw = _captures(tmp_path / "one", {MAVERICKS: 2026, LAKERS: 2027})
    built = reshapers.rosters_builder(2026, raw_root=raw, base=BASE)
    raw = _captures(tmp_path / "all", {MAVERICKS: 2026, LAKERS: 2026})
    captured = reshapers.rosters_builder(2026, raw_root=raw, base=BASE)
    games = reshapers._rosters_from_games(2026, BASE)
    stayed, moved = pl.col("team_id") == MAVERICKS, pl.col("team_id") == LAKERS
    assert built.schema == captured.schema
    assert built.filter(stayed).equals(captured.filter(stayed))
    assert built.filter(moved).equals(games.filter(moved))
    assert built.height == captured.filter(stayed).height + games.filter(moved).height


def test_a_team_without_a_page_comes_from_the_games(tmp_path):
    """The Lakers played but their page is missing, and the page of another team (1) has moved on."""
    raw = _captures(tmp_path, {MAVERICKS: 2026, LAKERS: 2027})
    (raw / CAPTURES / f"2026/{LAKERS}.json").rename(raw / CAPTURES / "2026/1.json")
    built = reshapers.rosters_builder(2026, raw_root=raw, base=BASE)
    games = reshapers._rosters_from_games(2026, BASE)
    moved = pl.col("team_id") == LAKERS
    assert built["team_id"].unique().sort().to_list() == sorted([MAVERICKS, LAKERS])
    assert built.filter(moved).equals(games.filter(moved))


def test_a_team_that_moved_on_early_fails_without_the_games(tmp_path):
    """Leaving the published file up is better than publishing the season without the team."""
    raw = _captures(tmp_path, {MAVERICKS: 2026, LAKERS: 2027})
    with pytest.raises(reshapers.MissingInputError, match="rosters 2026"):
        reshapers.rosters_builder(2026, raw_root=raw, base=tmp_path)


def test_no_page_is_used_when_most_moved_on():
    kept, moved = {"season": {"year": 2026}}, {"season": {"year": 2027}}
    assert reshapers._own_rosters({1: kept, 2: moved, 3: moved}, 2026) == {}
    assert reshapers._own_rosters({1: kept, 2: moved}, 2026) == {1: kept}
    assert reshapers._own_rosters({1: kept, 2: kept}, 2026) == {1: kept, 2: kept}


def test_later_captures_without_the_season_files_fail_the_build(tmp_path):
    """The season has rosters published; an empty build would leave the wrong ones up and exit 0."""
    with pytest.raises(reshapers.MissingInputError, match="rosters 2025"):
        reshapers.rosters_builder(2025, raw_root=RAW, base=tmp_path)
    with pytest.raises(build.BuildError, match="rosters 2025"):
        build.build_season("rosters", 2025, base=tmp_path, raw_root=RAW)


def test_no_captures_and_no_season_files_is_an_empty_season(tmp_path):
    """No raw rosters and nothing built: a season with no data yet, not a failure."""
    (tmp_path / "raw/nba").mkdir(parents=True)
    built = reshapers.rosters_builder(2026, raw_root=tmp_path / "raw", base=tmp_path)
    assert built.is_empty()


def test_the_manifest_names_the_source_used(raw_2026, tmp_path):
    """2025 is built from the game rosters, 2026 from its captures."""
    base = tmp_path / "nba"
    shutil.copytree(BASE, base, ignore=shutil.ignore_patterns("raw"))
    shutil.copytree(RAW / CAPTURES / "2025", raw_2026 / CAPTURES / "2025")
    for season in (2025, 2026):
        build.build_season("rosters", season, base=base, raw_root=raw_2026)
    manifest = pl.read_csv(io.manifest_path(REGISTRY["rosters"], base))
    sources = dict(manifest.select("season", "source_endpoint").rows())
    assert sources[2025] == REGISTRY["game_rosters"].manifest_endpoint.format(season=2025)
    assert sources[2026] == REGISTRY["rosters"].manifest_endpoint.format(season=2026)


def test_the_daily_run_builds_game_rosters_first():
    """A past season's rosters read them, so a rebuild in one run needs this order."""
    script = (Path(__file__).parents[2] / "scripts/daily_nba_data_processor.sh").read_text()
    order = script.split("PY_DATASETS=(")[1].split(")")[0].split()
    for needed in ("game_rosters", "player_core", "player_box"):
        assert order.index(needed) < order.index("rosters")
