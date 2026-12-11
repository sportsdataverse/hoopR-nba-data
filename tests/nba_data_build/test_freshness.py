"""Freshness gate (hoopR-nba-data#39), checked against the real 2027 schedules.

Fixtures are the committed ``nba/schedules/parquet/nba_schedule_2027.parquet`` cut to the
five columns the gate reads, at two real commits:

- ``45264cde`` (2026-12-02 13:06 UTC): the schedule every build served from Dec 2 to Dec 5,
  while ESPN's scoreboard answered 403 to the raw scraper. Dec 2 onward is still ``pre``.
- ``5435f7cb`` (2026-12-05 12:40 UTC): the first build after the scrape recovered.

The 2026-12-03 and 2026-12-04 daily builds ran on the first file and finished green. With the
30h lag the gate fails the Dec 4 builds (a full daily refresh missed) and passes Dec 3 and the
recovered file, matching a backtest over 93 real runs from 2026-11-10 to 2026-12-11.
"""

from __future__ import annotations

from datetime import datetime, timezone
from pathlib import Path

import polars as pl
import pytest
from nba_data_build import freshness

FIX = Path(__file__).parent / "fixtures"
STALE = FIX / "schedule_2027_45264cde.parquet"
RECOVERED = FIX / "schedule_2027_5435f7cb.parquet"

# the 11 games played 2026-12-02 (US) that #39 lists as stuck at STATUS_SCHEDULED
DEC2_IDS = {
    401910076,
    401910077,
    401910078,
    401910079,
    401910080,
    401910081,
    401910082,
    401910083,
    401910084,
    401910085,
    401910088,
}
DEC3_IDS = {401910086, 401910087, 401910089}


def _utc(text: str) -> datetime:
    return datetime.fromisoformat(text.replace("Z", "+00:00")).astimezone(timezone.utc)


def test_dec3_builds_on_the_stale_schedule_still_pass():
    # The raw refresh runs once a day (~12:17 UTC), so the Dec 2 slate (tip-offs 00:00-03:30
    # UTC Dec 3) is legitimately "pre" until then. The 08:37 cron run that day and the 12:35
    # build right after the failed refresh are both inside the 30h lag: a one-day detection
    # delay is the price of never failing a healthy schedule.
    sched = pl.read_parquet(STALE)
    assert freshness.stale_games(sched, _utc("2026-12-03T08:37Z")).is_empty()
    assert freshness.stale_games(sched, _utc("2026-12-03T12:35Z")).is_empty()


def test_dec4_build_on_the_stale_schedule_flags_the_dec2_slate():
    got = freshness.stale_games(pl.read_parquet(STALE), _utc("2026-12-04T12:35Z"))
    assert set(got["game_id"].to_list()) == DEC2_IDS


def test_dec5_morning_on_the_stale_schedule_also_flags_dec3():
    got = freshness.stale_games(pl.read_parquet(STALE), _utc("2026-12-05T12:00Z"))
    assert set(got["game_id"].to_list()) == DEC2_IDS | DEC3_IDS


def test_recovered_schedule_passes_at_its_own_build_time():
    got = freshness.stale_games(pl.read_parquet(RECOVERED), _utc("2026-12-05T12:40Z"))
    assert got.is_empty()


def test_healthy_schedule_passes_the_next_morning_cron():
    # 401909452 tipped 2026-12-06T00:30Z and stays "pre" in the 12:40 Dec 5 build until the
    # next raw refresh. A 07:00 UTC cron run must not fail on it; a 6h lag would.
    sched = pl.read_parquet(RECOVERED)
    assert freshness.stale_games(sched, _utc("2026-12-06T07:00Z")).is_empty()
    short = freshness.stale_games(sched, _utc("2026-12-06T07:00Z"), lag_hours=6)
    assert short["game_id"].to_list() == [401909452]


def test_lag_boundary():
    # 401910084 MIN @ LAC tipped 2026-12-03T03:30Z: flagged only once 30h have passed
    sched = pl.read_parquet(STALE)
    before = freshness.stale_games(sched, _utc("2026-12-04T09:00Z"))
    after = freshness.stale_games(sched, _utc("2026-12-04T10:00Z"))
    assert 401910084 not in set(before["game_id"].to_list())
    assert 401910084 in set(after["game_id"].to_list())


def test_games_older_than_the_window_are_ignored():
    # the stuck Dec 2-4 rows are 36+ days old by Jan 10: a back-season rebuild must not fail
    sched = pl.read_parquet(STALE).filter(pl.col("game_date") <= pl.date(2026, 12, 4))
    assert freshness.stale_games(sched, _utc("2026-12-06T12:00Z")).height == 16
    assert freshness.stale_games(sched, _utc("2027-01-10T12:00Z")).is_empty()


def test_seconds_in_the_date_still_parse():
    sched = pl.read_parquet(STALE).with_columns(pl.col("date").str.replace(r"Z$", ":00Z"))
    got = freshness.stale_games(sched, _utc("2026-12-04T12:35Z"))
    assert set(got["game_id"].to_list()) == DEC2_IDS


def test_an_unparseable_date_fails_loudly():
    # a format change must not silently switch the gate off
    sched = pl.read_parquet(STALE).with_columns(pl.lit("12/03/2026 00:30").alias("date"))
    with pytest.raises(ValueError, match="unparseable"):
        freshness.stale_games(sched, _utc("2026-12-04T12:35Z"))


def test_naive_now_is_rejected():
    with pytest.raises(ValueError):
        freshness.stale_games(pl.read_parquet(STALE), datetime(2026, 12, 3, 12))


def _tree(tmp_path: Path, src: Path) -> Path:
    dest = freshness.schedule_path(tmp_path, 2027)
    dest.parent.mkdir(parents=True)
    dest.write_bytes(src.read_bytes())
    return tmp_path


def test_cli_fails_the_stale_build(tmp_path, capsys):
    base = _tree(tmp_path, STALE)
    rc = freshness.main(
        ["-s", "2027", "-e", "2027", "--base", str(base), "--now", "2026-12-04T12:35Z"]
    )
    out = capsys.readouterr().out
    assert rc == freshness.EXIT_STALE
    assert "::error ::2027 schedule is stale: 11 game(s)" in out
    assert "2026-12-02" in out


def test_cli_passes_the_recovered_build(tmp_path, capsys):
    base = _tree(tmp_path, RECOVERED)
    rc = freshness.main(
        ["-s", "2027", "-e", "2027", "--base", str(base), "--now", "2026-12-05T12:40Z"]
    )
    assert rc == 0
    assert "2027 schedule OK" in capsys.readouterr().out


def test_cli_skips_a_season_without_a_schedule(tmp_path, capsys):
    rc = freshness.main(["-s", "2026", "-e", "2026", "--base", str(tmp_path)])
    assert rc == 0
    assert "no built schedule for 2026" in capsys.readouterr().out


def test_lag_comes_from_the_env(tmp_path, monkeypatch):
    base = _tree(tmp_path, STALE)
    # the Dec 2 slate tipped 33-36h before the Dec 4 build: a 40h lag lets it pass
    monkeypatch.setenv(freshness.LAG_ENV, "40")
    rc = freshness.main(
        ["-s", "2027", "-e", "2027", "--base", str(base), "--now", "2026-12-04T12:35Z"]
    )
    assert rc == 0
