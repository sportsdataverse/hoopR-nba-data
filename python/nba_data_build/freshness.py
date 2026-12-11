"""Freshness gate: fail the run when the built schedule has games stuck before tip-off.

Why this exists (hoopR-nba-data#39): on 2026-12-03 and 2026-12-04 ESPN's Site API
scoreboard answered HTTP 403 to the hoopR-nba-raw droplet, so its schedules scraper
died (``!!! SCRAPER FAILED (rc=1): schedules``). The raw run still committed and pushed
the datasets that did scrape, that push dispatched this build, and this build rebuilt
the same stale schedule -- every game from 2026-12-02 on stayed ``STATUS_SCHEDULED``,
so pbp/boxes never picked them up -- and finished GREEN for three days. Nothing here
compared the schedule to the clock.

The check reads the schedule parquet this run just built and fails when a game whose
tip-off (the UTC ``date`` column) is more than ``lag_hours`` in the past still has
``status_type_state == "pre"``. Postponed and canceled games carry state ``post``, so
they never trip it. Only games inside ``window_days`` count: a back-season rebuild is a
no-op, and an ancient ESPN row cannot fail today's run.

    uv run python -m nba_data_build.freshness --base ../nba -s 2027 -e 2027
"""

from __future__ import annotations

import argparse
import os
from datetime import datetime, timedelta, timezone
from pathlib import Path

import polars as pl

LAG_ENV = "HOOPR_NBA_STALE_LAG_HOURS"
DEFAULT_LAG_HOURS = 6.0
DEFAULT_WINDOW_DAYS = 14
# exit status when a season's schedule is stale (any other failure raises)
EXIT_STALE = 1

_DATE_FMT = "%Y-%m-%dT%H:%MZ"


def schedule_path(base: Path, season: int) -> Path:
    return base / "schedules" / "parquet" / f"nba_schedule_{season}.parquet"


def stale_games(
    schedule: pl.DataFrame,
    now: datetime,
    lag_hours: float = DEFAULT_LAG_HOURS,
    window_days: int = DEFAULT_WINDOW_DAYS,
) -> pl.DataFrame:
    """Games that tipped off ``lag_hours``+ ago (within ``window_days``) but are still ``pre``."""
    if now.tzinfo is None:
        raise ValueError("now must be timezone-aware")
    start = pl.col("date").str.strptime(pl.Datetime("us", "UTC"), _DATE_FMT, strict=False)
    newest = now - timedelta(hours=lag_hours)
    oldest = now - timedelta(days=window_days)
    return (
        schedule.with_columns(start.alias("_start"))
        .filter(
            (pl.col("status_type_state") == "pre")
            & pl.col("_start").is_not_null()
            & (pl.col("_start") <= newest)
            & (pl.col("_start") >= oldest)
        )
        .sort("_start")
        .drop("_start")
    )


def check_season(
    base: Path, season: int, now: datetime, lag_hours: float, window_days: int
) -> pl.DataFrame | None:
    """Stale rows for one season, or ``None`` when the season has no built schedule."""
    path = schedule_path(base, season)
    if not path.exists():
        return None
    cols = ["game_id", "date", "game_date", "status_type_name", "status_type_state"]
    sched = pl.read_parquet(path, columns=cols)
    return stale_games(sched, now, lag_hours, window_days)


def _parse_now(text: str | None) -> datetime:
    if not text:
        return datetime.now(timezone.utc)
    dt = datetime.fromisoformat(text.replace("Z", "+00:00"))
    return dt if dt.tzinfo else dt.replace(tzinfo=timezone.utc)


def main(argv: list[str] | None = None) -> int:
    p = argparse.ArgumentParser(prog="nba_data_build.freshness")
    p.add_argument("-s", "--start", type=int, required=True)
    p.add_argument("-e", "--end", type=int, required=True)
    p.add_argument("--base", default="nba")
    p.add_argument(
        "--lag-hours", type=float, default=float(os.environ.get(LAG_ENV) or DEFAULT_LAG_HOURS)
    )
    p.add_argument("--window-days", type=int, default=DEFAULT_WINDOW_DAYS)
    p.add_argument("--now", help="ISO-8601 instant to judge against (default: now, UTC)")
    a = p.parse_args(argv)

    now = _parse_now(a.now)
    rc = 0
    for season in range(a.start, a.end + 1):
        stale = check_season(Path(a.base), season, now, a.lag_hours, a.window_days)
        if stale is None:
            print(f"freshness: no built schedule for {season}; skipped")
            continue
        if stale.is_empty():
            print(
                f"freshness: {season} schedule OK (no game past tip-off + {a.lag_hours:g}h still pre)"
            )
            continue
        rc = EXIT_STALE
        dates = sorted(set(stale["game_date"].cast(pl.Utf8).to_list()))
        ids = ", ".join(str(g) for g in stale["game_id"].to_list()[:12])
        print(
            f"::error ::{season} schedule is stale: {stale.height} game(s) tipped off more than "
            f"{a.lag_hours:g}h ago but are still scheduled (game dates {', '.join(dates)}; ids {ids}"
            f"{', ...' if stale.height > 12 else ''}). The hoopR-nba-raw schedules scrape most "
            f"likely failed: see its logs/hoopR_nba_raw_logfile_{season}.log."
        )
    return rc


if __name__ == "__main__":
    raise SystemExit(main())
