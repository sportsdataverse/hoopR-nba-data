"""Generate the per-dataset documentation (spec D40/D43).

Answers, for every dataset: **what builds it, where it is published, what is
in it, and when it last ran.** A straight port of
``hoopR-mbb-data/python/mbb_data_build/docs.py``, with the same limits:

* This package has no ``models.py`` (pydantic schema declarations), and
  ``column_descriptions.yaml`` covers only ``percentiles`` and a few pbp columns; the rest is
  its own deferred phase, not something to fabricate here. Column tables are
  therefore derived from a REAL committed parquet found under
  ``nba/**/parquet/`` rather than a hand-declared schema, and a description
  cell without a text is empty (an honest TODO, not an invented sentence).
* ``config.REGISTRY`` (``nba_data_build.config``) drives PAGES directly.

**Not wired into the CI drift gate.** ``tests.yml`` sparse-checks out
``python tests scripts R pyproject.toml uv.lock`` -- no ``nba/`` -- so a
``--check`` run in CI would compare real locally-generated column tables
against permanently-placeholder ones and redden on every push. Regenerate
by hand (``uv run python -m nba_data_build.docs``) after a schema or
registry change until a small committed schema fixture makes offline
``--check`` meaningful. (Same call as hoopR-mbb-data.)

Example:
    Regenerate everything::

        uv run python -m nba_data_build.docs

    Fail if anything is stale (run locally, where nba/ is checked out)::

        uv run python -m nba_data_build.docs --check --no-live
"""

from __future__ import annotations

import argparse
import json
import subprocess
from functools import lru_cache
from pathlib import Path

import polars as pl
import yaml

from nba_data_build.config import FIRST_SEASON, REGISTRY, DatasetSpec

REPO_ROOT = Path(__file__).resolve().parents[2]
DOCS_DIR = REPO_ROOT / "docs" / "datasets"
RELEASE_REPO = "sportsdataverse/sportsdataverse-data"
RELEASE_URL = f"https://github.com/{RELEASE_REPO}/releases/tag"

BEGIN = "<!-- BEGIN GENERATED: datasets -->"
END = "<!-- END GENERATED: datasets -->"

#: dataset key -> the numbered creation script that builds it (build order,
#: not necessarily daily run order -- see CLAUDE.md "Compiled Datasets").
BUILDER: dict[str, str] = {
    "pbp": "python/espn_nba_01_pbp_creation.py",
    "team_box": "python/espn_nba_02_team_box_creation.py",
    "player_box": "python/espn_nba_03_player_box_creation.py",
    "rosters": "python/espn_nba_04_rosters_creation.py",
    "player_season_stats": "python/espn_nba_05_player_season_stats_creation.py",
    "team_season_stats": "python/espn_nba_06_team_season_stats_creation.py",
    "standings": "python/espn_nba_07_standings_creation.py",
    "draft": "python/espn_nba_08_draft_creation.py",
    "game_rosters": "python/espn_nba_09_game_rosters_creation.py",
    "officials": "python/espn_nba_10_officials_creation.py",
    "team_crosswalk": "python/espn_nba_11_team_crosswalk_creation.py",
    "schedule_crosswalk": "python/espn_nba_12_schedule_crosswalk_creation.py",
    "player_crosswalk": "python/espn_nba_13_player_crosswalk_creation.py",
    "schedules": "python/espn_nba_14_schedules_creation.py",
    "shots": "python/espn_nba_15_shots_creation.py",
    "player_core": "python/espn_nba_16_player_core_creation.py",
    "percentiles": "python/espn_nba_17_percentiles_creation.py",
}

#: Every documented page: exactly the registry's datasets.
PAGES: tuple[str, ...] = tuple(REGISTRY)

AUTOMATION = (
    "`.github/workflows/daily_nba.yml` -- cron 07:00 UTC in season, plus "
    "`repository_dispatch` from `hoopR-nba-raw`, running "
    "`scripts/daily_nba_data_processor.sh` (the single entrypoint). "
    "`-l python` is the default and builds via `nba_data_build`; `-l R` is "
    "the retained rollback path over the R creation scripts. The workflow "
    "sets `SDV_SKIP_CROSSWALKS=1`: the three crosswalks are built on the "
    "droplet by `scripts/cron_crosswalks.sh`."
)
AUTOMATION_DERIVED = (
    "`.github/workflows/daily_nba.yml` -- the daily `-l python` run builds and publishes this "
    "dataset, unless the repository variable `SDV_PUBLISH_DERIVED` is `0`. "
    "`scripts/daily_nba_data_processor.sh -l derived` (the workflow's `only: derived` input) "
    "builds and publishes past seasons. There is no R version."
)

assert set(BUILDER) == set(REGISTRY), "BUILDER must cover exactly the registry's datasets"

#: dataset -> what a reader has to know before using it, shown at the top of its page.
NOTES: dict[str, str] = {
    "team_box": (
        "`turnovers` is the sum of the players' turnovers. `total_turnovers` adds the team's own "
        "(five-second calls and the like) and is the count a box score prints. `team_turnovers` is "
        "the team's own from 2013; in 1994 to 2012 ESPN puts the whole count there. The build "
        "undoes two ESPN faults: `total_turnovers` at twice the count in every game of 2002 to "
        "2012, and the 2007-08 regular season's rebounds, which sit one column over. "
        "`total_rebounds` includes team rebounds in every season before 2019-20 and in none after "
        "2020-21; those two seasons are mixed."
    ),
    "percentiles": (
        "The 1st to 99th percentile of team-game rates in a season, one row per percentile. Each "
        "column is ranked on its own, so a row is not one team's game. For turnover rate, low is "
        "good. Seasons from 1994. The play-in, the All-Star games and the Cup final are left "
        "out."
    ),
    "rosters": (
        "ESPN's roster endpoint only answers with today's roster. A season captured while it was "
        "current holds that roster. An earlier season is built from its game rosters: one row per "
        "team and player listed for at least one game, so a traded player has a row per team, a "
        "player who sat out the whole season may have none, and the All-Star sides are left out. "
        "There `age`, `experience_years` and the `status_*` columns are null, because ESPN only "
        "knows today's values. ESPN has no jersey numbers before 2013 and no logo for some teams "
        "before 2015. It also gave a few players two ids, mostly in 2019; each id has its own "
        "row."
    ),
}

#: dataset -> (R loader, Python loader) that reads its release. R names are
#: hoopR's exported `load_nba_*()`; Python names are sportsdataverse-py's
#: generated loaders (`tools/codegen/endpoints/releases.yaml`, matched on tag
#: + file stem). Unlike `config.PKG_FUNCTION` (the per-TAG sidecar string),
#: this names the loader per DATASET.
LOADERS: dict[str, tuple[str, str]] = {
    "pbp": ("hoopR::load_nba_pbp()", "sportsdataverse.nba.load_nba_pbp()"),
    "team_box": ("hoopR::load_nba_team_box()", "sportsdataverse.nba.load_nba_team_boxscore()"),
    "player_box": (
        "hoopR::load_nba_player_box()",
        "sportsdataverse.nba.load_nba_player_boxscore()",
    ),
    "rosters": ("hoopR::load_nba_rosters()", "sportsdataverse.nba.load_nba_rosters()"),
    "player_season_stats": (
        "hoopR::load_nba_player_stats()",
        "sportsdataverse.nba.load_nba_player_season_stats()",
    ),
    "team_season_stats": (
        "hoopR::load_nba_team_stats()",
        "sportsdataverse.nba.load_nba_team_season_stats()",
    ),
    "standings": ("hoopR::load_nba_standings()", "sportsdataverse.nba.load_nba_standings()"),
    "game_rosters": (
        "hoopR::load_nba_game_rosters()",
        "sportsdataverse.nba.load_nba_game_rosters()",
    ),
    "officials": ("hoopR::load_nba_officials()", "sportsdataverse.nba.load_nba_officials()"),
    "draft": ("hoopR::load_nba_draft()", "sportsdataverse.nba.load_nba_draft()"),
    "team_crosswalk": (
        "hoopR::load_nba_team_crosswalk()",
        "sportsdataverse.nba.load_nba_team_crosswalk()",
    ),
    "schedule_crosswalk": (
        "hoopR::load_nba_schedule_crosswalk()",
        "sportsdataverse.nba.load_nba_schedule_crosswalk()",
    ),
    "player_crosswalk": (
        "hoopR::load_nba_player_crosswalk()",
        "sportsdataverse.nba.load_nba_player_crosswalk()",
    ),
    "schedules": ("hoopR::load_nba_schedule()", "sportsdataverse.nba.load_nba_schedule()"),
    "shots": ("hoopR::load_nba_shots()", "sportsdataverse.nba.load_nba_shots()"),
    "player_core": ("hoopR::load_nba_player_core()", "sportsdataverse.nba.load_nba_player_core()"),
    "percentiles": ("hoopR::load_nba_percentiles()", "sportsdataverse.nba.load_nba_percentiles()"),
}
assert set(LOADERS) == set(REGISTRY), "LOADERS must cover exactly the registry's datasets"

#: Datasets whose loaders are not in a hoopR / sportsdataverse-py version yet: they follow the
#: first published files. Drop a name here when its loaders ship.
LOADERS_PENDING = frozenset({"percentiles"})

_TEAM = "ESPN team id; the same id in every ESPN dataset here (joins `team_id`)."
#: id column -> what it joins to. A page lists the ones its schema carries, so
#: the section follows the columns instead of going stale beside them.
JOIN_KEYS: dict[str, str] = {
    "game_id": (
        "ESPN game id. `schedules` has one row per game; `pbp`, `shots`, `team_box`, "
        "`player_box`, `game_rosters` and `officials` key on it. "
        "`schedule_crosswalk.espn_game_id` maps it to NBA Stats / Fox / Yahoo game ids."
    ),
    "team_id": (
        "ESPN team id. Shared by every ESPN dataset here; "
        "`team_crosswalk.espn_team_id` maps it to NBA Stats / Fox / Yahoo team ids."
    ),
    "athlete_id": (
        "ESPN athlete id. `player_core` holds identity + bio; `player_box`, `rosters`, "
        "`player_season_stats`, `game_rosters` and `draft` key on it. "
        "`player_crosswalk.espn_athlete_id` maps it to NBA Stats / Fox / Yahoo player ids."
    ),
    "opponent_team_id": _TEAM,
    "home_team_id": _TEAM,
    "away_team_id": _TEAM,
    "home_id": _TEAM,
    "away_id": _TEAM,
    "current_team_id": _TEAM,
    "espn_team_id": _TEAM,
    "home_espn_team_id": _TEAM,
    "away_espn_team_id": _TEAM,
    "espn_game_id": "ESPN game id; joins `game_id`.",
    "espn_athlete_id": "ESPN athlete id; joins `athlete_id`.",
}
#: Provider-prefixed crosswalk ids, matched by prefix.
_JOIN_PREFIXES = (
    ("nba_", "NBA Stats API id; joins the `nba_stats_*` releases (hoopR-nba-stats-data)."),
    ("fox_", "Fox Sports id."),
    ("yahoo_", "Yahoo Sports id."),
    (
        "bbref_",
        "Basketball-Reference player id, joined on `nba_player_id` (players through December 2024).",
    ),
)


def _parquets(spec: DatasetSpec) -> list[Path]:
    """Every committed ``{stem}_{season}.parquet`` on disk, oldest path first.

    Recursive glob rather than ``nba/{spec.dataset}/parquet/`` because the R
    crosswalk scripts commit under a shared ``nba/crosswalk/`` directory that
    doesn't match ``spec.dataset`` -- a pre-existing R/Python path divergence
    this module works around rather than papers over.

    The season is matched as FOUR DIGITS, not ``*``: ``schedules``' stem
    (``nba_schedule``) is a prefix of the schedule crosswalk's
    (``nba_schedule_crosswalk``), so a bare ``*`` made
    ``nba_schedule_crosswalk_2026.parquet`` render as a ``crosswalk_2026``
    season of the schedules dataset.
    """
    return sorted(REPO_ROOT.glob(f"nba/**/parquet/{spec.stem}_[0-9][0-9][0-9][0-9].parquet"))


def _latest_parquet(spec: DatasetSpec) -> Path | None:
    """The newest committed ``{stem}_{season}.parquet`` on disk, if any."""
    hits = _parquets(spec)
    return hits[-1] if hits else None


@lru_cache(maxsize=None)
def _schema(dataset: str) -> pl.Schema | None:
    spec = REGISTRY[dataset]
    path = _latest_parquet(spec)
    if path is None:
        return _contract_schema(dataset)
    try:
        return pl.scan_parquet(path).collect_schema()
    except Exception:
        return None


def _contract_schema(dataset: str) -> pl.Schema | None:
    """The columns sdv-py promises for the derived dataset, for use before a season is committed."""
    if dataset == "percentiles":
        from sportsdataverse.analytics.basketball_percentiles import PERCENTILES_SCHEMA

        return pl.Schema(PERCENTILES_SCHEMA)
    return None


def release_status(tag: str, *, live: bool) -> dict[str, str]:
    """Last-published info for a release tag. Empty when offline or missing."""
    if not live:
        return {}
    try:
        out = subprocess.run(
            ["gh", "release", "view", tag, "--repo", RELEASE_REPO, "--json", "publishedAt,assets"],
            capture_output=True,
            text=True,
            timeout=45,
            check=False,
        )
        if out.returncode != 0:
            return {}
        data = json.loads(out.stdout)
        assets = data.get("assets") or []
        updated = max((a.get("updatedAt") or "" for a in assets), default="")
        return {
            "published": updated[:10],
            "created": (data.get("publishedAt") or "")[:10],
            "assets": str(len(assets)),
        }
    except Exception:
        return {}


def column_table(dataset: str) -> str:
    """The ``col_name | type | description`` table for one dataset.

    ``column_descriptions.yaml`` holds texts for ``percentiles`` and a few pbp columns (spec
    D39/D40 authoring of the rest is separate follow-up work); an empty cell
    here is the honest state, not a placeholder bug.
    """
    schema = _schema(dataset)
    if schema is None:
        return "_No committed parquet found locally to derive a schema from._\n"
    path = Path(__file__).with_name("column_descriptions.yaml")
    texts = yaml.safe_load(path.read_text(encoding="utf-8"))
    lines = ["| col_name | type | description |", "|---|---|---|"]
    for name, dtype in schema.items():
        text = texts.get(f"{dataset}.{name}", "")
        lines.append(f"| `{name}` | {dtype} | {text} |" if text else f"| `{name}` | {dtype} | |")
    return "\n".join(lines) + "\n"


def load_table(dataset: str) -> str:
    """The R + Python loader that reads this dataset's release."""
    r_loader, py_loader = LOADERS[dataset]
    table = f"| | |\n|---|---|\n| **R** | `{r_loader}` |\n| **Python** | `{py_loader}` |\n"
    if dataset in LOADERS_PENDING:
        table += (
            "\nThese loaders are in the GitHub versions of hoopR and sportsdataverse; "
            "they reach CRAN and PyPI with the next releases.\n"
        )
    return table


def _join_target(column: str) -> str | None:
    if column in JOIN_KEYS:
        return JOIN_KEYS[column]
    if column.endswith("_id"):
        return next((text for prefix, text in _JOIN_PREFIXES if column.startswith(prefix)), None)
    return None


def join_table(dataset: str) -> str:
    """The id columns this dataset carries and what each joins to."""
    schema = _schema(dataset)
    if schema is None:
        return "_No committed parquet found locally to derive a schema from._\n"
    rows = [f"| `{name}` | {target} |" for name in schema if (target := _join_target(name))]
    if not rows:
        return "_No id columns._\n"
    return "\n".join(["| column | joins to |", "|---|---|", *rows]) + "\n"


def coverage_table(dataset: str) -> str:
    """Per-season row counts, read straight off the committed parquet tree."""
    spec = REGISTRY[dataset]
    hits = _parquets(spec)
    if not hits:
        return (
            f"_Coverage is tracked per release asset on "
            f"[`{spec.tag}`]({RELEASE_URL}/{spec.tag})._\n"
        )
    lines = ["| season | rows |", "|---:|---:|"]
    for path in hits:
        season = path.stem.removeprefix(f"{spec.stem}_")
        try:
            rows = pl.scan_parquet(path).select(pl.len()).collect().item()
        except Exception:
            rows = "?"
        lines.append(
            f"| {season} | {rows:,} |" if isinstance(rows, int) else f"| {season} | {rows} |"
        )
    return "\n".join(lines) + "\n"


def dataset_page(dataset: str, *, live: bool) -> str:
    spec = REGISTRY[dataset]
    status = release_status(spec.tag, live=live)
    note = f"\n{NOTES[dataset]}\n" if dataset in NOTES else ""
    return f"""# `{dataset}`
{note}
`{spec.reshaper}` reshaper -- release tag [`{spec.tag}`]({RELEASE_URL}/{spec.tag}).

| | |
|---|---|
| **Builder** | [`{BUILDER[dataset]}`]({"../../" + BUILDER[dataset]}) |
| **Release tag** | [`{spec.tag}`]({RELEASE_URL}/{spec.tag}) |
| **File stem** | `{spec.stem}_{{season}}.{{parquet,csv,rds}}` |
| **Manifested** | {"yes" if spec.manifest_endpoint else "no (no load_nba_*_manifest() loader yet)"} |
| **Last published** | {status.get("published") or "—"} (newest release asset) |
| **Tag created** | {status.get("created") or "—"} |
| **Release assets** | {status.get("assets") or "—"} |

## Load it

{load_table(dataset)}
## Join keys

{join_table(dataset)}
## Automation

{AUTOMATION_DERIVED if dataset in FIRST_SEASON else AUTOMATION}

## Columns

{column_table(dataset)}
## Coverage

{coverage_table(dataset)}"""


def summary_table(*, live: bool) -> str:
    """The block embedded in README.md and CLAUDE.md."""
    lines = [
        "| Script | Dataset | Release tag | Last published |",
        "|---|---|---|---|",
    ]
    for dataset in sorted(PAGES, key=lambda k: BUILDER[k]):
        spec = REGISTRY[dataset]
        builder = BUILDER[dataset]
        status = release_status(spec.tag, live=live)
        lines.append(
            f"| [`{builder}`]({builder}) "
            f"| [`{dataset}`](docs/datasets/{dataset}.md) "
            f"| [`{spec.tag}`]({RELEASE_URL}/{spec.tag}) "
            f"| {status.get('published', '—')} |"
        )
    return "\n".join(lines)


#: Lines whose values move on every publish/data commit; the drift comparison
#: ignores them so a daily run cannot red an unrelated PR.
_VOLATILE = ("**Last published**", "**Tag created**", "**Release assets**")


def _without_status(text: str) -> str:
    kept: list[str] = []
    for line in text.splitlines():
        if any(marker in line for marker in _VOLATILE):
            continue
        if line.startswith("| [`") and line.count("|") >= 5:
            line = "|".join(line.split("|")[:-2]) + "|"
        kept.append(line)
    return "\n".join(kept)


def _replace_block(text: str, block: str) -> str:
    if BEGIN not in text or END not in text:
        return text.rstrip() + f"\n\n## Datasets\n\n{BEGIN}\n{block}\n{END}\n"
    head, _, rest = text.partition(BEGIN)
    _, _, tail = rest.partition(END)
    return f"{head}{BEGIN}\n{block}\n{END}{tail}"


def generate(*, check: bool = False, live: bool = True) -> int:
    """Write (or verify) every generated doc. Returns 0 when in sync."""
    stale: list[str] = []
    DOCS_DIR.mkdir(parents=True, exist_ok=True)

    wanted: dict[Path, str] = {DOCS_DIR / f"{d}.md": dataset_page(d, live=live) for d in PAGES}
    block = summary_table(live=live)
    for name in ("README.md", "CLAUDE.md"):
        path = REPO_ROOT / name
        if path.exists():
            wanted[path] = _replace_block(path.read_text(encoding="utf-8"), block)

    for path, content in wanted.items():
        raw = path.read_bytes() if path.exists() else None
        current = raw.decode("utf-8") if raw is not None else None
        # README.md/CLAUDE.md are pre-existing CRLF files on this repo; match
        # whatever line ending the file already has so the diff is the
        # generated block, not every line in the file.
        if raw is not None and b"\r\n" in raw:
            content = content.replace("\n", "\r\n")
        if current == content:
            continue
        if check:
            if current is not None and _without_status(current) == _without_status(content):
                continue
            stale.append(str(path.relative_to(REPO_ROOT)))
        else:
            path.write_text(content, encoding="utf-8", newline="")

    if check and stale:
        print("::error ::generated docs are stale; run `uv run python -m nba_data_build.docs`")
        for item in stale:
            print(f"  {item}")
        return 1
    if not check:
        print(f"wrote {len(wanted)} generated file(s)")
    return 0


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Generate per-dataset documentation.")
    parser.add_argument("--check", action="store_true", help="Fail if anything is stale")
    parser.add_argument(
        "--no-live",
        action="store_true",
        help="Skip `gh release view` (offline; status columns render as em dashes)",
    )
    args = parser.parse_args(argv)
    return generate(check=args.check, live=not args.no_live)


if __name__ == "__main__":
    raise SystemExit(main())
