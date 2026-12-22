"""Dataset IO -- polars port of the R write + ``.append_manifest`` steps.

Writes ``{base}/{dataset}/parquet/{stem}_{season}.parquet`` and, for datasets
that write one (``spec.write_tree_csv``),
``{base}/{dataset}/csv/{stem}_{season}{csv_suffix}``. NBA/MBB never commit a
local csv for the per-game datasets (pbp/team_box/player_box) -- the R
``fwrite`` lines for those are commented out (only ``.rds``/``.parquet`` are
tree-committed); the release asset still ships a plain ``.csv``, generated
from the parquet at publish time (see ``publish._dataset_files``). Also
upserts the ``{league}_{dataset}_in_data_repo.csv`` manifest. ``.rds`` is R's
native format and is produced by the retained R serialize step (cutover); the
parity bar here is the parquet.
"""

from __future__ import annotations

import os
from datetime import datetime, timezone
from pathlib import Path

import polars as pl
from sportsdataverse._rds import write_rds

from nba_data_build._logging import get_logger, human_size
from nba_data_build.config import (
    RDS_ATTR_PREFIX,
    RDS_CLASS,
    RDS_TYPE_TEMPLATE,
    DatasetSpec,
)

_LEAGUE = "nba"

log = get_logger()


def _utc_now_str() -> str:
    return datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S UTC")


def dataset_dir(spec: DatasetSpec, base: Path) -> Path:
    """Where this dataset's ``parquet/``/``rds/``/``csv/`` + manifest live.

    Almost always ``{base}/{dataset}``; the three crosswalks share one
    ``{base}/crosswalk`` dir (``spec.out_dir``).
    """
    return base / (spec.out_dir or spec.dataset)


def manifest_path(spec: DatasetSpec, base: Path) -> Path:
    return dataset_dir(spec, base) / f"{_LEAGUE}_{spec.dataset}_in_data_repo.csv"


def _append_manifest(
    spec: DatasetSpec, season: int, row_count: int, base: Path, source_endpoint: str | None = None
) -> Path | None:
    """Append one run's row to the dataset's manifest log (R ``fwrite(append=TRUE)``).

    The tree file is an append LOG -- one row per run, not per season (the real
    committed manifests carry one row per historical run). ``publish`` is what
    collapses it to one row per season for the release asset. Rewriting the
    tree file as an upsert here would silently destroy that published history.

    The crosswalks are the exception (``spec.manifest_upsert``): one row per
    season IS their manifest contract, and blind-appending is precisely what
    left the committed ``nba_team_crosswalk_in_data_repo.csv`` carrying nine
    identical 2026 rows. A re-run replaces the season's row.

    ``source_endpoint`` overrides ``spec.manifest_endpoint`` for a season built from another source.
    """
    if spec.manifest_endpoint is None:
        return None  # R does not manifest this dataset; see DatasetSpec
    f = manifest_path(spec, base)
    f.parent.mkdir(parents=True, exist_ok=True)
    row = pl.DataFrame(
        {
            "season": [int(season)],
            "row_count": [int(row_count)],
            "generated_at_utc": [_utc_now_str()],
            "source_endpoint": [(source_endpoint or spec.manifest_endpoint).format(season=season)],
        }
    )
    if f.exists():
        row = pl.concat([pl.read_csv(f), row], how="diagonal_relaxed")
        if spec.manifest_upsert:
            row = row.unique(subset=["season"], keep="last", maintain_order=True).sort("season")
    # Atomic write: temp in the same dir + os.replace so a mid-write crash can't
    # truncate the append log (read-modify-write is otherwise not crash-safe).
    tmp = f.with_suffix(f.suffix + ".tmp")
    row.write_csv(tmp)
    os.replace(tmp, f)
    return f


def write_dataset(
    df: pl.DataFrame,
    spec: DatasetSpec,
    season: int,
    *,
    base: str | Path = "nba",
    source_endpoint: str | None = None,
) -> list[Path]:
    """Write parquet (+ csv when ``spec.write_tree_csv``) + manifest for one
    dataset/season; return the written paths."""
    base = Path(base)
    root = dataset_dir(spec, base)
    pq_dir = root / "parquet"
    pq_dir.mkdir(parents=True, exist_ok=True)
    pq = pq_dir / f"{spec.stem}_{season}.parquet"
    df.write_parquet(pq)
    paths = [pq]

    # .rds is hoopR::load_nba_*'s ONLY read path -- written natively here, in
    # the same pass as the parquet, so the two can never drift apart. They did:
    # the python cutover left rds to a retained R step that nba/mbb never had,
    # so the parquet updated daily while the rds froze and every load_nba_* user
    # was served stale data from a release that looked fresh.
    rds_dir = root / "rds"
    rds_dir.mkdir(parents=True, exist_ok=True)
    rds = rds_dir / f"{spec.stem}_{season}.rds"
    stamped = datetime.now(timezone.utc)
    write_rds(
        df,
        rds,
        cls=list(RDS_CLASS),
        # Attribute ORDER is the published contract (make_hoopR_data stamps its
        # pair first, sportsdataverse_save appends its own).
        attributes={
            f"{RDS_ATTR_PREFIX}_timestamp": stamped,
            f"{RDS_ATTR_PREFIX}_type": spec.rds_type
            or RDS_TYPE_TEMPLATE.format(dataset=spec.dataset),
            "sportsdataverse_type": spec.sdv_type or f"{spec.dataset} data",
            "sportsdataverse_timestamp": stamped,
        },
    )
    paths.append(rds)
    rds_note = f" + {rds.name} ({human_size(rds.stat().st_size)})"

    csv_note = ""
    if spec.write_tree_csv:
        csv_dir = root / "csv"
        csv_dir.mkdir(parents=True, exist_ok=True)
        csv = csv_dir / f"{spec.stem}_{season}{spec.csv_suffix}"
        df.write_csv(csv)
        paths.append(csv)
        csv_note = f" + {csv.name} ({human_size(csv.stat().st_size)})"
    manifest = _append_manifest(spec, season, df.height, base, source_endpoint)
    log.info(
        "wrote %s (%s)%s%s, %d rows x %d cols; manifest %s",
        pq,
        human_size(pq.stat().st_size),
        rds_note,
        csv_note,
        df.height,
        df.width,
        f"{manifest.name} appended" if manifest else "n/a (not manifested)",
    )
    return paths


def write_schedule_extras(
    master: pl.DataFrame, games: pl.DataFrame, *, base: str | Path = "nba"
) -> list[Path]:
    """Write the master-schedule extras under ``{base}/schedules/``.

    R never committed these (``sportsdataverse_save`` uploaded straight from
    the frame); the tree copy exists so the R serialize tail can produce the
    ``.rds`` assets. Files sit at the ``schedules/`` root -- NOT inside
    ``parquet/`` -- so the per-season glob in ``build_schedule_extras`` never
    picks the master back up.
    """
    root = Path(base) / "schedules"
    root.mkdir(parents=True, exist_ok=True)
    out: list[Path] = []
    for name, df in (("nba_schedule_master", master), ("nba_games_in_data_repo", games)):
        pq = root / f"{name}.parquet"
        csv = root / f"{name}.csv"
        df.write_parquet(pq)
        df.write_csv(csv)
        log.info(
            "wrote %s (%s), %d rows x %d cols",
            pq,
            human_size(pq.stat().st_size),
            df.height,
            df.width,
        )
        out.extend([pq, csv])
    return out


def write_unmatched(
    df: pl.DataFrame, spec: DatasetSpec, season: int, base: str | Path = "nba"
) -> Path | None:
    """Write a crosswalk's unmatched rows to ``crosswalk/unmatched/`` for triage.

    Not a release asset: ``publish`` only uploads ``{stem}_{season}.*``. Unmatched
    means ``match_method`` is ``unmatched`` (team, player) or not ``both`` (schedule).
    """
    if "match_method" not in df.columns:
        return None
    miss = df.filter(pl.col("match_method").is_in(["unmatched", "espn_only", "stats_only"]))
    out_dir = dataset_dir(spec, Path(base)) / "unmatched"
    out_dir.mkdir(parents=True, exist_ok=True)
    path = out_dir / f"{spec.stem}_{season}_unmatched.csv"
    miss.write_csv(path)
    return path
