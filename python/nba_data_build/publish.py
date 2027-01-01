"""Release publishing -- per-file ``gh release upload --clobber`` (create-if-missing).

Port of the R ``sportsdataverse_save`` upload. Multi-asset globs silently drop
large files, so upload one file at a time. ``runner``/``exists_check`` are
injectable for hermetic tests.

NBA deltas vs the WNBA publisher: pbp/team_box/player_box never commit a
local csv (``spec.write_tree_csv=False`` -- R's ``fwrite`` for those is
commented out), so their release-asset csv is generated from the parquet into
a temp file at publish time instead of read off the tree; the per-dataset
``nba_<ds>_in_data_repo.csv`` manifest is uploaded alongside for the
manifested datasets.
"""

from __future__ import annotations

import hashlib
import re
import subprocess
import sys
import tempfile
import time
from pathlib import Path
from typing import Callable

import polars as pl
from sportsdataverse.release import upload_release_sidecars

from nba_data_build import io as build_io
from nba_data_build import publish_guard
from nba_data_build._logging import get_logger, human_size
from nba_data_build.config import FIRST_SEASON, PKG_FUNCTION, DatasetSpec

_LEAGUE = "nba"

DEFAULT_REPO = "sportsdataverse/sportsdataverse-data"

#: Interior seasons a dataset's release is known to lack (measured on the releases 2026-11-13).
#: ``check_release_contiguous`` fails a publish run on any other hole. When one is filled, drop it here.
KNOWN_GAPS: dict[str, frozenset[int]] = {}


class SeasonGapError(RuntimeError):
    """A release is missing an interior season (or its ``.rds``) that ``KNOWN_GAPS`` does not list."""


def _gh_release_assets(tag: str, repo: str) -> list[str]:
    proc = subprocess.run(
        ["gh", "release", "view", tag, "--repo", repo, "--json", "assets", "-q", ".assets[].name"],
        capture_output=True,
        text=True,
        check=True,
        timeout=120,  # a stalled gh must not hang the post-publish check
    )
    return proc.stdout.split()


def _release_seasons(spec: DatasetSpec, asset_names: list[str], ext: str) -> set[int]:
    prefix = f"{spec.stem}_"
    out = set()
    for n in asset_names:
        if n.startswith(prefix) and n.endswith(ext) and n[len(prefix) : -len(ext)].isdigit():
            out.add(int(n[len(prefix) : -len(ext)]))
    return out


def missing_interior_seasons(
    spec: DatasetSpec, asset_names: list[str], ext: str = ".parquet"
) -> list[int]:
    """Seasons between a dataset's first and last ``{stem}_{season}{ext}`` with no asset.

    A dataset in ``FIRST_SEASON`` is checked from there, not from the first file the release
    happens to hold. Seasons in ``KNOWN_GAPS`` don't count.
    """
    seasons = _release_seasons(spec, asset_names, ext)
    if not seasons:
        return []
    known = KNOWN_GAPS.get(spec.dataset, frozenset())
    first = FIRST_SEASON.get(spec.dataset, min(seasons))
    return sorted(set(range(first, max(seasons) + 1)) - seasons - known)


def seasons_missing_rds(spec: DatasetSpec, asset_names: list[str]) -> list[int]:
    """Seasons with a parquet asset but no ``.rds``: hoopR's loaders read only the ``.rds``."""
    return sorted(
        _release_seasons(spec, asset_names, ".parquet")
        - _release_seasons(spec, asset_names, ".rds")
    )


def check_release_contiguous(
    spec: DatasetSpec,
    repo: str = DEFAULT_REPO,
    *,
    lister: Callable[[str, str], list[str]] | None = None,
) -> None:
    """Raise :class:`SeasonGapError` when the release lacks an interior season or a season's ``.rds``.

    A season missing in the middle of a dataset's range ships silently: a
    multi-season load just returns fewer seasons, and a missing ``.rds`` makes
    hoopR's loader fail for that season. Run after a publish (the CLI does,
    unless ``--allow-gaps``).
    """
    names = (lister or _gh_release_assets)(spec.tag, repo)
    problems = []
    holes = missing_interior_seasons(spec, names)
    if holes:
        problems.append(
            f"interior season(s) {holes} missing ({spec.stem}_<season>.parquet): backfill them, "
            "or add them to publish.KNOWN_GAPS with the reason"
        )
    no_rds = seasons_missing_rds(spec, names)
    if no_rds:
        problems.append(
            f"season(s) {no_rds} have parquet but no .rds: republish them so the .rds exists "
            "(KNOWN_GAPS does not excuse a missing .rds); --allow-gaps skips the check"
        )
    if problems:
        raise SeasonGapError(f"{spec.tag}: " + "; ".join(problems) + ".")
    log.info("%s: release seasons are contiguous and every parquet season has its .rds", spec.tag)


log = get_logger()


#: Waits (seconds) before each repeat of a ``gh release upload`` that GitHub answered with a 5xx.
_UPLOAD_RETRY_WAITS = (5, 20)


def _clear_unfinished(tag: str, repo: str, name: str) -> bool:
    """Delete the half-uploaded asset *name* of *tag*, if any; True when one was deleted.

    An upload GitHub drops midway leaves an asset in state ``starter``: it downloads as a 404, the
    release object (and so ``--clobber``) does not list it, and every later upload of that name
    fails. Only the assets listing shows it. Same as hoopR-nba-stats-data's publisher.
    """

    def api(*args: str) -> str:
        return subprocess.run(
            ["gh", "api", *args], check=True, capture_output=True, text=True, timeout=120
        ).stdout

    try:
        rid = api(f"repos/{repo}/releases/tags/{tag}", "--jq", ".id").strip()
        listing = api(
            "--paginate",
            f"repos/{repo}/releases/{rid}/assets?per_page=100",
            "--jq",
            r'.[] | select(.state != "uploaded") | "\(.id)\t\(.name)"',
        )
        ids = [ln.split("\t")[0] for ln in listing.splitlines() if ln.split("\t")[1:] == [name]]
        for asset_id in ids:
            api("-X", "DELETE", f"repos/{repo}/releases/assets/{asset_id}")
    except (subprocess.CalledProcessError, subprocess.TimeoutExpired) as exc:
        print(f"WARNING: could not clear {name}: {exc.stderr or exc}", file=sys.stderr)
        return False
    return bool(ids)


def _gh(args: list[str]) -> None:
    """Run ``gh <args>``, a failed ``release upload`` up to three times.

    ``--clobber`` deletes the old asset first, so a failure in between leaves the file missing for
    users (wnba_player_impact_2021.csv, 2026-12-31). An upload is repeated after a 5xx, or once a
    half-uploaded copy is cleared; any other error, a spent request limit included, is final.
    """
    # timeout so a hung gh (auth prompt, network stall, rate-limit backoff) can't
    # block an unattended pipeline step indefinitely. Args are internal literals /
    # controlled fields passed as a list (no shell=True) -- the SAST injection flag
    # is a false positive.
    # 1800s: a per-season pbp csv is 100MB+ and can exceed the old 120s budget
    # on a slow uplink (same bump as the MBB sibling repo).
    waits = _UPLOAD_RETRY_WAITS if args[:2] == ["release", "upload"] else ()
    for wait in (*waits, None):
        try:
            subprocess.run(
                ["gh", *args],
                check=True,
                stderr=subprocess.PIPE,
                text=True,
                timeout=1800 if waits else 300,
            )
            return
        except subprocess.TimeoutExpired as exc:
            print(f"gh {' '.join(args[:3])} timed out: {exc.stderr}", file=sys.stderr)
            raise
        except subprocess.CalledProcessError as exc:
            # the traceback leaves stderr out
            print(f"gh {' '.join(args[:3])}: {exc.stderr}", file=sys.stderr)
            if wait is None:
                raise
            repo = args[args.index("--repo") + 1]
            if _clear_unfinished(args[2], repo, Path(args[3]).name):
                continue
            if not re.search(r"HTTP 5\d\d", exc.stderr or ""):
                raise
            time.sleep(wait)


def _release_digests(tag: str, repo: str) -> dict[str, str] | None:
    """``{asset name: "sha256:<hex>"}`` for *tag* in ONE API call; ``None`` = no release.

    The release object embeds every asset with a GitHub-computed ``digest``, so
    one listing answers both "does the release exist" and "which assets
    changed" -- the droplet shares one 5,000/h quota. Only a 404 counts as
    absence; a rate limit / auth / network failure raises.
    """
    proc = subprocess.run(
        [
            "gh",
            "api",
            f"repos/{repo}/releases/tags/{tag}",
            "--jq",
            r'.assets[] | "\(.name)\t\(.digest)"',
        ],
        capture_output=True,
        text=True,
        timeout=120,
    )
    if proc.returncode:
        if "HTTP 404" in (proc.stderr or ""):
            return None
        raise RuntimeError(
            f"gh api releases/tags/{tag} --repo {repo} failed: {proc.stderr.strip()}"
        )
    return dict(ln.split("\t", 1) for ln in proc.stdout.splitlines() if "\t" in ln)


def _sha256(path: Path) -> str:
    with open(path, "rb") as fh:
        return "sha256:" + hashlib.file_digest(fh, "sha256").hexdigest()


def _manifest_asset(spec: DatasetSpec, base: Path) -> Path | None:
    """Collapse the manifest append-log to one row per season for the release.

    R's manifest upload helper uploads
    ``distinct(season, .keep_all = TRUE) %>% arrange(season)`` -- and dplyr's
    distinct keeps the FIRST occurrence, so the published row_count freezes at
    a season's first-ever run. We keep the LATEST row per season instead, so
    the manifest describes the asset actually published alongside it. That is
    a deliberate divergence from R; completed seasons are unaffected (their
    first run == their last).
    """
    src = build_io.manifest_path(spec, base)
    if spec.manifest_endpoint is None or not src.exists():
        return None
    latest = (
        pl.read_csv(src).unique(subset=["season"], keep="last", maintain_order=True).sort("season")
    )
    tmp = Path(tempfile.mkdtemp(prefix="nba_manifest_")) / src.name
    latest.write_csv(tmp)
    return tmp


def _dataset_files(spec: DatasetSpec, season: int, base: Path) -> list[Path]:
    root = build_io.dataset_dir(spec, base)
    pq = root / "parquet" / f"{spec.stem}_{season}.parquet"
    files = [pq] if pq.exists() else []
    # .rds is hoopR::load_nba_*'s only read path -- publishing the parquet
    # without it is what left NBA serving 2026-07-13 data on 2026-07-16.
    rds = root / "rds" / f"{spec.stem}_{season}.rds"
    if rds.exists():
        files.append(rds)
    if spec.write_tree_csv:
        csv = root / "csv" / f"{spec.stem}_{season}.csv"
        if csv.exists():
            files.append(csv)
    elif pq.exists():
        # No committed tree csv (pbp/team_box/player_box) -- the release
        # asset contract still ships a plain .csv, generated on the fly.
        tmp = Path(tempfile.mkdtemp(prefix="nba_publish_")) / f"{spec.stem}_{season}.csv"
        pl.read_parquet(pq).write_csv(tmp)
        files.append(tmp)
    # Manifest asset name == file name (R manifest_upload_helper contract).
    manifest = _manifest_asset(spec, base)
    if manifest is not None:
        files.append(manifest)
    return files


def _built_files(spec: DatasetSpec, season: int, base: Path) -> list[Path]:
    """What ``io.write_dataset`` wrote for the season, whatever part of it is published."""
    return sorted(build_io.dataset_dir(spec, base).glob(f"*/{spec.stem}_{season}.*"))


def _stamp(tag: str, run: Callable[[list[str]], None], repo: str) -> None:
    """Re-stamp a tag's timestamp / package_function sidecars after an upload.

    R's sportsdataverse_save() attaches these to every published tag; the
    Python publisher dropped them, which left espn_nba_* carrying a
    timestamp.json frozen at the last R run while the data kept moving. Runs
    LAST so the stamp reflects the finished upload, and only when something
    actually uploaded -- a stamp on a no-op run would claim data moved when it
    did not. Goes through the same injected ``run`` as the data assets so
    tests stay offline.
    """
    uploaded = upload_release_sidecars(
        tag, runner=run, pkg_function=PKG_FUNCTION.get(tag), repo=repo
    )
    log.info("stamped %s with %s", tag, ", ".join(uploaded))


def publish_dataset(
    spec: DatasetSpec,
    season: int,
    *,
    base: str | Path = "nba",
    repo: str = DEFAULT_REPO,
    dry_run: bool = False,
    runner: Callable[[list[str]], None] | None = None,
    exists_check: Callable[[str, str], bool] | None = None,
    published: Callable[[str, str, str, Path], Path | None] | None = None,
) -> dict:
    """Upload a dataset/season's parquet + csv to the release, creating it if missing.

    Args:
        spec: Dataset spec (``dataset``/``stem``/``tag``) from ``config.REGISTRY``.
        season: Season year; must match the files already written by ``io.write_dataset``.
        base: Root directory containing ``{dataset}/{parquet,csv}/...``.
        repo: ``owner/repo`` slug for the release target.
        dry_run: If True, skip all ``gh`` calls and print the would-be uploads.
        runner: Injectable ``gh`` arg-list executor; defaults to a real subprocess call.
        exists_check: Injectable ``(tag, repo) -> bool`` release-existence check.
        published: Injectable fetch of the published parquet for ``publish_guard.check``; with an
            injected ``runner`` or ``exists_check`` the check runs only when this is given too.

    Returns:
        dict: ``{"tag": ..., "files": [...], "uploaded": <count>}``.

    Raises:
        publish_guard.PublishGuardError: The parquet lost rows, games, players, columns or ids the
            published one has. Nothing is uploaded.

    Example:
        Quick start::

            from nba_data_build.config import REGISTRY
            from nba_data_build import publish
            publish.publish_dataset(REGISTRY["team_box"], 2025)
    """
    run = runner or _gh
    files = _dataset_files(spec, season, Path(base))
    if not files:
        log.warning("%s %s: no files to publish under %s", spec.dataset, season, base)
    # The bulk ID backfill must finish every format for a season before
    # the wrapper can advance the repository copy.
    verify = spec.dataset.endswith("_crosswalk") and not dry_run and exists_check is None
    assets = [p for p in files if p.stem == f"{spec.stem}_{season}"]
    if verify and {p.suffix for p in assets} != {".csv", ".parquet", ".rds"}:
        raise RuntimeError(f"incomplete {spec.dataset} for {season}")
    remote: dict[str, str] | None = {}
    if dry_run:
        pass
    elif exists_check is not None:  # tests: old existence probe, upload everything
        remote = {} if exists_check(spec.tag, repo) else None
    else:
        remote = _release_digests(spec.tag, repo)
    if remote is None:
        log.info("release %s missing on %s -- creating it", spec.tag, repo)
        run(
            [
                "release",
                "create",
                spec.tag,
                "--repo",
                repo,
                "--title",
                spec.tag,
                "--notes",
                f"{spec.tag} (NBA dataset, Python-built).",
            ]
        )
        remote = {}
    # The rds embeds a write timestamp and the manifest a generated_at, so neither
    # ever matches itself; both (and the csv) derive from the parquet. A season
    # whose parquet matches and whose siblings are all on the release is skipped
    # whole. The parquet uploads LAST, so a matching parquet means its siblings'
    # previous upload completed.
    files.sort(key=lambda f: f.suffix == ".parquet")
    pq_asset = files[-1] if files and files[-1].suffix == ".parquet" else None
    if (
        not dry_run
        and pq_asset is not None
        and remote.get(pq_asset.name) == _sha256(pq_asset)
        and all(f.name in remote for f in files)
        and (
            not verify
            or all(
                remote.get(f.name) == _sha256(f)
                if f.suffix != ".rds"
                else (remote.get(f.name) or "").startswith("sha256:")
                for f in assets
            )
        )
    ):
        log.info("%s %s: unchanged on %s -- skipped", spec.dataset, season, spec.tag)
        return {"tag": spec.tag, "files": [str(f) for f in files], "uploaded": 0}
    real = runner is None and exists_check is None
    if not dry_run and pq_asset is not None and (real or published is not None):
        # Every asset derives from the parquet, so a parquet that lost data stops them all.
        publish_guard.check(
            spec.dataset,
            season,
            pq_asset,
            tag=spec.tag,
            repo=repo,
            base=Path(base),
            league="nba",
            fetch=published,
            files=_built_files(spec, season, Path(base)),
            manifest=build_io.manifest_path(spec, Path(base)),
        )
    count = 0
    for f in files:
        size = human_size(f.stat().st_size)
        if dry_run:
            log.info("[dry-run] upload %s (%s) -> %s:%s", f, size, repo, spec.tag)
            continue
        if f is not pq_asset and remote.get(f.name) == _sha256(f):
            log.info("unchanged %s on %s -- skipped", f.name, spec.tag)
            continue
        log.info("uploading %s (%s) -> %s:%s", f.name, size, repo, spec.tag)
        run(["release", "upload", spec.tag, str(f), "--repo", repo, "--clobber"])
        count += 1
        log.info("uploaded %s -> %s (asset %d/%d)", f.name, spec.tag, count, len(files))
    if verify:
        confirmed = _release_digests(spec.tag, repo) or {}
        failed = [p.name for p in assets if confirmed.get(p.name) != _sha256(p)]
        if failed:
            raise RuntimeError(f"unverified release assets {failed}, retry season {season}")
    if count:
        _stamp(spec.tag, run, repo)
    return {"tag": spec.tag, "files": [str(f) for f in files], "uploaded": count}


def publish_files(
    tag: str,
    files: list[Path],
    *,
    repo: str = DEFAULT_REPO,
    dry_run: bool = False,
    runner: Callable[[list[str]], None] | None = None,
) -> dict:
    """Upload arbitrary already-written files to a release tag (extras path).

    Used for the season-independent schedule extras
    (``nba_schedule_master`` + ``nba_games_in_data_repo``) that
    ``espn_nba_03_player_box_creation.R`` publishes to the schedules tag.
    The tag is assumed to exist (the per-season publish creates it).

    Args:
        tag: Release tag to upload to.
        files: Files to upload; the file name becomes the asset name.
        repo: ``owner/repo`` slug for the release target.
        dry_run: If True, log the would-be uploads without calling ``gh``.
        runner: Injectable ``gh`` arg-list executor for hermetic tests.

    Returns:
        dict: ``{"tag": ..., "files": [...], "uploaded": <count>}``.
    """
    run = runner or _gh
    remote = {} if dry_run or runner is not None else (_release_digests(tag, repo) or {})
    if not dry_run and runner is None:
        for f in files:
            if f.suffix == ".parquet" and remote.get(f.name) != _sha256(f):
                publish_guard.check(
                    "schedules",
                    0,
                    f,
                    tag=tag,
                    repo=repo,
                    base=Path(),
                    league="nba",
                    files=files,
                )
    count = 0
    for f in files:
        size = human_size(f.stat().st_size)
        if dry_run:
            log.info("[dry-run] upload %s (%s) -> %s:%s", f, size, repo, tag)
            continue
        if remote.get(f.name) == _sha256(f):
            log.info("unchanged %s on %s -- skipped", f.name, tag)
            continue
        log.info("uploading %s (%s) -> %s:%s", f.name, size, repo, tag)
        run(["release", "upload", tag, str(f), "--repo", repo, "--clobber"])
        count += 1
        log.info("uploaded %s -> %s (asset %d/%d)", f.name, tag, count, len(files))
    if count:
        _stamp(tag, run, repo)
    return {"tag": tag, "files": [str(f) for f in files], "uploaded": count}
