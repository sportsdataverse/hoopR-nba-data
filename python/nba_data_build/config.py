"""Dataset registry -- one row per released NBA dataset.

Mirrors each ``espn_nba_NN_*_creation.R`` script: ``(dataset, stem, tag,
reshaper)`` where ``reshaper`` keys into ``nba_data_build.reshapers.RESHAPERS``.
Tags are verbatim from ``hoopR::load_nba_*`` URL builders -- do not rename.

League deltas vs the wehoop-wnba-data template (see hoopR-nba-data/R):

* NBA officials have no dedicated raw directory -- they are projected from
  the ``game_rosters/json`` sidecar's ``gameInfo.officials[]`` (script 10),
  so the officials manifest endpoint points at ``game_rosters``, not
  ``officials``.
* ``player_season_stats`` raw payloads are flat (``<athlete_id>.json``, no
  ``{season}/`` partition -- ESPN ships the athlete's whole career), so its
  manifest endpoint carries no ``{season}`` segment either.
* NBA/MBB creation scripts never write the local ``.csv``/``.csv.gz`` tree
  copy for the per-game datasets (the R ``fwrite`` lines are commented out --
  only ``.rds``/``.parquet`` are committed); the release asset still ships a
  plain ``.csv``, generated on the fly at publish time. ``write_tree_csv``
  captures that: ``False`` for pbp/team_box/player_box.
* Draft runs DAILY for NBA (not annual like WNBA) but the builder shape is
  identical.
"""

from __future__ import annotations

from dataclasses import dataclass

RAW_ROOT_ENV = "HOOPR_NBA_RAW_ROOT"  # sibling hoopR-nba-raw checkout root
_T = "espn_nba_"

# The manifest's source_endpoint records the PUBLIC raw URL the dataset was
# compiled from -- verbatim what the R scripts glue -- regardless of whether
# this run actually read from a local checkout or over HTTP.
_RAW = "https://raw.githubusercontent.com/sportsdataverse/hoopR-nba-raw/main/nba"

# --- rds contract -------------------------------------------------------------
# hoopR::load_nba_* reads .rds EXCLUSIVELY (11 rds_from_url call sites in
# hoopR/R/load_nba.R, zero .parquet references), so the rds is not a courtesy
# format -- it is the R package's entire read path. Python writes it natively
# via sportsdataverse._rds.write_rds (byte-validated against R's saveRDS);
# there is no R serialize step.
#
# These reproduce hoopR:::make_hoopR_data() + sportsdataversedata::
# sportsdataverse_save() exactly, in the attribute order every published asset
# already carries: class, hoopR_timestamp, hoopR_type, sportsdataverse_type,
# sportsdataverse_timestamp. The class is load-bearing -- hoopR registers
# print.hoopR_data on it (hoopR/R/utils.R:645).
RDS_CLASS: tuple[str, ...] = ("hoopR_data", "tbl_df", "tbl", "data.table", "data.frame")
RDS_ATTR_PREFIX = "hoopR"
RDS_TYPE_TEMPLATE = "ESPN NBA {dataset} from hoopR data repository"


@dataclass(frozen=True)
class DatasetSpec:
    """How to build one released dataset.

    Attributes:
        dataset: directory name under ``nba/`` and the manifest key.
        stem: output file stem (``{stem}_{season}.parquet`` / ``.csv``).
        tag: the ``sportsdataverse-data`` release tag (load-bearing).
        reshaper: key into ``reshapers.RESHAPERS``.
        csv_suffix: tree csv extension for datasets that DO write one.
        write_tree_csv: whether ``io.write_dataset`` commits a local csv
            copy at all. NBA/MBB never commit the per-game datasets' csv
            (R's fwrite lines are commented out) -- the release asset is
            still plain ``.csv``, produced from the parquet at publish time.
        manifest_endpoint: ``source_endpoint`` template for the dataset's
            manifest row (``{season}`` is substituted), or None for the
            datasets R does NOT manifest.
        out_dir: directory under ``nba/`` when it is NOT the dataset name.
            The three crosswalks share one ``nba/crosswalk/`` dir (their R
            scripts hard-code it); the manifest FILE name still carries the
            dataset (``nba_team_crosswalk_in_data_repo.csv``).
        manifest_upsert: replace the season's row instead of appending. The
            per-game datasets' manifests are append LOGS (one row per run)
            and ``publish`` collapses them for the release asset. A crosswalk
            manifest is meant to be one row per season -- the R scripts'
            blind append is what left the committed
            ``nba_team_crosswalk_in_data_repo.csv`` carrying nine identical
            2026 rows -- so the Python producer upserts at write time.
        rds_type: ``hoopR_type`` attribute override. Defaults to
            ``RDS_TYPE_TEMPLATE``; the crosswalks carry the bespoke string
            ``hoopR::nba_*_crosswalk()`` stamps on the frame.
        sdv_type: ``sportsdataverse_type`` attribute override. Defaults to
            ``"{dataset} data"``; R passes the spaced form for crosswalks.
    """

    dataset: str
    stem: str
    tag: str
    reshaper: str
    csv_suffix: str = ".csv"
    write_tree_csv: bool = True
    manifest_endpoint: str | None = None
    out_dir: str | None = None
    manifest_upsert: bool = False
    rds_type: str | None = None
    sdv_type: str | None = None


REGISTRY: dict[str, DatasetSpec] = {
    "pbp": DatasetSpec("pbp", "play_by_play", _T + "pbp", "pbp", write_tree_csv=False),
    "schedules": DatasetSpec("schedules", "nba_schedule", _T + "schedules", "schedules"),
    "shots": DatasetSpec(
        "shots",
        "shots",
        _T + "shots",
        "shots",
        manifest_endpoint="derived from espn_nba pbp",
    ),
    "team_box": DatasetSpec(
        "team_box", "team_box", _T + "team_boxscores", "team_box", write_tree_csv=False
    ),
    "player_box": DatasetSpec(
        "player_box", "player_box", _T + "player_boxscores", "player_box", write_tree_csv=False
    ),
    "rosters": DatasetSpec(
        "rosters",
        "rosters",
        _T + "rosters",
        "rosters",
        manifest_endpoint=_RAW + "/team_rosters/json/{season}/<team_id>.json",
    ),
    "player_season_stats": DatasetSpec(
        "player_season_stats",
        "player_season_stats",
        _T + "player_season_stats",
        "player_season_stats",
        # NB: no {season} segment -- the raw payload is flat/full-career.
        manifest_endpoint=_RAW + "/player_season_stats/json/<athlete_id>.json",
    ),
    # Athlete identity + bio. NEW dataset -- no R creation script exists, and
    # nothing published this before: the player_season_stats payload carries no
    # identity at all (not even the athlete id -- only the filename does).
    # Raw is flat/athlete-keyed like player_season_stats, so no {season}
    # segment; "who played in season Y" comes from the built player_box.
    "player_core": DatasetSpec(
        "player_core",
        "player_core",
        _T + "player_core",
        "player_core",
        # NO manifest_endpoint: a manifest is the contract for an R
        # load_nba_<ds>_manifest() loader, and player_core has no loader yet --
        # manifesting it would publish an asset nothing reads.
    ),
    "team_season_stats": DatasetSpec(
        "team_season_stats",
        "team_season_stats",
        _T + "team_season_stats",
        "team_season_stats",
        # NB: the raw dir is team_stats, not team_season_stats.
        manifest_endpoint=_RAW + "/team_stats/json/{season}/<team_id>.json",
    ),
    "standings": DatasetSpec(
        "standings",
        "standings",
        _T + "standings",
        "standings",
        manifest_endpoint=_RAW + "/standings/json/{season}.json",
    ),
    "game_rosters": DatasetSpec(
        "game_rosters",
        "game_rosters",
        _T + "game_rosters",
        "game_rosters",
        manifest_endpoint=_RAW + "/game_rosters/json/<game_id>.json",
    ),
    "officials": DatasetSpec(
        "officials",
        "officials",
        _T + "officials",
        "officials",
        # NBA has no nba/officials/ raw dir -- officials are projected from
        # the game_rosters sidecar (espn_nba_10_officials_creation.R).
        manifest_endpoint=_RAW + "/game_rosters/json/<game_id>.json",
    ),
    # NBA draft runs DAILY (not annual like WNBA), but the raw source and
    # builder shape are identical: a single nba/draft/json/{year}.json.
    "draft": DatasetSpec(
        "draft",
        "draft",
        _T + "draft",
        "draft",
        manifest_endpoint=_RAW + "/draft/json/{season}.json",
    ),
    # crosswalks -- all three publish to the shared release tag "nba_crosswalk"
    # (not the per-dataset espn_nba_* prefix used by the per-game datasets
    # above); stems match each script's `file_name = glue::glue("nba_{...}_crosswalk_{y}")`.
    # They also share one output dir (nba/crosswalk/), write no tree csv (the
    # nba/crosswalk/*.csv files are the MANIFESTS), and upsert their manifest
    # row -- all three verbatim from nba_1{1,2,3}_*_crosswalk_creation.R.
    "team_crosswalk": DatasetSpec(
        "team_crosswalk",
        "nba_team_crosswalk",
        "nba_crosswalk",
        "team_crosswalk",
        write_tree_csv=False,
        manifest_endpoint="hoopR::nba_team_crosswalk()",
        out_dir="crosswalk",
        manifest_upsert=True,
        rds_type="NBA team crosswalk (ESPN / NBA Stats / Fox)",
        sdv_type="team crosswalk data",
    ),
    "schedule_crosswalk": DatasetSpec(
        "schedule_crosswalk",
        "nba_schedule_crosswalk",
        "nba_crosswalk",
        "schedule_crosswalk",
        write_tree_csv=False,
        manifest_endpoint="hoopR::nba_schedule_crosswalk()",
        out_dir="crosswalk",
        manifest_upsert=True,
        rds_type="NBA schedule crosswalk (ESPN / NBA Stats)",
        sdv_type="schedule crosswalk data",
    ),
    "player_crosswalk": DatasetSpec(
        "player_crosswalk",
        "nba_player_crosswalk",
        "nba_crosswalk",
        "player_crosswalk",
        write_tree_csv=False,
        manifest_endpoint="hoopR::nba_player_crosswalk()",
        out_dir="crosswalk",
        manifest_upsert=True,
        rds_type="NBA player crosswalk (ESPN / NBA Stats / Fox)",
        sdv_type="player crosswalk data",
    ),
    # Derived dataset (ACC-2026-0365), sdv-py's contract shared by the four basketball leagues
    # (`sportsdataverse.analytics.basketball_percentiles`), built from this repo's own tree.
    "percentiles": DatasetSpec(
        "percentiles",
        "percentiles",
        _T + "percentiles",
        "percentiles",
        write_tree_csv=False,
    ),
}

#: First season each derived dataset is built for; ``build_season`` refuses an earlier one.
#: ESPN's NBA team box starts with 1993-94.
FIRST_SEASON: dict[str, int] = {"percentiles": 1994}


# --- release sidecar metadata -------------------------------------------------
# Every published tag carries package_function.txt/.json naming the loader a
# consumer reaches the data through -- the R half of sportsdataverse_save()
# that the Python publisher used to drop. Each value names the exported loader that
# reads the tag: several strings copied from the R producer named the pbp
# loader (shots, game_rosters, officials) or a builder or *_manifest() function
# that is not the tag's loader. Python-only tags name the sdv-py loader.
#
# Keyed by tag, not dataset: the three crosswalks share one tag.
# tests/nba_data_build/test_publish.py asserts every REGISTRY tag has an entry.
PKG_FUNCTION: dict[str, str] = {
    "espn_nba_draft": "hoopR::load_nba_draft()",
    "espn_nba_game_rosters": "hoopR::load_nba_game_rosters()",
    "espn_nba_officials": "hoopR::load_nba_officials()",
    "espn_nba_pbp": "hoopR::load_nba_pbp()",
    "espn_nba_percentiles": "sportsdataverse.nba.load_nba_percentiles()",
    "espn_nba_player_boxscores": "hoopR::load_nba_player_box()",
    "espn_nba_player_core": "sportsdataverse.nba.load_nba_player_core()",
    "espn_nba_player_season_stats": "hoopR::load_nba_player_stats()",
    "espn_nba_rosters": "hoopR::load_nba_rosters()",
    "espn_nba_schedules": "hoopR::load_nba_schedule()",
    "espn_nba_shots": "hoopR::load_nba_shots()",
    "espn_nba_standings": "hoopR::load_nba_standings()",
    "espn_nba_team_boxscores": "hoopR::load_nba_team_box()",
    "espn_nba_team_season_stats": "hoopR::load_nba_team_stats()",
    "nba_crosswalk": "hoopR::load_nba_player_crosswalk()",
}
