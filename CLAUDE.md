# CLAUDE.md — hoopR-nba-data Development Guide

## Repo Overview

`hoopR.nba` (package name on `DESCRIPTION`) is the R-side parser/compiler
that turns per-game NBA JSON from
[hoopR-nba-raw](https://github.com/sportsdataverse/hoopR-nba-raw) into
season-level compiled ESPN NBA datasets and uploads them as GitHub Releases
on [sportsdataverse-data](https://github.com/sportsdataverse/sportsdataverse-data).
The package depends on `sportsdataverse/hoopR` for parsing helpers and
`ropensci/piggyback` for release uploads. This repo is not on CRAN — it is
a data-processing workspace whose job is to read raw, compile clean, and
push to releases.

The downstream `hoopR::load_nba_*()` helpers in `hoopR` read from those
releases via piggyback URLs, so the per-dataset release tags listed below
are load-bearing.

## Pipeline Position

```
ESPN APIs --[python scrape]--> hoopR-nba-raw
                                    | raw JSON
                                    v
                              hoopR-nba-data [HERE]
                                    | release upload (piggyback)
                                    v
                              sportsdataverse-data (GitHub Releases)
                                    |
                                    v
                              hoopR::load_nba_*()
```

The compile scripts pull per-game `final/{game_id}.json` from
`https://raw.githubusercontent.com/sportsdataverse/hoopR-nba-raw/main`,
extract each per-game field into its corresponding season table, and
upload `.rds` + `.csv` + `.parquet` assets to the release tags below using
`sportsdataversedata::sportsdataverse_save()` (which wraps
`piggyback::pb_upload()`).

## Build & Development Commands

The repo is driven by the single entrypoint
`scripts/daily_nba_data_processor.sh`, which builds each season in a range,
commits + pushes, then runs the language-appropriate run summary for the
whole range. `-l python` (the default) builds the 13 raw-derived datasets
with `nba_data_build`; `-l R` is the retained rollback path over the
numbered `espn_nba_01`…`10` scripts (plus `espn_nba_08_draft`). The three
`nba_11/12/13` crosswalks build in Python too; `-l R` runs their `.R`
originals. Crosswalks are best-effort in both modes (a crosswalk failure
warns but does not fail the run). They read live ESPN/NBA Stats/Fox, except
R's player crosswalk, which builds from the ESPN parquet + stats.nba JSON
archive with the same rows as Python's
(`Rscript tests/r/player_crosswalk_parity.R --seasons <yr>[,<yr>]` compares
them). R keeps the committed Fox / Yahoo ids but looks up none, so a new
player's stay empty until `scripts/cron_alt_fill.sh` fills them.

One **derived** dataset (17) comes last: `percentiles`, 99-rung ladders of
team-game rates from sportsdataverse-py's `analytics` functions, built from the
tree's team_box + schedules, 1994 on. The daily workflow builds and publishes it, unless the repo variable
`SDV_PUBLISH_DERIVED` is `0`; it is skipped when an input was not rebuilt that run.
A local run needs `SDV_PUBLISH_DERIVED=1`, and `-l R` never builds it; a failure
there warns and never fails the run. A backfill is `-l derived`.

`team_box` undoes two ESPN faults in both languages (`repairs.repair_team_box_totals`,
`nba_repair_team_box_totals()` in R): `total_turnovers` at twice the count in 2002-2012, and
the 2007-08 regular season's rebounds, one column over. `-l team_box` rebuilds and publishes
just that dataset for past seasons.

```sh
# Daily flow for a single end-year season (the CI entry point)
bash scripts/daily_nba_data_processor.sh -s 2026 -e 2026          # python (default)
bash scripts/daily_nba_data_processor.sh -s 2026 -e 2026 -l R     # R rollback
bash scripts/daily_nba_data_processor.sh -s 1994 -e 2026 -l derived   # build + PUBLISH only percentiles
bash scripts/daily_nba_data_processor.sh -s 2002 -e 2012 -l team_box  # rebuild + PUBLISH only the team boxes
bash scripts/daily_nba_data_processor.sh -s 2003 -e 2026 -l draft     # rebuild + PUBLISH only the drafts

# Range of seasons
bash scripts/daily_nba_data_processor.sh -s 2024 -e 2026

# Call individual R scripts directly when iterating
Rscript R/espn_nba_01_pbp_creation.R         -s 2026 -e 2026
Rscript R/espn_nba_02_team_box_creation.R    -s 2026 -e 2026
Rscript R/espn_nba_03_player_box_creation.R  -s 2026 -e 2026
# … 04 rosters, 05 player_season_stats, 06 team_season_stats,
#    07 standings, 08 draft, 09 game_rosters, 10 officials,
#    nba_11/12/13 team/schedule/player crosswalk
Rscript R/run_summary.R -s 2026 -e 2026       # per-run cli + $GITHUB_STEP_SUMMARY report
```

**Season convention**: `-s` / `-e` are the *end year* of the season (2026
= 2025-26 season). All compiled dataset filenames embed that year:
`play_by_play_{year}.{rds,csv,parquet}`,
`nba_player_box_{year}.{rds,csv,parquet}`, etc.

The processor accepts `-s`, `-e` and `-l`; the R scripts always rebuild the
season from the raw cache (no per-game skip-if-exists). Each `Rscript` runs
under `||` so one failing script doesn't abort the season; the worst exit
code (`RSCRIPT_RC`) is re-surfaced as a workflow `::error::` after all
seasons finish, while whatever datasets succeeded are committed regardless
(per-dataset `tryCatch` keeps partial output usable).

A failed download never drops a game silently: the stages read the raw repo only through `R/raw_download_helper.R`
(the same file in hoopR-mbb-data, hoopR-nba-data, wehoop-wbb-data and wehoop-wnba-data: change all four),
which retries a 429, a 5xx, a rate-limit 403 or a
broken transfer like the Python build does. A file that still cannot be downloaded stops that season's dataset
before it is built, names the ids and ends the script with an error. For 01 to 03 a listed game with no file (404),
or one that is not JSON, does the same. A game that downloads and cannot be parsed is left out and named in the log.
When 01 or 02 fails, `-l R` skips the later ones of 01 to 03, which read its schedule, and puts back that season's
earlier schedule.

## Python build (`python/nba_data_build/`)

The polars implementation of the same compile (sdv-py #256 producers). It drives the
daily build: `scripts/daily_nba_data_processor.sh` runs it by default, and `-l R` runs
the R scripts above as the fallback. Full-frame parity-tested against the committed R oracle parquets. See
`python/README.md` for the CLI (`uv run python -m nba_data_build --dataset <k> -s
<yr> -e <yr> [--publish|--dry-run]`) and `uv run pytest`. Any ESPN parsing change
belongs upstream in `sportsdataverse.nba`, not here.

### Comparing R and Python output (`ops/output_parity.sh`)

`bash ops/output_parity.sh -d <team_box|player_box|pbp> -s <season>` builds one season with both languages in temporary
folders and compares the values. Run it before merging a change to either side's box score or play-by-play code;
`tests/test_r_python_parity.py` only checks that both declare the same datasets. It never publishes and isn't in CI.

- **Needs:** R with hoopR and sportsdataversedata, and `SDV_PY_DIR` at a sportsdataverse-py checkout of the commit
  `uv.lock` pins (the comparison tool is not in its wheel).
- **Time:** about 15 minutes for `player_box` of a full season on 4 cores, most of it the R chain (`team_box` and `player_box` run
  stage 01 first, because they read the schedule it writes).
- **Exit 1** means the two differ, not which one is right: decide that, then fix the other. Exit 2 means the check
  could not run. `PARITY_KEEP=<folder>` keeps both files.
- **Whole games missing on the R side** are a real difference: an R stage whose downloads fail stops with an error (exit
  2 here) and names the games. Look for them in the R log, which names every game it left out because it could not be
  parsed.
- **An R stage publishes when it runs directly** (04 and later always; 01 to 03 with `SDV_R_UPLOAD_PBP=1`,
  which is also what makes them write).
  To look at one stage's output, copy `R/` and `ops/` to an empty folder and run it from there behind the wrapper, which
  replaces the publisher first and stops if it can't. Take `nba/betting_lines/` along: stage 01 fills missing spreads from
  it and skips that without a word when it is absent.
  `mkdir -p nba; SDV_PARITY_STAGE=R/<stage>.R Rscript ops/_r_no_publish.R -s <yr> -e <yr>` (with `SDV_R_UPLOAD_PBP=1` for
  01 to 03). Before 02 or 03, run 01 there: it writes the schedule they read.
- **Columns it doesn't compare:** `play_id` (R only), the second-chance and play-label columns (Python only) and `id`, which
  is text in R. They are listed in `ops/parity_known_differences.json`; any other column on one side or of another type
  fails the check. Update the list when a column is added on purpose.
- It keeps ESPN's play order on both sides (`SDV_PBP_EVENT_ORDER=0`), so the pbp it builds isn't the published one.

## Repo Layout

```
R/
  espn_nba_01_pbp_creation.R          # Compile schedule + PBP -> nba/pbp/, espn_nba_pbp release
  espn_nba_02_team_box_creation.R     # Compile team boxscores -> nba/team_box/, espn_nba_team_boxscores
  espn_nba_03_player_box_creation.R   # Compile player boxscores -> nba/player_box/, espn_nba_player_boxscores
  espn_nba_04…10_*.R                  # rosters, player/team season stats, standings, draft (08), game_rosters, officials
  nba_11_team_crosswalk_creation.R    # Cross-source team crosswalk
  nba_12_schedule_crosswalk_creation.R# Cross-source schedule crosswalk
  nba_13_player_crosswalk_creation.R  # Cross-source player crosswalk
  run_summary.R                       # Post-run cli summary -> Action log + $GITHUB_STEP_SUMMARY
  manifest_upload_helper.R            # Shared release-upload helper sourced by creation scripts
  raw_download_helper.R               # Shared raw-file reader (retry, report, stop) sourced by creation scripts
ops/init/
  0000_create_hoopR_releases_init.R   # One-time bootstrap of release tags on sportsdataverse-data
  0001_push_existing_release_data.R   # One-time backfill of historical seasons into releases
scripts/
  daily_nba_data_processor.sh         # CI entry point; loops seasons (-l python|R|team_box|draft|derived), commits + pushes
  daily_nba_python_processor.sh       # deprecated shim -> daily_nba_data_processor.sh -l python
  daily_nba_R_processor.sh            # deprecated shim -> daily_nba_data_processor.sh -l R
nba/                                   # Committed compiled output (one folder per dataset)
  schedules/{rds,parquet}/             # Master schedule mirror (also re-released)
  pbp/{rds,parquet}/                   # Per-season play-by-play
  team_box/{rds,parquet}/              # Per-season team boxscores
  player_box/{rds,parquet}/            # Per-season player boxscores
  {rosters,player_season_stats,team_season_stats,standings,draft,game_rosters,officials,shots,crosswalk}/
  betting_lines/                       # ESPN betting line snapshots
logs/                                  # Per-season run logs (committed)
.github/workflows/daily_nba.yml       # CI cron + repository_dispatch + workflow_dispatch
```

## Compiled Datasets

| File prefix      | Local folder        | Release tag (on sportsdataverse-data) | Loader                       |
|------------------|---------------------|---------------------------------------|------------------------------|
| `nba_schedule`   | `nba/schedules/`    | `espn_nba_schedules`                  | `hoopR::load_nba_schedule()` |
| `play_by_play`   | `nba/pbp/`          | `espn_nba_pbp`                        | `hoopR::load_nba_pbp()`      |
| `team_box`       | `nba/team_box/`     | `espn_nba_team_boxscores`             | `hoopR::load_nba_team_box()` |
| `player_box`     | `nba/player_box/`   | `espn_nba_player_boxscores`           | `hoopR::load_nba_player_box()` |
| `play_by_play` (shots subset) | `nba/shots/` | `espn_nba_shots`             | `hoopR::load_nba_shots()`    |
| `rosters`        | `nba/rosters/`      | `espn_nba_rosters`                    | `hoopR::load_nba_rosters()` |
| `player_season_stats` | `nba/player_season_stats/` | `espn_nba_player_season_stats` | `hoopR::load_nba_player_stats()` |
| `team_season_stats` | `nba/team_season_stats/` | `espn_nba_team_season_stats`    | `hoopR::load_nba_team_stats()` |
| `standings`      | `nba/standings/`    | `espn_nba_standings`                  | `hoopR::load_nba_standings()` |
| `draft`          | `nba/draft/`        | `espn_nba_draft`                      | `hoopR::load_nba_draft()` |
| `game_rosters`   | `nba/game_rosters/` | `espn_nba_game_rosters`               | `hoopR::load_nba_game_rosters()` |
| `officials`      | `nba/officials/`    | `espn_nba_officials`                  | `hoopR::load_nba_officials()` |

Scripts `espn_nba_04_rosters` … `espn_nba_10_officials` (plus the shots
subset in `espn_nba_01`) cover the datasets below the boxscore rows. The
per-season `player_season_stats` / `team_season_stats` are long-format
(averages / totals / miscellaneous categories); season stats are sliced
from ESPN's `categories[].statistics[]` for true single-season values.
`game_rosters` / `officials` read the per-game summary JSON committed by
`hoopR-nba-raw` (officials reuses the game_rosters summary's
`gameInfo.officials`).

Add a new compiled dataset by writing a new `R/espn_nba_0N_*.R` script,
appending the matching `nba/<key>/` subdirectory, adding the script to
`scripts/daily_nba_data_processor.sh`, and creating the release tag (one-time
via `ops/init/0000_create_hoopR_releases_init.R`). The corresponding loader on
the `hoopR` package side (`load_nba_<key>()`) also needs a catalog entry.

## Daily CI Workflow

`.github/workflows/daily_nba.yml`:

- **Cron cadence** (UTC):
  - `0 7 18-31 10 *` — late preseason / season opener (Oct 18-31)
  - `0 7 * 11-12 *`  — regular season (Nov-Dec)
  - `0 7 * 1-6 *`    — regular season + postseason (Jan-Jun)
  - `0 7 1-12 7 *`   — Summer League (early Jul)
- **`repository_dispatch`** event type `daily_nba_data` — fired by
  `hoopR-nba-raw` after its daily push. The dispatch payload's
  `commit_message` is regex-grepped for two integers, which become
  `START_YEAR` / `END_YEAR` (`grep -o -E '[0-9]+' | head -1` / `tail -1`).
  The raw-side commit format `"NBA Raw Updated (Start: 2026 End: 2026)"` is
  therefore load-bearing — do not change it without updating the regex in
  the `Check hoopR_nba_data_trigger for inputs` step.
- **`workflow_dispatch`** inputs: `start_year`, `end_year` strings.
- Empty inputs fall back to `hoopR::most_recent_nba_season()`.
- Calls
  `bash scripts/daily_nba_data_processor.sh -s $START_YEAR -e $END_YEAR -l python`
  (`-l R` when `use_python_build=false`).

The shell script commits with `"NBA Data Updated (Start: $i End: $i)"`
per season. That message format may also be parsed by downstream
automation; keep the `Start:`/`End:` integers in the subject.

### Publish guard (`python/nba_data_build/publish_guard.py`)

Before any upload, `publish_dataset` downloads the published parquet and refuses (`PublishGuardError`; the
release keeps its file, the dataset is marked failed) when the new one lost data: rows or distinct ids down
more than 1% (roster rows 20%), a published column gone or now all null, a key id newly null on over 5% of
rows, more than 1% (and more than five) of the schedule's finals missing from a box score file, or under 95%
of the players with minutes in the season stats. A failed download also refuses. The module docstring has
the evidence for each number.

- **The loss is intended:** run `daily_nba.yml` by hand with `skip_publish_guard` ticked, or set
  `SDV_SKIP_PUBLISH_GUARD=1` for a local or droplet run. The findings are then logged instead.
- **A refused file doesn't stay in the tree**: the season's files and its manifest row go back to the last
  commit, so later steps and the commit use the last good version. The log names the temporary directory
  that holds the refused files.
- The R rollback path (`-l R`) doesn't go through it, except the player crosswalk: `xw_check_publish()` in
  `R/nba_player_crosswalk_helpers.R` applies the same crosswalk limits and the same override before it writes
  or uploads anything, and the run then leaves the published crosswalk manifest alone. Change its limits together with the module's
  (`tests/nba_data_build/test_player_crosswalk_guard_r.py` compares the two, only where R is installed).
- The module, its test and its fixtures are the same in hoopR-mbb-data, hoopR-nba-data, wehoop-wbb-data and
  wehoop-wnba-data: change all four together.

### Past-season rosters

ESPN's roster endpoint only answers with today's roster, so a capture can hold a later season's players (the 2025
one does; the payload's `season.year` says so). When most of a season's captures are from a later one,
`rosters_builder` ignores them all and builds the season from the built `game_rosters`, `player_core` and
`player_box` under `nba/`. Any season from 2002 builds, from `python/` as the daily script does:
`uv run python -m nba_data_build --dataset rosters -s 2002 -e 2025 --base ../nba --raw-root <raw checkout or URL>`.

- A season with only later captures fails (exit 1) when one of those three files is missing, so the daily order
  builds `rosters` after `game_rosters`.
- `age`, `experience_years` and the `status_*` columns are null in a season built this way. The published 2025 file has them (2026 values), so the publish guard refuses its first rebuild without
  `skip_publish_guard` / `SDV_SKIP_PUBLISH_GUARD=1`.
- If ESPN moves its roster year on while a season is still being scraped, that season's captures count as later ones
  too: the build switches to the game rosters and the publish guard refuses it, so the run goes red and the last good
  file stays published. Stop building rosters for that season; there is nothing newer to publish.
- Only team ids 1 to 30 are franchises; the All-Star sides have higher ids and are left out.
- When only a few teams' captures are from a later season, those teams and any without a capture come from the game rosters, the rest from
  their captures. The build fails (exit 1) when the three files are missing or `game_rosters` is older than `player_box`.
- The R script (`espn_nba_04`) can't build from the game rosters: with even one such capture it publishes nothing.

## Conventions

- **Season is end year** everywhere user-facing. `2026` means the 2025-26
  season. File names embed end year only.
- **Compile scripts must be idempotent.** Re-running for a season should
  produce byte-identical output (modulo the timestamp embedded in the S3
  class via `hoopR:::make_hoopR_data()`).
- **`.rds`, `.csv`, and `.parquet`** are uploaded for every per-season
  dataset via `sportsdataversedata::sportsdataverse_save(file_types =
  c("rds", "csv", "parquet"))`. Local `nba/` mirror keeps `.rds` +
  `.parquet`; CSV is release-only.
- **CLI messaging** uses `cli::cli_progress_step()` /
  `cli::cli_alert_info()`. No `print()` or bare `message()` for status
  updates.
- **Parallelism** is via `furrr::future_map_dfr()` over
  `future::plan("multisession")`. Configured at the top of each compile
  script.
- **Schema drift is hoopR's problem, not this repo's.** If ESPN drops or
  renames a field, the fix belongs in `sportsdataverse/hoopR`'s
  `helper_espn_nba_*()` functions. This repo only orchestrates the
  compile.
- **`hoopR:::helper_espn_nba_pbp(url)`** is the per-game parser used by
  `espn_nba_01_pbp_creation.R`. Tag-renaming or signature changes in
  hoopR must be coordinated here.

## Cross-Repo References

- Upstream raw cache: <https://github.com/sportsdataverse/hoopR-nba-raw>
- Parsing functions + loaders: <https://github.com/sportsdataverse/hoopR>
- Release destination: <https://github.com/sportsdataverse/sportsdataverse-data>
- Shared SDV conventions: <https://github.com/sportsdataverse/hoopR/blob/main/CLAUDE.md>
- Sister repos (same shape):
  <https://github.com/sportsdataverse/hoopR-mbb-data>,
  <https://github.com/sportsdataverse/wehoop-wnba-data>,
  <https://github.com/sportsdataverse/fastRhockey-nhl-data>

## Project-Specific Gotchas

- The `Remotes:` field in `DESCRIPTION` pins `sportsdataverse/hoopR`,
  `sportsdataverse/sportsdataverse-data`, and `ropensci/piggyback`. CI
  installs from those; do not add packages here that are not present in
  those upstreams or on CRAN.
- The compile scripts read raw JSON from `raw.githubusercontent.com`, not
  from a local clone of `hoopR-nba-raw`. CI race conditions between the
  raw push landing and the data compile starting are avoided by the cron
  offset (raw scrapes earlier, data compile at `0 7 UTC`) and by the
  `repository_dispatch` mechanism described above.
- Releases on `sportsdataverse-data` are append-only per season — the
  per-season asset is overwritten on re-compile, but the release tag
  itself stays put. Renaming a release tag is a breaking change to all
  downstream `hoopR::load_nba_*()` consumers.
- Each script calls `rm(list = ls())` + `gc()` on entry and rebuilds the
  full per-season frame; do not assume in-memory state survives between
  scripts in the same shell run.
- The package name in `DESCRIPTION` is `hoopR.nba` (with a dot), but no
  one imports it as a library — it's metadata for the workspace. Don't
  bother with `library(hoopR.nba)`.

## Commit Convention

Use [Conventional Commits](https://www.conventionalcommits.org/) for
hand-authored changes:

```
feat(compile): add nba_betting_lines dataset compile script
fix(compile): handle empty game_json field in postseason games
chore(deps): bump hoopR pin in DESCRIPTION Remotes
ci: align cron windows with NBA Summer League calendar
```

The **daily CI commit** uses the load-bearing umbrella format
`"NBA Data Updated (Start: <year> End: <year>)"` — do not retroactively
re-style those commits or downstream year-parsing will break.

Prefer scoped subjects (`feat(compile): ...`, `fix(pbp): ...`). Use
`type!:` or a `BREAKING CHANGE:` footer for breaking changes (renaming
release tags, changing season conventions, etc.).

**Important**: Never include AI agents or assistants (e.g., Claude,
Copilot, Cursor, GPT, Gemini) as co-authors on commits. Omit all
`Co-Authored-By` trailers referencing AI tools. This applies whether the
change was generated, refactored, or reviewed with AI assistance — the
human author is the sole attributable contributor.

## Datasets

<!-- BEGIN GENERATED: datasets -->
| Script | Dataset | Release tag | Last published |
|---|---|---|---|
| [`python/espn_nba_01_pbp_creation.py`](python/espn_nba_01_pbp_creation.py) | [`pbp`](docs/datasets/pbp.md) | [`espn_nba_pbp`](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/espn_nba_pbp) | 2026-11-13 |
| [`python/espn_nba_02_team_box_creation.py`](python/espn_nba_02_team_box_creation.py) | [`team_box`](docs/datasets/team_box.md) | [`espn_nba_team_boxscores`](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/espn_nba_team_boxscores) | 2026-11-13 |
| [`python/espn_nba_03_player_box_creation.py`](python/espn_nba_03_player_box_creation.py) | [`player_box`](docs/datasets/player_box.md) | [`espn_nba_player_boxscores`](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/espn_nba_player_boxscores) | 2026-11-13 |
| [`python/espn_nba_04_rosters_creation.py`](python/espn_nba_04_rosters_creation.py) | [`rosters`](docs/datasets/rosters.md) | [`espn_nba_rosters`](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/espn_nba_rosters) | 2026-11-13 |
| [`python/espn_nba_05_player_season_stats_creation.py`](python/espn_nba_05_player_season_stats_creation.py) | [`player_season_stats`](docs/datasets/player_season_stats.md) | [`espn_nba_player_season_stats`](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/espn_nba_player_season_stats) | 2026-11-13 |
| [`python/espn_nba_06_team_season_stats_creation.py`](python/espn_nba_06_team_season_stats_creation.py) | [`team_season_stats`](docs/datasets/team_season_stats.md) | [`espn_nba_team_season_stats`](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/espn_nba_team_season_stats) | 2026-11-13 |
| [`python/espn_nba_07_standings_creation.py`](python/espn_nba_07_standings_creation.py) | [`standings`](docs/datasets/standings.md) | [`espn_nba_standings`](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/espn_nba_standings) | 2026-11-13 |
| [`python/espn_nba_08_draft_creation.py`](python/espn_nba_08_draft_creation.py) | [`draft`](docs/datasets/draft.md) | [`espn_nba_draft`](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/espn_nba_draft) | 2026-10-11 |
| [`python/espn_nba_09_game_rosters_creation.py`](python/espn_nba_09_game_rosters_creation.py) | [`game_rosters`](docs/datasets/game_rosters.md) | [`espn_nba_game_rosters`](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/espn_nba_game_rosters) | 2026-11-13 |
| [`python/espn_nba_10_officials_creation.py`](python/espn_nba_10_officials_creation.py) | [`officials`](docs/datasets/officials.md) | [`espn_nba_officials`](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/espn_nba_officials) | 2026-11-13 |
| [`python/espn_nba_11_team_crosswalk_creation.py`](python/espn_nba_11_team_crosswalk_creation.py) | [`team_crosswalk`](docs/datasets/team_crosswalk.md) | [`nba_crosswalk`](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/nba_crosswalk) | 2026-11-12 |
| [`python/espn_nba_12_schedule_crosswalk_creation.py`](python/espn_nba_12_schedule_crosswalk_creation.py) | [`schedule_crosswalk`](docs/datasets/schedule_crosswalk.md) | [`nba_crosswalk`](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/nba_crosswalk) | 2026-11-12 |
| [`python/espn_nba_13_player_crosswalk_creation.py`](python/espn_nba_13_player_crosswalk_creation.py) | [`player_crosswalk`](docs/datasets/player_crosswalk.md) | [`nba_crosswalk`](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/nba_crosswalk) | 2026-11-12 |
| [`python/espn_nba_14_schedules_creation.py`](python/espn_nba_14_schedules_creation.py) | [`schedules`](docs/datasets/schedules.md) | [`espn_nba_schedules`](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/espn_nba_schedules) | 2026-11-13 |
| [`python/espn_nba_15_shots_creation.py`](python/espn_nba_15_shots_creation.py) | [`shots`](docs/datasets/shots.md) | [`espn_nba_shots`](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/espn_nba_shots) | 2026-11-13 |
| [`python/espn_nba_16_player_core_creation.py`](python/espn_nba_16_player_core_creation.py) | [`player_core`](docs/datasets/player_core.md) | [`espn_nba_player_core`](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/espn_nba_player_core) | 2026-11-13 |
| [`python/espn_nba_17_percentiles_creation.py`](python/espn_nba_17_percentiles_creation.py) | [`percentiles`](docs/datasets/percentiles.md) | [`espn_nba_percentiles`](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/espn_nba_percentiles) | — |
<!-- END GENERATED: datasets -->

## Alt-source crosswalk fill (droplet cron)

`bash scripts/cron_alt_fill.sh -s YYYY [-e YYYY] [-n]` runs on the droplet, not in a workflow:
`/mnt/sdv_repos/bin/alt_daily.sh` (12:45 ET) calls it after parsing the season's CBS / Fox / Yahoo
box scores into `hoopR-nba-alt-data`. It fills the committed schedule + player crosswalks' null Fox / Yahoo legs (`--fill-alt`, offline), then commits + publishes only the crosswalks that changed. `-n` fills a temp copy and compares; no lock, no commit.

## Basketball-Reference ids on the player crosswalk

`bbref_player_id` is joined on `nba_player_id` from `python/nba_data_build/data/nba_bbref_player_ids.csv` (its README has the
source) by every player crosswalk build. `bash scripts/fill_bbref_ids.sh -s YYYY [-e YYYY]` adds it to committed seasons without
matching anything again, then publishes and commits them: dispatch `daily_nba.yml` with `only: player_ids`.
