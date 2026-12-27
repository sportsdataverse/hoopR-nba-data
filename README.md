# **hoopR-nba-data** <a href='https://hoopR.sportsdataverse.org/'><img alt="hoopR hex logo" src='https://raw.githubusercontent.com/sportsdataverse/hoopR/main/logo.png' align="right" width="20%" min-width="100px"/></a>

**Season-level ESPN NBA data (schedules, play-by-play, shots, box scores, rosters and more), rebuilt daily in season and read by the `hoopR` R package and `sportsdataverse` for Python.**

<!-- badges: start -->

[![daily build](https://img.shields.io/github/actions/workflow/status/sportsdataverse/hoopR-nba-data/daily_nba.yml?branch=main&label=daily%20build&logo=github&style=for-the-badge)](https://github.com/sportsdataverse/hoopR-nba-data/actions/workflows/daily_nba.yml?query=branch%3Amain)
[![tests](https://img.shields.io/github/actions/workflow/status/sportsdataverse/hoopR-nba-data/tests.yml?branch=main&label=tests&logo=github&style=for-the-badge)](https://github.com/sportsdataverse/hoopR-nba-data/actions/workflows/tests.yml?query=branch%3Amain)
[![orphan scripts](https://img.shields.io/github/actions/workflow/status/sportsdataverse/hoopR-nba-data/orphan_scripts.yml?branch=main&label=orphan%20scripts&logo=github&style=for-the-badge)](https://github.com/sportsdataverse/hoopR-nba-data/actions/workflows/orphan_scripts.yml?query=branch%3Amain)
[![License: CC BY 4.0](https://img.shields.io/badge/License-CC%20BY%204.0-blue.svg?style=for-the-badge)](https://github.com/sportsdataverse/hoopR-nba-data/blob/main/LICENSE)
[![Contributors](https://img.shields.io/github/contributors/sportsdataverse/hoopR-nba-data?style=for-the-badge)](https://github.com/sportsdataverse/hoopR-nba-data/graphs/contributors)
[![GitHub stars](https://img.shields.io/github/stars/sportsdataverse/hoopR-nba-data?logo=github&style=for-the-badge)](https://github.com/sportsdataverse/hoopR-nba-data)
[![X Follow](https://img.shields.io/twitter/follow/SportsDataverse?color=blue&label=%40SportsDataverse&logo=x&style=for-the-badge)](https://x.com/SportsDataverse)

<!-- badges: end -->

## **hoopR ESPN NBA workflow diagram**

[`hoopR-nba-raw`](https://github.com/sportsdataverse/hoopR-nba-raw) scrapes ESPN and stores one JSON file per game. This repository compiles
those files into one table per season and publishes them as GitHub releases on
[`sportsdataverse-data`](https://github.com/sportsdataverse/sportsdataverse-data/releases).

```mermaid
  graph LR;
    A[hoopR-nba-raw]-->B[hoopR-nba-data];
    B[hoopR-nba-data]-->C1[espn_nba_schedules];
    B[hoopR-nba-data]-->C2[espn_nba_pbp];
    B[hoopR-nba-data]-->C3[espn_nba_team_boxscores];
    B[hoopR-nba-data]-->C4[espn_nba_player_boxscores];
    B[hoopR-nba-data]-->C5[espn_nba_rosters];
    B[hoopR-nba-data]-->C6[espn_nba_game_rosters];
    B[hoopR-nba-data]-->C7[espn_nba_player_core];
    B[hoopR-nba-data]-->C8[espn_nba_player_season_stats];
    B[hoopR-nba-data]-->C9[espn_nba_team_season_stats];
    B[hoopR-nba-data]-->C10[espn_nba_standings];
    B[hoopR-nba-data]-->C11[espn_nba_officials];
    B[hoopR-nba-data]-->C12[espn_nba_shots];
    B[hoopR-nba-data]-->C13[espn_nba_draft];
    B[hoopR-nba-data]-->C14[nba_crosswalk];
```

```mermaid
flowchart TB;
    subgraph A[hoopR-nba-raw];
        direction TB;
        A0[scripts/daily_nba_scraper.sh]-->A1[python/espn_nba_01_schedules_scrape.py];
        A1[python/espn_nba_01_schedules_scrape.py]-->A2[python/espn_nba_02_pbp_scrape.py];
        A2[python/espn_nba_02_pbp_scrape.py]-->A3[python/espn_nba_03_standings_scrape.py];
        A3[python/espn_nba_03_standings_scrape.py]-->A4[python/espn_nba_04_game_rosters_scrape.py];
        A4[python/espn_nba_04_game_rosters_scrape.py]-->A5[python/espn_nba_05_draft_scrape.py];
        A5[python/espn_nba_05_draft_scrape.py]-->A6[python/espn_nba_06_player_stats_scrape.py];
        A6[python/espn_nba_06_player_stats_scrape.py]-->A7[python/espn_nba_07_team_stats_scrape.py];
        A7[python/espn_nba_07_team_stats_scrape.py]-->A8[python/espn_nba_08_team_rosters_scrape.py];
        A8[python/espn_nba_08_team_rosters_scrape.py]-->A9[python/espn_nba_09_player_core_scrape.py];
    end;

    subgraph B[hoopR-nba-data];
        direction TB;
        B0[scripts/daily_nba_data_processor.sh]-->B1[python/espn_nba_01_pbp_creation.py];
        B1[python/espn_nba_01_pbp_creation.py]-->B2[python/espn_nba_02_team_box_creation.py];
        B2[python/espn_nba_02_team_box_creation.py]-->B3[python/espn_nba_03_player_box_creation.py];
        B3[python/espn_nba_03_player_box_creation.py]-->B4[python/espn_nba_04_rosters_creation.py];
        B4[python/espn_nba_04_rosters_creation.py]-->B5[python/espn_nba_05_player_season_stats_creation.py];
        B5[python/espn_nba_05_player_season_stats_creation.py]-->B6[python/espn_nba_06_team_season_stats_creation.py];
        B6[python/espn_nba_06_team_season_stats_creation.py]-->B7[python/espn_nba_07_standings_creation.py];
        B7[python/espn_nba_07_standings_creation.py]-->B8[python/espn_nba_08_draft_creation.py];
        B8[python/espn_nba_08_draft_creation.py]-->B9[python/espn_nba_09_game_rosters_creation.py];
        B9[python/espn_nba_09_game_rosters_creation.py]-->B10[python/espn_nba_10_officials_creation.py];
        B10[python/espn_nba_10_officials_creation.py]-->B11[python/espn_nba_11_team_crosswalk_creation.py];
        B11[python/espn_nba_11_team_crosswalk_creation.py]-->B12[python/espn_nba_12_schedule_crosswalk_creation.py];
        B12[python/espn_nba_12_schedule_crosswalk_creation.py]-->B13[python/espn_nba_13_player_crosswalk_creation.py];
        B13[python/espn_nba_13_player_crosswalk_creation.py]-->B14[python/espn_nba_14_schedules_creation.py];
        B14[python/espn_nba_14_schedules_creation.py]-->B15[python/espn_nba_15_shots_creation.py];
        B15[python/espn_nba_15_shots_creation.py]-->B16[python/espn_nba_16_player_core_creation.py];
        B16[python/espn_nba_16_player_core_creation.py]-->B17[python/espn_nba_17_percentiles_creation.py];
    end;

    subgraph C[sportsdataverse-data Releases];
        direction TB;
        C1[espn_nba_schedules];
        C2[espn_nba_pbp];
        C3[espn_nba_team_boxscores];
        C4[espn_nba_player_boxscores];
        C5[espn_nba_rosters];
        C6[espn_nba_game_rosters];
        C7[espn_nba_player_core];
        C8[espn_nba_player_season_stats];
        C9[espn_nba_team_season_stats];
        C10[espn_nba_standings];
        C11[espn_nba_officials];
        C12[espn_nba_shots];
        C13[espn_nba_draft];
        C14[nba_crosswalk];
    end;

    A-->B;
    B-->C;
```

`scripts/daily_nba_scraper.sh` and `scripts/daily_nba_data_processor.sh` are the
daily drivers (the `00` role); stage numbers are intended build order, not run order.

## **What it produces**

Each release holds one file per season, as `parquet`, `csv` and `rds`. A season is the year it ends in: 2027 is 2026-27.

| Release tag | What it holds | Seasons | R | Python |
|---|---|---|---|---|
| [`espn_nba_schedules`](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/espn_nba_schedules) | One row per game: date, teams, venue, score and status | 1994 to current | `load_nba_schedule()` | `load_nba_schedule()` |
| [`espn_nba_pbp`](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/espn_nba_pbp) | Every play, with score and clock | 2002 to current | `load_nba_pbp()` | `load_nba_pbp()` |
| [`espn_nba_team_boxscores`](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/espn_nba_team_boxscores) | One row per team per game | 1994 to current | `load_nba_team_box()` | `load_nba_team_boxscore()` |
| [`espn_nba_player_boxscores`](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/espn_nba_player_boxscores) | One row per player per game | 1994 to current | `load_nba_player_box()` | `load_nba_player_boxscore()` |
| [`espn_nba_rosters`](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/espn_nba_rosters) | Team rosters | 2025 to current | `load_nba_rosters()` | `load_nba_rosters()` |
| [`espn_nba_game_rosters`](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/espn_nba_game_rosters) | Who was on each team's roster for each game | 1994 to current | `load_nba_game_rosters()` | `load_nba_game_rosters()` |
| [`espn_nba_officials`](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/espn_nba_officials) | The officials who worked each game | 1994 to current | `load_nba_officials()` | `load_nba_officials()` |
| [`espn_nba_player_core`](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/espn_nba_player_core) | One row per player: name, position, height, weight, birth date | 1994 to current | `load_nba_player_core()` | `load_nba_player_core()` |
| [`espn_nba_player_season_stats`](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/espn_nba_player_season_stats) | Season statistics by player | 1994 to current | `load_nba_player_stats()` | `load_nba_player_season_stats()` |
| [`espn_nba_team_season_stats`](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/espn_nba_team_season_stats) | Season statistics by team | 1994 to current | `load_nba_team_stats()` | `load_nba_team_season_stats()` |
| [`espn_nba_standings`](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/espn_nba_standings) | Season standings | 2002 to current | `load_nba_standings()` | `load_nba_standings()` |
| [`espn_nba_shots`](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/espn_nba_shots) | Every shot, with its location | 2002 to current | `load_nba_shots()` | `load_nba_shots()` |
| [`espn_nba_draft`](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/espn_nba_draft) | Draft picks | 2003 to current | `load_nba_draft()` | `load_nba_draft()` |
| [`espn_nba_percentiles`](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/espn_nba_percentiles) | The 1st to 99th percentile of team-game rates in each season, for example turnover rate | 1994 to current | `load_nba_percentiles()` | `load_nba_percentiles()` |
| [`nba_crosswalk`](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/nba_crosswalk) | Links between ESPN, NBA Stats and Fox Sports ids for teams, games and players | 2002 to current | `load_nba_team_crosswalk()`, `load_nba_schedule_crosswalk()`, `load_nba_player_crosswalk()` | `load_nba_player_crosswalk()`, `load_nba_schedule_crosswalk()`, `load_nba_team_crosswalk()` |

Some loaders are in the GitHub versions of the packages and reach CRAN and PyPI with the next releases.

### **Dataset inventory**

The build scripts, their data dictionaries and when each dataset was last published:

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

## **Usage**

### **Load the data**

In R:

```r
library(hoopR)

pbp <- load_nba_pbp(seasons = 2027)
player_box <- load_nba_player_box(seasons = 2025:2027)
```

In Python:

```python
from sportsdataverse.nba import load_nba_pbp

pbp = load_nba_pbp(seasons=[2027])
```

### **Rebuild it**

| Command | What it does |
|---|---|
| `SDV_PUBLISH_DERIVED=1 bash scripts/daily_nba_data_processor.sh -s 2027 -e 2027` | Builds every daily dataset for the season range, **publishes the releases** and commits the files |
| `bash scripts/daily_nba_data_processor.sh -s 2027 -e 2027 -l draft` | Builds and publishes only the draft. `team_box` and `derived` work the same way |
| `uv run python -m nba_data_build --dataset pbp -s 2027 -e 2027 --base ../nba --raw-root <raw>` (from `python/`) | Builds one dataset locally. It uploads only with `--publish`; `--dry-run` prints what would be uploaded |
| `bash scripts/cron_crosswalks.sh -s 2027 -n` | Dry run of the crosswalk build. Without `-n` it publishes |
| `SDV_PY_DIR=<sportsdataverse-py> bash ops/output_parity.sh -d player_box -s 2026` | Builds one season with both R and Python in temporary folders and compares the values. It never publishes |

- **`<raw>`** is a checkout of `hoopR-nba-raw` or `https://raw.githubusercontent.com/sportsdataverse/hoopR-nba-raw/main`.
- **Without `SDV_PUBLISH_DERIVED=1`** the processor skips the percentiles. The scheduled run sets it.
- **Reprocess or recreate:** the processor rebuilds a season from the stored JSON in `hoopR-nba-raw`. To fetch a game again, run the scraper there. Only the crosswalks read live sites (ESPN, NBA Stats and Fox Sports).
- **Python builds the data.** `-l R` runs the older R stages as a fallback.
- **An R stage can publish when it runs:** 04 and later always, 01 to 03 with `SDV_R_UPLOAD_PBP=1`. To look at one's output safely, run it behind `ops/_r_no_publish.R` in an empty folder; CLAUDE.md has the steps.
- **A publish is refused when a rebuilt file lost data**, for example rows, columns or finished games. If the loss is intended, set `SDV_SKIP_PUBLISH_GUARD=1`.

## **Repository layout**

<!-- BEGIN GENERATED: layout -->

```
hoopR-nba-data/
├── R/   # R pipeline stages and publish toolchain
│   ├── espn_nba_01_pbp_creation.R
│   ├── espn_nba_02_team_box_creation.R
│   ├── espn_nba_03_player_box_creation.R
│   ├── espn_nba_04_rosters_creation.R
│   ├── espn_nba_05_player_season_stats_creation.R
│   ├── espn_nba_06_team_season_stats_creation.R
│   ├── espn_nba_07_standings_creation.R
│   ├── espn_nba_08_draft_creation.R
│   ├── espn_nba_09_game_rosters_creation.R
│   ├── espn_nba_10_officials_creation.R
│   ├── espn_nba_16_player_core_creation.R
│   ├── manifest_upload_helper.R
│   ├── nba_11_team_crosswalk_creation.R
│   ├── nba_12_schedule_crosswalk_creation.R
│   ├── nba_13_player_crosswalk_creation.R
│   ├── raw_download_helper.R
│   └── run_summary.R
├── logs/   # per-run logs (gitignored where large)
├── nba/
│   ├── betting_lines/
│   ├── crosswalk/
│   ├── draft/
│   ├── game_rosters/
│   ├── officials/
│   ├── pbp/
│   ├── player_box/
│   ├── player_core/
│   └── … 7 more
├── ops/   # cron definitions and runbooks
│   ├── init/
│   └── oneoff/
├── python/   # Python pipeline stages, numbered in build order
│   ├── nba_data_build/
│   ├── espn_nba_01_pbp_creation.py
│   ├── espn_nba_02_team_box_creation.py
│   ├── espn_nba_03_player_box_creation.py
│   ├── espn_nba_04_rosters_creation.py
│   ├── espn_nba_05_player_season_stats_creation.py
│   ├── espn_nba_06_team_season_stats_creation.py
│   ├── espn_nba_07_standings_creation.py
│   ├── espn_nba_08_draft_creation.py
│   ├── espn_nba_09_game_rosters_creation.py
│   ├── espn_nba_10_officials_creation.py
│   ├── espn_nba_11_team_crosswalk_creation.py
│   ├── espn_nba_12_schedule_crosswalk_creation.py
│   ├── espn_nba_13_player_crosswalk_creation.py
│   ├── espn_nba_14_schedules_creation.py
│   ├── espn_nba_15_shots_creation.py
│   ├── espn_nba_16_player_core_creation.py
│   └── espn_nba_17_percentiles_creation.py
├── scripts/   # bash drivers (the daily/weekly entry points)
│   ├── daily_nba_R_processor.sh
│   ├── daily_nba_data_processor.sh
│   └── daily_nba_python_processor.sh
├── tests/   # test suite
│   ├── nba_data_build/
│   ├── __init__.py
│   └── test_r_python_parity.py
└── themes/   # plot themes
```

<!-- END GENERATED: layout -->

## **Reports & explainers**

<!-- BEGIN GENERATED: reports -->

| Report | What it is | Last updated |
|---|---|---|
| _none yet_ | — | — |

<!-- END GENERATED: reports -->

## **Automation & status**

<!-- BEGIN GENERATED: status -->

| workflow | schedule | last run |
|---|---|---|
| [![daily_nba.yml](https://github.com/sportsdataverse/hoopR-nba-data/actions/workflows/daily_nba.yml/badge.svg)](https://github.com/sportsdataverse/hoopR-nba-data/actions/workflows/daily_nba.yml) | days 18-31 07:00 UTC in Oct; daily 07:00 UTC in Nov-Dec; daily 07:00 UTC in Jan-Jun; days 1-12 07:00 UTC in Jul | 2026-08-19 |
| [![orphan_scripts.yml](https://github.com/sportsdataverse/hoopR-nba-data/actions/workflows/orphan_scripts.yml/badge.svg)](https://github.com/sportsdataverse/hoopR-nba-data/actions/workflows/orphan_scripts.yml) | on push / PR / dispatch | 2026-08-26 |
| [![tests.yml](https://github.com/sportsdataverse/hoopR-nba-data/actions/workflows/tests.yml/badge.svg)](https://github.com/sportsdataverse/hoopR-nba-data/actions/workflows/tests.yml) | on push / PR / dispatch | 2026-08-27 |

| release tag | assets | size | last publish |
|---|---:|---:|---|
| [`espn_nba_schedules`](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/espn_nba_schedules) | 88 | 122.7 MB | 2026-08-26 |
| [`espn_nba_pbp`](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/espn_nba_pbp) | 79 | 6,081.8 MB | 2026-08-26 |
| [`espn_nba_team_boxscores`](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/espn_nba_team_boxscores) | 79 | 33.5 MB | 2026-08-26 |
| [`espn_nba_player_boxscores`](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/espn_nba_player_boxscores) | 79 | 420.7 MB | 2026-08-26 |
| [`espn_nba_rosters`](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/espn_nba_rosters) | 14 | 1.0 MB | 2026-08-19 |
| [`espn_nba_game_rosters`](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/espn_nba_game_rosters) | 80 | 204.9 MB | 2026-08-12 |
| [`espn_nba_player_core`](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/espn_nba_player_core) | 75 | 6.6 MB | 2026-08-12 |
| [`espn_nba_player_season_stats`](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/espn_nba_player_season_stats) | 80 | 106.6 MB | 2026-08-12 |
| [`espn_nba_team_season_stats`](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/espn_nba_team_season_stats) | 80 | 8.1 MB | 2026-08-12 |
| [`espn_nba_standings`](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/espn_nba_standings) | 80 | 4.3 MB | 2026-08-12 |
| [`espn_nba_officials`](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/espn_nba_officials) | 80 | 5.9 MB | 2026-08-12 |
| [`espn_nba_shots`](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/espn_nba_shots) | 80 | 896.7 MB | 2026-08-26 |
| [`espn_nba_draft`](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/espn_nba_draft) | 80 | 0.9 MB | 2026-08-19 |
| [`nba_crosswalk`](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/nba_crosswalk) | 25 | 0.7 MB | 2026-08-19 |

<!-- END GENERATED: status -->

## **Consumers**

The packages that read what this repo produces:

- **R:** [hoopR](https://hoopR.sportsdataverse.org): docs at <https://hoopR.sportsdataverse.org>
- **Python:** [`sportsdataverse.nba`](https://github.com/sportsdataverse/sportsdataverse-py): docs at <https://py.sportsdataverse.org>

Related repositories:

- [hoopR-mbb-raw repository (source: ESPN)](https://github.com/sportsdataverse/hoopR-mbb-raw)
- [hoopR-mbb-data repository (source: ESPN)](https://github.com/sportsdataverse/hoopR-mbb-data)
- [hoopR-nba-raw repository (source: ESPN)](https://github.com/sportsdataverse/hoopR-nba-raw)
- [hoopR-nba-stats-raw repository (source: NBA Stats)](https://github.com/sportsdataverse/hoopR-nba-stats-raw)
- [hoopR-nba-stats-data repository (source: NBA Stats)](https://github.com/sportsdataverse/hoopR-nba-stats-data)
- [ncaa-mbb-hoops-raw repository (source: stats.ncaa.org)](https://github.com/sportsdataverse/ncaa-mbb-hoops-raw)
- [ncaa-mbb-hoops-data repository (source: stats.ncaa.org)](https://github.com/sportsdataverse/ncaa-mbb-hoops-data)
- [wehoop-wnba-data repository (sibling league: WNBA, source: ESPN)](https://github.com/sportsdataverse/wehoop-wnba-data)

## **Stage inventory**

Every numbered pipeline stage in `python/` (auto-listed; run subsets with the `scripts/*.sh` drivers by number or name):

- `python/espn_nba_01_pbp_creation.py`
- `python/espn_nba_02_team_box_creation.py`
- `python/espn_nba_03_player_box_creation.py`
- `python/espn_nba_04_rosters_creation.py`
- `python/espn_nba_05_player_season_stats_creation.py`
- `python/espn_nba_06_team_season_stats_creation.py`
- `python/espn_nba_07_standings_creation.py`
- `python/espn_nba_08_draft_creation.py`
- `python/espn_nba_09_game_rosters_creation.py`
- `python/espn_nba_10_officials_creation.py`
- `python/espn_nba_11_team_crosswalk_creation.py`
- `python/espn_nba_12_schedule_crosswalk_creation.py`
- `python/espn_nba_13_player_crosswalk_creation.py`
- `python/espn_nba_14_schedules_creation.py`
- `python/espn_nba_15_shots_creation.py`
- `python/espn_nba_16_player_core_creation.py`
- `python/espn_nba_17_percentiles_creation.py`

## **Maintainer setup**

- **Python 3 with [uv](https://docs.astral.sh/uv/).** These are the checks `tests.yml` runs:

  ```sh
  uv sync --frozen --dev
  uv run --no-sync pytest -q -m "not archive"
  uv run --no-sync ruff check python tests
  (for f in scripts/*.sh; do bash -n "$f" || exit 1; done)
  ```

- **Secrets (names only):** `SDV_GH_TOKEN` uploads to `sportsdataverse-data`; the built-in `GITHUB_TOKEN` commits to this repository.
- **The dataset inventory above is generated** by `python -m nba_data_build.docs`. Don't edit it by hand.
- Contributions are welcome. [CONTRIBUTING.md](CONTRIBUTING.md) has the commit and pull request rules; run the checks above instead of its R package steps.

## **The SportsDataverse**

`hoopR-nba-data` is part of the [SportsDataverse](https://sportsdataverse.org/), a set of
open-source packages for sports data. It builds the NBA data that `hoopR` and the Python package load.

| Package | Sport / Scope |
|---|---|
| [**cfbfastR**](https://cfbfastR.sportsdataverse.org/) | College football |
| [**hoopR**](https://hoopR.sportsdataverse.org/) | Men's basketball (NBA and NCAA) |
| [**wehoop**](https://wehoop.sportsdataverse.org/) | Women's basketball (WNBA and NCAA) |
| [**fastRhockey**](https://fastRhockey.sportsdataverse.org/) | Hockey (NHL and PWHL) |
| [**baseballr**](https://billpetti.github.io/baseballr/) | Baseball (MLB, MiLB, NCAA) |
| [**softballR**](https://github.com/sportsdataverse/softballR) | College softball |
| [**oddsapiR**](https://oddsapiR.sportsdataverse.org/) | Sports betting odds |
| [**recruitR**](https://recruitR.sportsdataverse.org/) | College football recruiting |
| [**usfootballR**](https://usfootballR.sportsdataverse.org/) | US soccer |
| [**cfbseedR**](https://cfbseedR.sportsdataverse.org/) · [**cfb4th**](https://cfb4th.sportsdataverse.org/) | CFB playoff simulation · fourth-down decisions |
| [**cfbplotR**](https://cfbplotR.sportsdataverse.org/) · [**sdvplotR**](https://sdvplotR.sportsdataverse.org/) · [**sportyR**](https://sportyR.sportsdataverse.org/) | Logos, colors, tables · playing surfaces |
| [**sportsdataverse-R**](https://r.sportsdataverse.org/) | Umbrella R metapackage |
| [**sportsdataverse-py**](https://py.sportsdataverse.org/) · [**sportsdataverse.js**](https://js.sportsdataverse.org/) | Python and Node.js |

See the full ecosystem at [sportsdataverse.org](https://sportsdataverse.org/).

## **Follow the [SportsDataverse](https://x.com/SportsDataverse) on X and star this repo**

[![X Follow](https://img.shields.io/twitter/follow/SportsDataverse?color=blue&label=%40SportsDataverse&logo=x&style=for-the-badge)](https://x.com/SportsDataverse)

[![GitHub stars](https://img.shields.io/github/stars/sportsdataverse/hoopR-nba-data.svg?color=eee&logo=github&style=for-the-badge&label=Star%20hoopR--nba--data&maxAge=2592000)](https://github.com/sportsdataverse/hoopR-nba-data)

## **Our Authors**

- [Saiem Gilani](https://x.com/saiemgilani)
  <a href="https://x.com/saiemgilani" target="blank"><img src="https://img.shields.io/twitter/follow/saiemgilani?color=blue&label=%40saiemgilani&logo=x&style=for-the-badge" alt="@saiemgilani" /></a>
  <a href="https://github.com/saiemgilani" target="blank"><img src="https://img.shields.io/github/followers/saiemgilani?color=eee&logo=Github&style=for-the-badge" alt="@saiemgilani" /></a>

Contributors: Jason Lee, Billy Fryer and Ross Drucker.

## **Code of Conduct**

This project has a [Code of Conduct](CODE_OF_CONDUCT.md). By contributing, you agree to follow it.

## **Citations**

To cite this data in publications, please use:

```bibtex
@misc{hoopR_nba_data,
  author = {Gilani, Saiem},
  title = {hoopR-nba-data: ESPN NBA data for the SportsDataverse},
  url = {https://github.com/sportsdataverse/hoopR-nba-data},
  year = {2023}
}
```

## **License**

The data in this repository and its releases is licensed under the [Creative Commons Attribution 4.0 International license (CC BY 4.0)](https://creativecommons.org/licenses/by/4.0/); see [LICENSE](LICENSE). You may share and adapt SportsDataverse's part of it for any purpose, including commercially, as long as you give credit. Suggested credit: "Data: SportsDataverse (sportsdataverse.org), CC BY 4.0."

The license covers SportsDataverse's rights in the data: how it was collected, cleaned, joined and modeled. It doesn't grant rights a source holds itself, such as league or team names and logos or a provider's own terms, and it doesn't cover betting lines or odds that appear in the data.

How this applies to private research, commercial use and upstream providers' terms: see [DATA-USE.md](https://github.com/sportsdataverse/sportsdataverse-data/blob/main/DATA-USE.md).
