# hoopR-nba-data
hoopR NBA Data 2002 - Present

```mermaid
  graph LR;
    A[hoopR-nba-raw]-->B[hoopR-nba-data];
    B[hoopR-nba-data]-->C1[espn_nba_pbp];
    B[hoopR-nba-data]-->C2[espn_nba_team_boxscores];
    B[hoopR-nba-data]-->C3[espn_nba_player_boxscores];

```

## hoopR ESPN NBA workflow diagram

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

[hoopR-mbb-raw repository (source: ESPN)](https://github.com/sportsdataverse/hoopR-mbb-raw)

[hoopR-mbb-data repository (source: ESPN)](https://github.com/sportsdataverse/hoopR-mbb-data)

[hoopR-nba-raw repository (source: ESPN)](https://github.com/sportsdataverse/hoopR-nba-raw)

[hoopR-nba-data repository (source: ESPN)](https://github.com/sportsdataverse/hoopR-nba-data)

[hoopR-nba-stats-raw repository (source: NBA Stats)](https://github.com/sportsdataverse/hoopR-nba-stats-raw)

[hoopR-nba-stats-data repository (source: NBA Stats)](https://github.com/sportsdataverse/hoopR-nba-stats-data)

[ncaa-mbb-hoops-raw repository (source: stats.ncaa.org)](https://github.com/sportsdataverse/ncaa-mbb-hoops-raw)

[ncaa-mbb-hoops-data repository (source: stats.ncaa.org)](https://github.com/sportsdataverse/ncaa-mbb-hoops-data)

[hoopR-kp-data repository (source: KenPom, dormant)](https://github.com/sportsdataverse/hoopR-kp-data)

[wehoop-wnba-data repository (sibling league: WNBA, source: ESPN)](https://github.com/sportsdataverse/wehoop-wnba-data)

## Repository layout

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

## Reports & explainers

<!-- BEGIN GENERATED: reports -->

| Report | What it is | Last updated |
|---|---|---|
| _none yet_ | — | — |

<!-- END GENERATED: reports -->

## Automation & status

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

## Consumers

The packages that read what this repo produces:

- **R:** [hoopR](https://hoopR.sportsdataverse.org) — docs at <https://hoopR.sportsdataverse.org>
- **Python:** [`sportsdataverse.nba`](https://github.com/sportsdataverse/sportsdataverse-py) — docs at <https://py.sportsdataverse.org>

## Stage inventory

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

## License

The data in this repository and its releases is licensed under the [Creative Commons Attribution 4.0 International license (CC BY 4.0)](https://creativecommons.org/licenses/by/4.0/); see [LICENSE](LICENSE). You may share and adapt SportsDataverse's part of it for any purpose, including commercially, as long as you give credit. Suggested credit: "Data: SportsDataverse (sportsdataverse.org), CC BY 4.0."

The license covers SportsDataverse's rights in the data: how it was collected, cleaned, joined and modeled. It doesn't grant rights a source holds itself, such as league or team names and logos or a provider's own terms, and it doesn't cover betting lines or odds that appear in the data.

How this applies to private research, commercial use and upstream providers' terms: see [DATA-USE.md](https://github.com/sportsdataverse/sportsdataverse-data/blob/main/DATA-USE.md).
