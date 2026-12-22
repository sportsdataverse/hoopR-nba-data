# Derived-dataset and team box correction fixtures

Real released files, trimmed, for `tests/nba_data_build/test_derived_datasets.py` and `test_team_box_totals.py`.
All downloaded 2026-12-22 from `sportsdataverse/sportsdataverse-data`, before the team box correction was published.

| File | Release | Rows | Selection |
|---|---|---|---|
| `team_box/parquet/team_box_2008`, `schedules/parquet/nba_schedule_2008` | `espn_nba_team_boxscores`, `espn_nba_schedules` | 2,632 / 1,317 | the whole 2007-08 season, the columns `basketball_team_games()` reads |
| `team_box_totals_slices` | `espn_nba_team_boxscores`, `espn_nba_player_boxscores` | 400 | the first 20 games of 1994, 2001, 2002, 2012, 2013, 2018 and 2021, and 40 regular-season + 20 playoff games of 2008. `player_*` is the sum over the game's player box |

Checks made when they were cut:

- The 2008 percentiles are the same from the trimmed columns as from the released files.
- The 2008 file carries both ESPN faults: `total_turnovers` at twice the count in all rows, and the rebounds one
  column over in the regular season.
