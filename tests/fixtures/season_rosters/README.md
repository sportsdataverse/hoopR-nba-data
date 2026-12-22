# Past-season rosters

Row filters on released files (no column or value changes), downloaded from the `sportsdataverse-data` releases on
2026-12-22 and written to the same `<dataset>/parquet/` layout as `nba/`, so the directory works as `base`.
Read by `tests/nba_data_build/test_season_rosters.py`.

| File | Tag | Rows x cols | Filter |
|---|---|---|---|
| `game_rosters_2025.parquet` | `espn_nba_game_rosters` | 2275 x 22 | teams 6 (Dallas), 13 (Lakers), 130579, 130580, 130581, 130754 (the last four are the All-Star sides) |
| `player_box_2025.parquet` | `espn_nba_player_boxscores` | 2275 x 68 | same teams |
| `player_core_2025.parquet` | `espn_nba_player_core` | 75 x 36 | those teams' players |
| `game_rosters_2026.parquet` | `espn_nba_game_rosters` | 2236 x 22 | teams 6, 13 |
| `player_box_2026.parquet` | `espn_nba_player_boxscores` | 2236 x 68 | teams 6, 13 |
| `player_core_2026.parquet` | `espn_nba_player_core` | 43 x 36 | those teams' players |
| `rosters_2026.parquet` | `espn_nba_rosters` | 35 x 36 | teams 6, 13 |

`raw/nba/team_rosters/json/2025/{6,13}.json` are copied unchanged from hoopR-nba-raw `main`
(2026-12-22). They are ESPN's team rosters of June 2026, filed under 2025: `season.year` in each says 2026.
