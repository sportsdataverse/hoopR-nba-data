# crosswalk_carry fixtures

Real NBA 2020-21 (season 2021) schedule crosswalks, unmodified:

- `nba_schedule_crosswalk_2021_committed.parquet`: `nba/crosswalk/parquet/nba_schedule_crosswalk_2021.parquet` at
  hoopR-nba-data `89f3210` (the published asset; its Fox legs were filled live while the season was current).
- `nba_schedule_crosswalk_2021_archive_rebuild.parquet`: the same season rebuilt offline with
  `python -m nba_data_build --dataset schedule_crosswalk -s 2021 -e 2021 --from-archive --dry-run` on sdv-data,
  2026-12-11, sdv-py `e73c39bd` (the #1619 head), before the Fox carry-forward. It nulls
  `fox_home_team_id` / `fox_away_team_id` on 32 games the committed file has.
