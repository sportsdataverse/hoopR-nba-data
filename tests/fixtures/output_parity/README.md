# output_parity fixture

`player_box_401810126.parquet`: every row of ESPN game 401810126 in the published `player_box_2026.parquet`
(release `espn_nba_player_boxscores`, read 2026-12-27), six columns kept. 27 rows; ESPN gave
1 of them no `athlete_id`. Used by `tests/test_output_parity_harness.py`.
