# Event-order fixtures

Real games, built 2026-12-04 by `nba_data_build.reshapers.pbp_reshaper` with
`SDV_PBP_EVENT_ORDER=1` (sportsdataverse-py `5c82945c242a1ac621611c54c7b9aa13e62a6c4a`,
`helper_nba_play_by_play(final, v3_placement=True)`) from the hoopR-nba-raw
`nba/json/final/<game_id>.json` payloads (raw checkout at `26a2b3ef1aa`). The
placement read the `nba_stats_pbp` release and the `nba_crosswalk` schedule
crosswalk as published on 2026-12-04. Both are one game's pbp before the season
post-processing (`repairs.repair_pbp_season`, the second-chance flags).

| File | Game | Why |
|---|---|---|
| `nba_pbp_400579076_placed.parquet` | 400579076 (2014-15) | v3-placed (`order_source == "v3_placement"`), and still carries the period-29 "25OT" row of hoopR #178, so the resequencing repair (#146) moves a row in a placed game. |
| `nba_pbp_401909851_placed.parquet` | 401909851 (2026-27) | v3-placed; its second-chance points differ between ESPN's array order (26) and `order_index` order (23). |
