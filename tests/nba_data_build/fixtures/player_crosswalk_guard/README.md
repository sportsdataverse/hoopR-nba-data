# player_crosswalk_guard fixtures

Whole files this repo committed, read with `git show <commit>:nba/crosswalk/parquet/nba_player_crosswalk_2027.parquet`
on 2026-12-22. Nothing is edited.

| file | commit | what it is |
|---|---|---|
| `2027_before` | the parent of `d091b42a` | 610 players on 30 teams, 606 of them with an NBA id |
| `2027_lost` | `d091b42a` (2026-10-21) | the next build: 84 players on 6 teams, no NBA id at all |
| `2027_next` | `2a5178f3` (2026-10-22) | the build after that: 385 players, a gain |
