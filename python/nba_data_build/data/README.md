# `nba_bbref_player_ids.csv`

One row per nba.com player id with that player's Basketball-Reference id. `reshapers.add_bbref_ids` (and its R twin
`xw_add_bbref_ids`) join it to the player crosswalk as `bbref_player_id`.

It is a copy of `sportsdataverse/nba/data/nba_bbref_player_ids.csv` in
[sportsdataverse-py](https://github.com/sportsdataverse/sportsdataverse-py), commit `7f16b218`
(sha256 `17220b6e7ec5678cb3516e57a56a943908bb454e46e2253c30019e99f2c088bd`). Coverage, the ids left empty and how to
refresh the list are in the `.md` beside it there. Copy the new file here after a refresh: this repo pins an older
sportsdataverse, which does not have it.

The list comes from
[shufinskiy/sport_analytics_tools](https://github.com/shufinskiy/sport_analytics_tools) (Apache-2.0), commit
`80ffe5021b269f568544eeadb4e0a8e84a25289f`, changed to keep only the ids and nba.com's name, with the ids that source
gets wrong removed. It holds no Basketball-Reference statistics, and nothing was requested from that site.
