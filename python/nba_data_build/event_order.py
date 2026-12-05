"""The ``SDV_PBP_EVENT_ORDER`` switch for the pbp event order (off by default).

With ``SDV_PBP_EVENT_ORDER=1`` the pbp build places each game's rows inside their clock ticks by the
stats.nba.com v3 event order (sportsdataverse-py ``helper_nba_play_by_play(..., v3_placement=True)``,
which reads the ``nba_stats_pbp`` release and the ``nba_crosswalk`` schedule crosswalk itself), and every
order-dependent step after it follows that order: the athlete-name join keeps the row order, the
resequencing repair (#146) keeps ``game_play_number`` as ESPN's array position and rewrites
``order_index`` to the new position, and the second-chance flags count in ``order_index`` order.

Unset (or any other value), every one of those steps runs exactly as it did before the switch existed.
That covers the event-order branches only: the lock bump itself still brings sportsdataverse-py's other
changes (the second-chance possession end of #1430 / #1431 changes a few team_box / player_box rows).
"""

from __future__ import annotations

import os

#: The environment variable that turns the event order on (``"1"`` only).
ENV = "SDV_PBP_EVENT_ORDER"


def enabled() -> bool:
    """True when ``SDV_PBP_EVENT_ORDER`` is ``"1"`` (read at call time, so a test can set it)."""
    return os.environ.get(ENV, "").strip() == "1"
